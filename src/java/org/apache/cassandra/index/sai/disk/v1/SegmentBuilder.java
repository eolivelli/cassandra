/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.index.sai.disk.v1;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.github.jbellis.jvector.quantization.VectorCompressor;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.analyzer.AbstractAnalyzer;
import org.apache.cassandra.index.sai.analyzer.ByteLimitedMaterializer;
import org.apache.cassandra.index.sai.analyzer.NoOpAnalyzer;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.RAMStringIndexer;
import org.apache.cassandra.index.sai.disk.TermsIterator;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.kdtree.BKDTreeRamBuffer;
import org.apache.cassandra.index.sai.disk.v1.kdtree.MutableOneDimPointValues;
import org.apache.cassandra.index.sai.disk.v1.kdtree.NumericIndexWriter;
import org.apache.cassandra.index.sai.disk.v1.trie.InvertedIndexWriter;
import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph;
import org.apache.cassandra.index.sai.disk.vector.CompactionGraph;
import org.apache.cassandra.index.sai.metrics.IndexMetrics;
import org.apache.cassandra.index.sai.utils.NamedMemoryLimiter;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.metrics.QuickSlidingWindowReservoir;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;
import org.apache.lucene.util.BytesRef;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_TEST_LAST_VALID_SEGMENTS;
import static org.apache.cassandra.utils.FBUtilities.busyWaitWhile;

/**
 * Creates an on-heap index data structure to be flushed to an SSTable index.
 * <p>
 * Not threadsafe, but does potentially make concurrent calls to addInternal by
 * delegating them to an asynchronous executor.  This will be done when supportsAsyncAdd is true.
 * Callers should check getAsyncThrowable when they are done adding rows to see if there was an error.
 */
@NotThreadSafe
public abstract class SegmentBuilder
{
    private static final Logger logger = LoggerFactory.getLogger(SegmentBuilder.class);

    /** for parallelism within a single compaction */
    public static final ExecutorService compactionExecutor = executorFactory().configurePooled("SegmentBuilder", Runtime.getRuntime().availableProcessors())
                                                                                .withQueueLimit(10 * Runtime.getRuntime().availableProcessors())
                                                                                .withKeepAlive(1, TimeUnit.MINUTES)
                                                                                .withThreadPriority(Thread.MIN_PRIORITY)
                                                                                .build();

    // Served as safe net in case memory limit is not triggered or when merger merges small segments..
    public static final long LAST_VALID_SEGMENT_ROW_ID = ((long)Integer.MAX_VALUE / 2) - 1L;
    private static long testLastValidSegmentRowId = SAI_TEST_LAST_VALID_SEGMENTS.getLong();

    /** The number of column indexes being built globally. (Starts at one to avoid divide by zero.) */
    public static final AtomicLong ACTIVE_BUILDER_COUNT = new AtomicLong(1);

    /** Minimum flush size, dynamically updated as segment builds are started and completed/aborted. */
    private static volatile long minimumFlushBytes;

    protected final IndexComponents.ForWrite components;

    final AbstractType<?> termComparator;
    final AbstractAnalyzer analyzer;

    // track memory usage for this segment so we can flush when it gets too big
    private final NamedMemoryLimiter limiter;

    /** The segment build memory limiter, for subclasses charging additional build-time buffers. */
    NamedMemoryLimiter limiter()
    {
        return limiter;
    }
    long totalBytesAllocated;
    // when we're adding terms asynchronously, totalBytesAllocated will be an approximation and this tracks the exact size
    final LongAdder totalBytesAllocatedConcurrent = new LongAdder();

    private final long lastValidSegmentRowID;

    private boolean flushed = false;
    private boolean active = true;

    // segment metadata
    private long minSSTableRowId = -1;
    private long maxSSTableRowId = -1;
    private long segmentRowIdOffset = 0;
    int rowCount = 0;
    long totalTermCount = 0;
    int maxSegmentRowId = -1;
    // in token order
    private PrimaryKey minKey;
    private PrimaryKey maxKey;
    // in termComparator order
    protected ByteBuffer minTerm;
    protected ByteBuffer maxTerm;

    protected final AtomicInteger updatesInFlight = new AtomicInteger(0);
    protected final QuickSlidingWindowReservoir termSizeReservoir = new QuickSlidingWindowReservoir(100);
    protected AtomicReference<Throwable> asyncThrowable = new AtomicReference<>();


    public boolean requiresFlush()
    {
        return false;
    }

    public static class KDTreeSegmentBuilder extends SegmentBuilder
    {
        protected final byte[] buffer;
        private final BKDTreeRamBuffer kdTreeRamBuffer;
        private final IndexWriterConfig indexWriterConfig;

        KDTreeSegmentBuilder(IndexComponents.ForWrite components, long rowIdOffset, NamedMemoryLimiter limiter, IndexWriterConfig indexWriterConfig)
        {
            super(components, rowIdOffset, limiter);

            int typeSize = TypeUtil.fixedSizeOf(termComparator);
            this.kdTreeRamBuffer = new BKDTreeRamBuffer(1, typeSize);
            this.buffer = new byte[typeSize];
            this.indexWriterConfig = indexWriterConfig;
            totalBytesAllocated = kdTreeRamBuffer.ramBytesUsed();
            totalBytesAllocatedConcurrent.add(totalBytesAllocated);}

        public boolean isEmpty()
        {
            return kdTreeRamBuffer.numRows() == 0;
        }

        @Override
        protected long addInternal(List<ByteBuffer> terms, int segmentRowId)
        {
            assert terms.size() == 1;
            TypeUtil.toComparableBytes(terms.get(0), termComparator, buffer);
            return kdTreeRamBuffer.addPackedValue(segmentRowId, new BytesRef(buffer));
        }

        @Override
        protected void flushInternal(SegmentMetadataBuilder metadataBuilder) throws IOException
        {
            try (NumericIndexWriter writer = new NumericIndexWriter(components,
                                                                    TypeUtil.fixedSizeOf(termComparator),
                                                                    maxSegmentRowId,
                                                                    kdTreeRamBuffer.numPoints(),
                                                                    indexWriterConfig);
                 // maxSegmentRowId bounds the rowIds the kd-tree visit can produce, and the writer's on-heap
                 // rowId -> value buffer is charged to the segment-build memory limiter for the duration of the
                 // flush (it lives concurrently with the accounted kd-tree ram buffer)
                 ColumnValuesWriter columnValuesWriter = ColumnValuesWriter.createIfExpected(components, maxSegmentRowId, super.limiter))
            {
                MutableOneDimPointValues values = metadataBuilder.intercept(kdTreeRamBuffer.asPointValues());
                if (columnValuesWriter != null)
                    values = columnValuesWriter.intercept(values);
                var metadataMap = writer.writeAll(values);
                if (columnValuesWriter != null)
                    columnValuesWriter.complete(metadataMap);
                metadataBuilder.setComponentsMetadata(metadataMap);
            }
        }

        @Override
        public boolean requiresFlush()
        {
            return kdTreeRamBuffer.requiresFlush();
        }
    }

    public static class RAMStringSegmentBuilder extends SegmentBuilder
    {
        final RAMStringIndexer ramIndexer;
        private final ByteComparable.Version byteComparableVersion;
        /**
         * Token positions of the terms of the row currently being added, parallel to the terms list passed to
         * {@link #addInternal}; only set (by {@link #analyzeAndAdd}) while {@link #writePositions()} is enabled.
         */
        @Nullable
        private int[] pendingPositions;

        /**
         * Element ordinals of the terms of the row currently being added, parallel to the terms list passed to
         * {@link #addInternal}; only set (by {@link SegmentBuilder#addWithOrdinals}) while
         * {@link #writeOrdinals()} is enabled (nested-data stage N3.2).
         */
        @Nullable
        private int[] pendingOrdinals;

        RAMStringSegmentBuilder(IndexComponents.ForWrite components, long rowIdOffset, NamedMemoryLimiter limiter)
        {
            super(components, rowIdOffset, limiter);
            this.byteComparableVersion = components.byteComparableVersionFor(IndexComponentType.TERMS_DATA);
            ramIndexer = new RAMStringIndexer(writeFrequencies(), writePositions(), writeOrdinals());
            totalBytesAllocated = ramIndexer.estimatedBytesUsed();
            totalBytesAllocatedConcurrent.add(totalBytesAllocated);
        }

        private boolean writeFrequencies()
        {
            // Frequencies are only written for analyzed indexes on BM25-capable format versions, and can be
            // explicitly disabled with the 'enable_term_frequencies': 'false' index option (match_only_text analog).
            return !(analyzer instanceof NoOpAnalyzer)
                   && components.version().onOrAfter(Version.BM25_EARLIEST)
                   && components.context().termFrequenciesEnabled();
        }

        private boolean writePositions()
        {
            // Token positions (the POSITIONS component) are only written for analyzed indexes on phrase-capable
            // format versions, when explicitly enabled with the 'index_positions': 'true' index option.
            return !(analyzer instanceof NoOpAnalyzer)
                   && components.version().onOrAfter(Version.PHRASE_EARLIEST)
                   && components.context().positionsEnabled();
        }

        private boolean writeOrdinals()
        {
            // Element ordinals (nested-data stage N3.2, opensearch-catchup W2-N3b) are written for
            // values(col).field indexes over non-frozen collections of frozen UDT elements with a literal
            // terminal type, on nested-capable format versions.
            return components.context().hasElementOrdinals()
                   && components.version().onOrAfter(Version.NESTED_EARLIEST);
        }

        public boolean isEmpty()
        {
            return ramIndexer.isEmpty();
        }

        @Override
        public long analyzeAndAdd(ByteBuffer rawTerm,
                                  AbstractType<?> type,
                                  PrimaryKey key,
                                  long sstableRowId,
                                  @Nullable IndexMetrics indexMetrics)
        {
            if (!writePositions() || !TypeUtil.isLiteral(type))
                return super.analyzeAndAdd(rawTerm, type, key, sstableRowId, indexMetrics);

            // Materialize the token positions alongside the tokens, so that addInternal can hand them to the
            // RAMStringIndexer. This is the only place where the analyzer runs over the actual value on this
            // path, so it is where positions must be captured.
            var tokens = ByteLimitedMaterializer.materializeTokensWithPositions(analyzer, rawTerm, components.context(), key);
            pendingPositions = tokens.positions;
            try
            {
                // The cast makes the private outer-class method visible from this static nested class
                long totalSize = ((SegmentBuilder) this).add(tokens.tokens, key, sstableRowId);
                totalTermCount += tokens.tokens.size();
                if (indexMetrics != null)
                    indexMetrics.compactionTermsProcessedCount.inc(tokens.tokens.size());
                return totalSize;
            }
            finally
            {
                pendingPositions = null;
            }
        }

        @Override
        protected long addInternal(List<ByteBuffer> terms, int segmentRowId)
        {
            var bytesRefs = terms.stream()
                                 .map(term -> components.onDiskFormat().encodeForTrie(term, termComparator))
                                 .map(encodedTerm -> ByteSourceInverse.readBytes(encodedTerm.asComparableBytes(byteComparableVersion)))
                                 .map(BytesRef::new)
                                 .collect(Collectors.toList());
            // ramIndexer is responsible for merging duplicate (term, row) pairs
            return ramIndexer.addAll(bytesRefs, pendingPositions, pendingOrdinals, segmentRowId);
        }

        @Override
        long addWithOrdinals(List<ByteBuffer> rawTerms, int[] ordinals, PrimaryKey key, long sstableRowId)
        {
            assert writeOrdinals() : "addWithOrdinals must only be used for ordinal-carrying indexes";
            assert analyzer instanceof NoOpAnalyzer : "ordinal-carrying targets are never analyzed";
            pendingOrdinals = ordinals;
            try
            {
                // The cast makes the private outer-class method visible from this static nested class
                long totalSize = ((SegmentBuilder) this).add(rawTerms, key, sstableRowId);
                totalTermCount += rawTerms.size();
                return totalSize;
            }
            finally
            {
                pendingOrdinals = null;
            }
        }

        @Override
        protected void flushInternal(SegmentMetadataBuilder metadataBuilder) throws IOException
        {
            // DOC_LENGTHS (like frequencies) is only useful for BM25, so it is skipped when term frequencies are
            // disabled for this index.
            try (InvertedIndexWriter writer = new InvertedIndexWriter(components,
                                                                      writeFrequencies(),
                                                                      components.context().termFrequenciesEnabled(),
                                                                      writePositions(),
                                                                      writeOrdinals(),
                                                                      limiter()))
            {
                TermsIterator termsWithPostings = ramIndexer.getTermsWithPostings(minTerm, maxTerm, byteComparableVersion);
                var docLengths = ramIndexer.getDocLengths();
                var metadataMap = writer.writeAll(metadataBuilder.intercept(termsWithPostings), docLengths);
                metadataBuilder.setComponentsMetadata(metadataMap);
            }
        }

        @Override
        public boolean requiresFlush()
        {
            return ramIndexer.requiresFlush();
        }
    }

    public static class VectorOffHeapSegmentBuilder extends SegmentBuilder
    {
        private final CompactionGraph graphIndex;

        public VectorOffHeapSegmentBuilder(IndexComponents.ForWrite components,
                                           long rowIdOffset,
                                           long keyCount,
                                           VectorCompressor<?> compressor,
                                           boolean unitVectors,
                                           boolean allRowsHaveVectors,
                                           NamedMemoryLimiter limiter)
        {
            super(components, rowIdOffset, limiter);
            try
            {
                graphIndex = new CompactionGraph(components, compressor, unitVectors, keyCount, allRowsHaveVectors);
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
            totalBytesAllocated = graphIndex.ramBytesUsed();
            totalBytesAllocatedConcurrent.add(totalBytesAllocated);
        }

        @Override
        public boolean isEmpty()
        {
            return graphIndex.isEmpty();
        }

        @Override
        protected long addInternal(List<ByteBuffer> terms, int segmentRowId)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        protected long addInternalAsync(List<ByteBuffer> terms, int segmentRowId)
        {
            assert terms.size() == 1;

            // CompactionGraph splits adding a node into two parts:
            // (1) maybeAddVector, which must be done serially because it writes to disk incrementally
            // (2) addGraphNode, which may be done asynchronously
            CompactionGraph.InsertionResult result;
            try
            {
                result = graphIndex.maybeAddVector(terms.get(0), segmentRowId);
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
            if (result.vector == null)
                return result.bytesUsed;

            updatesInFlight.incrementAndGet();
            compactionExecutor.submit(() -> {
                try
                {
                    long bytesAdded = result.bytesUsed + graphIndex.addGraphNode(result);
                    totalBytesAllocatedConcurrent.add(bytesAdded);
                    termSizeReservoir.update(bytesAdded);
                }
                catch (Throwable th)
                {
                    asyncThrowable.compareAndExchange(null, th);
                }
                finally
                {
                    updatesInFlight.decrementAndGet();
                }
            });
            // bytes allocated will be approximated immediately as the average of recently added terms,
            // rather than waiting until the async update completes to get the exact value.  The latter could
            // result in a dangerously large discrepancy between the amount of memory actually consumed
            // and the amount the limiter knows about if the queue depth grows.
            busyWaitWhile(() -> termSizeReservoir.size() == 0 && asyncThrowable.get() == null);
            if (asyncThrowable.get() != null) {
                throw new RuntimeException("Error adding term asynchronously", asyncThrowable.get());
            }
            return (long) termSizeReservoir.getMean();
        }

        @Override
        protected void flushInternal(SegmentMetadataBuilder metadataBuilder) throws IOException
        {
            if (graphIndex.isEmpty())
                return;
            var componentsMetadata = graphIndex.flush();
            metadataBuilder.setComponentsMetadata(componentsMetadata);
        }

        @Override
        public boolean supportsAsyncAdd()
        {
            return true;
        }

        @Override
        public boolean requiresFlush()
        {
            return graphIndex.requiresFlush();
        }

        @Override
        long release(IndexContext indexContext)
        {
            try
            {
                graphIndex.close();
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
            return super.release(indexContext);
        }
    }

    public static class VectorOnHeapSegmentBuilder extends SegmentBuilder
    {
        private final CassandraOnHeapGraph<Integer> graphIndex;

        public VectorOnHeapSegmentBuilder(IndexComponents.ForWrite components, long rowIdOffset, long keyCount, NamedMemoryLimiter limiter)
        {
            super(components, rowIdOffset, limiter);
            graphIndex = new CassandraOnHeapGraph<>(components.context(), false, null);
            totalBytesAllocated = graphIndex.ramBytesUsed();
            totalBytesAllocatedConcurrent.add(totalBytesAllocated);
        }

        @Override
        public boolean isEmpty()
        {
            return graphIndex.isEmpty();
        }

        @Override
        protected long addInternal(List<ByteBuffer> terms, int segmentRowId)
        {
            assert terms.size() == 1;
            return graphIndex.add(terms.get(0), segmentRowId);
        }

        @Override
        protected long addInternalAsync(List<ByteBuffer> terms, int segmentRowId)
        {
            updatesInFlight.incrementAndGet();
            compactionExecutor.submit(() -> {
                try
                {
                    long bytesAdded = addInternal(terms, segmentRowId);
                    totalBytesAllocatedConcurrent.add(bytesAdded);
                    termSizeReservoir.update(bytesAdded);
                }
                catch (Throwable th)
                {
                    asyncThrowable.compareAndExchange(null, th);
                }
                finally
                {
                    updatesInFlight.decrementAndGet();
                }
            });
            // bytes allocated will be approximated immediately as the average of recently added terms,
            // rather than waiting until the async update completes to get the exact value.  The latter could
            // result in a dangerously large discrepancy between the amount of memory actually consumed
            // and the amount the limiter knows about if the queue depth grows.
            busyWaitWhile(() -> termSizeReservoir.size() == 0 && asyncThrowable.get() == null);
            if (asyncThrowable.get() != null) {
                throw new RuntimeException("Error adding term asynchronously", asyncThrowable.get());
            }
            return (long) termSizeReservoir.getMean();
        }

        @Override
        protected void flushInternal(SegmentMetadataBuilder metadataBuilder) throws IOException
        {
            var shouldFlush = graphIndex.preFlush(p -> p);
            // there are no deletes to worry about when building the index during compaction,
            // and SegmentBuilder::flush checks for the empty index case before calling flushInternal
            assert shouldFlush;
            var componentsMetadata = graphIndex.flush(components);
            metadataBuilder.setComponentsMetadata(componentsMetadata);
        }

        @Override
        public boolean supportsAsyncAdd()
        {
            return true;
        }
    }

    private SegmentBuilder(IndexComponents.ForWrite components, long rowIdOffset, NamedMemoryLimiter limiter)
    {
        IndexContext context = Objects.requireNonNull(components.context(), "IndexContext must be set on segment builder");
        this.components = components;
        this.termComparator = context.getValidator();
        this.analyzer = context.getAnalyzerFactory().create();
        this.limiter = limiter;
        this.segmentRowIdOffset = rowIdOffset;
        this.lastValidSegmentRowID = testLastValidSegmentRowId >= 0 ? testLastValidSegmentRowId : LAST_VALID_SEGMENT_ROW_ID;

        minimumFlushBytes = limiter.limitBytes() / ACTIVE_BUILDER_COUNT.getAndIncrement();
    }

    public SegmentMetadata flush() throws IOException
    {
        assert !flushed;
        flushed = true;

        if (getRowCount() == 0)
        {
            logger.warn(components.logMessage("No rows to index during flush of SSTable {}."), components.descriptor());
            return null;
        }

        SegmentMetadataBuilder metadataBuilder = new SegmentMetadataBuilder(segmentRowIdOffset, components);
        metadataBuilder.setKeyRange(minKey, maxKey);
        metadataBuilder.setRowIdRange(minSSTableRowId, maxSSTableRowId);
        metadataBuilder.setTermRange(minTerm, maxTerm);
        metadataBuilder.setNumRows(getRowCount());
        metadataBuilder.setTotalTermCount(totalTermCount);

        flushInternal(metadataBuilder);
        return metadataBuilder.build();
    }

    public long analyzeAndAdd(ByteBuffer rawTerm,
                              AbstractType<?> type,
                              PrimaryKey key,
                              long sstableRowId,
                              @Nullable IndexMetrics indexMetrics)
    {
        long totalSize = 0;
        if (TypeUtil.isLiteral(type))
        {
            var terms = ByteLimitedMaterializer.materializeTokens(analyzer, rawTerm, components.context(), key);
            totalSize += add(terms, key, sstableRowId);
            totalTermCount += terms.size();
            if (indexMetrics != null)
                indexMetrics.compactionTermsProcessedCount.inc(terms.size());
        }
        else
        {
            totalSize += add(List.of(rawTerm), key, sstableRowId);
            totalTermCount++;
            if (indexMetrics != null)
                indexMetrics.compactionTermsProcessedCount.inc();
        }
        return totalSize;
    }

    private long add(List<ByteBuffer> terms, PrimaryKey key, long sstableRowId)
    {
        if (terms.isEmpty())
            return 0;

        Preconditions.checkState(!flushed, "Cannot add to flushed segment");
        Preconditions.checkArgument(sstableRowId >= maxSSTableRowId,
                                    "rowId must be greater than or equal to the last rowId added: %s < %s", sstableRowId, maxSSTableRowId);
        Preconditions.checkArgument(maxKey == null || key.compareTo(maxKey) >= 0,
                                    "Key must be greater than or equal to the last key added: %s < %s", key, maxKey);

        minSSTableRowId = minSSTableRowId < 0 ? sstableRowId : minSSTableRowId;
        maxSSTableRowId = sstableRowId;

        minKey = minKey == null ? key : minKey;
        maxKey = key;

        // Update term boundaries for all terms in this row
        for (ByteBuffer term : terms)
        {
            assert term != null : "term must not be null";
            minTerm = TypeUtil.min(term, minTerm, termComparator, components.version());
            maxTerm = TypeUtil.max(term, maxTerm, termComparator, components.version());
        }

        assert minTerm != null : "minTerm should not be null at this point";
        assert maxTerm != null : "maxTerm should not be null at this point";

        // segmentRowIdOffset should encode sstableRowId into Integer
        int segmentRowId = Math.toIntExact(sstableRowId - segmentRowIdOffset);

        if (segmentRowId == PostingList.END_OF_STREAM)
            throw new IllegalArgumentException("Illegal segment row id: END_OF_STREAM found");

        maxSegmentRowId = Math.max(maxSegmentRowId, segmentRowId);

        long bytesAllocated;
        if (supportsAsyncAdd())
        {
            // only vector indexing is done async and there can only be one term
            assert terms.size() == 1;
            bytesAllocated = addInternalAsync(terms, segmentRowId);
        }
        else
        {
            bytesAllocated = addInternal(terms, segmentRowId);
        }

        totalBytesAllocated += bytesAllocated;
        return bytesAllocated;
    }

    protected long addInternalAsync(List<ByteBuffer> terms, int segmentRowId)
    {
        throw new UnsupportedOperationException();
    }

    /**
     * Adds all the (non-analyzed) per-element terms of one row together with the element ordinal each term was
     * extracted from (nested-data stage N3.2, opensearch-catchup W2-N3b). All the terms of a row must be added
     * in one call so the ordinals of each (term, row) pair can be sorted before they are recorded. Only
     * supported by the literal (trie) builder of ordinal-carrying indexes.
     *
     * @param rawTerms the row's per-element terms (already validated and encoded via TypeUtil.asIndexBytes)
     * @param ordinals the element ordinal of each term, parallel to {@code rawTerms}
     * @return bytes allocated
     */
    long addWithOrdinals(List<ByteBuffer> rawTerms, int[] ordinals, PrimaryKey key, long sstableRowId)
    {
        throw new UnsupportedOperationException("Element ordinals are only supported by the literal segment builder");
    }

    public boolean supportsAsyncAdd() {
        return false;
    }

    public Throwable getAsyncThrowable()
    {
        return asyncThrowable.get();
    }

    public void awaitAsyncAdditions()
    {
        // addTerm is only called by the compaction thread, serially, so we don't need to worry about new
        // terms being added while we're waiting -- updatesInFlight can only decrease
        busyWaitWhile(() -> updatesInFlight.get() > 0);
    }

    long totalBytesAllocated()
    {
        return totalBytesAllocated;
    }

    boolean hasReachedMinimumFlushSize()
    {
        return totalBytesAllocated >= minimumFlushBytes;
    }

    long getMinimumFlushBytes()
    {
        return minimumFlushBytes;
    }

    /**
     * This method does three things:
     *
     * 1.) It decrements active builder count and updates the global minimum flush size to reflect that.
     * 2.) It releases the builder's memory against its limiter.
     * 3.) It defensively marks the builder inactive to make sure nothing bad happens if we try to close it twice.
     *
     * @param indexContext
     *
     * @return the number of bytes currently used by the memory limiter
     */
    long release(IndexContext indexContext)
    {
        if (active)
        {
            minimumFlushBytes = limiter.limitBytes() / ACTIVE_BUILDER_COUNT.decrementAndGet();
            long used = limiter.decrement(totalBytesAllocated);
            active = false;
            return used;
        }

        logger.warn(indexContext.logMessage("Attempted to release storage attached index segment builder memory after builder marked inactive."));
        return limiter.currentBytesUsed();
    }

    public abstract boolean isEmpty();

    protected abstract long addInternal(List<ByteBuffer> terms, int segmentRowId);

    protected abstract void flushInternal(SegmentMetadataBuilder metadataBuilder) throws IOException;

    int getRowCount()
    {
        return rowCount;
    }

    void incRowCount()
    {
        rowCount++;
    }

    /**
     * @return true if next SSTable row ID exceeds max segment row ID
     */
    boolean exceedsSegmentLimit(long ssTableRowId)
    {
        if (getRowCount() == 0)
            return false;

        // To handle the case where there are many non-indexable rows. eg. rowId-1 and rowId-3B are indexable,
        // the rest are non-indexable. We should flush them as 2 separate segments, because rowId-3B is going
        // to cause error in on-disk index structure with 2B limitation.
        return ssTableRowId - segmentRowIdOffset > lastValidSegmentRowID;
    }

    @VisibleForTesting
    public static long updateLastValidSegmentRowId(long lastValidSegmentRowID)
    {
        long current = testLastValidSegmentRowId;
        testLastValidSegmentRowId = lastValidSegmentRowID;
        return current;
    }
}
