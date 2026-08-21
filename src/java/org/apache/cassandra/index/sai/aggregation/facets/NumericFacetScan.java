/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index.sai.aggregation.facets;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NavigableSet;
import java.util.TreeMap;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.aggregation.GroupScanExecutor.ConflictSink;
import org.apache.cassandra.index.sai.aggregation.StalenessDetector;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.v1.KDTreeIndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.v1.kdtree.BKDReader;
import org.apache.cassandra.index.sai.memory.MemoryIndex;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.index.sai.plan.QueryController;
import org.apache.cassandra.index.sai.plan.QueryView;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

/**
 * The replica-side scan of one numeric bucket facet ({@code histogram}/{@code range}; see
 * {@link NumericFacetFunction} for the bucket semantics) over the kd-tree indexes and numeric memtable indexes of a
 * query view. Invoked per facet by {@link FacetScanExecutor}; the staleness/exactness model is exactly the one of
 * the terms facets (and of Stage 1 pushdown): possibly-stale postings of non-clean views are diverted into a
 * conflict set and resolved by materializing the affected rows once through the reconciling read path, re-reading
 * the (reconciled, live) column value and re-bucketing it.
 * <p>
 * Per-source execution:
 * <ul>
 *   <li><b>SSTable segment, fast path</b> (segment fully contained in the queried key range, no per-key staleness
 *   checks): a single {@link BKDReader#countBuckets} tree traversal — the OpenSearch "filter rewrite": tree cells
 *   fully inside one bucket contribute their cardinality from the leaf headers without reading values or postings,
 *   only bucket-boundary-crossing leaves have their packed values read.</li>
 *   <li><b>SSTable segment, slow path</b> (key-range-restricted or per-key conflict checks): the kd-tree's ordered
 *   (value, rowId) iteration ({@link BKDReader#iteratorState}); every rowId is resolved to its primary key and
 *   checked against the range/conflict set. Still index-only: no row is materialized.</li>
 *   <li><b>Memtable</b>: the in-memory trie's ordered term iteration ({@link MemtableIndex#iterator}); for the
 *   supported numeric types the pre-encoded trie key bytes are the same fixed-width byte-comparable encoding as the
 *   kd-tree packed values, so the same bucketing function applies directly.</li>
 * </ul>
 * The per-bucket counts of all sources are accumulated into one ordered map keyed by bucket id; the distinct
 * non-empty bucket count is bounded by the {@code max_buckets} budget (breach aborts the scan and is reported to
 * the caller, which ships the Stage-1-style budget marker).
 */
final class NumericFacetScan
{
    /** The accumulated result of one numeric facet scan. */
    static final class Result
    {
        /** Non-empty buckets by bucket id (ascending = key ascending); {@link NumericFacetFunction#NO_BUCKET} excluded. */
        final TreeMap<Long, long[]> buckets = new TreeMap<>();

        /** Total live values seen (all buckets plus range values below the first bound); feeds the root count. */
        long total;

        /** Whether the scan aborted because the distinct bucket count exceeded the budget. */
        boolean budgetExceeded;
    }

    private static final class BudgetExceededException extends RuntimeException
    {
        private BudgetExceededException()
        {
            super(null, null, false, false);
        }
    }

    private final NumericFacetFunction function;
    private final AbstractBounds<PartitionPosition> keyRange;
    private final boolean unrestricted;
    private final QueryContext queryContext;
    private final StalenessDetector.Analysis analysis;
    private final ConflictSink conflicts;
    private final int maxBuckets;
    private final Result result = new Result();

    NumericFacetScan(NumericFacetFunction function,
                     AbstractBounds<PartitionPosition> keyRange,
                     boolean unrestricted,
                     QueryContext queryContext,
                     StalenessDetector.Analysis analysis,
                     ConflictSink conflicts,
                     int maxBuckets)
    {
        this.function = function;
        this.keyRange = keyRange;
        this.unrestricted = unrestricted;
        this.queryContext = queryContext;
        this.analysis = analysis;
        this.conflicts = conflicts;
        this.maxBuckets = maxBuckets;
    }

    /**
     * The worst-case (dense) histogram bucket count spanned by the view's min/max terms (segment metadata and
     * memtable min/max), saturated at {@code Long.MAX_VALUE}; 0 for an empty view. Used to fail
     * tiny-interval-over-wide-range histograms cleanly before scanning; note it is a span, so sparse data over a
     * wide range is rejected conservatively.
     */
    static long spannedHistogramBuckets(NumericFacetFunction function,
                                        QueryView view,
                                        StalenessDetector.Analysis analysis,
                                        AbstractBounds<PartitionPosition> keyRange)
    {
        long spanned = 0;
        for (MemtableIndex memtableIndex : view.memtableIndexes)
        {
            // Captured verdict, not a live isEmpty() re-check: the scan this pre-check guards uses
            // Analysis#shouldScanMemtable, so consulting the live memtable here could reject the query on a
            // racing write the scan itself is defined to skip (a transient spurious max_buckets error).
            if (analysis.shouldScanMemtable(memtableIndex))
                spanned = Math.max(spanned, function.spannedBuckets(memtableIndex.getMinTerm(), memtableIndex.getMaxTerm()));
        }
        for (SSTableIndex sstableIndex : view.sstableIndexes)
        {
            for (Segment segment : sstableIndex.getSegments())
            {
                if (segment.intersects(keyRange))
                    spanned = Math.max(spanned, function.spannedBuckets(segment.metadata.minTerm, segment.metadata.maxTerm));
            }
        }
        return spanned;
    }

    /** Runs the scan over every source of the view and returns the accumulated result. */
    Result scan(QueryView view)
    {
        try
        {
            for (MemtableIndex memtableIndex : view.memtableIndexes)
            {
                if (conflictsOverflowed())
                    return result;
                // Captured emptiness, never a live isEmpty() re-check: a write racing the scan must not make it
                // scan a memtable the analysis proved empty (see StalenessDetector.Analysis#shouldScanMemtable)
                if (analysis.shouldScanMemtable(memtableIndex))
                    scanMemtable(memtableIndex);
            }
            for (SSTableIndex sstableIndex : view.sstableIndexes)
            {
                for (Segment segment : sstableIndex.getSegments())
                {
                    if (conflictsOverflowed())
                        return result;
                    if (segment.intersects(keyRange))
                        scanSegment(sstableIndex, segment);
                }
            }
        }
        catch (BudgetExceededException e)
        {
            result.budgetExceeded = true;
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
        return result;
    }

    /**
     * Whether the conflict sink overflowed {@code max_conflict_rows}. Once it has, the whole scan result is
     * discarded for the conflict-overflow marker (see {@link FacetScanExecutor#search}), so the scan short-circuits
     * instead of resolving further rowIds/terms for a result guaranteed to be thrown away (mirrors the
     * endOfData() short-circuits of the terms-facet iterators in {@code GroupScanExecutor}).
     */
    private boolean conflictsOverflowed()
    {
        return conflicts != null && conflicts.overflowed;
    }

    private void accumulate(long bucketId, long count)
    {
        result.total += count;
        if (function.isNoBucket(bucketId))
            return;
        long[] bucket = result.buckets.get(bucketId);
        if (bucket == null)
        {
            if (result.buckets.size() >= maxBuckets)
                throw new BudgetExceededException();
            result.buckets.put(bucketId, new long[]{ count });
        }
        else
        {
            bucket[0] += count;
        }
    }

    private void scanMemtable(MemtableIndex memtableIndex)
    {
        Object sourceOwner = memtableIndex.getMemtable();
        boolean perKeyConflictChecks = conflicts != null && analysis.needsPerKeyChecks(sourceOwner);
        int width = function.encodedWidth();

        Iterator<Pair<ByteComparable.Preencoded, List<MemoryIndex.PkWithFrequency>>> terms = memtableIndex.iterator(null, null);
        while (terms.hasNext())
        {
            if (conflictsOverflowed())
                return;
            queryContext.checkpoint();
            Pair<ByteComparable.Preencoded, List<MemoryIndex.PkWithFrequency>> entry = terms.next();
            byte[] encoded = ByteSourceInverse.readBytes(entry.left.getPreencodedBytes());
            if (encoded.length != width)
                continue; // defensive: skip terms that are not fixed-width encodings (e.g. legacy empty values)

            long count = 0;
            for (MemoryIndex.PkWithFrequency pk : entry.right)
            {
                if (!unrestricted && !keyRange.contains(pk.pk.partitionKey()))
                    continue;
                if (perKeyConflictChecks && analysis.isConflicted(sourceOwner, pk.pk.partitionKey()))
                {
                    conflicts.add(pk.pk);
                    if (conflicts.overflowed)
                        return; // see conflictsOverflowed(): the result is already forfeit
                }
                else
                {
                    count++;
                }
            }
            if (count > 0)
                accumulate(function.bucketIdOfEncoded(encoded, 0), count);
        }
    }

    private void scanSegment(SSTableIndex sstableIndex, Segment segment) throws IOException
    {
        if (!(segment.getIndexSearcher() instanceof KDTreeIndexSearcher))
            throw new org.apache.cassandra.exceptions.InvalidRequestException(FacetScanExecutor.UNSUPPORTED_NUMERIC_INDEX_ERROR);

        BKDReader reader = ((KDTreeIndexSearcher) segment.getIndexSearcher()).bkdReader();
        Object sourceOwner = sstableIndex.getSSTable();
        boolean perKeyConflictChecks = conflicts != null && analysis.needsPerKeyChecks(sourceOwner);
        boolean fullyContained = unrestricted
                                 || (keyRange.contains(segment.metadata.minKey.token().minKeyBound())
                                     && keyRange.contains(segment.metadata.maxKey.token().maxKeyBound()));

        if (fullyContained && !perKeyConflictChecks)
        {
            // Fast path: every point of the segment qualifies — whole-tree bucket counting, no rowId resolution
            reader.countBuckets((packed, offset) -> function.bucketIdOfEncoded(packed, offset),
                                this::accumulate,
                                queryContext);
            return;
        }

        // Slow path: iterate the (value, rowId) pairs in value order, resolving each rowId to its primary key for
        // range filtering and per-key conflict classification. Index-only, no rows are materialized.
        long segmentRowIdOffset = segment.metadata.segmentRowIdOffset;
        try (PrimaryKeyMap primaryKeyMap = segment.sstableContext.primaryKeyMapFactory.newPerSSTablePrimaryKeyMap();
             BKDReader.IteratorState iterator = reader.iteratorState())
        {
            long runBucket = 0;
            long runCount = 0;
            while (iterator.hasNext())
            {
                queryContext.checkpoint();
                int rowId = iterator.next();
                PrimaryKey primaryKey = primaryKeyMap.primaryKeyFromRowId(segmentRowIdOffset + rowId);
                if (!unrestricted && !keyRange.contains(primaryKey.partitionKey()))
                    continue;
                if (perKeyConflictChecks && analysis.isConflicted(sourceOwner, primaryKey.partitionKey()))
                {
                    conflicts.add(primaryKey);
                    if (conflicts.overflowed)
                        return; // see conflictsOverflowed(): the result is already forfeit
                    continue;
                }
                long bucketId = function.bucketIdOfEncoded(iterator.scratch, 0);
                if (runCount > 0 && bucketId != runBucket)
                {
                    accumulate(runBucket, runCount);
                    runCount = 0;
                }
                runBucket = bucketId;
                runCount++;
            }
            if (runCount > 0)
                accumulate(runBucket, runCount);
        }
    }

    /**
     * Materializes the conflicted (possibly-stale) primary keys through the regular reconciling read path, exactly
     * once each, and folds the live contributions into the accumulated buckets: each live row with a non-null value
     * in the facet column is re-bucketed from its reconciled value (mirrors
     * {@code GroupScanExecutor#resolveConflicts} for the numeric bucket domain).
     *
     * @return false if the resolution pushed the distinct bucket count over the budget
     */
    boolean resolveConflicts(QueryController controller,
                             ReadCommand command,
                             ReadExecutionController executionController,
                             ColumnMetadata column,
                             NavigableSet<PrimaryKey> conflictedKeys)
    {
        try
        {
            List<PrimaryKey> batch = new ArrayList<>();
            DecoratedKey currentPartition = null;
            for (PrimaryKey key : conflictedKeys)
            {
                if (currentPartition != null && !currentPartition.equals(key.partitionKey()))
                {
                    bucketReconciledRows(controller, executionController, column, command.nowInSec(), batch);
                    batch.clear();
                }
                currentPartition = key.partitionKey();
                batch.add(key);
            }
            if (!batch.isEmpty())
                bucketReconciledRows(controller, executionController, column, command.nowInSec(), batch);
        }
        catch (BudgetExceededException e)
        {
            result.budgetExceeded = true;
            return false;
        }
        return true;
    }

    private void bucketReconciledRows(QueryController controller,
                                      ReadExecutionController executionController,
                                      ColumnMetadata column,
                                      long nowInSec,
                                      List<PrimaryKey> keys)
    {
        queryContext.checkpoint();
        try (UnfilteredRowIterator partition = controller.getPartition(keys, executionController);
             RowIterator rows = UnfilteredRowIterators.filter(partition, nowInSec))
        {
            while (rows.hasNext())
            {
                Row row = rows.next();
                Cell<?> cell = row.getCell(column);
                if (cell == null)
                    continue;
                ByteBuffer value = cell.buffer();
                if (!value.hasRemaining())
                    continue;
                accumulate(function.bucketIdOfValue(value), 1);
            }
        }
    }

}
