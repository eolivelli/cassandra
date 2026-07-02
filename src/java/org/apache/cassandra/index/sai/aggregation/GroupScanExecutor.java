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

package org.apache.cassandra.index.sai.aggregation;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.LongAdder;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.aggregation.AggregationSpecification;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.TermsIterator;
import org.apache.cassandra.index.sai.disk.v1.InvertedIndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.memory.MemoryIndex;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.plan.QueryController;
import org.apache.cassandra.index.sai.plan.QueryView;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.MergeIterator;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.Reducer;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

/**
 * Replica-side executor for partial-aggregate pushdown ("Mode P") of {@code GROUP BY} on a SAI-indexed
 * non-primary-key column ({@code aggregation_options = {'mode':'index', 'staleness':'assume_immutable'}}).
 * <p>
 * Instead of materializing the matching rows, the executor enumerates the ordered term dictionary of the grouped
 * column's literal (trie) index of every source in the query view, and produces one {@code (term, count)} partial
 * per distinct term:
 * <ul>
 *   <li>per flushed sstable segment: {@link InvertedIndexSearcher#allTerms()} streams {@code (term, postings)} in
 *   term order; when the segment is fully contained in the queried token range the per-term count is simply
 *   {@link PostingList#size()}, otherwise the postings are walked and each row id is resolved to its primary key
 *   (via the sstable {@link PrimaryKeyMap}) and checked against the range;</li>
 *   <li>per memtable index: {@link MemtableIndex#iterator(DecoratedKey, DecoratedKey)} streams the in-memory trie
 *   in term order, with the primary keys checked against the queried range when needed.</li>
 * </ul>
 * The per-source streams are k-way merged on raw term bytes (Mode P is restricted to non-composite literal indexed
 * columns, whose trie terms are the raw value bytes in every index version, so unsigned byte order is both the trie
 * order and the column type order) and the per-term counts of all sources are summed.
 * <p>
 * <b>Staleness semantics</b>: summing per-source counts is exact only for append-only data. SAI postings are
 * per-sstable and immutable: if a row was updated ({@code 'a'} → {@code 'b'}) or deleted, older sstables still list
 * the row under the old term, and there is no per-segment liveness structure to detect it without materializing the
 * row. The {@code staleness} option picks how this is handled:
 * <ul>
 *   <li>{@code staleness:'exact'} (the default): the {@link StalenessDetector} analyzes the view. If it is
 *   provably clean (pairwise disjoint source key ranges, no tombstone signals, no in-place memtable index
 *   mutations) the scan is pure index math, exactly as fast as {@code assume_immutable}. Otherwise every posting
 *   primary key that is possibly stale (its source has tombstones, or another source may contain its partition,
 *   per bloom filter / key range) is diverted into a conflict set; the conflicted rows are materialized once each
 *   through the regular reconciling read path ({@link QueryController#getPartition}) and aggregated from their
 *   reconciled, live state, while the provably-unique postings are aggregated from the index. The number of
 *   verified rows is bounded by {@code max_conflict_rows} (exceeding it fails the query with a clear message
 *   suggesting mode {@code 'rows'}).</li>
 *   <li>{@code staleness:'assume_immutable'}: the user asserts the data is append-only, no verification happens,
 *   and this executor raises a "tripwire" when the view contains sources with tombstones (sstable
 *   {@code StatsMetadata} or memtable deletion-time signals) or more than one source with overlapping key ranges
 *   (both compatible with append-only workloads, but the only situations in which a violated assertion can
 *   actually produce over-counts). The tripwire is shipped to the coordinator as a marker row within the response
 *   (client warnings emitted on the replica read thread would not reliably reach the client) and surfaced there as
 *   a client warning.</li>
 * </ul>
 * <p>
 * The partials are shipped as synthetic rows: one synthetic partition per group (with a fabricated, per-scan-unique
 * partition key whose value is never surfaced to the client), whose single row carries the grouped column value in
 * the grouped column itself and the partial count in the synthetic
 * {@link ColumnMetadata#SYNTHETIC_GROUP_COUNT_ID} column. The partitions are emitted in partition key (token)
 * order, so they flow through the regular {@code ReadResponse} plumbing, and the coordinator reduces the partials
 * by group value (see {@code SelectStatement#processPushdownAggregation}).
 */
public class GroupScanExecutor
{
    public static final String NOT_A_RANGE_COMMAND_ERROR =
        "Index-computed aggregations are only supported for partition range queries";
    public static final String UNSUPPORTED_INDEX_ERROR =
        "Index-computed aggregations require a non-analyzed literal SAI index on the grouped column";
    public static final String STALENESS_TRIPWIRE_WARNING =
        "Index-computed aggregation (aggregation_options mode 'index') is reading from %s. With staleness " +
        "'assume_immutable' the per-group counts may over-count if any row was ever updated, deleted or expired; " +
        "use aggregation_options mode 'rows' for exact results on mutable data.";

    /** Tripwire risk bit: the query view contains sstables that may contain tombstones. */
    public static final long RISK_TOMBSTONES = 1;
    /** Tripwire risk bit: the query view contains more than one source with overlapping primary key ranges. */
    public static final long RISK_OVERLAPPING_SOURCES = 2;
    /**
     * Marker bit: the replica scan found more distinct groups than allowed by {@code max_groups} and stopped. The
     * coordinator fails the query with a clear error (a replica-side exception would surface as an opaque read
     * failure through the distributed read path).
     */
    public static final long MARKER_MAX_GROUPS_EXCEEDED = 4;
    /**
     * Marker bit: the exact-staleness scan found more possibly-stale rows to verify than allowed by
     * {@code max_conflict_rows} and stopped. The coordinator fails the query with a clear error suggesting
     * mode 'rows'.
     */
    public static final long MARKER_MAX_CONFLICT_ROWS_EXCEEDED = 8;

    /** Number of exact-staleness scans that were proven clean and used pure index math (no row was read). */
    private static final LongAdder exactCleanScans = new LongAdder();
    /** Number of exact-staleness scans that needed conflict analysis. */
    private static final LongAdder exactConflictScans = new LongAdder();
    /** Number of possibly-stale rows materialized by exact-staleness scans for verification. */
    private static final LongAdder conflictRowsResolved = new LongAdder();

    @VisibleForTesting
    public static long exactCleanScans()
    {
        return exactCleanScans.sum();
    }

    @VisibleForTesting
    public static long exactConflictScans()
    {
        return exactConflictScans.sum();
    }

    @VisibleForTesting
    public static long conflictRowsResolved()
    {
        return conflictRowsResolved.sum();
    }

    /**
     * Renders the client warning for the given tripwire risk bits (see {@link #RISK_TOMBSTONES} and
     * {@link #RISK_OVERLAPPING_SOURCES}), or {@code null} if no risk was detected.
     */
    public static String tripwireWarning(long riskBits)
    {
        riskBits &= (RISK_TOMBSTONES | RISK_OVERLAPPING_SOURCES);
        if (riskBits == 0)
            return null;

        String risk;
        if ((riskBits & RISK_TOMBSTONES) != 0 && (riskBits & RISK_OVERLAPPING_SOURCES) != 0)
            risk = "sstables containing tombstones and multiple sources with overlapping key ranges";
        else if ((riskBits & RISK_TOMBSTONES) != 0)
            risk = "sstables containing tombstones";
        else
            risk = "multiple sources (sstables/memtables) with overlapping key ranges";
        return String.format(STALENESS_TRIPWIRE_WARNING, risk);
    }

    /**
     * Computes the per-group partials for the given pushdown aggregation command.
     *
     * @param controller the query controller of the command (used to obtain the query view; the view is released
     * by the controller itself when the query finishes or aborts)
     * @param command the read command carrying a pushdown {@link AggregationSpecification} in its limits
     * @param queryContext the query context, checked for timeouts while scanning
     * @param executionController the execution controller of the command, used by exact-staleness scans to
     * materialize possibly-stale rows through the reconciling read path
     * @return one synthetic partition per group, in partition key order
     */
    public static UnfilteredPartitionIterator search(QueryController controller,
                                                     ReadCommand command,
                                                     QueryContext queryContext,
                                                     ReadExecutionController executionController)
    {
        AggregationSpecification spec = command.limits().aggregationSpecification();
        assert spec != null && spec.isPushdown() : "GroupScanExecutor invoked without a pushdown aggregation specification";

        if (!(command instanceof PartitionRangeReadCommand))
            throw new InvalidRequestException(NOT_A_RANGE_COMMAND_ERROR);

        Orderer orderer = controller.getOrderer();
        if (orderer == null)
            throw new InvalidRequestException(UNSUPPORTED_INDEX_ERROR);

        IndexContext context = orderer.context;
        if (!context.isLiteral() || context.isAnalyzed() || TypeUtil.isComposite(context.getValidator()))
            throw new InvalidRequestException(UNSUPPORTED_INDEX_ERROR);

        AbstractBounds<PartitionPosition> keyRange = ((PartitionRangeReadCommand) command).dataRange().keyRange();
        boolean unrestricted = keyRange.left.isMinimum() && keyRange.right.isMinimum();
        int maxGroups = spec.maxGroups() > 0 ? spec.maxGroups() : AggregationOptions.DEFAULT_MAX_GROUPS;

        QueryView view = controller.getQueryView(context);
        StalenessDetector.Analysis analysis = StalenessDetector.analyze(view);

        long riskBits = 0;
        ConflictSink conflicts = null;
        if (spec.exactStaleness())
        {
            // Exact mode: when the view is provably clean, pure index math is exact and nothing else is needed.
            // Otherwise divert every possibly-stale posting into the conflict set for row-level verification.
            if (analysis.provablyClean())
            {
                exactCleanScans.increment();
            }
            else
            {
                exactConflictScans.increment();
                int maxConflictRows = spec.maxConflictRows() > 0 ? spec.maxConflictRows()
                                                                 : AggregationOptions.DEFAULT_MAX_CONFLICT_ROWS;
                conflicts = new ConflictSink(maxConflictRows);
            }
        }
        else
        {
            // assume_immutable: no verification, only the tripwire warning
            riskBits = analysis.riskBits();
        }

        List<CloseableIterator<TermCount>> sources = new ArrayList<>();
        List<TermCount> groups;
        try
        {
            for (MemtableIndex memtableIndex : view.memtableIndexes)
            {
                if (!memtableIndex.isEmpty())
                    sources.add(new MemtableTermCountIterator(memtableIndex, keyRange, unrestricted, queryContext,
                                                              analysis, conflicts));
            }

            for (SSTableIndex sstableIndex : view.sstableIndexes)
            {
                for (Segment segment : sstableIndex.getSegments())
                {
                    if (segment.intersects(keyRange))
                        sources.add(new SegmentTermCountIterator(sstableIndex, segment, keyRange, unrestricted,
                                                                 queryContext, analysis, conflicts));
                }
            }

            groups = mergeAndAggregate(sources, maxGroups);
        }
        finally
        {
            FileUtils.closeQuietly(sources);
        }

        if (groups.size() > maxGroups)
        {
            // The scan stopped early on too many groups: ship the overflow marker so the coordinator can fail the
            // query with a clear error
            groups = Collections.emptyList();
            riskBits |= MARKER_MAX_GROUPS_EXCEEDED;
        }
        else if (conflicts != null && conflicts.overflowed)
        {
            // Too many possibly-stale rows to verify: ship the overflow marker so the coordinator can fail the
            // query with a clear error suggesting mode 'rows'
            groups = Collections.emptyList();
            riskBits |= MARKER_MAX_CONFLICT_ROWS_EXCEEDED;
        }
        else if (conflicts != null && !conflicts.keys.isEmpty())
        {
            groups = resolveConflicts(controller, command, queryContext, executionController, context,
                                      conflicts.keys, groups);
            if (groups.size() > maxGroups)
            {
                groups = Collections.emptyList();
                riskBits |= MARKER_MAX_GROUPS_EXCEEDED;
            }
        }

        return buildPartitions(command, context, groups, riskBits);
    }

    /**
     * Materializes the conflicted (possibly-stale) primary keys through the regular reconciling read path, exactly
     * once each, and merges their live contributions with the per-term counts of the non-conflicted postings.
     *
     * @param conflictedKeys the deduplicated conflicted primary keys, in primary key order
     * @param indexGroups the per-term counts of the non-conflicted postings
     * @return the merged per-term counts, in ascending raw term byte order
     */
    public static List<TermCount> resolveConflicts(QueryController controller,
                                                    ReadCommand command,
                                                    QueryContext queryContext,
                                                    ReadExecutionController executionController,
                                                    IndexContext context,
                                                    NavigableSet<PrimaryKey> conflictedKeys,
                                                    List<TermCount> indexGroups)
    {
        TreeMap<ByteBuffer, long[]> groups = new TreeMap<>(ByteBufferUtil::compareUnsigned);
        for (TermCount group : indexGroups)
            groups.put(group.term, new long[]{ group.count });

        ColumnMetadata groupedColumn = context.getDefinition();
        List<PrimaryKey> batch = new ArrayList<>();
        DecoratedKey currentPartition = null;
        for (PrimaryKey key : conflictedKeys)
        {
            if (currentPartition != null && !currentPartition.equals(key.partitionKey()))
            {
                aggregateReconciledRows(controller, queryContext, executionController, groupedColumn,
                                        command.nowInSec(), batch, groups);
                batch.clear();
            }
            currentPartition = key.partitionKey();
            batch.add(key);
        }
        if (!batch.isEmpty())
            aggregateReconciledRows(controller, queryContext, executionController, groupedColumn,
                                    command.nowInSec(), batch, groups);

        conflictRowsResolved.add(conflictedKeys.size());

        List<TermCount> merged = new ArrayList<>(groups.size());
        for (Map.Entry<ByteBuffer, long[]> group : groups.entrySet())
        {
            if (group.getValue()[0] > 0)
                merged.add(new TermCount(group.getKey(), group.getValue()[0]));
        }
        return merged;
    }

    /**
     * Reads the given primary keys (all of the same partition) through the reconciling read path and adds one count
     * per row that is live at the command's {@code nowInSec} and has a value in the grouped column, under that
     * (current) value.
     */
    private static void aggregateReconciledRows(QueryController controller,
                                                QueryContext queryContext,
                                                ReadExecutionController executionController,
                                                ColumnMetadata groupedColumn,
                                                long nowInSec,
                                                List<PrimaryKey> keys,
                                                TreeMap<ByteBuffer, long[]> groups)
    {
        queryContext.checkpoint();
        try (UnfilteredRowIterator partition = controller.getPartition(keys, executionController);
             RowIterator rows = UnfilteredRowIterators.filter(partition, nowInSec))
        {
            while (rows.hasNext())
            {
                Row row = rows.next();
                Cell<?> cell = row.getCell(groupedColumn);
                if (cell == null)
                    continue;
                // Copy the value: the returned buffer may reference memtable/sstable-backed memory
                ByteBuffer value = ByteBufferUtil.clone(cell.buffer());
                groups.computeIfAbsent(value, k -> new long[1])[0]++;
            }
        }
    }

    /**
     * Collects the conflicted (possibly-stale) posting primary keys of an exact-staleness scan, deduplicated
     * (a key conflicted in several sources is verified exactly once) and bounded by {@code max_conflict_rows}.
     */
    public static final class ConflictSink
    {
        public final TreeSet<PrimaryKey> keys = new TreeSet<>();
        public final int limit;
        public boolean overflowed;

        public ConflictSink(int limit)
        {
            this.limit = limit;
        }

        public void add(PrimaryKey key)
        {
            if (overflowed)
                return;
            if (keys.add(key) && keys.size() > limit)
                overflowed = true;
        }
    }

    /**
     * K-way merges the per-source {@code (term, count)} streams (each in ascending raw term byte order) and sums
     * the counts of equal terms. If more than {@code maxGroups} distinct groups are found, the scan stops early and
     * the returned list has {@code maxGroups + 1} entries, which the caller reports as an overflow.
     */
    public static List<TermCount> mergeAndAggregate(List<CloseableIterator<TermCount>> sources, int maxGroups)
    {
        List<TermCount> groups = new ArrayList<>();
        Iterator<TermCount> merged = mergedTermCounts(sources);
        while (merged.hasNext())
        {
            groups.add(merged.next());
            if (groups.size() > maxGroups)
                break;
        }
        return groups;
    }

    /**
     * K-way merges the per-source {@code (term, count)} streams (each in ascending raw term byte order) into a
     * single stream in ascending term order, summing the counts of equal terms. Used directly (without
     * materializing the merged terms) by scans that fold the stream into bounded structures, e.g. the facet
     * top-{@code shard_size} heaps.
     */
    public static Iterator<TermCount> mergedTermCounts(List<CloseableIterator<TermCount>> sources)
    {
        if (sources.isEmpty())
            return Collections.emptyIterator();

        Comparator<TermCount> comparator = (a, b) -> ByteBufferUtil.compareUnsigned(a.term, b.term);
        Reducer<TermCount, TermCount> reducer = new Reducer<>()
        {
            private ByteBuffer term;
            private long count;

            @Override
            public void reduce(int idx, TermCount current)
            {
                term = current.term;
                count += current.count;
            }

            @Override
            public TermCount getReduced()
            {
                return new TermCount(term, count);
            }

            @Override
            public void onKeyChange()
            {
                term = null;
                count = 0;
            }
        };

        return MergeIterator.get(sources, comparator, reducer);
    }

    /**
     * Encodes the merged groups as synthetic partitions: one partition per group, with a per-scan-unique fabricated
     * partition key, and a single row carrying the group value (in the grouped column) and the partial count (in
     * the synthetic count column). If tripwire risks were detected, an additional marker partition is emitted whose
     * row carries the risk bits in the count column and no group value. Partitions are returned in partition key
     * (token) order.
     */
    private static UnfilteredPartitionIterator buildPartitions(ReadCommand command, IndexContext context, List<TermCount> groups, long riskBits)
    {
        TableMetadata metadata = command.metadata();
        ColumnMetadata groupedColumn = context.getDefinition();
        ColumnMetadata countColumn = ColumnMetadata.syntheticGroupCountColumn(groupedColumn, LongType.instance);
        RegularAndStaticColumns columns = RegularAndStaticColumns.of(groupedColumn)
                                                                 .mergeTo(RegularAndStaticColumns.of(countColumn));

        Clustering<?> clustering;
        int clusteringSize = metadata.comparator.size();
        if (clusteringSize == 0)
        {
            clustering = Clustering.EMPTY;
        }
        else
        {
            // The synthetic rows must have a clustering of the size mandated by the table's comparator for
            // serialization; empty values serialize (and compare) fine for any clustering column type.
            ByteBuffer[] values = new ByteBuffer[clusteringSize];
            Arrays.fill(values, ByteBufferUtil.EMPTY_BYTE_BUFFER);
            clustering = Clustering.make(values);
        }

        // The fabricated partition keys just need to be unique (within this scan and across replicas, so that
        // reconciliation can never merge two different partials): their values are never surfaced to the client,
        // since pushdown validation restricts the selection to the grouped column and count/min/max aggregates.
        long scanId = ThreadLocalRandom.current().nextLong();
        TreeMap<DecoratedKey, Row> partitions = new TreeMap<>();
        int ordinal = 0;
        for (TermCount group : groups)
        {
            Row.Builder builder = BTreeRow.unsortedBuilder();
            builder.newRow(clustering);
            builder.addCell(BufferCell.live(groupedColumn, 0L, group.term));
            builder.addCell(BufferCell.live(countColumn, 0L, LongType.instance.decompose(group.count)));
            partitions.put(fabricateKey(metadata, scanId, ordinal++), builder.build());
        }

        if (riskBits != 0)
        {
            // Tripwire marker: a row carrying the risk bits in the count column and no group value. The coordinator
            // turns it into a client warning (see SelectStatement#processPushdownAggregation).
            Row.Builder builder = BTreeRow.unsortedBuilder();
            builder.newRow(clustering);
            builder.addCell(BufferCell.live(countColumn, 0L, LongType.instance.decompose(riskBits)));
            partitions.put(fabricateKey(metadata, scanId, ordinal), builder.build());
        }

        return new PartialGroupsIterator(metadata, columns, partitions);
    }

    public static DecoratedKey fabricateKey(TableMetadata metadata, long scanId, int ordinal)
    {
        ByteBuffer keyBytes = ByteBuffer.allocate(Long.BYTES + Integer.BYTES);
        keyBytes.putLong(scanId).putInt(ordinal).flip();
        return metadata.partitioner.decorateKey(keyBytes);
    }

    /** A per-term partial: the raw term (= grouped column value) bytes and the number of matching rows. */
    public static final class TermCount
    {
        public final ByteBuffer term;
        public final long count;

        public TermCount(ByteBuffer term, long count)
        {
            this.term = term;
            this.count = count;
        }
    }

    /**
     * Decodes an indexed term to the raw column value bytes. Mode P is restricted to non-composite literal columns,
     * for which every index version encodes trie terms as the raw (unescaped) value bytes.
     */
    private static ByteBuffer decodeTerm(ByteComparable term)
    {
        if (term instanceof ByteComparable.Preencoded)
            return ByteBuffer.wrap(ByteSourceInverse.readBytes(((ByteComparable.Preencoded) term).getPreencodedBytes()));
        throw new IllegalStateException("Unexpected non-preencoded term in a literal index term dictionary: " + term.getClass().getName());
    }

    /**
     * Streams the {@code (term, count)} partials of a single sstable index segment, in ascending term order. In
     * exact-staleness mode ({@code conflicts != null}), postings whose primary key is possibly stale are diverted
     * into the conflict sink instead of being counted.
     */
    public static final class SegmentTermCountIterator extends AbstractIterator<TermCount> implements CloseableIterator<TermCount>
    {
        private final AbstractBounds<PartitionPosition> keyRange;
        private final boolean unrestricted;
        private final boolean fastPath;
        private final boolean perKeyConflictChecks;
        private final Object sourceOwner;
        private final StalenessDetector.Analysis analysis;
        private final ConflictSink conflicts;
        private final long segmentRowIdOffset;
        private final TermsIterator terms;
        private final PrimaryKeyMap primaryKeyMap;
        private final QueryContext queryContext;

        public SegmentTermCountIterator(SSTableIndex sstableIndex,
                                 Segment segment,
                                 AbstractBounds<PartitionPosition> keyRange,
                                 boolean unrestricted,
                                 QueryContext queryContext,
                                 StalenessDetector.Analysis analysis,
                                 ConflictSink conflicts)
        {
            if (!(segment.getIndexSearcher() instanceof InvertedIndexSearcher))
                throw new InvalidRequestException(UNSUPPORTED_INDEX_ERROR);

            this.keyRange = keyRange;
            this.unrestricted = unrestricted;
            this.queryContext = queryContext;
            this.segmentRowIdOffset = segment.metadata.segmentRowIdOffset;
            this.sourceOwner = sstableIndex.getSSTable();
            this.analysis = analysis;
            this.conflicts = conflicts;
            // A segment is fully contained in the queried range when both its min and max keys are; in that case the
            // per-term counts are just the postings sizes. Token-boundary cases conservatively use the slow path.
            boolean fullyContained = unrestricted
                                     || (keyRange.contains(segment.metadata.minKey.token().minKeyBound())
                                         && keyRange.contains(segment.metadata.maxKey.token().maxKeyBound()));
            // Exact staleness: postings of a source that may shadow (or be shadowed by) other data must be resolved
            // to primary keys and classified one by one. Conflict analysis is per sstable, not per segment: a row
            // exists in exactly one segment of its sstable.
            this.perKeyConflictChecks = conflicts != null && analysis.needsPerKeyChecks(sourceOwner);
            this.fastPath = fullyContained && !perKeyConflictChecks;
            this.primaryKeyMap = fastPath ? null : segment.sstableContext.primaryKeyMapFactory.newPerSSTablePrimaryKeyMap();
            this.terms = ((InvertedIndexSearcher) segment.getIndexSearcher()).allTerms();
        }

        @Override
        protected TermCount computeNext()
        {
            try
            {
                while (terms.hasNext())
                {
                    queryContext.checkpoint();
                    ByteComparable term = terms.next();
                    long count = 0;
                    try (PostingList postings = terms.postings())
                    {
                        if (fastPath)
                        {
                            // Per-segment, per-term posting lists of a non-analyzed index on a non-collection column
                            // never contain duplicate row ids, so the size is the exact row count.
                            count = postings.size();
                        }
                        else
                        {
                            int rowId;
                            while ((rowId = postings.nextPosting()) != PostingList.END_OF_STREAM)
                            {
                                PrimaryKey primaryKey = primaryKeyMap.primaryKeyFromRowId(segmentRowIdOffset + rowId);
                                if (!unrestricted && !keyRange.contains(primaryKey.partitionKey()))
                                    continue;
                                if (perKeyConflictChecks && analysis.isConflicted(sourceOwner, primaryKey.partitionKey()))
                                    conflicts.add(primaryKey);
                                else
                                    count++;
                            }
                        }
                    }
                    if (count > 0)
                        return new TermCount(decodeTerm(term), count);
                }
                return endOfData();
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(terms);
            FileUtils.closeQuietly(primaryKeyMap);
        }
    }

    /**
     * Streams the {@code (term, count)} partials of a single memtable index, in ascending term order. In
     * exact-staleness mode ({@code conflicts != null}), postings whose primary key is possibly stale are diverted
     * into the conflict sink instead of being counted.
     */
    public static final class MemtableTermCountIterator extends AbstractIterator<TermCount> implements CloseableIterator<TermCount>
    {
        private final AbstractBounds<PartitionPosition> keyRange;
        private final boolean unrestricted;
        private final boolean perKeyConflictChecks;
        private final Object sourceOwner;
        private final StalenessDetector.Analysis analysis;
        private final ConflictSink conflicts;
        private final QueryContext queryContext;
        private final Iterator<Pair<ByteComparable.Preencoded, List<MemoryIndex.PkWithFrequency>>> terms;

        public MemtableTermCountIterator(MemtableIndex memtableIndex,
                                  AbstractBounds<PartitionPosition> keyRange,
                                  boolean unrestricted,
                                  QueryContext queryContext,
                                  StalenessDetector.Analysis analysis,
                                  ConflictSink conflicts)
        {
            this.keyRange = keyRange;
            this.unrestricted = unrestricted;
            this.queryContext = queryContext;
            this.sourceOwner = memtableIndex.getMemtable();
            this.analysis = analysis;
            this.conflicts = conflicts;
            this.perKeyConflictChecks = conflicts != null && analysis.needsPerKeyChecks(sourceOwner);
            this.terms = memtableIndex.iterator(null, null);
        }

        @Override
        protected TermCount computeNext()
        {
            while (terms.hasNext())
            {
                queryContext.checkpoint();
                Pair<ByteComparable.Preencoded, List<MemoryIndex.PkWithFrequency>> entry = terms.next();
                long count = 0;
                for (MemoryIndex.PkWithFrequency pk : entry.right)
                {
                    if (!unrestricted && !keyRange.contains(pk.pk.partitionKey()))
                        continue;
                    if (perKeyConflictChecks && analysis.isConflicted(sourceOwner, pk.pk.partitionKey()))
                        conflicts.add(pk.pk);
                    else
                        count++;
                }
                if (count > 0)
                    return new TermCount(decodeTerm(entry.left), count);
            }
            return endOfData();
        }

        @Override
        public void close()
        {
        }
    }

    /**
     * An {@link UnfilteredPartitionIterator} over the synthetic per-group partitions, in partition key order.
     */
    public static final class PartialGroupsIterator extends AbstractIterator<UnfilteredRowIterator> implements UnfilteredPartitionIterator
    {
        private final TableMetadata metadata;
        private final RegularAndStaticColumns columns;
        private final Iterator<Map.Entry<DecoratedKey, Row>> partitions;

        public PartialGroupsIterator(TableMetadata metadata, RegularAndStaticColumns columns, TreeMap<DecoratedKey, Row> partitions)
        {
            this.metadata = metadata;
            this.columns = columns;
            this.partitions = partitions.entrySet().iterator();
        }

        @Override
        public TableMetadata metadata()
        {
            return metadata;
        }

        @Override
        protected UnfilteredRowIterator computeNext()
        {
            if (!partitions.hasNext())
                return endOfData();

            Map.Entry<DecoratedKey, Row> partition = partitions.next();
            return new PartialGroupIterator(metadata, columns, partition.getKey(), partition.getValue());
        }
    }

    /**
     * The single-row {@link UnfilteredRowIterator} of a synthetic per-group partition.
     */
    private static final class PartialGroupIterator extends AbstractIterator<Unfiltered> implements UnfilteredRowIterator
    {
        private final TableMetadata metadata;
        private final RegularAndStaticColumns columns;
        private final DecoratedKey key;
        private Row row;

        PartialGroupIterator(TableMetadata metadata, RegularAndStaticColumns columns, DecoratedKey key, Row row)
        {
            this.metadata = metadata;
            this.columns = columns;
            this.key = key;
            this.row = row;
        }

        @Override
        protected Unfiltered computeNext()
        {
            if (row == null)
                return endOfData();

            Row next = row;
            row = null;
            return next;
        }

        @Override
        public TableMetadata metadata()
        {
            return metadata;
        }

        @Override
        public boolean isReverseOrder()
        {
            return false;
        }

        @Override
        public RegularAndStaticColumns columns()
        {
            return columns;
        }

        @Override
        public DecoratedKey partitionKey()
        {
            return key;
        }

        @Override
        public Row staticRow()
        {
            return Rows.EMPTY_STATIC_ROW;
        }

        @Override
        public DeletionTime partitionLevelDeletion()
        {
            return DeletionTime.LIVE;
        }

        @Override
        public EncodingStats stats()
        {
            return EncodingStats.NO_STATS;
        }
    }
}
