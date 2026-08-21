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

package org.apache.cassandra.index.sai.aggregation;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Set;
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
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.BytesType;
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
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.ColumnValuesReader;
import org.apache.cassandra.index.sai.disk.v1.InvertedIndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.v9.V9OnDiskFormat;
import org.apache.cassandra.index.sai.memory.MemoryIndex;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.plan.QueryController;
import org.apache.cassandra.index.sai.plan.QueryView;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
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
    public static final String METRIC_INDEX_REQUIRED_ERROR =
        "Index-computed aggregates over column %s require a queryable SAI index on that column; the index was " +
        "dropped, or its initial build has not completed yet";
    public static final String METRIC_COLUMN_VALUES_REQUIRED_ERROR =
        "Index-computed aggregates over column %s require every index segment to carry the COLUMN_VALUES forward " +
        "index, which is only written at SAI version '%s' (Version.AGGREGATION_EARLIEST) or later; rebuild the " +
        "index at a supporting version or use aggregation_options mode 'rows'";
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
    /**
     * Marker bit: a metric column's index has segments without the {@code COLUMN_VALUES} forward index (written
     * before {@link Version#AGGREGATION_EARLIEST}), so the metric aggregates cannot be computed from the index.
     * The coordinator fails the query with a clear error naming the requirement (a replica-side exception would
     * surface as an opaque read failure through the distributed read path).
     */
    public static final long MARKER_METRIC_COLUMN_VALUES_MISSING = 16;
    /**
     * Marker bit: the replica-side re-validation found the grouped column's index unusable for Mode P (not a
     * non-analyzed literal index, or a segment whose searcher is not the expected inverted-index searcher).
     * Coordinator preparation already validates this, so hitting it on a replica means a concurrent DDL race
     * replaced the index between preparation and execution; the coordinator fails the query with
     * {@link #UNSUPPORTED_INDEX_ERROR} (a replica-side exception would surface as an opaque read failure).
     */
    public static final long MARKER_UNSUPPORTED_INDEX = 32;
    /**
     * Marker bit: a metric column has no usable SAI index on the replica: it was dropped since coordinator
     * validation, or it is not queryable (its initial build is still running or failed, so reading it would
     * silently aggregate the unbuilt rows' values as null). The coordinator fails the query with
     * {@link #METRIC_INDEX_REQUIRED_ERROR}.
     */
    public static final long MARKER_METRIC_INDEX_MISSING = 64;
    /**
     * Every marker/tripwire bit this node knows how to interpret on the Mode P (group pushdown) marker channel.
     * Any other bit in a marker row comes from a replica speaking a newer protocol; the coordinator must reject
     * the response (see {@link #rejectUnknownMarkerBits}) rather than silently return results computed from
     * markers it cannot interpret. Keep in sync with the bit constants above: every new bit must be added here
     * and handled by {@code SelectStatement#processPushdownAggregation}.
     */
    public static final long KNOWN_MARKER_BITS = RISK_TOMBSTONES
                                                 | RISK_OVERLAPPING_SOURCES
                                                 | MARKER_MAX_GROUPS_EXCEEDED
                                                 | MARKER_MAX_CONFLICT_ROWS_EXCEEDED
                                                 | MARKER_METRIC_COLUMN_VALUES_MISSING
                                                 | MARKER_UNSUPPORTED_INDEX
                                                 | MARKER_METRIC_INDEX_MISSING;

    public static final String UNKNOWN_MARKER_BITS_ERROR =
        "The aggregation pushdown response carried marker bits (0x%x) unknown to this coordinator, likely from a " +
        "replica running a newer version; retry once the cluster is fully upgraded, or use aggregation_options " +
        "mode 'rows'";

    /**
     * Rejects replica marker/tripwire bits this coordinator does not know how to interpret. Marker bits ship
     * error/warning conditions detected by the replica scans; silently discarding an unknown bit could surface a
     * partial or empty result as if it were complete (e.g. under version skew, when a newer replica aborts the
     * scan for a reason this coordinator does not know).
     *
     * @param riskBits the accumulated marker/tripwire bits of a reduced response
     * @param knownBits the mask of bits the calling reduce path knows how to interpret ({@link #KNOWN_MARKER_BITS}
     * for Mode P group pushdown, {@code FacetScanExecutor.KNOWN_MARKER_BITS} for facet queries)
     */
    public static void rejectUnknownMarkerBits(long riskBits, long knownBits)
    {
        long unknown = riskBits & ~knownBits;
        if (unknown != 0)
            throw new InvalidRequestException(String.format(UNKNOWN_MARKER_BITS_ERROR, unknown));
    }

    /** Number of exact-staleness scans that were proven clean and used pure index math (no row was read). */
    private static final LongAdder exactCleanScans = new LongAdder();
    /** Number of exact-staleness scans that needed conflict analysis. */
    private static final LongAdder exactConflictScans = new LongAdder();
    /** Number of possibly-stale rows materialized by exact-staleness scans for verification. */
    private static final LongAdder conflictRowsResolved = new LongAdder();
    /**
     * Number of scan passes whose seqlock-style post-validation detected a memtable write racing the scan
     * (see {@link StalenessDetector.Analysis#memtablesChanged()}): each such pass's result is discarded and the
     * scan retried with a fresh analysis, falling back to a divert-all pass after {@link #MAX_EXACT_SCAN_PASSES}.
     */
    private static final LongAdder exactValidationReruns = new LongAdder();
    /** Number of keys offered to conflict sinks; observes that overflowed scans short-circuit (tests only). */
    private static final LongAdder conflictKeysOffered = new LongAdder();

    /**
     * Test seam: when set, runs after the {@link StalenessDetector} analysis (and the conflict sink decision) and
     * before the scan iterators are built, allowing tests to deterministically interleave writes between the
     * analysis and the scan.
     */
    @VisibleForTesting
    static volatile Runnable afterStalenessAnalysisHook;
    static volatile Runnable afterRetryAnalysisHook;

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

    @VisibleForTesting
    public static long exactValidationReruns()
    {
        return exactValidationReruns.sum();
    }

    @VisibleForTesting
    public static long conflictKeysOffered()
    {
        return conflictKeysOffered.sum();
    }

    @VisibleForTesting
    public static void setAfterStalenessAnalysisHook(Runnable hook)
    {
        afterStalenessAnalysisHook = hook;
    }

    /** Test seam invoked after each RETRY pass's fresh analysis capture (never before pass 1). */
    @VisibleForTesting
    public static void setAfterRetryAnalysisHook(Runnable hook)
    {
        afterRetryAnalysisHook = hook;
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
    /**
     * Number of scan passes an exact-staleness search may take before giving up on validation and falling
     * back to the guaranteed-exact divert-all scan: the initial pass plus up to
     * {@code MAX_EXACT_SCAN_PASSES - 1} retries with a freshly captured analysis. Each retry sees the writes
     * that raced the previous pass, so under light or moderate write traffic the retry diverts only the
     * genuinely conflicted postings and converges; only sustained racing reaches the divert-all fallback
     * (which on tables larger than {@code max_conflict_rows} fails loudly with the overflow marker).
     */
    @VisibleForTesting
    public static final int MAX_EXACT_SCAN_PASSES = 3;

    /**
     * Per-pass exact-mode setup: bumps the clean/conflict scan counters and returns the conflict sink for the
     * pass ({@code null} when the pass is provably clean and needs none).
     * <p>
     * Defensive {@code allMemtablesKnown} check: a memtable the analysis never captured cannot be vouched for
     * and all its postings must be diverted, which requires a sink even when the rest of the view is provably
     * clean. With the analysis built from this very view this is unreachable, but exactness must not depend
     * on that.
     */
    private static ConflictSink exactPassSink(StalenessDetector.Analysis analysis, QueryView view, int maxConflictRows)
    {
        boolean allMemtablesKnown = true;
        for (MemtableIndex memtableIndex : view.memtableIndexes)
            allMemtablesKnown &= analysis.knowsMemtable(memtableIndex);

        // Exact mode: when the view is provably clean, pure index math is exact and nothing else is needed.
        // Otherwise divert every possibly-stale posting into the conflict set for row-level verification.
        if (analysis.provablyClean() && allMemtablesKnown)
        {
            exactCleanScans.increment();
            return null;
        }
        exactConflictScans.increment();
        return new ConflictSink(maxConflictRows);
    }

    public static UnfilteredPartitionIterator search(QueryController controller,
                                                     ReadCommand command,
                                                     QueryContext queryContext,
                                                     ReadExecutionController executionController)
    {
        AggregationSpecification spec = command.limits().aggregationSpecification();
        assert spec != null && spec.isPushdown() : "GroupScanExecutor invoked without a pushdown aggregation specification";

        // Defensive re-validation of what coordinator preparation already guarantees: pushdown aggregations are
        // only planned for partition range commands, so hitting this means a programming error rather than a DDL
        // race. It fires before the marker channel exists (the synthetic marker partitions are only meaningful
        // within a range response), so it stays a replica-side exception rather than a marker bit.
        if (!(command instanceof PartitionRangeReadCommand))
            throw new InvalidRequestException(NOT_A_RANGE_COMMAND_ERROR);

        // Defensive re-validation: a missing orderer means the grouped column's index was dropped since
        // coordinator validation. Without the orderer there is no IndexContext to derive the synthetic marker
        // columns from, so the marker channel cannot express this one; the replica-side exception (an opaque
        // ReadFailure at the client) is accepted for this DDL-race window.
        Orderer orderer = controller.getOrderer();
        if (orderer == null)
            throw new InvalidRequestException(UNSUPPORTED_INDEX_ERROR);

        // Defensive re-validation: coordinator preparation only plans Mode P for non-analyzed literal indexes, so
        // hitting this means a concurrent DDL race replaced the index. Ship the failure as a marker row: the
        // coordinator renders the clear validation error (a replica-side exception would surface as an opaque
        // read failure through the distributed read path).
        IndexContext context = orderer.context;
        if (!context.isLiteral() || context.isAnalyzed() || TypeUtil.isComposite(context.getValidator()))
            return buildPartitions(command, context, spec.metricColumns(), Collections.emptyList(),
                                   MARKER_UNSUPPORTED_INDEX);

        AbstractBounds<PartitionPosition> keyRange = ((PartitionRangeReadCommand) command).dataRange().keyRange();
        boolean unrestricted = keyRange.left.isMinimum() && keyRange.right.isMinimum();
        int maxGroups = spec.maxGroups() > 0 ? spec.maxGroups() : AggregationOptions.DEFAULT_MAX_GROUPS;
        int maxConflictRows = spec.maxConflictRows() > 0 ? spec.maxConflictRows()
                                                         : AggregationOptions.DEFAULT_MAX_CONFLICT_ROWS;
        List<ColumnMetadata> metricColumns = spec.metricColumns();

        QueryView view = controller.getQueryView(context);
        StalenessDetector.Analysis analysis = StalenessDetector.analyze(view);

        long riskBits = 0;
        ConflictSink stalenessSink = null;
        if (spec.exactStaleness())
        {
            stalenessSink = exactPassSink(analysis, view, maxConflictRows);
        }
        else
        {
            // assume_immutable: no verification, only the tripwire warning
            riskBits = analysis.riskBits();
        }

        Runnable analysisHook = afterStalenessAnalysisHook;
        if (analysisHook != null)
            analysisHook.run();

        // Metric aggregation over other columns (sum/avg/min/max/count): join the postings against the metric
        // columns' COLUMN_VALUES forward indexes for sstable rows. Memtables have no COLUMN_VALUES, so all memtable
        // postings are diverted to the reconciled-row resolution path instead (the simplest correct choice: the
        // memtable is in-memory and small, and the resolution path reads the newest value of every column).
        MetricJoin metricJoin = null;
        if (!metricColumns.isEmpty())
        {
            try
            {
                metricJoin = new MetricJoin(controller, metricColumns, view);
            }
            catch (MissingColumnValuesException e)
            {
                // Ship the failure as a marker row: the coordinator renders the clear validation error (a
                // replica-side exception would surface as an opaque read failure through the distributed read path)
                return buildPartitions(command, context, metricColumns, Collections.emptyList(),
                                       riskBits | MARKER_METRIC_COLUMN_VALUES_MISSING);
            }
            catch (MissingMetricIndexException | QueryView.Builder.MissingIndexException e)
            {
                // Defensive re-validation of what the coordinator already checked at prepare time: a metric
                // column's index was dropped by a concurrent DDL race (either resolved to nothing, or resolved but
                // dropped before its view could be built), or is not (yet) queryable. Ship as a marker row, like
                // above.
                return buildPartitions(command, context, metricColumns, Collections.emptyList(),
                                       riskBits | MARKER_METRIC_INDEX_MISSING);
            }
        }
        // Memtable emptiness is deliberately taken from the analysis capture (never re-read live): see
        // StalenessDetector.Analysis#shouldScanMemtable. Uncovered sstables (present in the group view but not in
        // some metric column's view, see MetricJoin#covers) are diverted through the same row-fed path as the
        // memtables.
        ConflictSink metricDivert = null;
        if (metricJoin != null && (metricJoin.hasUncoveredSSTables()
                                   || view.memtableIndexes.stream().anyMatch(analysis::shouldScanMemtable)))
            metricDivert = stalenessSink != null ? stalenessSink : new ConflictSink(maxConflictRows);

        // All diverted keys (possibly-stale postings and, in metric scans, memtable and uncovered-sstable postings)
        // end up in a single sink: they are deduplicated and resolved through the reconciling read path exactly
        // once each.
        ConflictSink conflicts = stalenessSink != null ? stalenessSink : metricDivert;

        List<TermCount> groups;
        try
        {
            groups = scanTermCounts(view, keyRange, unrestricted, queryContext, analysis, stalenessSink,
                                    metricDivert, metricJoin, metricColumns, maxGroups);

            // Seqlock-style post-validation: sstables are immutable but memtables kept taking writes while the
            // scan ran, and the memtable trie iterators are live, so a racing write can double-count (e.g. an
            // update K: 'a' -> 'b' whose old value sits in an sstable counted by the fast path also surfaces K
            // under 'b' in the memtable iterator). When any scanned memtable changed since the analysis captured
            // its fingerprint, the pass's result cannot be trusted and the scan runs again — with a FRESH
            // analysis: the new fingerprints and per-key verdicts see the previously racing write, so the retry
            // diverts only the genuinely conflicted postings (review round 2, m32; the previous behavior
            // diverted EVERY posting immediately, overflowing max_conflict_rows on any table larger than the
            // bound — a single racing write made exact mode fail persistently on large tables). Each retried
            // pass is validated the same way; only when the retries keep racing (sustained write pressure on
            // the scanned ranges) does the final pass fall back to the guaranteed-exact divert-all scan, whose
            // result needs no validation because it is assembled exclusively from deduplicated reconciling row
            // reads (bounded by max_conflict_rows, whose overflow fails the query with a clear message
            // suggesting mode 'rows').
            int scanPasses = 1;
            while (spec.exactStaleness() && analysis.memtablesChanged())
            {
                exactValidationReruns.increment();
                if (++scanPasses <= MAX_EXACT_SCAN_PASSES)
                {
                    // fresh capture; fresh per-pass sinks so counts and dedup reflect only the pass that
                    // produces the final result
                    analysis = StalenessDetector.analyze(view);
                    Runnable retryHook = afterRetryAnalysisHook;
                    if (retryHook != null)
                        retryHook.run();
                    stalenessSink = exactPassSink(analysis, view, maxConflictRows);
                    metricDivert = null;
                    if (metricJoin != null && (metricJoin.hasUncoveredSSTables()
                                               || view.memtableIndexes.stream().anyMatch(analysis::shouldScanMemtable)))
                        metricDivert = stalenessSink != null ? stalenessSink : new ConflictSink(maxConflictRows);
                    conflicts = stalenessSink != null ? stalenessSink : metricDivert;
                    groups = scanTermCounts(view, keyRange, unrestricted, queryContext, analysis, stalenessSink,
                                            metricDivert, metricJoin, metricColumns, maxGroups);
                }
                else
                {
                    ConflictSink rerunSink = new ConflictSink(maxConflictRows);
                    conflicts = rerunSink;
                    groups = scanTermCounts(view, keyRange, unrestricted, queryContext, analysis.divertAll(),
                                            rerunSink, rerunSink, null, Collections.emptyList(), maxGroups);
                    break;
                }
            }
        }
        catch (UnsupportedIndexException e)
        {
            // Defensive per-segment re-validation (see SegmentTermCountIterator): a segment whose searcher is not
            // the expected inverted-index searcher means the index was replaced by a concurrent DDL race. Ship as
            // a marker row so the coordinator renders the clear validation error.
            return buildPartitions(command, context, metricColumns, Collections.emptyList(),
                                   riskBits | MARKER_UNSUPPORTED_INDEX);
        }
        finally
        {
            FileUtils.closeQuietly(metricJoin);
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
                                      metricColumns, conflicts.keys, groups);
            if (groups.size() > maxGroups)
            {
                groups = Collections.emptyList();
                riskBits |= MARKER_MAX_GROUPS_EXCEEDED;
            }
        }

        return buildPartitions(command, context, metricColumns, groups, riskBits);
    }

    /**
     * Builds the per-source {@code (term, count)} iterators of the view and k-way merges them into the per-group
     * partials (see {@link #mergeAndAggregate}). Memtables are only iterated when the analysis captured them as
     * non-empty ({@link StalenessDetector.Analysis#shouldScanMemtable}); a memtable unknown to the analysis
     * (defensive, see {@link #search}) has all its postings diverted into the staleness sink.
     */
    private static List<TermCount> scanTermCounts(QueryView view,
                                                  AbstractBounds<PartitionPosition> keyRange,
                                                  boolean unrestricted,
                                                  QueryContext queryContext,
                                                  StalenessDetector.Analysis analysis,
                                                  ConflictSink stalenessSink,
                                                  ConflictSink metricDivert,
                                                  MetricJoin metricJoin,
                                                  List<ColumnMetadata> metricColumns,
                                                  int maxGroups)
    {
        List<CloseableIterator<TermCount>> sources = new ArrayList<>();
        try
        {
            for (MemtableIndex memtableIndex : view.memtableIndexes)
            {
                if (!analysis.shouldScanMemtable(memtableIndex))
                    continue;
                ConflictSink divert = metricDivert != null || analysis.knowsMemtable(memtableIndex)
                                      ? metricDivert
                                      : stalenessSink;
                sources.add(new MemtableTermCountIterator(memtableIndex, keyRange, unrestricted, queryContext,
                                                          analysis, stalenessSink, divert));
            }

            for (SSTableIndex sstableIndex : view.sstableIndexes)
            {
                // An sstable of the group view not covered by every metric column's view (sstable-set drift
                // between the group and metric view captures, see MetricJoin#covers) has no COLUMN_VALUES to join
                // against: divert all its postings to the reconciled-row resolution path, like the memtables.
                ConflictSink divertAll = metricJoin != null && !metricJoin.covers(sstableIndex.getSSTable())
                                         ? metricDivert
                                         : null;
                for (Segment segment : sstableIndex.getSegments())
                {
                    if (segment.intersects(keyRange))
                        sources.add(new SegmentTermCountIterator(sstableIndex, segment, keyRange, unrestricted,
                                                                 queryContext, analysis, stalenessSink,
                                                                 metricJoin, metricColumns, divertAll));
                }
            }

            return mergeAndAggregate(sources, maxGroups);
        }
        finally
        {
            FileUtils.closeQuietly(sources);
        }
    }

    /**
     * Resolves, per metric column, the per-sstable {@code COLUMN_VALUES} forward indexes used to join group
     * postings (sstable row ids) with the metric column values of the same sstable. The metric columns' index
     * files are reached through their own {@link IndexContext} (via {@link QueryController#indexContextFor}) and
     * {@link QueryView}, exactly like the facet scans reach the bucket columns' indexes.
     */
    static final class MetricJoin implements java.io.Closeable
    {
        private final List<ColumnMetadata> columns;
        /**
         * Per metric column, the metric index segments of each sstable of the metric column's query view, keyed
         * by sstable {@link Descriptor} rather than {@link SSTableReader} identity: the group view and the metric
         * views are captured at different times, so the same logical sstable may be represented by different
         * reader instances (e.g. after a reader replacement), which must still join.
         */
        private final List<Map<Descriptor, List<Segment>>> segmentsPerColumn;
        /**
         * SSTables of the <em>group</em> view that some metric column's view does not cover (the sstable was
         * compacted away, or the metric index build over it has not completed, between the two view captures).
         * Their metric values cannot be read from any {@code COLUMN_VALUES} forward index, so all their group
         * postings are diverted to the reconciled-row resolution path instead (see {@link #covers}); treating
         * them as "no indexed values" would silently aggregate every row of the sstable as null.
         */
        private final Set<Descriptor> uncovered = new HashSet<>();
        /** Lazily opened forward-index readers, keyed by metric index segment. */
        private final Map<Segment, ColumnValuesReader> readers = new HashMap<>();
        /**
         * Lazily created scan cursors over {@link #readers}, keyed by metric index segment: the batched
         * sequential access path of the metric fold (opensearch-catchup PERF-FU2). Cursors hold no resources
         * (closing {@link #readers} is enough).
         */
        private final Map<Segment, ColumnValuesReader.Cursor> cursors = new HashMap<>();

        MetricJoin(QueryController controller, List<ColumnMetadata> columns, QueryView groupView)
        {
            this.columns = columns;
            this.segmentsPerColumn = new ArrayList<>(columns.size());
            for (ColumnMetadata column : columns)
            {
                // Resolve the metric column's index like the coordinator did: it must be COLUMN_VALUES-eligible
                // (a column may carry several SAI indexes, e.g. a plain and an analyzed twin, and only picking by
                // whatever is listed first could validate the wrong one) and queryable (a metric index whose
                // initial build is still running covers an unknown subset of the sstables; reading it would
                // silently aggregate the missing rows' values as null).
                IndexContext metricContext =
                    controller.indexContextFor(column, context -> V9OnDiskFormat.supportsColumnValues(context)
                                                                  && controller.isIndexQueryable(context));
                if (metricContext == null)
                    throw new MissingMetricIndexException();

                QueryView metricView = controller.getQueryView(metricContext);
                Map<Descriptor, List<Segment>> segments = new HashMap<>();
                for (SSTableIndex index : metricView.sstableIndexes)
                {
                    // Eager validation: every segment of the metric index must carry the COLUMN_VALUES component
                    // (only written at Version.AGGREGATION_EARLIEST or later), otherwise the sstable rows cannot
                    // be aggregated without materialization and the query must use mode 'rows'.
                    for (Segment segment : index.getSegments())
                    {
                        if (segment.metadata.componentMetadatas.getOptional(IndexComponentType.COLUMN_VALUES) == null)
                            throw new MissingColumnValuesException();
                    }
                    segments.put(index.getSSTable().descriptor, index.getSegments());
                }
                segmentsPerColumn.add(segments);

                // Coverage verification: the group view was captured before the metric views, and the sstable set
                // may have drifted in between (a compaction replacing group-view sstables, a reader replacement, a
                // metric index build completing). Every sstable the group scan will walk must either be present in
                // the metric view or be provably complete-but-empty for the metric index (the column has no
                // indexed value in the sstable, so null is the exact answer for every row); anything else is
                // diverted to row-fed resolution.
                for (SSTableIndex groupIndex : groupView.sstableIndexes)
                {
                    Descriptor descriptor = groupIndex.getSSTable().descriptor;
                    if (segments.containsKey(descriptor) || uncovered.contains(descriptor))
                        continue;
                    IndexComponents.ForRead metricComponents = groupIndex.getSSTableContext()
                                                                         .usedPerSSTableComponents()
                                                                         .indexDescriptor()
                                                                         .perIndexComponents(metricContext);
                    if (!metricComponents.isComplete() || !metricComponents.isEmpty())
                        uncovered.add(descriptor);
                }
            }
        }

        /**
         * Whether the given group-view sstable is covered by every metric column's view. Postings of an uncovered
         * sstable must be diverted to the reconciled-row resolution path: {@link #aggregateValues} has no forward index
         * to read their metric values from.
         */
        boolean covers(SSTableReader sstable)
        {
            return !uncovered.contains(sstable.descriptor);
        }

        boolean hasUncoveredSSTables()
        {
            return !uncovered.isEmpty();
        }

        /**
         * Folds the metric values of a batch of sstable rows into the given partial, reading the forward index
         * through per-segment scan cursors ({@link ColumnValuesReader#cursor()}) instead of a random-access
         * seek+read pair per row (opensearch-catchup PERF-FU2). The batch is the group scan's surviving posting
         * rowIds, in posting (ascending) order, so the cursor reads the presence bitmap one cached word per 64
         * rows and decodes each packed-value block once, and the segment/cursor resolution (a hash lookup per
         * row before opensearch-catchup PERF-FU5) is hoisted to once per contiguous run of rowIds inside one
         * segment. Per row the semantics are unchanged: resolve the single segment containing the row (a row
         * not covered by any metric segment, or whose sstable has no indexed values for the column, contributes
         * null), read the presence bit, decode the value; rows without a value contribute nothing (null), and
         * the fold order is the batch order. Values fold through the allocation-free primitive path
         * ({@link GroupMetrics.Partial#addEncoded}) when the column type has one (PERF-FU5), falling back to the
         * ByteBuffer {@code addRaw} path otherwise; both are byte-identical in outcome (see
         * {@code GroupMetrics.EncodedForm}), including compensated float sums (same accumulation, same order).
         */
        void aggregateValues(int metricIndex, SSTableReader sstable, long[] sstableRowIds, int count, GroupMetrics.Partial partial) throws IOException
        {
            List<Segment> segments = segmentsPerColumn.get(metricIndex).get(sstable.descriptor);
            if (segments == null)
                return; // the metric column has no indexed values in this sstable: all its values are null there

            AbstractType<?> type = columns.get(metricIndex).type;
            boolean encodedFold = partial.supportsAddEncoded();

            Segment segment = null;
            ColumnValuesReader.Cursor cursor = null;
            long segmentMin = 0, segmentMax = -1;

            for (int i = 0; i < count; i++)
            {
                long sstableRowId = sstableRowIds[i];
                if (segment == null || sstableRowId < segmentMin || sstableRowId > segmentMax)
                {
                    // Re-resolve the covering segment (and its cursor) only when the rowId run leaves the current
                    // one; the batch is ascending, so this is once per (segment x batch) in practice.
                    segment = null;
                    for (Segment candidate : segments)
                    {
                        if (sstableRowId >= candidate.metadata.minSSTableRowId && sstableRowId <= candidate.metadata.maxSSTableRowId)
                        {
                            segment = candidate;
                            break; // a row exists in exactly one segment of its sstable
                        }
                    }
                    if (segment == null)
                        continue; // not covered by any metric segment: null contribution
                    segmentMin = segment.metadata.minSSTableRowId;
                    segmentMax = segment.metadata.maxSSTableRowId;
                    cursor = cursors.get(segment);
                    if (cursor == null)
                    {
                        cursor = readerFor(segment).cursor();
                        cursors.put(segment, cursor);
                    }
                }

                int segmentRowId = segment.metadata.toSegmentRowId(sstableRowId);
                if (cursor.hasValue(segmentRowId))
                {
                    if (encodedFold)
                        partial.addEncoded(cursor.get(segmentRowId));
                    else
                        partial.addRaw(ColumnValuesReader.toRawValue(cursor.get(segmentRowId), type));
                }
            }
        }

        /** Returns the (lazily opened) forward-index reader of the given metric index segment. */
        private ColumnValuesReader readerFor(Segment segment) throws IOException
        {
            ColumnValuesReader reader = readers.get(segment);
            if (reader == null)
            {
                reader = ColumnValuesReader.open(segment.indexFiles, segment.metadata);
                if (reader == null) // validated eagerly in the constructor, keep a defensive check
                    throw new MissingColumnValuesException();
                readers.put(segment, reader);
            }
            return reader;
        }

        @Override
        public void close()
        {
            cursors.clear(); // cursors hold no resources of their own; they must just not outlive the readers
            for (ColumnValuesReader reader : readers.values())
                FileUtils.closeQuietly(reader);
            readers.clear();
        }
    }

    /**
     * Internal signal that a metric column's index segments lack the {@code COLUMN_VALUES} component; converted
     * into the {@link #MARKER_METRIC_COLUMN_VALUES_MISSING} marker so the coordinator can fail the query with a
     * clear error naming the requirement.
     */
    private static final class MissingColumnValuesException extends RuntimeException
    {
    }

    /**
     * Internal signal that a metric column has no usable SAI index on this replica (dropped by a DDL race since
     * coordinator validation, ineligible for COLUMN_VALUES, or not queryable because its initial build has not
     * completed); converted into the {@link #MARKER_METRIC_INDEX_MISSING} marker so the coordinator can fail the
     * query with a clear error.
     */
    private static final class MissingMetricIndexException extends RuntimeException
    {
    }

    /**
     * Internal signal that a segment's index searcher is not the expected inverted-index searcher (the grouped
     * column's index was replaced by a DDL race since coordinator validation); converted into the
     * {@link #MARKER_UNSUPPORTED_INDEX} marker by both the group scan ({@link #search}) and the terms facet scan
     * ({@code FacetScanExecutor#scanTermsFacet}) so the coordinator can fail the query with a clear error.
     */
    public static final class UnsupportedIndexException extends RuntimeException
    {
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
        return resolveConflicts(controller, command, queryContext, executionController, context,
                                Collections.emptyList(), conflictedKeys, indexGroups);
    }

    /**
     * Variant of {@link #resolveConflicts(QueryController, ReadCommand, QueryContext, ReadExecutionController,
     * IndexContext, NavigableSet, List)} that also aggregates the given metric columns from the materialized rows
     * (the reconciled row carries the newest value of every column, so exactness is preserved for the metrics too).
     */
    public static List<TermCount> resolveConflicts(QueryController controller,
                                                    ReadCommand command,
                                                    QueryContext queryContext,
                                                    ReadExecutionController executionController,
                                                    IndexContext context,
                                                    List<ColumnMetadata> metricColumns,
                                                    NavigableSet<PrimaryKey> conflictedKeys,
                                                    List<TermCount> indexGroups)
    {
        TreeMap<ByteBuffer, GroupAccumulator> groups = new TreeMap<>(ByteBufferUtil::compareUnsigned);
        for (TermCount group : indexGroups)
        {
            GroupAccumulator accumulator = new GroupAccumulator(metricColumns);
            accumulator.count = group.count;
            if (group.metrics != null)
            {
                for (int m = 0; m < accumulator.metrics.length; m++)
                    accumulator.metrics[m].merge(group.metrics[m]);
            }
            groups.put(group.term, accumulator);
        }

        ColumnMetadata groupedColumn = context.getDefinition();
        List<PrimaryKey> batch = new ArrayList<>();
        DecoratedKey currentPartition = null;
        for (PrimaryKey key : conflictedKeys)
        {
            if (currentPartition != null && !currentPartition.equals(key.partitionKey()))
            {
                aggregateReconciledRows(controller, queryContext, executionController, groupedColumn, metricColumns,
                                        command.nowInSec(), batch, groups);
                batch.clear();
            }
            currentPartition = key.partitionKey();
            batch.add(key);
        }
        if (!batch.isEmpty())
            aggregateReconciledRows(controller, queryContext, executionController, groupedColumn, metricColumns,
                                    command.nowInSec(), batch, groups);

        conflictRowsResolved.add(conflictedKeys.size());

        List<TermCount> merged = new ArrayList<>(groups.size());
        for (Map.Entry<ByteBuffer, GroupAccumulator> group : groups.entrySet())
        {
            if (group.getValue().count > 0)
                merged.add(new TermCount(group.getKey(), group.getValue().count,
                                         metricColumns.isEmpty() ? null : group.getValue().metrics));
        }
        return merged;
    }

    /** A per-group accumulator used while merging index partials with reconciled-row contributions. */
    private static final class GroupAccumulator
    {
        long count;
        final GroupMetrics.Partial[] metrics;

        GroupAccumulator(List<ColumnMetadata> metricColumns)
        {
            this.metrics = GroupMetrics.newPartials(metricColumns);
        }
    }

    /**
     * Reads the given primary keys (all of the same partition) through the reconciling read path and adds one count
     * per row that is live at the command's {@code nowInSec} and has a value in the grouped column, under that
     * (current) value, along with the row's live metric column values.
     */
    private static void aggregateReconciledRows(QueryController controller,
                                                QueryContext queryContext,
                                                ReadExecutionController executionController,
                                                ColumnMetadata groupedColumn,
                                                List<ColumnMetadata> metricColumns,
                                                long nowInSec,
                                                List<PrimaryKey> keys,
                                                TreeMap<ByteBuffer, GroupAccumulator> groups)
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
                // The map key must be a copy (the returned buffer may reference memtable/sstable-backed
                // memory), but ByteBuffer hashing/equality is content-based, so probe with the raw buffer
                // first and clone only on a group's first row instead of once per resolved row
                ByteBuffer raw = cell.buffer();
                GroupAccumulator accumulator = groups.get(raw);
                if (accumulator == null)
                {
                    accumulator = new GroupAccumulator(metricColumns);
                    groups.put(ByteBufferUtil.clone(raw), accumulator);
                }
                accumulator.count++;
                for (int m = 0; m < metricColumns.size(); m++)
                {
                    Cell<?> metricCell = row.getCell(metricColumns.get(m));
                    if (metricCell != null)
                        accumulator.metrics[m].addRaw(ByteBufferUtil.clone(metricCell.buffer()));
                }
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
            conflictKeysOffered.increment();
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
            private GroupMetrics.Partial[] metrics;

            @Override
            public void reduce(int idx, TermCount current)
            {
                term = current.term;
                count += current.count;
                if (current.metrics != null)
                {
                    // Per-source partials are freshly built per term, so the first one can be adopted and mutated
                    if (metrics == null)
                    {
                        metrics = current.metrics;
                    }
                    else
                    {
                        for (int m = 0; m < metrics.length; m++)
                            metrics[m].merge(current.metrics[m]);
                    }
                }
            }

            @Override
            public TermCount getReduced()
            {
                return new TermCount(term, count, metrics);
            }

            @Override
            public void onKeyChange()
            {
                term = null;
                count = 0;
                metrics = null;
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
    private static UnfilteredPartitionIterator buildPartitions(ReadCommand command,
                                                               IndexContext context,
                                                               List<ColumnMetadata> metricColumns,
                                                               List<TermCount> groups,
                                                               long riskBits)
    {
        TableMetadata metadata = command.metadata();
        ColumnMetadata groupedColumn = context.getDefinition();
        ColumnMetadata countColumn = ColumnMetadata.syntheticGroupCountColumn(groupedColumn, LongType.instance);
        RegularAndStaticColumns columns = RegularAndStaticColumns.of(groupedColumn)
                                                                 .mergeTo(RegularAndStaticColumns.of(countColumn));
        ColumnMetadata[] metricsColumns = new ColumnMetadata[metricColumns.size()];
        for (int m = 0; m < metricsColumns.length; m++)
        {
            metricsColumns[m] = ColumnMetadata.syntheticGroupMetricsColumn(metricColumns.get(m), BytesType.instance, m);
            columns = columns.mergeTo(RegularAndStaticColumns.of(metricsColumns[m]));
        }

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
            for (int m = 0; m < metricsColumns.length; m++)
            {
                GroupMetrics.Partial partial = group.metrics != null
                                               ? group.metrics[m]
                                               : new GroupMetrics.Partial(metricColumns.get(m).type);
                builder.addCell(BufferCell.live(metricsColumns[m], 0L, partial.serialize()));
            }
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

    /**
     * A per-term partial: the raw term (= grouped column value) bytes, the number of matching rows and, for metric
     * scans, the per-metric-column partial aggregates of those rows ({@code null} when no metrics are computed).
     */
    public static final class TermCount
    {
        public final ByteBuffer term;
        public final long count;
        @javax.annotation.Nullable
        public final GroupMetrics.Partial[] metrics;

        public TermCount(ByteBuffer term, long count)
        {
            this(term, count, null);
        }

        public TermCount(ByteBuffer term, long count, GroupMetrics.Partial[] metrics)
        {
            this.term = term;
            this.count = count;
            this.metrics = metrics;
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
        /**
         * Number of surviving posting rowIds buffered before being folded into the metric partials in one batch
         * (opensearch-catchup PERF-FU2): batching drives the {@link ColumnValuesReader.Cursor} sequential access
         * path per (segment x metric column) instead of interleaving per-posting random accesses across columns.
         */
        @VisibleForTesting
        static final int METRIC_BATCH_SIZE = 1024;

        private final AbstractBounds<PartitionPosition> keyRange;
        private final boolean unrestricted;
        private final boolean fastPath;
        private final boolean needsKeys;
        private final boolean perKeyConflictChecks;
        private final SSTableReader sourceOwner;
        private final StalenessDetector.Analysis analysis;
        private final ConflictSink conflicts;
        private final MetricJoin metricJoin;
        private final List<ColumnMetadata> metricColumns;
        private final ConflictSink divertAll;
        private final long segmentRowIdOffset;
        private final TermsIterator terms;
        private final PrimaryKeyMap primaryKeyMap;
        private final QueryContext queryContext;
        /** Batch buffer of surviving posting sstableRowIds for the metric fold, or {@code null} on non-metric scans. */
        private final long[] metricBatch;

        public SegmentTermCountIterator(SSTableIndex sstableIndex,
                                 Segment segment,
                                 AbstractBounds<PartitionPosition> keyRange,
                                 boolean unrestricted,
                                 QueryContext queryContext,
                                 StalenessDetector.Analysis analysis,
                                 ConflictSink conflicts)
        {
            this(sstableIndex, segment, keyRange, unrestricted, queryContext, analysis, conflicts,
                 null, Collections.emptyList(), null);
        }

        /**
         * @param divertAll when non-null, every in-range posting primary key of the segment is diverted into this
         * sink for reconciled-row resolution instead of being counted (used by metric scans for group-view
         * sstables not covered by every metric column's view, see {@link MetricJoin#covers})
         */
        public SegmentTermCountIterator(SSTableIndex sstableIndex,
                                 Segment segment,
                                 AbstractBounds<PartitionPosition> keyRange,
                                 boolean unrestricted,
                                 QueryContext queryContext,
                                 StalenessDetector.Analysis analysis,
                                 ConflictSink conflicts,
                                 MetricJoin metricJoin,
                                 List<ColumnMetadata> metricColumns,
                                 ConflictSink divertAll)
        {
            if (!(segment.getIndexSearcher() instanceof InvertedIndexSearcher))
                throw new UnsupportedIndexException();

            this.keyRange = keyRange;
            this.unrestricted = unrestricted;
            this.queryContext = queryContext;
            this.segmentRowIdOffset = segment.metadata.segmentRowIdOffset;
            this.sourceOwner = sstableIndex.getSSTable();
            this.analysis = analysis;
            this.conflicts = conflicts;
            this.metricJoin = metricJoin;
            this.metricColumns = metricColumns;
            this.divertAll = divertAll;
            // A segment is fully contained in the queried range when both its min and max keys are; in that case the
            // per-term counts are just the postings sizes. Token-boundary cases conservatively use the slow path.
            boolean fullyContained = unrestricted
                                     || (keyRange.contains(segment.metadata.minKey.token().minKeyBound())
                                         && keyRange.contains(segment.metadata.maxKey.token().maxKeyBound()));
            // Exact staleness: postings of a source that may shadow (or be shadowed by) other data must be resolved
            // to primary keys and classified one by one. Conflict analysis is per sstable, not per segment: a row
            // exists in exactly one segment of its sstable.
            this.perKeyConflictChecks = conflicts != null && analysis.needsPerKeyChecks(sourceOwner);
            this.needsKeys = !fullyContained || perKeyConflictChecks || divertAll != null;
            // Metric scans must walk the postings to join every row id against the metric forward indexes, but a
            // fully contained, conflict-free segment still avoids resolving row ids to primary keys.
            this.fastPath = !needsKeys && metricJoin == null;
            this.metricBatch = metricJoin != null && divertAll == null ? new long[METRIC_BATCH_SIZE] : null;
            // Resource acquisition: a failure here throws out of the constructor before the caller could register
            // the iterator for closing, so anything acquired earlier must be released on the way out (the
            // PrimaryKeyMap holds resources over the sstable's per-SSTable components). The terms scanner (the
            // acquisition that decodes index content and is the more likely to fail) is opened first and the
            // primary key map last, with nothing after it that can throw; the catch covers whichever acquisition
            // did succeed if a later one fails.
            TermsIterator terms = null;
            PrimaryKeyMap primaryKeyMap = null;
            try
            {
                terms = ((InvertedIndexSearcher) segment.getIndexSearcher()).allTerms();
                primaryKeyMap = needsKeys ? segment.sstableContext.primaryKeyMapFactory.newPerSSTablePrimaryKeyMap() : null;
            }
            catch (Throwable t)
            {
                FileUtils.closeQuietly(terms);
                FileUtils.closeQuietly(primaryKeyMap);
                throw t;
            }
            this.terms = terms;
            this.primaryKeyMap = primaryKeyMap;
        }

        @Override
        protected TermCount computeNext()
        {
            try
            {
                while (terms.hasNext())
                {
                    // Once the sink this iterator feeds overflowed, the whole scan result is discarded for the
                    // MARKER_MAX_CONFLICT_ROWS_EXCEEDED failure: stop resolving postings (each one costs a
                    // primary key map lookup) instead of walking the remaining terms for nothing.
                    // INVARIANT: every early endOfData() on overflow may drop buffered-but-unfolded rowIds;
                    // that is only sound because an overflowed scan's whole result is discarded — never try to
                    // salvage partial results on overflow.
                    if (conflicts != null && conflicts.overflowed || divertAll != null && divertAll.overflowed)
                        return endOfData();
                    queryContext.checkpoint();
                    ByteComparable term = terms.next();
                    long count = 0;
                    GroupMetrics.Partial[] partials = null;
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
                            if (metricJoin != null && divertAll == null)
                                partials = GroupMetrics.newPartials(metricColumns);
                            int batched = 0;
                            int rowId;
                            while ((rowId = postings.nextPosting()) != PostingList.END_OF_STREAM)
                            {
                                long sstableRowId = segmentRowIdOffset + rowId;
                                if (needsKeys)
                                {
                                    PrimaryKey primaryKey = primaryKeyMap.primaryKeyFromRowId(sstableRowId);
                                    if (!unrestricted && !keyRange.contains(primaryKey.partitionKey()))
                                        continue;
                                    if (divertAll != null)
                                    {
                                        // Materialize the (lazily loaded) key now: its backing primary key map is
                                        // closed with this iterator, long before the sink is resolved. The other
                                        // sink paths load implicitly through partitionKey() (range or conflict
                                        // checks); this one may add without ever touching the key.
                                        divertAll.add(primaryKey.loadDeferred());
                                        if (divertAll.overflowed)
                                            return endOfData(); // see the overflow short-circuit above
                                        continue;
                                    }
                                    if (perKeyConflictChecks && analysis.isConflicted(sourceOwner, primaryKey.partitionKey()))
                                    {
                                        conflicts.add(primaryKey);
                                        if (conflicts.overflowed)
                                            return endOfData(); // see the overflow short-circuit above
                                        continue;
                                    }
                                }
                                count++;
                                if (partials != null)
                                {
                                    // Buffer the surviving rowId (postings deliver them in ascending order) and
                                    // fold the batch per metric column through the sequential cursors, instead
                                    // of a per-posting random access per column (opensearch-catchup PERF-FU2).
                                    // Per metric partial, the fold order is the posting order either way, so
                                    // results (including compensated float sums) are identical.
                                    metricBatch[batched++] = sstableRowId;
                                    if (batched == metricBatch.length)
                                    {
                                        foldMetricBatch(partials, batched);
                                        batched = 0;
                                    }
                                }
                            }
                            if (partials != null && batched > 0)
                                foldMetricBatch(partials, batched);
                        }
                    }
                    if (count > 0)
                        return new TermCount(decodeTerm(term), count, partials);
                }
                return endOfData();
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        /** Folds the buffered batch of surviving posting rowIds into every metric column's partial, in order. */
        private void foldMetricBatch(GroupMetrics.Partial[] partials, int count) throws IOException
        {
            for (int m = 0; m < partials.length; m++)
                metricJoin.aggregateValues(m, sourceOwner, metricBatch, count, partials[m]);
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
        private final ConflictSink divertAll;
        private final QueryContext queryContext;
        private final Iterator<Pair<ByteComparable.Preencoded, List<MemoryIndex.PkWithFrequency>>> terms;

        public MemtableTermCountIterator(MemtableIndex memtableIndex,
                                  AbstractBounds<PartitionPosition> keyRange,
                                  boolean unrestricted,
                                  QueryContext queryContext,
                                  StalenessDetector.Analysis analysis,
                                  ConflictSink conflicts)
        {
            this(memtableIndex, keyRange, unrestricted, queryContext, analysis, conflicts, null);
        }

        /**
         * @param divertAll when non-null, every in-range posting primary key of the memtable is diverted into this
         * sink for reconciled-row resolution instead of being counted (used by metric scans: memtables have no
         * {@code COLUMN_VALUES} forward index, so the metric values must be read from the rows)
         */
        public MemtableTermCountIterator(MemtableIndex memtableIndex,
                                  AbstractBounds<PartitionPosition> keyRange,
                                  boolean unrestricted,
                                  QueryContext queryContext,
                                  StalenessDetector.Analysis analysis,
                                  ConflictSink conflicts,
                                  ConflictSink divertAll)
        {
            this.keyRange = keyRange;
            this.unrestricted = unrestricted;
            this.queryContext = queryContext;
            this.sourceOwner = memtableIndex.getMemtable();
            this.analysis = analysis;
            this.conflicts = conflicts;
            this.divertAll = divertAll;
            this.perKeyConflictChecks = conflicts != null && analysis.needsPerKeyChecks(sourceOwner);
            this.terms = memtableIndex.iterator(null, null);
        }

        @Override
        protected TermCount computeNext()
        {
            // Once the sink this iterator feeds overflowed, the whole scan result is discarded for the
            // MARKER_MAX_CONFLICT_ROWS_EXCEEDED failure: stop walking terms and keys for nothing.
            ConflictSink sink = divertAll != null ? divertAll : conflicts;
            while (terms.hasNext())
            {
                if (sink != null && sink.overflowed)
                    return endOfData();
                queryContext.checkpoint();
                Pair<ByteComparable.Preencoded, List<MemoryIndex.PkWithFrequency>> entry = terms.next();
                long count = 0;
                for (MemoryIndex.PkWithFrequency pk : entry.right)
                {
                    if (!unrestricted && !keyRange.contains(pk.pk.partitionKey()))
                        continue;
                    if (divertAll != null)
                    {
                        divertAll.add(pk.pk);
                        if (divertAll.overflowed)
                            return endOfData(); // see the overflow short-circuit above
                    }
                    else if (perKeyConflictChecks && analysis.isConflicted(sourceOwner, pk.pk.partitionKey()))
                    {
                        conflicts.add(pk.pk);
                        if (conflicts.overflowed)
                            return endOfData(); // see the overflow short-circuit above
                    }
                    else
                    {
                        count++;
                    }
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
