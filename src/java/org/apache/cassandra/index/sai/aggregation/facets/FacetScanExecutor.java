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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.TreeMap;
import java.util.concurrent.ThreadLocalRandom;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.aggregation.AggregationSpecification;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.aggregation.GroupScanExecutor;
import org.apache.cassandra.index.sai.aggregation.GroupScanExecutor.ConflictSink;
import org.apache.cassandra.index.sai.aggregation.GroupScanExecutor.TermCount;
import org.apache.cassandra.index.sai.aggregation.StalenessDetector;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.index.sai.plan.QueryController;
import org.apache.cassandra.index.sai.plan.QueryView;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CloseableIterator;

/**
 * Replica-side executor for facet queries ({@code SELECT ... FACET <name> AS terms(<col>, <N>) AGGREGATE (...)},
 * plus the numeric bucket facets {@code histogram(<col>, <interval>)} and {@code range(<col>, <b0>, ...)}; see
 * {@link NumericFacetFunction}/{@link NumericFacetScan} for the numeric bucket semantics and kd-tree execution —
 * numeric facets ship all their non-empty buckets in ascending bucket order, with the 8-byte bucket ids in the
 * synthetic {@link ColumnMetadata#SYNTHETIC_FACET_KEY_ID} column, no truncation and no error bound).
 * <p>
 * For terms facets the executor runs one term-merge scan per facet, each over the ordered term dictionary of the
 * facet's bucket column index (the exact scan machinery of Stage 1 "Mode P":
 * {@link GroupScanExecutor.SegmentTermCountIterator} / {@link GroupScanExecutor.MemtableTermCountIterator} k-way
 * merged on raw term bytes), and folds the merged {@code (term, count)} stream of each facet into:
 * <ul>
 *   <li>a bounded top-{@code shard_size} bucket heap, ranked by descending count with ascending key tie-break
 *   ({@code shard_size = N * 1.5 + 10}, the OpenSearch per-shard over-fetch heuristic);</li>
 *   <li>the scan totals feeding the implicit root facet: total live-row count and global min/max terms;</li>
 *   <li>when the heap dropped buckets, a per-facet <i>error bound</i>: the smallest kept bucket count, an upper
 *   bound on the count of any dropped bucket (mirrors OpenSearch {@code doc_count_error_upper_bound}).</li>
 * </ul>
 * <b>Staleness</b> is handled per facet scan exactly like Stage 1: with {@code staleness:'exact'} (the default) a
 * {@link StalenessDetector} analysis either proves the view clean or diverts possibly-stale postings to a conflict
 * set that is resolved by materializing the affected rows once through the reconciling read path
 * ({@link GroupScanExecutor#resolveConflicts}); the conflict-mode scan materializes the full per-term counts
 * (bounded by the bucket budget) before top-{@code shard_size} selection, so exactness is preserved.
 * {@code staleness:'assume_immutable'} skips verification and ships the Stage 1 tripwire bits instead.
 * <p>
 * <b>Memory safety</b>: the bucket budget ({@code max_buckets}, default 65536) bounds the buckets a scan may hold:
 * clean scans are bounded by construction (Σ {@code shard_size} ≤ {@code max_buckets} is validated at preparation
 * time), and exact-mode conflict scans, which must see all distinct terms before truncation, stop early and report
 * a budget-breach marker if the distinct term count exceeds the budget. The final reduce applies the budget again
 * across ranges. Bucket accounting is done by counting (a {@code NamedMemoryLimiter} byte-accounting integration
 * did not fit this slice and is left for the histogram/cardinality slice, where partials are not fixed-size).
 * <p>
 * <b>Transport</b>: the partials ride the Stage-1 synthetic-row channel (one synthetic partition per partial row,
 * flowing through the regular {@code ReadResponse} plumbing with no new verb; see
 * {@link GroupScanExecutor#buildPartitions} for the original mechanism). Each partial row carries:
 * <ul>
 *   <li>the synthetic {@link ColumnMetadata#SYNTHETIC_FACET_ORDINAL_ID} column: {@code facet * 8 + kind} where
 *   kind is one of {@link #KIND_BUCKET}, {@link #KIND_TOTAL}, {@link #KIND_MIN}, {@link #KIND_MAX},
 *   {@link #KIND_ERROR_BOUND};</li>
 *   <li>the bucket key (for bucket/min/max partials) in the facet's own bucket column;</li>
 *   <li>the partial count (for bucket/total/error-bound partials) in the synthetic
 *   {@link ColumnMetadata#SYNTHETIC_GROUP_COUNT_ID} column.</li>
 * </ul>
 * Marker rows (budget breach, conflict overflow, staleness tripwires) have no facet-ordinal cell and carry the
 * marker bits in the count column, mirroring the Stage 1 marker mechanism bit-for-bit (see
 * {@link GroupScanExecutor#RISK_TOMBSTONES} etc.); the coordinator turns them into errors or client warnings
 * (see {@code org.apache.cassandra.cql3.facets.FacetReducer}).
 */
public class FacetScanExecutor
{
    /** The number of partial kinds per facet in the synthetic ordinal encoding ({@code facet * 8 + kind}). */
    public static final int KINDS_PER_FACET = 8;

    /** A top bucket partial: bucket key + partial count. */
    public static final int KIND_BUCKET = 0;

    /** The facet scan's total live-row count (over all buckets, before top-{@code shard_size} truncation). */
    public static final int KIND_TOTAL = 1;

    /** The facet scan's smallest term with a live row (feeds the root {@code min} aggregate). */
    public static final int KIND_MIN = 2;

    /** The facet scan's largest term with a live row (feeds the root {@code max} aggregate). */
    public static final int KIND_MAX = 3;

    /**
     * The facet scan's top-N error bound: present only when the scan had more distinct buckets than
     * {@code shard_size}; its count is the smallest kept bucket count, an upper bound on any dropped bucket's count.
     */
    public static final int KIND_ERROR_BOUND = 4;

    /**
     * Marker bit (shipped in a Stage-1-style marker row, sharing the bit space of
     * {@link GroupScanExecutor#RISK_TOMBSTONES}, {@link GroupScanExecutor#RISK_OVERLAPPING_SOURCES},
     * {@link GroupScanExecutor#MARKER_MAX_GROUPS_EXCEEDED} and
     * {@link GroupScanExecutor#MARKER_MAX_CONFLICT_ROWS_EXCEEDED}): the facet scans produced more buckets than
     * allowed by {@code max_buckets} and stopped.
     * <p>
     * NOTE: this deliberately reuses numeric value 16, which on the <em>group pushdown</em> channel means
     * {@link GroupScanExecutor#MARKER_METRIC_COLUMN_VALUES_MISSING} — the two channels have independent bit
     * spaces and each side's {@code KNOWN_MARKER_BITS}/version-skew guard interprets only its own. A bit must
     * therefore NEVER move between channels (or be "unified" across them) without a protocol version bump:
     * an old peer would silently reinterpret it as the other channel's meaning.
     */
    public static final long MARKER_MAX_BUCKETS_EXCEEDED = 16;

    /**
     * Every marker/tripwire bit this node knows how to interpret on the facet marker channel. Any other bit comes
     * from a replica speaking a newer protocol; the coordinator must reject the response (see
     * {@link GroupScanExecutor#rejectUnknownMarkerBits}) rather than silently return results computed from markers
     * it cannot interpret. Keep in sync with the bits shipped by this executor: every new bit must be added here
     * and handled by {@code org.apache.cassandra.cql3.facets.FacetReducer}.
     */
    public static final long KNOWN_MARKER_BITS = GroupScanExecutor.RISK_TOMBSTONES
                                                 | GroupScanExecutor.RISK_OVERLAPPING_SOURCES
                                                 | GroupScanExecutor.MARKER_MAX_CONFLICT_ROWS_EXCEEDED
                                                 | GroupScanExecutor.MARKER_UNSUPPORTED_INDEX
                                                 | MARKER_MAX_BUCKETS_EXCEEDED;

    public static final String NOT_A_RANGE_COMMAND_ERROR =
        "Facet queries are only supported for partition range queries";
    public static final String UNSUPPORTED_INDEX_ERROR =
        "Facet queries require a queryable (built) non-analyzed literal SAI index on every terms facet bucket " +
        "column";
    public static final String UNSUPPORTED_NUMERIC_INDEX_ERROR =
        "Facet queries require a queryable (built) numeric (kd-tree) SAI index on every histogram/range facet " +
        "bucket column";

    /**
     * Number of facet scan passes whose seqlock-style post-validation detected a memtable write racing the
     * scan; each such pass's result is discarded and the facet re-scanned (fresh analysis, then divert-all
     * after the retry budget — see the group pushdown's identical mechanism).
     */
    private static final java.util.concurrent.atomic.LongAdder facetValidationReruns = new java.util.concurrent.atomic.LongAdder();

    /** Test seam invoked after each facet's FIRST-pass analysis capture. */
    static volatile Runnable afterAnalysisHook;
    /** Test seam invoked after each RETRY pass's fresh analysis capture (never before a facet's first pass). */
    static volatile Runnable afterRetryAnalysisHook;

    @VisibleForTesting
    public static long facetValidationReruns()
    {
        return facetValidationReruns.sum();
    }

    @VisibleForTesting
    public static void setAfterAnalysisHook(Runnable hook)
    {
        afterAnalysisHook = hook;
    }

    @VisibleForTesting
    public static void setAfterRetryAnalysisHook(Runnable hook)
    {
        afterRetryAnalysisHook = hook;
    }

    /**
     * Defensive belt shared with {@code GroupScanExecutor.exactPassSink}: a memtable the analysis never
     * captured cannot be vouched for, so a provably-clean verdict must still get a sink to divert its
     * postings. Unreachable with the analysis built from this very view, but exactness must not depend on
     * that.
     */
    private static boolean allMemtablesKnown(StalenessDetector.Analysis analysis, QueryView view)
    {
        for (MemtableIndex memtableIndex : view.memtableIndexes)
            if (!analysis.knowsMemtable(memtableIndex))
                return false;
        return true;
    }

    /** Whether the given index can execute a terms facet scan: literal, non-analyzed, non-composite. */
    public static boolean supportsTermsFacet(IndexContext context)
    {
        return context.isLiteral() && !context.isAnalyzed() && !TypeUtil.isComposite(context.getValidator());
    }

    /** Whether the given index can execute a histogram/range facet scan: a supported numeric kd-tree index. */
    public static boolean supportsNumericFacet(IndexContext context)
    {
        return !context.isLiteral() && NumericFacetFunction.isSupported(context.getValidator());
    }

    /**
     * Computes the per-facet partials for the given facet query command.
     *
     * @param controller the query controller of the command (provides the per-column query views, released by the
     * controller itself when the query finishes or aborts)
     * @param command the read command carrying a {@link AggregationSpecification.Facets} spec in its limits
     * @param queryContext the query context, checked for timeouts while scanning
     * @param executionController the execution controller, used by exact-staleness scans to materialize
     * possibly-stale rows through the reconciling read path
     * @return one synthetic partition per partial, in partition key order
     */
    public static UnfilteredPartitionIterator search(QueryController controller,
                                                     ReadCommand command,
                                                     QueryContext queryContext,
                                                     ReadExecutionController executionController)
    {
        AggregationSpecification.Facets spec = (AggregationSpecification.Facets) command.limits().aggregationSpecification();

        if (!(command instanceof PartitionRangeReadCommand))
            throw new InvalidRequestException(NOT_A_RANGE_COMMAND_ERROR);

        AbstractBounds<PartitionPosition> keyRange = ((PartitionRangeReadCommand) command).dataRange().keyRange();
        boolean unrestricted = keyRange.left.isMinimum() && keyRange.right.isMinimum();
        int maxBuckets = spec.maxBuckets();

        long riskBits = 0;
        long bucketsKept = 0;
        List<FacetResult> results = new ArrayList<>(spec.columns().size());

        for (int facet = 0; facet < spec.columns().size(); facet++)
        {
            ColumnMetadata column = spec.columns().get(facet);
            boolean isTerms = spec.isTerms(facet);
            // A column may carry several SAI indexes (e.g. a non-analyzed and an analyzed one), so pick a
            // supporting one instead of validating whichever index is listed first. The eligibility predicate
            // must include queryability (see QueryController#isIndexQueryable): auxiliary facets bypass the
            // regular query-plan queryability gate, and reading a mid-build index would silently undercount.
            // Resolution failures (index dropped by a DDL race, or its initial build still running/failed) ship
            // as a marker row rather than a replica-side throw, which would surface as an opaque read failure;
            // the coordinator renders the clear validation error (see FacetReducer).
            boolean terms = isTerms;
            IndexContext context = controller.indexContextFor(column,
                                                              ctx -> (terms ? supportsTermsFacet(ctx) : supportsNumericFacet(ctx))
                                                                     && controller.isIndexQueryable(ctx));
            if (context == null)
            {
                riskBits |= GroupScanExecutor.MARKER_UNSUPPORTED_INDEX;
                break;
            }

            QueryView view = controller.getQueryView(context);
            StalenessDetector.Analysis analysis = StalenessDetector.analyze(view);
            Runnable analysisHook = afterAnalysisHook;
            if (analysisHook != null)
                analysisHook.run();
            if (!spec.exactStaleness())
                riskBits |= analysis.riskBits();

            NumericFacetFunction function = isTerms
                                            ? null
                                            : NumericFacetFunction.create(spec.columns().get(facet).name.toString(),
                                                                          NumericFacetFunction.Kind.fromCode(spec.function(facet)),
                                                                          context.getValidator(),
                                                                          spec.bucketArgs(facet));

            // Seqlock-style post-validation with bounded fresh-analysis retries, exactly like the group
            // pushdown scan (review round 2, n7 / m32): a facet pass whose scanned memtables changed since the
            // analysis captured their fingerprints cannot be trusted (live trie iterators can double-count a
            // racing update) — its result is discarded and the facet re-scanned with a fresh analysis, falling
            // back to a guaranteed-exact divert-all pass after the retry budget.
            FacetResult result = null;
            long[] marker = new long[1];
            int passes = 0;
            boolean divertAllPass = false;
            while (true)
            {
                passes++;
                ConflictSink conflicts = null;
                if (passes > 1)
                {
                    if (passes <= GroupScanExecutor.MAX_EXACT_SCAN_PASSES)
                    {
                        analysis = StalenessDetector.analyze(view);
                        Runnable retryHook = afterRetryAnalysisHook;
                        if (retryHook != null)
                            retryHook.run();
                    }
                    else
                    {
                        analysis = analysis.divertAll();
                        divertAllPass = true;
                    }
                }
                if (spec.exactStaleness() && (divertAllPass || !analysis.provablyClean() || !allMemtablesKnown(analysis, view)))
                    conflicts = new ConflictSink(spec.maxConflictRows());

                marker[0] = 0;
                result = isTerms
                         ? scanTermsFacet(controller, command, queryContext, executionController, spec, facet,
                                          context, view, keyRange, unrestricted, analysis, conflicts, maxBuckets,
                                          marker)
                         : scanNumericFacet(controller, command, executionController, queryContext, function,
                                            column, view, keyRange, unrestricted, analysis, conflicts, maxBuckets,
                                            marker);
                boolean raced = spec.exactStaleness() && !divertAllPass && analysis.memtablesChanged();
                if (result == null && !raced)
                    break; // marker from a validated (or divert-all) pass: the response degrades to the marker row
                if (result != null && !raced)
                    break; // validation clean (or the divert-all pass, which needs none): result stands
                // Raced pass: its result — INCLUDING a spurious budget/overflow marker computed from torn
                // counts (e.g. a racing update surfacing a key under both its old sstable term and its new
                // memtable term can push the bucket count one past max_buckets) — is discarded and the facet
                // re-scanned, exactly like a raced group-scan pass.
                facetValidationReruns.increment();
            }
            if (result == null)
            {
                riskBits |= marker[0];
                break;
            }

            bucketsKept += result.buckets.size();
            if (bucketsKept > maxBuckets)
            {
                // Defensive: preparation already caps Σ shard_size at max_buckets, so this should be unreachable
                riskBits |= MARKER_MAX_BUCKETS_EXCEEDED;
                break;
            }
            results.add(result);
        }

        if ((riskBits & (MARKER_MAX_BUCKETS_EXCEEDED
                         | GroupScanExecutor.MARKER_MAX_CONFLICT_ROWS_EXCEEDED
                         | GroupScanExecutor.MARKER_UNSUPPORTED_INDEX)) != 0)
            results.clear(); // ship only the marker; the coordinator fails the query with a clear error

        return buildPartitions(command, spec, results, riskBits);
    }

    /**
     * Runs one numeric (histogram/range) facet scan pass, including the span pre-validation and, in exact
     * mode, conflict resolution. Returns {@code null} (with the marker bit in {@code markerOut[0]}) when the
     * pass breached the bucket budget or the conflict-row bound.
     */
    private static FacetResult scanNumericFacet(QueryController controller,
                                                ReadCommand command,
                                                ReadExecutionController executionController,
                                                QueryContext queryContext,
                                                NumericFacetFunction function,
                                                ColumnMetadata column,
                                                QueryView view,
                                                AbstractBounds<PartitionPosition> keyRange,
                                                boolean unrestricted,
                                                StalenessDetector.Analysis analysis,
                                                ConflictSink conflicts,
                                                int maxBuckets,
                                                long[] markerOut)
    {
        // Pre-validate a tiny-interval-over-wide-range histogram from the view's min/max metadata, before
        // any scanning: the worst-case (dense) bucket span already breaching the budget fails cleanly with
        // the same budget marker the coordinator turns into a clear error
        if (function.kind() == NumericFacetFunction.Kind.HISTOGRAM
            && NumericFacetScan.spannedHistogramBuckets(function, view, analysis, keyRange) > maxBuckets)
        {
            markerOut[0] = MARKER_MAX_BUCKETS_EXCEEDED;
            return null;
        }

        NumericFacetScan scan = new NumericFacetScan(function, keyRange, unrestricted, queryContext,
                                                     analysis, conflicts, maxBuckets);
        NumericFacetScan.Result numericResult = scan.scan(view);
        if (numericResult.budgetExceeded)
        {
            markerOut[0] = MARKER_MAX_BUCKETS_EXCEEDED;
            return null;
        }
        if (conflicts != null && conflicts.overflowed)
        {
            markerOut[0] = GroupScanExecutor.MARKER_MAX_CONFLICT_ROWS_EXCEEDED;
            return null;
        }
        if (conflicts != null && !conflicts.keys.isEmpty()
            && !scan.resolveConflicts(controller, command, executionController, column, conflicts.keys))
        {
            markerOut[0] = MARKER_MAX_BUCKETS_EXCEEDED;
            return null;
        }

        // Numeric bucket facets ship every non-empty bucket (bounded by the budget), in ascending bucket
        // id order (the transport key bytes preserve the id order under the unsigned merge/reduce order),
        // with no truncation and hence no error bound; min/max terms are not shipped (terms facets only)
        FacetResult result = new FacetResult();
        result.total = numericResult.total;
        for (Map.Entry<Long, long[]> bucket : numericResult.buckets.entrySet())
            result.buckets.add(new TermCount(NumericFacetFunction.keyBytes(bucket.getKey()), bucket.getValue()[0]));
        return result;
    }

    /**
     * Runs a terms facet scan (slice 1): the k-way term-count merge of the Stage-1 machinery folded into the
     * bounded top-{@code shard_size} heap. Returns {@code null} (with the marker bit in {@code markerOut[0]}) when
     * the scan overflowed the bucket budget or the conflict-row bound.
     */
    private static FacetResult scanTermsFacet(QueryController controller,
                                              ReadCommand command,
                                              QueryContext queryContext,
                                              ReadExecutionController executionController,
                                              AggregationSpecification.Facets spec,
                                              int facet,
                                              IndexContext context,
                                              QueryView view,
                                              AbstractBounds<PartitionPosition> keyRange,
                                              boolean unrestricted,
                                              StalenessDetector.Analysis analysis,
                                              ConflictSink conflicts,
                                              int maxBuckets,
                                              long[] markerOut)
    {
        List<CloseableIterator<TermCount>> sources = new ArrayList<>();
        try
        {
            for (MemtableIndex memtableIndex : view.memtableIndexes)
            {
                // Captured emptiness, never a live isEmpty() re-check: a write racing the scan must not make it
                // iterate a memtable the analysis proved empty (see StalenessDetector.Analysis#shouldScanMemtable)
                if (analysis.shouldScanMemtable(memtableIndex))
                    sources.add(new GroupScanExecutor.MemtableTermCountIterator(memtableIndex, keyRange, unrestricted,
                                                                                queryContext, analysis, conflicts));
            }
            for (SSTableIndex sstableIndex : view.sstableIndexes)
            {
                for (Segment segment : sstableIndex.getSegments())
                {
                    if (segment.intersects(keyRange))
                        sources.add(new GroupScanExecutor.SegmentTermCountIterator(sstableIndex, segment, keyRange,
                                                                                   unrestricted, queryContext,
                                                                                   analysis, conflicts));
                }
            }

            // With no conflicts to resolve, the merged per-term counts are final and can be folded into the
            // bounded top-shard_size heap on the fly. Exact-mode conflict scans must materialize the full
            // per-term counts (bounded by the bucket budget), resolve the conflicted rows, and only then
            // truncate: conflict resolution may add counts to any term, including ones a premature heap
            // would have dropped.
            if (conflicts == null)
                return foldStreaming(GroupScanExecutor.mergedTermCounts(sources), spec.shardSize(facet));

            List<TermCount> allTerms = GroupScanExecutor.mergeAndAggregate(sources, maxBuckets);
            if (allTerms.size() > maxBuckets)
            {
                markerOut[0] = MARKER_MAX_BUCKETS_EXCEEDED;
                return null;
            }
            if (conflicts.overflowed)
            {
                markerOut[0] = GroupScanExecutor.MARKER_MAX_CONFLICT_ROWS_EXCEEDED;
                return null;
            }
            if (!conflicts.keys.isEmpty())
                allTerms = GroupScanExecutor.resolveConflicts(controller, command, queryContext,
                                                              executionController, context,
                                                              conflicts.keys, allTerms);
            return foldStreaming(allTerms.iterator(), spec.shardSize(facet));
        }
        catch (GroupScanExecutor.UnsupportedIndexException e)
        {
            // Defensive per-segment re-validation (see SegmentTermCountIterator): a segment whose searcher is not
            // the expected inverted-index searcher means the bucket column's index was replaced by a concurrent
            // DDL race. Ship as a marker row so the coordinator renders the clear validation error.
            markerOut[0] = GroupScanExecutor.MARKER_UNSUPPORTED_INDEX;
            return null;
        }
        finally
        {
            FileUtils.closeQuietly(sources);
        }
    }

    /**
     * Folds a stream of {@code (term, count)} partials (in ascending term order, counts final and > 0) into the
     * per-facet result: bounded top-{@code shardSize} heap, scan total, global min/max terms and truncation error
     * bound. The heap ranks buckets by descending count, breaking ties towards the smaller key, so its weakest
     * element (smallest count, then largest key) is evicted first.
     */
    private static FacetResult foldStreaming(Iterator<TermCount> terms, int shardSize)
    {
        FacetResult result = new FacetResult();
        PriorityQueue<TermCount> heap = new PriorityQueue<>(WEAKEST_FIRST);
        while (terms.hasNext())
        {
            TermCount term = terms.next();
            result.total += term.count;
            if (result.min == null)
                result.min = term.term;
            result.max = term.term;

            if (heap.size() < shardSize)
            {
                heap.add(term);
            }
            else
            {
                TermCount weakest = heap.peek();
                result.truncated = true;
                if (WEAKEST_FIRST.compare(term, weakest) > 0)
                {
                    heap.poll();
                    heap.add(term);
                }
            }
        }
        if (result.truncated && !heap.isEmpty())
            result.errorBound = heap.peek().count;
        result.buckets.addAll(heap);
        result.buckets.sort((a, b) -> ByteBufferUtil.compareUnsigned(a.term, b.term));
        return result;
    }

    /** Orders bucket candidates weakest first: ascending count, then descending key (ties break to smaller keys). */
    private static final Comparator<TermCount> WEAKEST_FIRST =
        Comparator.<TermCount>comparingLong(tc -> tc.count)
                  .thenComparing((a, b) -> ByteBufferUtil.compareUnsigned(b.term, a.term));

    /** The per-facet scan result. */
    private static final class FacetResult
    {
        final List<TermCount> buckets = new ArrayList<>();
        long total;
        ByteBuffer min;
        ByteBuffer max;
        boolean truncated;
        long errorBound;
    }

    /**
     * Encodes the per-facet results as synthetic partitions (one per partial row), in partition key order, plus a
     * Stage-1-style marker row when marker/tripwire bits were raised.
     */
    private static UnfilteredPartitionIterator buildPartitions(ReadCommand command,
                                                               AggregationSpecification.Facets spec,
                                                               List<FacetResult> results,
                                                               long riskBits)
    {
        TableMetadata metadata = command.metadata();
        ColumnMetadata sourceColumn = spec.columns().get(0);
        ColumnMetadata ordinalColumn = ColumnMetadata.syntheticFacetOrdinalColumn(sourceColumn, Int32Type.instance);
        ColumnMetadata countColumn = ColumnMetadata.syntheticGroupCountColumn(sourceColumn, LongType.instance);
        ColumnMetadata keyColumn = ColumnMetadata.syntheticFacetKeyColumn(sourceColumn, LongType.instance);

        RegularAndStaticColumns columns = RegularAndStaticColumns.of(ordinalColumn)
                                                                 .mergeTo(RegularAndStaticColumns.of(countColumn));
        boolean hasNumericFacet = false;
        for (int facet = 0; facet < spec.columns().size(); facet++)
        {
            if (spec.isTerms(facet))
                columns = columns.mergeTo(RegularAndStaticColumns.of(spec.columns().get(facet)));
            else
                hasNumericFacet = true;
        }
        if (hasNumericFacet)
            columns = columns.mergeTo(RegularAndStaticColumns.of(keyColumn));

        Clustering<?> clustering;
        int clusteringSize = metadata.comparator.size();
        if (clusteringSize == 0)
        {
            clustering = Clustering.EMPTY;
        }
        else
        {
            ByteBuffer[] values = new ByteBuffer[clusteringSize];
            Arrays.fill(values, ByteBufferUtil.EMPTY_BYTE_BUFFER);
            clustering = Clustering.make(values);
        }

        long scanId = ThreadLocalRandom.current().nextLong();
        TreeMap<DecoratedKey, Row> partitions = new TreeMap<>();
        int nextKey = 0;

        for (int facet = 0; facet < results.size(); facet++)
        {
            FacetResult result = results.get(facet);
            // Terms facets ship their (variable-length text) bucket key in the bucket column itself; numeric
            // bucket facets ship the 8-byte bucket id in the synthetic key column (the bucket column's fixed
            // value length may differ from 8, so its cells cannot carry the id)
            ColumnMetadata bucketColumn = spec.isTerms(facet) ? spec.columns().get(facet) : keyColumn;

            for (TermCount bucket : result.buckets)
            {
                Row.Builder builder = newRow(clustering, ordinalColumn, facet * KINDS_PER_FACET + KIND_BUCKET);
                builder.addCell(BufferCell.live(bucketColumn, 0L, bucket.term));
                builder.addCell(BufferCell.live(countColumn, 0L, LongType.instance.decompose(bucket.count)));
                partitions.put(GroupScanExecutor.fabricateKey(metadata, scanId, nextKey++), builder.build());
            }

            Row.Builder total = newRow(clustering, ordinalColumn, facet * KINDS_PER_FACET + KIND_TOTAL);
            total.addCell(BufferCell.live(countColumn, 0L, LongType.instance.decompose(result.total)));
            partitions.put(GroupScanExecutor.fabricateKey(metadata, scanId, nextKey++), total.build());

            if (result.min != null)
            {
                Row.Builder min = newRow(clustering, ordinalColumn, facet * KINDS_PER_FACET + KIND_MIN);
                min.addCell(BufferCell.live(bucketColumn, 0L, result.min));
                partitions.put(GroupScanExecutor.fabricateKey(metadata, scanId, nextKey++), min.build());

                Row.Builder max = newRow(clustering, ordinalColumn, facet * KINDS_PER_FACET + KIND_MAX);
                max.addCell(BufferCell.live(bucketColumn, 0L, result.max));
                partitions.put(GroupScanExecutor.fabricateKey(metadata, scanId, nextKey++), max.build());
            }

            if (result.truncated)
            {
                Row.Builder bound = newRow(clustering, ordinalColumn, facet * KINDS_PER_FACET + KIND_ERROR_BOUND);
                bound.addCell(BufferCell.live(countColumn, 0L, LongType.instance.decompose(result.errorBound)));
                partitions.put(GroupScanExecutor.fabricateKey(metadata, scanId, nextKey++), bound.build());
            }
        }

        if (riskBits != 0)
        {
            // Stage-1-style marker row: no facet ordinal cell, marker/risk bits in the count column
            Row.Builder marker = BTreeRow.unsortedBuilder();
            marker.newRow(clustering);
            marker.addCell(BufferCell.live(countColumn, 0L, LongType.instance.decompose(riskBits)));
            partitions.put(GroupScanExecutor.fabricateKey(metadata, scanId, nextKey), marker.build());
        }

        return new GroupScanExecutor.PartialGroupsIterator(metadata, columns, partitions);
    }

    private static Row.Builder newRow(Clustering<?> clustering, ColumnMetadata ordinalColumn, int ordinalValue)
    {
        Row.Builder builder = BTreeRow.unsortedBuilder();
        builder.newRow(clustering);
        builder.addCell(BufferCell.live(ordinalColumn, 0L, Int32Type.instance.decompose(ordinalValue)));
        return builder;
    }
}
