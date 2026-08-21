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

package org.apache.cassandra.cql3.facets;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.cql3.ResultSet;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.index.sai.aggregation.GroupScanExecutor;
import org.apache.cassandra.index.sai.aggregation.facets.FacetScanExecutor;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

/**
 * Coordinator-side final reduce of a facet query (mirrors {@code SelectStatement#processPushdownAggregation} for
 * Stage 1 pushdown): consumes the synthetic partial rows shipped by the per-range replica scans (see
 * {@link FacetScanExecutor} for the encoding), merges the partial buckets of each facet by bucket key across
 * ranges, resolves the true top-N per facet after the merge, and renders the documented facet result shape
 * ({@code facet, key, count[, min][, max]}; see {@link FacetQueryPlan}).
 * <p>
 * <b>Top-N error bound</b>: each range's scan keeps only its top {@code shard_size = N * 1.5 + 10} buckets. Within
 * one scan the top-N is exact (the scan k-way merges all sstable segments and memtables of its range before
 * truncating), so on a single-range read (e.g. any single-node query) the reduced top-N is exact. When several
 * ranges contribute and at least one of them truncated its buckets, a merged bucket's count may be under-estimated
 * by at most the sum of the truncating ranges' error bounds (each range's bound is the smallest bucket count it
 * shipped), and a globally-top bucket may be missed if it was below the truncation line of every range; the
 * per-facet {@code doc_count_error_upper_bound} analog aggregated here quantifies both (mirroring OpenSearch
 * semantics). The {@code shard_size} over-fetch keeps this window small; this slice does not expose the bound in
 * the result set, but it is asserted in tests through {@link #errorBound(int)}.
 * <p>
 * The bucket budget ({@code max_buckets}) is enforced again here: the number of distinct merged {@code (facet,
 * bucket)} pairs across all ranges may exceed what any single replica scan saw.
 */
public class FacetReducer
{
    public static final String MAX_BUCKETS_EXCEEDED_ERROR =
        "FACET query exceeded the maximum number of buckets (max_buckets = %d); lower the facet sizes or raise " +
        "the aggregation_options max_buckets";
    public static final String MAX_CONFLICT_ROWS_EXCEEDED_ERROR =
        "FACET query with staleness 'exact' had to verify more than max_conflict_rows = %d possibly-stale rows " +
        "per facet; raise max_conflict_rows or use staleness 'assume_immutable' if the data is append-only";

    private final FacetQueryPlan plan;
    private final FacetState[] states;
    private long riskBits;
    private long totalBuckets;

    /** The merged state of one facet across ranges. */
    private static final class FacetState
    {
        /** Merged buckets by key (ascending unsigned key order; the raw term bytes are also the text type order). */
        final TreeMap<ByteBuffer, long[]> buckets = new TreeMap<>(ByteBufferUtil::compareUnsigned);
        long total;
        ByteBuffer min;
        ByteBuffer max;
        long errorBound;
    }

    public FacetReducer(FacetQueryPlan plan)
    {
        this.plan = plan;
        this.states = new FacetState[plan.facets().size()];
        for (int i = 0; i < states.length; i++)
            states[i] = new FacetState();
    }

    /**
     * Reduces the synthetic partial rows of the given response partitions and renders the facet result set.
     */
    public static ResultSet reduce(PartitionIterator partitions, FacetQueryPlan plan, TableMetadata table)
    {
        FacetReducer reducer = new FacetReducer(plan);

        // The synthetic columns are derived from the first facet's bucket column, matching the replica encoding
        ColumnMetadata sourceColumn = plan.facet(0).bucketColumn;
        ColumnMetadata ordinalColumn = ColumnMetadata.syntheticFacetOrdinalColumn(sourceColumn, Int32Type.instance);
        ColumnMetadata countColumn = ColumnMetadata.syntheticGroupCountColumn(sourceColumn, LongType.instance);
        ColumnMetadata facetKeyColumn = ColumnMetadata.syntheticFacetKeyColumn(sourceColumn, LongType.instance);

        while (partitions.hasNext())
        {
            try (RowIterator partition = partitions.next())
            {
                while (partition.hasNext())
                {
                    Row row = partition.next();
                    Cell<?> ordinalCell = row.getCell(ordinalColumn);
                    Cell<?> countCell = row.getCell(countColumn);
                    long count = countCell == null ? 0 : LongType.instance.compose(countCell.buffer());

                    // A row without a facet ordinal is a Stage-1-style marker row carrying marker/tripwire bits
                    if (ordinalCell == null)
                    {
                        reducer.accumulateMarker(count);
                        continue;
                    }

                    int ordinalValue = Int32Type.instance.compose(ordinalCell.buffer());
                    int facet = ordinalValue / FacetScanExecutor.KINDS_PER_FACET;
                    // Terms facets carry the bucket key in the bucket column itself; numeric bucket facets carry
                    // the 8-byte bucket id in the synthetic facet key column (see FacetScanExecutor#buildPartitions)
                    Cell<?> keyCell = row.getCell(plan.facet(facet).isTerms() ? plan.facet(facet).bucketColumn
                                                                              : facetKeyColumn);
                    reducer.accumulate(ordinalValue, keyCell == null ? null : keyCell.buffer(), count);
                }
            }
        }

        return reducer.result(table);
    }

    /** Accumulates the marker/tripwire bits of a marker row. */
    @VisibleForTesting
    public void accumulateMarker(long markerBits)
    {
        riskBits |= markerBits;
    }

    /**
     * Accumulates one partial row.
     *
     * @param ordinalValue the synthetic facet ordinal value ({@code facet * 8 + kind})
     * @param key the bucket key (bucket/min/max partials), or {@code null}
     * @param count the partial count (bucket/total/error-bound partials)
     */
    public static final String INVALID_PARTIAL_ERROR =
        "Invalid facet partial in a replica response (facet ordinal %d, key %s): likely a version-skewed " +
        "replica; retry once the cluster is fully upgraded";

    @VisibleForTesting
    public void accumulate(int ordinalValue, ByteBuffer key, long count)
    {
        // Replica-supplied values: range-check the facet ordinal and require a key for the key-bearing kinds
        // before indexing local state, the same version-skew posture as rejectUnknownMarkerBits — a malformed
        // partial must surface as a clear invalid-response error, not an IndexOutOfBounds/NPE server error.
        int facet = ordinalValue / FacetScanExecutor.KINDS_PER_FACET;
        int kind = ordinalValue % FacetScanExecutor.KINDS_PER_FACET;
        if (ordinalValue < 0 || facet >= states.length)
            throw invalidRequest(INVALID_PARTIAL_ERROR, ordinalValue, "-");
        if (key == null && (kind == FacetScanExecutor.KIND_BUCKET
                            || kind == FacetScanExecutor.KIND_MIN
                            || kind == FacetScanExecutor.KIND_MAX))
            throw invalidRequest(INVALID_PARTIAL_ERROR, ordinalValue, "null");
        FacetState state = states[facet];
        switch (kind)
        {
            case FacetScanExecutor.KIND_BUCKET:
                long[] bucket = state.buckets.get(key);
                if (bucket == null)
                {
                    state.buckets.put(key, new long[]{ count });
                    if (++totalBuckets > plan.maxBuckets())
                        throw invalidRequest(MAX_BUCKETS_EXCEEDED_ERROR, plan.maxBuckets());
                }
                else
                {
                    bucket[0] += count;
                }
                break;
            case FacetScanExecutor.KIND_TOTAL:
                state.total += count;
                break;
            case FacetScanExecutor.KIND_MIN:
                if (state.min == null || ByteBufferUtil.compareUnsigned(key, state.min) < 0)
                    state.min = key;
                break;
            case FacetScanExecutor.KIND_MAX:
                if (state.max == null || ByteBufferUtil.compareUnsigned(key, state.max) > 0)
                    state.max = key;
                break;
            case FacetScanExecutor.KIND_ERROR_BOUND:
                state.errorBound += count;
                break;
            default:
                throw invalidRequest(INVALID_PARTIAL_ERROR, ordinalValue, key == null ? "null" : "present");
        }
    }

    /**
     * The upper bound on the count under-estimation (and on the count of any missed bucket) of the given facet's
     * reduced top-N, the {@code doc_count_error_upper_bound} analog: the sum of the per-range truncation bounds.
     * Zero when no contributing range truncated its buckets, i.e. the top-N is exact.
     */
    @VisibleForTesting
    public long errorBound(int facet)
    {
        return states[facet].errorBound;
    }

    /** Renders the final result set: the root facet row first, then each facet's top-N block. */
    public ResultSet result(TableMetadata table)
    {
        if ((riskBits & FacetScanExecutor.MARKER_MAX_BUCKETS_EXCEEDED) != 0)
            throw invalidRequest(MAX_BUCKETS_EXCEEDED_ERROR, plan.maxBuckets());
        if ((riskBits & GroupScanExecutor.MARKER_MAX_CONFLICT_ROWS_EXCEEDED) != 0)
            throw invalidRequest(MAX_CONFLICT_ROWS_EXCEEDED_ERROR, plan.maxConflictRows());
        if ((riskBits & GroupScanExecutor.MARKER_UNSUPPORTED_INDEX) != 0)
            throw invalidRequest(FacetScanExecutor.UNSUPPORTED_INDEX_ERROR);

        // Version-skew guard: a marker bit this coordinator does not know how to interpret may flag a condition
        // that invalidates the shipped partials (the known abort markers above ship no buckets at all); silently
        // discarding it could surface a partial or empty result as if it were complete.
        GroupScanExecutor.rejectUnknownMarkerBits(riskBits, FacetScanExecutor.KNOWN_MARKER_BITS);

        String tripwireWarning = GroupScanExecutor.tripwireWarning(riskBits);
        if (tripwireWarning != null)
            ClientWarn.instance.warn(tripwireWarning);

        boolean hasMin = plan.hasMin();
        boolean hasMax = plan.hasMax();
        List<List<ByteBuffer>> rows = new ArrayList<>();

        // The implicit root facet row: the plain selection aggregates
        List<ByteBuffer> root = new ArrayList<>();
        root.add(ByteBufferUtil.bytes(FacetQueryPlan.ROOT_FACET_NAME));
        root.add(null);
        root.add(LongType.instance.decompose(states[plan.rootCountFacet()].total));
        if (hasMin)
            root.add(plan.rootMinFacet() >= 0 ? states[plan.rootMinFacet()].min : null);
        if (hasMax)
            root.add(plan.rootMaxFacet() >= 0 ? states[plan.rootMaxFacet()].max : null);
        rows.add(root);

        // One block per facet, in declaration order. Terms facets render the true top-N after the merge, ranked by
        // descending count with ascending key (the text type order of the raw bytes) as the deterministic
        // tie-break. Numeric bucket facets (histogram/range) render every merged non-empty bucket in ascending
        // key order (the documented difference from the terms count-desc ranking; there is no top-N, the bucket
        // count is bounded by max_buckets), with the bucket lower bound rendered as the text key.
        for (int facet = 0; facet < states.length; facet++)
        {
            FacetSpec spec = plan.facet(facet);
            FacetState state = states[facet];

            if (!spec.isTerms())
            {
                for (Map.Entry<ByteBuffer, long[]> bucket : state.buckets.entrySet()) // unsigned asc = bucket id asc
                {
                    List<ByteBuffer> bucketRow = new ArrayList<>();
                    bucketRow.add(ByteBufferUtil.bytes(spec.name));
                    bucketRow.add(ByteBufferUtil.bytes(spec.renderBucketKey(bucket.getKey())));
                    bucketRow.add(LongType.instance.decompose(bucket.getValue()[0]));
                    if (hasMin)
                        bucketRow.add(null);
                    if (hasMax)
                        bucketRow.add(null);
                    rows.add(bucketRow);
                }
                continue;
            }

            List<Map.Entry<ByteBuffer, long[]>> ranked = new ArrayList<>(state.buckets.entrySet());
            // The map iterates in ascending key order, so a stable sort by descending count alone realizes the
            // documented (count desc, key asc) order
            ranked.sort((a, b) -> Long.compare(b.getValue()[0], a.getValue()[0]));

            for (int i = 0; i < Math.min(spec.size, ranked.size()); i++)
            {
                Map.Entry<ByteBuffer, long[]> bucket = ranked.get(i);
                List<ByteBuffer> bucketRow = new ArrayList<>();
                bucketRow.add(ByteBufferUtil.bytes(spec.name));
                bucketRow.add(bucket.getKey());
                bucketRow.add(LongType.instance.decompose(bucket.getValue()[0]));
                if (hasMin)
                    bucketRow.add(spec.minMetric ? bucket.getKey() : null);
                if (hasMax)
                    bucketRow.add(spec.maxMetric ? bucket.getKey() : null);
                rows.add(bucketRow);
            }
        }

        return new ResultSet(plan.resultMetadata(table), rows);
    }
}
