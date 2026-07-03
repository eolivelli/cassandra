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

package org.apache.cassandra.cql3.facets;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import com.google.common.collect.ImmutableList;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.ColumnSpecification;
import org.apache.cassandra.cql3.ResultSet;
import org.apache.cassandra.cql3.selection.Selectable;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.sai.aggregation.AggregationOptions;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;

import static org.apache.cassandra.cql3.statements.RequestValidations.checkFalse;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkTrue;
import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

/**
 * The prepared, coordinator-side plan of a facet-bearing {@code SELECT}: the list of {@link FacetSpec}s, how the
 * plain selection aggregates map onto the implicit "root" facet row, and the memory-safety/staleness options.
 * <p>
 * <b>Result shape</b> (see {@code docs/sai-parity/aggregations.md} 2.1): the statement returns only facet rows, in
 * a single result set:
 * <ul>
 *   <li>{@code facet text}: the facet name discriminator; the implicit root facet row uses the empty string;</li>
 *   <li>{@code key text}: the bucket key ({@code null} for the root row);</li>
 *   <li>{@code count bigint}: the bucket row count (always present: the terms ranking needs it anyway);</li>
 *   <li>{@code min text}/{@code max text}: only present when some facet (or the root selection) requests
 *   {@code min}/{@code max}; {@code null} on rows of facets that do not request them.</li>
 * </ul>
 * The root row comes first, then one block per facet in declaration order; within a facet, buckets are ordered by
 * descending count with ascending key as the deterministic tie-break.
 * <p>
 * The root facet aggregates are computed from the first facet's index scan (its total row count and, for
 * {@code min(col)}/{@code max(col)} over any faceted column, that facet's global term bounds). Because rows with a
 * {@code null} value in the first facet's bucket column have no index entry, the root {@code count(*)} counts the
 * rows with a non-null value in that column; this Stage-1-inherited caveat is documented in the tests.
 */
public class FacetQueryPlan
{
    public static final String ROOT_FACET_NAME = "";

    public static final String UNSUPPORTED_SELECTION_ERROR =
        "A SELECT with FACET clauses only supports plain aggregates over the faceted columns in its selection " +
        "(they become the implicit root facet row): count(*), min(<faceted column>) and max(<faceted column>); " +
        "'%s' is not supported";
    public static final String DUPLICATE_NAME_ERROR = "Duplicate facet name '%s'";
    public static final String DUPLICATE_ROOT_AGGREGATE_ERROR =
        "A SELECT with FACET clauses supports at most one %s aggregate in its selection (the result set renders a " +
        "single root facet row); remove the duplicate '%s'";
    public static final String MAX_BUCKETS_PREPARE_ERROR =
        "The FACET clauses of this query may produce up to %d buckets per replica (the sum of the per-facet " +
        "shard_size = N * 1.5 + 10 over-fetches), more than allowed by max_buckets = %d; lower the facet sizes or " +
        "raise the aggregation_options max_buckets";
    public static final String MODE_OPTION_ERROR =
        "aggregation_options mode does not apply to FACET queries (facets are always computed from the index)";
    public static final String MAX_GROUPS_OPTION_ERROR =
        "aggregation_options max_groups does not apply to FACET queries; use max_buckets";
    public static final String MAX_CONFLICT_ROWS_STALENESS_ERROR =
        "aggregation_options max_conflict_rows only applies to FACET queries with staleness 'exact'";

    /** How a selectable of the plain selection is rendered on the root facet row. */
    public enum RootOutput
    {
        COUNT, MIN, MAX
    }

    private final ImmutableList<FacetSpec> facets;

    /**
     * The ordinal of the facet whose scan total provides the root {@code count} value: 0 for {@code count(*)}
     * (the first facet's scan), or the facet of {@code col} for a {@code count(col)} selection.
     */
    private final int rootCountFacet;

    /** The ordinal of the facet whose scan provides the root {@code min} value, or -1. */
    private final int rootMinFacet;

    /** The ordinal of the facet whose scan provides the root {@code max} value, or -1. */
    private final int rootMaxFacet;

    private final boolean exactStaleness;
    private final int maxBuckets;
    private final int maxConflictRows;

    private FacetQueryPlan(List<FacetSpec> facets,
                           int rootCountFacet,
                           int rootMinFacet,
                           int rootMaxFacet,
                           boolean exactStaleness,
                           int maxBuckets,
                           int maxConflictRows)
    {
        this.facets = ImmutableList.copyOf(facets);
        this.rootCountFacet = rootCountFacet;
        this.rootMinFacet = rootMinFacet;
        this.rootMaxFacet = rootMaxFacet;
        this.exactStaleness = exactStaleness;
        this.maxBuckets = maxBuckets;
        this.maxConflictRows = maxConflictRows;
    }

    /**
     * Prepares and validates the facet clauses and the plain selection of a facet-bearing {@code SELECT}.
     *
     * @param rawFacets the raw {@code FACET} clauses, non-empty
     * @param selectables the prepared plain selection (must be pure aggregates, becoming the root facet row)
     * @param options the parsed {@code aggregation_options}, or {@code null}
     */
    public static FacetQueryPlan prepare(TableMetadata table,
                                         IndexRegistry indexRegistry,
                                         IndexHints indexHints,
                                         List<FacetSpec.Raw> rawFacets,
                                         List<Selectable> selectables,
                                         AggregationOptions options)
    {
        if (options != null)
        {
            checkFalse(options.modeSpecified, MODE_OPTION_ERROR);
            checkFalse(options.maxGroupsSpecified, MAX_GROUPS_OPTION_ERROR);
            checkFalse(options.maxConflictRowsSpecified && options.staleness != AggregationOptions.Staleness.EXACT,
                       MAX_CONFLICT_ROWS_STALENESS_ERROR);
        }
        boolean exactStaleness = options == null || options.staleness == AggregationOptions.Staleness.EXACT;
        int maxBuckets = options == null ? AggregationOptions.DEFAULT_MAX_BUCKETS : options.maxBuckets;
        int maxConflictRows = options == null ? AggregationOptions.DEFAULT_MAX_CONFLICT_ROWS : options.maxConflictRows;

        List<FacetSpec> facets = new ArrayList<>(rawFacets.size());
        Set<String> names = new HashSet<>();
        long shardSizeSum = 0;
        for (FacetSpec.Raw raw : rawFacets)
        {
            FacetSpec spec = raw.prepare(table, indexRegistry, indexHints);
            checkTrue(names.add(spec.name), DUPLICATE_NAME_ERROR, spec.name);
            shardSizeSum += spec.knownBucketCount();
            facets.add(spec);
        }

        // The bucket budget is enforced replica-side and in the final reduce; a query whose statically-known bucket
        // needs (terms shard_size over-fetches plus range bound counts; histogram bucket counts are data-dependent
        // and validated replica-side against segment min/max metadata) may exceed it is rejected upfront.
        if (shardSizeSum > maxBuckets)
            throw invalidRequest(MAX_BUCKETS_PREPARE_ERROR, shardSizeSum, maxBuckets);

        // The plain selection becomes the implicit root facet row: count(*) is the first facet's scan total,
        // min/max over any faceted column come from that facet's global term bounds (both computed by the same
        // index pass that computes the buckets).
        checkFalse(selectables.isEmpty(), UNSUPPORTED_SELECTION_ERROR, "*");
        int rootCountFacet = 0;
        int rootMinFacet = -1;
        int rootMaxFacet = -1;
        // The result set renders a single root facet row, so a second count-bearing/min/max selectable would
        // silently shadow the first: reject duplicates instead.
        boolean countSeen = false;
        for (Selectable selectable : selectables)
        {
            if (FacetSpec.isCountRows(selectable))
            {
                // count(*) is the first facet's scan total, always shipped/rendered
                checkFalse(countSeen, DUPLICATE_ROOT_AGGREGATE_ERROR, "count", selectable);
                countSeen = true;
                continue;
            }
            int countFacet = facetForColumn(facets, FacetSpec.singleColumnAggregate(selectable, "count"), false);
            // Root min/max come from a terms facet's global term bounds; numeric facet scans do not ship them
            // (their raw min/max terms would not render in the text-typed result columns), so min/max over a
            // column that is only histogram/range-faceted is rejected like any other unsupported selection.
            int minFacet = facetForColumn(facets, FacetSpec.singleColumnAggregate(selectable, "min"), true);
            int maxFacet = facetForColumn(facets, FacetSpec.singleColumnAggregate(selectable, "max"), true);
            if (countFacet >= 0)
            {
                checkFalse(countSeen, DUPLICATE_ROOT_AGGREGATE_ERROR, "count", selectable);
                countSeen = true;
                rootCountFacet = countFacet;
            }
            else if (minFacet >= 0)
            {
                checkFalse(rootMinFacet >= 0, DUPLICATE_ROOT_AGGREGATE_ERROR, "min", selectable);
                rootMinFacet = minFacet;
            }
            else if (maxFacet >= 0)
            {
                checkFalse(rootMaxFacet >= 0, DUPLICATE_ROOT_AGGREGATE_ERROR, "max", selectable);
                rootMaxFacet = maxFacet;
            }
            else
                throw invalidRequest(UNSUPPORTED_SELECTION_ERROR, selectable);
        }

        return new FacetQueryPlan(facets, rootCountFacet, rootMinFacet, rootMaxFacet, exactStaleness, maxBuckets,
                                  maxConflictRows);
    }

    private static int facetForColumn(List<FacetSpec> facets, ColumnMetadata column, boolean termsOnly)
    {
        if (column == null)
            return -1;
        for (int i = 0; i < facets.size(); i++)
        {
            if (facets.get(i).bucketColumn.equals(column) && (!termsOnly || facets.get(i).isTerms()))
                return i;
        }
        return -1;
    }

    public List<FacetSpec> facets()
    {
        return facets;
    }

    public FacetSpec facet(int ordinal)
    {
        return facets.get(ordinal);
    }

    public int rootCountFacet()
    {
        return rootCountFacet;
    }

    public int rootMinFacet()
    {
        return rootMinFacet;
    }

    public int rootMaxFacet()
    {
        return rootMaxFacet;
    }

    public boolean exactStaleness()
    {
        return exactStaleness;
    }

    public int maxBuckets()
    {
        return maxBuckets;
    }

    public int maxConflictRows()
    {
        return maxConflictRows;
    }

    /** Whether the result set has a {@code min} column. */
    public boolean hasMin()
    {
        return rootMinFacet >= 0 || facets.stream().anyMatch(f -> f.minMetric);
    }

    /** Whether the result set has a {@code max} column. */
    public boolean hasMax()
    {
        return rootMaxFacet >= 0 || facets.stream().anyMatch(f -> f.maxMetric);
    }

    /** The bucket columns of the facets, in facet ordinal order (may contain duplicates). */
    public List<ColumnMetadata> bucketColumns()
    {
        List<ColumnMetadata> columns = new ArrayList<>(facets.size());
        for (FacetSpec facet : facets)
            columns.add(facet.bucketColumn);
        return columns;
    }

    /** The documented facet result set shape: {@code facet, key, count[, min][, max]}. */
    public ResultSet.ResultMetadata resultMetadata(TableMetadata table)
    {
        List<ColumnSpecification> columns = new ArrayList<>(5);
        columns.add(resultColumn(table, "facet", false));
        columns.add(resultColumn(table, "key", false));
        columns.add(resultColumn(table, "count", true));
        if (hasMin())
            columns.add(resultColumn(table, "min", false));
        if (hasMax())
            columns.add(resultColumn(table, "max", false));
        return new ResultSet.ResultMetadata(columns);
    }

    private static ColumnSpecification resultColumn(TableMetadata table, String name, boolean isCount)
    {
        return new ColumnSpecification(table.keyspace, table.name,
                                       new ColumnIdentifier(name, false),
                                       isCount ? LongType.instance : UTF8Type.instance);
    }
}
