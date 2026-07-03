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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.functions.AggregateFcts;
import org.apache.cassandra.cql3.functions.FunctionName;
import org.apache.cassandra.cql3.restrictions.SingleColumnRestriction;
import org.apache.cassandra.cql3.restrictions.SingleRestriction;
import org.apache.cassandra.cql3.selection.Selectable;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.sai.aggregation.facets.NumericFacetFunction;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;

import static org.apache.cassandra.cql3.statements.RequestValidations.checkNotNull;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkTrue;
import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

/**
 * A single prepared {@code FACET <name> AS <function>(<args>) AGGREGATE (<metrics>)} clause of a {@code SELECT}
 * statement (see {@code docs/sai-parity/aggregations.md}, Stage 2).
 * <p>
 * The supported bucketing functions:
 * <ul>
 *   <li>{@code terms(column, N)} (slice 1): the top {@code N} distinct values of a SAI-indexed literal
 *   ({@code text}/{@code ascii}, non-analyzed) column, ranked by descending row count with ascending bucket key as
 *   the deterministic tie-break. Per-replica scans over-fetch {@code shard_size = N * 1.5 + 10} buckets (the
 *   OpenSearch heuristic) so the coordinator's final reduce can resolve the true top N across token ranges; see
 *   {@code FacetReducer} for the residual error bound.</li>
 *   <li>{@code histogram(column, interval)} (this slice): fixed-width buckets
 *   {@code [floor(v/interval)*interval, ...)} over a SAI kd-tree indexed numeric column ({@code int}, {@code
 *   bigint}, {@code timestamp} — integer intervals; {@code float}, {@code double} — decimal intervals). Empty
 *   buckets are omitted and all non-empty buckets are returned in ascending key order, bounded by
 *   {@code max_buckets}; see {@link NumericFacetFunction} for the pinned bucket semantics (negative values floor
 *   towards -infinity).</li>
 *   <li>{@code range(column, b0, b1, ..., bn)} (this slice): {@code n+1} half-open buckets
 *   {@code [b0,b1), ..., [bn, +inf)} over the same numeric column types — consecutive strictly-increasing bounds
 *   plus an unbounded last bucket keyed by its lower bound. Values below {@code b0} fall in no bucket; empty
 *   buckets are omitted; buckets are returned in ascending key order.</li>
 * </ul>
 * The supported per-facet metrics are {@code count(*)}/{@code count(<bucket column>)} (always computed) for every
 * function, plus {@code min(<bucket column>)}/{@code max(<bucket column>)} for terms facets only (free: within a
 * terms bucket both are the bucket key itself). Metrics over other columns ({@code sum}/{@code avg}/...) belong to
 * later slices and are rejected with a clear error.
 */
public class FacetSpec
{
    public static final String UNKNOWN_FUNCTION_ERROR =
        "Unknown facet function '%s' in FACET %s; supported facet functions are: terms(<column>, <N>), " +
        "histogram(<column>, <interval>) and range(<column>, <b0>, <b1>, ...)";
    public static final String TERMS_ARGS_ERROR =
        "FACET %s: terms takes exactly two arguments: terms(<column>, <N>)";
    public static final String TERMS_SIZE_ERROR =
        "FACET %s: the terms bucket count must be a positive integer, got '%s'";
    public static final String UNKNOWN_COLUMN_ERROR =
        "FACET %s: undefined column name %s";
    public static final String NON_REGULAR_COLUMN_ERROR =
        "FACET %s: facets are only supported on regular (non-primary-key, non-static) columns, got %s";
    public static final String UNSUPPORTED_TYPE_ERROR =
        "FACET %s: terms facets are only supported on text/ascii columns in this version, got %s of type %s";
    public static final String MISSING_INDEX_ERROR =
        "FACET %s: column %s must have a non-analyzed literal SAI index supporting ordered scans";
    public static final String MISSING_NUMERIC_INDEX_ERROR =
        "FACET %s: column %s must have a numeric SAI index";
    public static final String NUMERIC_FUNCTION_ARGS_ERROR =
        "FACET %s: %s takes a column followed by numeric literals";
    public static final String UNSUPPORTED_AGGREGATE_ERROR =
        "FACET %s: unsupported aggregate '%s'; supported facet aggregates are count(*), count(<bucket column>), " +
        "min(<bucket column>) and max(<bucket column>)";
    public static final String UNSUPPORTED_NUMERIC_AGGREGATE_ERROR =
        "FACET %s: unsupported aggregate '%s'; histogram/range facets support only count(*) and " +
        "count(<bucket column>)";

    /** The user-provided facet name (the value of the {@code facet} discriminator column of its result rows). */
    public final String name;

    /** The SAI-indexed column whose values are bucketed. */
    public final ColumnMetadata bucketColumn;

    /** The number of top buckets to return ({@code N} in {@code terms(col, N)}); 0 for numeric bucket facets. */
    public final int size;

    /**
     * The number of top buckets each replica terms scan keeps and ships, {@code N * 1.5 + 10} (the OpenSearch
     * {@code shard_size} heuristic): over-fetching narrows the error window of the coordinator's final top-N
     * resolution when a token range holds more distinct values than {@code shard_size}. 0 for numeric bucket
     * facets, which ship every non-empty bucket (bounded by {@code max_buckets}).
     */
    public final int shardSize;

    /** Whether the facet result rows include the {@code min} metric (terms facets: the bucket key itself). */
    public final boolean minMetric;

    /** Whether the facet result rows include the {@code max} metric (terms facets: the bucket key itself). */
    public final boolean maxMetric;

    /** The numeric bucketing function ({@code histogram}/{@code range}), or {@code null} for terms facets. */
    public final NumericFacetFunction bucketFunction;

    /** The literal bucket arguments of the numeric functions, shipped to the replicas; empty for terms facets. */
    public final List<String> bucketArgs;

    private FacetSpec(String name, ColumnMetadata bucketColumn, int size, boolean minMetric, boolean maxMetric)
    {
        this.name = name;
        this.bucketColumn = bucketColumn;
        this.size = size;
        this.shardSize = shardSize(size);
        this.minMetric = minMetric;
        this.maxMetric = maxMetric;
        this.bucketFunction = null;
        this.bucketArgs = Collections.emptyList();
    }

    private FacetSpec(String name, ColumnMetadata bucketColumn, NumericFacetFunction bucketFunction, List<String> bucketArgs)
    {
        this.name = name;
        this.bucketColumn = bucketColumn;
        this.size = 0;
        this.shardSize = 0;
        this.minMetric = false;
        this.maxMetric = false;
        this.bucketFunction = bucketFunction;
        this.bucketArgs = bucketArgs;
    }

    /** Whether this is a terms facet (slice 1) as opposed to a numeric bucket facet (histogram/range). */
    public boolean isTerms()
    {
        return bucketFunction == null;
    }

    /**
     * The wire code of the facet function for the {@code AggregationSpecification.Facets} serialization:
     * 0 for terms, else {@link NumericFacetFunction.Kind#code()}.
     */
    public int functionCode()
    {
        return isTerms() ? 0 : bucketFunction.kind().code();
    }

    /**
     * The number of buckets this facet contributes to the preparation-time {@code max_buckets} validation: the
     * {@code shard_size} over-fetch for terms facets, the (known) bucket count for range facets, and 0 for
     * histograms, whose bucket count is data-dependent and enforced replica-side (predicted from segment min/max
     * metadata before scanning, and counted while scanning).
     */
    public int knownBucketCount()
    {
        if (isTerms())
            return shardSize;
        int fixed = bucketFunction.fixedBucketCount();
        return fixed > 0 ? fixed : 0;
    }

    /**
     * Renders a numeric facet bucket key of the wire transport encoding (see
     * {@code NumericFacetFunction#keyBytes}) as the text value of the {@code key} result column: the bucket lower
     * bound (decimal integer for int/bigint/timestamp — timestamps as epoch milliseconds — and
     * {@code Double.toString} for float/double).
     */
    public String renderBucketKey(ByteBuffer transportKey)
    {
        return bucketFunction.renderKey(NumericFacetFunction.idFromKeyBytes(transportKey));
    }

    /** The per-replica bucket over-fetch for a top-{@code size} terms facet: {@code size * 1.5 + 10}. */
    public static int shardSize(int size)
    {
        return (int) Math.min(Integer.MAX_VALUE, (long) (size * 1.5) + 10);
    }

    /**
     * Checks whether the given prepared selectable is {@code count(*)} (or its alias {@code count(1)}).
     */
    public static boolean isCountRows(Selectable selectable)
    {
        return selectable instanceof Selectable.WithFunction
               && ((Selectable.WithFunction) selectable).function.name().equals(AggregateFcts.countRowsFunction.name())
               && ((Selectable.WithFunction) selectable).args.isEmpty();
    }

    /**
     * If the given prepared selectable is a single-column native {@code count}/{@code min}/{@code max} aggregate,
     * returns its argument column, otherwise {@code null}. {@code functionName} is one of "count", "min", "max".
     */
    public static ColumnMetadata singleColumnAggregate(Selectable selectable, String functionName)
    {
        if (!(selectable instanceof Selectable.WithFunction))
            return null;
        Selectable.WithFunction withFunction = (Selectable.WithFunction) selectable;
        if (!withFunction.function.name().equalsNativeFunction(FunctionName.nativeFunction(functionName)))
            return null;
        if (withFunction.args.size() != 1 || !(withFunction.args.get(0) instanceof ColumnMetadata))
            return null;
        return (ColumnMetadata) withFunction.args.get(0);
    }

    /** A raw (unprepared) argument of a facet function: either a column identifier or a numeric literal. */
    public static class RawArg
    {
        public final ColumnIdentifier column;
        public final String literal;

        private RawArg(ColumnIdentifier column, String literal)
        {
            this.column = column;
            this.literal = literal;
        }

        public static RawArg column(ColumnIdentifier column)
        {
            return new RawArg(column, null);
        }

        public static RawArg literal(String literal)
        {
            return new RawArg(null, literal);
        }
    }

    /** The raw parse tree of a {@code FACET} clause, prepared into a {@link FacetSpec} against the table schema. */
    public static class Raw
    {
        public final ColumnIdentifier name;
        public final ColumnIdentifier function;
        public final List<RawArg> args;
        public final List<Selectable.Raw> aggregates;

        public Raw(ColumnIdentifier name, ColumnIdentifier function, List<RawArg> args, List<Selectable.Raw> aggregates)
        {
            this.name = name;
            this.function = function;
            this.args = args;
            this.aggregates = aggregates;
        }

        public FacetSpec prepare(TableMetadata table, IndexRegistry indexRegistry, IndexHints indexHints)
        {
            String facetName = name.toString();

            // The facet function name is validated here rather than in the grammar, so new facet functions can be
            // added without grammar changes.
            String functionName = function.toString().toLowerCase(Locale.US);
            switch (functionName)
            {
                case "terms":
                    return prepareTerms(table, indexRegistry, indexHints, facetName);
                case "histogram":
                    return prepareNumeric(table, indexRegistry, indexHints, facetName,
                                          NumericFacetFunction.Kind.HISTOGRAM, functionName);
                case "range":
                    return prepareNumeric(table, indexRegistry, indexHints, facetName,
                                          NumericFacetFunction.Kind.RANGE, functionName);
                default:
                    throw invalidRequest(UNKNOWN_FUNCTION_ERROR, function, facetName);
            }
        }

        private FacetSpec prepareTerms(TableMetadata table, IndexRegistry indexRegistry, IndexHints indexHints, String facetName)
        {
            checkTrue(args.size() == 2 && args.get(0).column != null && args.get(1).literal != null,
                      TERMS_ARGS_ERROR, facetName);

            ColumnMetadata column = bucketColumn(table, facetName);

            // Same restrictions as Stage 1 "Mode P": the replica scan enumerates the ordered term dictionary of a
            // literal (trie) index whose terms are the raw value bytes. Restricting to text/ascii additionally
            // guarantees the bucket keys render as the text 'key' result column.
            checkTrue(TypeUtil.isUTF8OrAscii(column.type) && !TypeUtil.isComposite(column.type),
                      UNSUPPORTED_TYPE_ERROR, facetName, column.name, column.type.asCQL3Type());

            checkIndexed(column, indexRegistry, indexHints, MISSING_INDEX_ERROR, facetName);

            int size;
            try
            {
                size = Integer.parseInt(args.get(1).literal);
            }
            catch (NumberFormatException e)
            {
                throw invalidRequest(TERMS_SIZE_ERROR, facetName, args.get(1).literal);
            }
            if (size <= 0)
                throw invalidRequest(TERMS_SIZE_ERROR, facetName, args.get(1).literal);

            boolean minMetric = false;
            boolean maxMetric = false;
            for (Selectable.Raw rawAggregate : aggregates)
            {
                Selectable aggregate = rawAggregate.prepare(table);
                if (isCountRows(aggregate) || column.equals(singleColumnAggregate(aggregate, "count")))
                    continue; // the count metric is always computed (the terms ranking needs it)
                if (column.equals(singleColumnAggregate(aggregate, "min")))
                    minMetric = true;
                else if (column.equals(singleColumnAggregate(aggregate, "max")))
                    maxMetric = true;
                else
                    throw invalidRequest(UNSUPPORTED_AGGREGATE_ERROR, facetName, rawAggregate);
            }

            return new FacetSpec(facetName, column, size, minMetric, maxMetric);
        }

        private FacetSpec prepareNumeric(TableMetadata table,
                                         IndexRegistry indexRegistry,
                                         IndexHints indexHints,
                                         String facetName,
                                         NumericFacetFunction.Kind kind,
                                         String functionName)
        {
            checkTrue(args.size() >= 2 && args.get(0).column != null,
                      NUMERIC_FUNCTION_ARGS_ERROR, facetName, functionName);
            List<String> literals = new ArrayList<>(args.size() - 1);
            for (int i = 1; i < args.size(); i++)
            {
                checkTrue(args.get(i).literal != null, NUMERIC_FUNCTION_ARGS_ERROR, facetName, functionName);
                literals.add(args.get(i).literal);
            }

            ColumnMetadata column = bucketColumn(table, facetName);

            // The replica scan buckets the fixed-width byte-comparable encodings of a kd-tree (numeric) index;
            // the supported types are exactly the ones whose index encoding is lossless and order-preserving.
            if (!NumericFacetFunction.isSupported(column.type))
                throw invalidRequest(NumericFacetFunction.UNSUPPORTED_TYPE_ERROR, facetName, functionName,
                                     column.name, column.type.asCQL3Type());

            checkIndexed(column, indexRegistry, indexHints, MISSING_NUMERIC_INDEX_ERROR, facetName);

            // Validates the interval / range bounds against the column's arithmetic domain
            NumericFacetFunction bucketFunction = NumericFacetFunction.create(facetName, kind, column.type, literals);

            // Numeric bucket facets support only the count metric in this slice (min/max of a bucket are its
            // bounds, but rendering them as extra metric columns is deferred with the other numeric metrics)
            for (Selectable.Raw rawAggregate : aggregates)
            {
                Selectable aggregate = rawAggregate.prepare(table);
                if (isCountRows(aggregate) || column.equals(singleColumnAggregate(aggregate, "count")))
                    continue;
                throw invalidRequest(UNSUPPORTED_NUMERIC_AGGREGATE_ERROR, facetName, rawAggregate);
            }

            return new FacetSpec(facetName, column, bucketFunction, literals);
        }

        private ColumnMetadata bucketColumn(TableMetadata table, String facetName)
        {
            ColumnMetadata column = table.getColumn(args.get(0).column);
            checkNotNull(column, UNKNOWN_COLUMN_ERROR, facetName, args.get(0).column);
            checkTrue(column.isRegular() && !column.isComplex(), NON_REGULAR_COLUMN_ERROR, facetName, column.name);
            return column;
        }

        /**
         * Checks that the column has a SAI index able to produce ordered scans, validated the same way GROUP BY on
         * an indexed column is (an analyzed index does not qualify; numeric kd-tree indexes do).
         */
        private static void checkIndexed(ColumnMetadata column,
                                         IndexRegistry indexRegistry,
                                         IndexHints indexHints,
                                         String error,
                                         String facetName)
        {
            SingleRestriction ordering = new SingleColumnRestriction.OrderRestriction(column, Operator.ORDER_BY_ASC);
            checkTrue(ordering.hasSupportingIndex(indexRegistry, indexHints), error, facetName, column.name);
        }
    }
}
