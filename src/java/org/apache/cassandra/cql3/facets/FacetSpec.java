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
 * The only bucketing function of this first slice is {@code terms(column, N)}: the top {@code N} distinct values of
 * a SAI-indexed literal column, ranked by descending row count with ascending bucket key (raw value bytes,
 * which for the supported {@code text}/{@code ascii} columns is also the type order) as the deterministic
 * tie-break. The bucket source column obeys the same restrictions as Stage 1 "Mode P" pushdown: a non-analyzed
 * literal (trie) SAI index on a regular, non-collection {@code text}/{@code ascii} column.
 * <p>
 * The supported per-facet metrics are {@code count(*)}/{@code count(<bucket column>)} (always computed: the terms
 * ranking needs it) and {@code min(<bucket column>)}/{@code max(<bucket column>)} (free: within a bucket both are
 * the bucket key itself). Metrics over other columns (including {@code sum}/{@code avg}) belong to later slices
 * and are rejected with a clear error.
 * <p>
 * Per-replica scans over-fetch {@code shard_size = N * 1.5 + 10} buckets per facet (the OpenSearch heuristic), so
 * the coordinator's final reduce can resolve the true top N across token ranges; see {@code FacetReducer} for the
 * residual error bound when a range's scan had more distinct values than {@code shard_size}.
 */
public class FacetSpec
{
    public static final String UNKNOWN_FUNCTION_ERROR =
        "Unknown facet function '%s' in FACET %s; supported facet functions are: terms(<column>, <N>)";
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
    public static final String UNSUPPORTED_AGGREGATE_ERROR =
        "FACET %s: unsupported aggregate '%s'; supported facet aggregates are count(*), count(<bucket column>), " +
        "min(<bucket column>) and max(<bucket column>)";

    /** The user-provided facet name (the value of the {@code facet} discriminator column of its result rows). */
    public final String name;

    /** The SAI-indexed literal column whose distinct values are the buckets. */
    public final ColumnMetadata bucketColumn;

    /** The number of top buckets to return ({@code N} in {@code terms(col, N)}). */
    public final int size;

    /**
     * The number of top buckets each replica scan keeps and ships, {@code N * 1.5 + 10} (the OpenSearch
     * {@code shard_size} heuristic): over-fetching narrows the error window of the coordinator's final top-N
     * resolution when a token range holds more distinct values than {@code shard_size}.
     */
    public final int shardSize;

    /** Whether the facet result rows include the {@code min} metric (the bucket key itself for terms facets). */
    public final boolean minMetric;

    /** Whether the facet result rows include the {@code max} metric (the bucket key itself for terms facets). */
    public final boolean maxMetric;

    private FacetSpec(String name, ColumnMetadata bucketColumn, int size, boolean minMetric, boolean maxMetric)
    {
        this.name = name;
        this.bucketColumn = bucketColumn;
        this.size = size;
        this.shardSize = shardSize(size);
        this.minMetric = minMetric;
        this.maxMetric = maxMetric;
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

    /** A raw (unprepared) argument of a facet function: either a column identifier or an integer literal. */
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

            // The facet function name is validated here rather than in the grammar, so later slices can add
            // histogram/date_histogram/range/... without grammar changes.
            String functionName = function.toString().toLowerCase(Locale.US);
            if (!"terms".equals(functionName))
                throw invalidRequest(UNKNOWN_FUNCTION_ERROR, function, facetName);

            checkTrue(args.size() == 2 && args.get(0).column != null && args.get(1).literal != null,
                      TERMS_ARGS_ERROR, facetName);

            ColumnMetadata column = table.getColumn(args.get(0).column);
            checkNotNull(column, UNKNOWN_COLUMN_ERROR, facetName, args.get(0).column);
            checkTrue(column.isRegular() && !column.isComplex(), NON_REGULAR_COLUMN_ERROR, facetName, column.name);

            // Same restrictions as Stage 1 "Mode P": the replica scan enumerates the ordered term dictionary of a
            // literal (trie) index whose terms are the raw value bytes. Restricting to text/ascii additionally
            // guarantees the bucket keys render as the text 'key' result column.
            checkTrue(TypeUtil.isUTF8OrAscii(column.type) && !TypeUtil.isComposite(column.type),
                      UNSUPPORTED_TYPE_ERROR, facetName, column.name, column.type.asCQL3Type());

            // The column must have a SAI index able to produce ordered term scans, validated the same way GROUP BY
            // on an indexed column is (an analyzed index does not qualify).
            SingleRestriction ordering = new SingleColumnRestriction.OrderRestriction(column, Operator.ORDER_BY_ASC);
            checkTrue(ordering.hasSupportingIndex(indexRegistry, indexHints), MISSING_INDEX_ERROR, facetName, column.name);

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
    }
}
