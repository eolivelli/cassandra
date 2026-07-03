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

import java.util.List;

import com.google.common.collect.ImmutableList;

import org.apache.cassandra.schema.ColumnMetadata;

/**
 * Prepared-statement-side description of a partial-aggregate pushdown ("Mode P") {@code GROUP BY} on a SAI-indexed
 * non-primary-key column. It records, for each column of the selection, how to render it from the per-group
 * partials reduced from the per-replica responses:
 * <ul>
 *   <li>{@link Output.Kind#GROUP_VALUE}: the grouped column itself, or {@code min()}/{@code max()} of the grouped
 *   column (per group, the minimum and maximum of the grouped column are the group value itself);</li>
 *   <li>{@link Output.Kind#COUNT}: {@code count(*)} or {@code count(<grouped column>)} (rows without a value in the
 *   grouped column have no index entry and do not participate in any group, so the two are the same);</li>
 *   <li>{@link Output.Kind#METRIC_SUM}/{@link Output.Kind#METRIC_AVG}/{@link Output.Kind#METRIC_MIN}/
 *   {@link Output.Kind#METRIC_MAX}/{@link Output.Kind#METRIC_COUNT}: {@code sum}/{@code avg}/{@code min}/
 *   {@code max}/{@code count} of a numeric SAI-indexed <em>metric</em> column different from the grouped column,
 *   rendered from the merged {@link GroupMetrics.Partial} of {@link #metricColumns() metric column}
 *   {@link Output#metricIndex}.</li>
 * </ul>
 */
public class AggregationPushdownPlan
{
    /** How one selected column is rendered from the reduced per-group partials. */
    public static final class Output
    {
        public enum Kind
        {
            GROUP_VALUE, COUNT, METRIC_SUM, METRIC_AVG, METRIC_MIN, METRIC_MAX, METRIC_COUNT
        }

        public static final Output GROUP_VALUE = new Output(Kind.GROUP_VALUE, -1);
        public static final Output COUNT = new Output(Kind.COUNT, -1);

        public final Kind kind;

        /** The index of the metric column in {@link #metricColumns()} for metric outputs, {@code -1} otherwise. */
        public final int metricIndex;

        private Output(Kind kind, int metricIndex)
        {
            this.kind = kind;
            this.metricIndex = metricIndex;
        }

        public static Output metric(Kind kind, int metricIndex)
        {
            assert kind != Kind.GROUP_VALUE && kind != Kind.COUNT && metricIndex >= 0;
            return new Output(kind, metricIndex);
        }
    }

    private final ColumnMetadata groupedColumn;
    private final ImmutableList<Output> outputs;
    private final ImmutableList<ColumnMetadata> metricColumns;
    private final int maxGroups;
    private final boolean exactStaleness;
    private final int maxConflictRows;

    public AggregationPushdownPlan(ColumnMetadata groupedColumn,
                                   List<Output> outputs,
                                   List<ColumnMetadata> metricColumns,
                                   int maxGroups,
                                   boolean exactStaleness,
                                   int maxConflictRows)
    {
        this.groupedColumn = groupedColumn;
        this.outputs = ImmutableList.copyOf(outputs);
        this.metricColumns = ImmutableList.copyOf(metricColumns);
        this.maxGroups = maxGroups;
        this.exactStaleness = exactStaleness;
        this.maxConflictRows = maxConflictRows;
    }

    public ColumnMetadata groupedColumn()
    {
        return groupedColumn;
    }

    public List<Output> outputs()
    {
        return outputs;
    }

    /**
     * @return the distinct metric columns (numeric SAI-indexed columns different from the grouped column) whose
     * per-group partial aggregates the replicas must compute, in synthetic-column ordinal order.
     */
    public List<ColumnMetadata> metricColumns()
    {
        return metricColumns;
    }

    public int maxGroups()
    {
        return maxGroups;
    }

    /**
     * @return whether the replicas must verify possibly-stale postings by materializing the affected rows
     * ({@code staleness:'exact'}), as opposed to trusting the {@code assume_immutable} assertion.
     */
    public boolean exactStaleness()
    {
        return exactStaleness;
    }

    /**
     * @return the maximum number of possibly-stale rows an exact-staleness scan may verify.
     */
    public int maxConflictRows()
    {
        return maxConflictRows;
    }
}
