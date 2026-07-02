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
 * non-primary-key column. It records, for each column of the selection, how to render it from a
 * {@code (group value, count)} pair reduced from the per-replica partials:
 * <ul>
 *   <li>{@link Output#GROUP_VALUE}: the grouped column itself, or {@code min()}/{@code max()} of the grouped column
 *   (per group, the minimum and maximum of the grouped column are the group value itself);</li>
 *   <li>{@link Output#COUNT}: {@code count(*)} or {@code count(<grouped column>)} (rows without a value in the
 *   grouped column have no index entry and do not participate in any group, so the two are the same).</li>
 * </ul>
 */
public class AggregationPushdownPlan
{
    public enum Output
    {
        GROUP_VALUE, COUNT
    }

    private final ColumnMetadata groupedColumn;
    private final ImmutableList<Output> outputs;
    private final int maxGroups;

    public AggregationPushdownPlan(ColumnMetadata groupedColumn, List<Output> outputs, int maxGroups)
    {
        this.groupedColumn = groupedColumn;
        this.outputs = ImmutableList.copyOf(outputs);
        this.maxGroups = maxGroups;
    }

    public ColumnMetadata groupedColumn()
    {
        return groupedColumn;
    }

    public List<Output> outputs()
    {
        return outputs;
    }

    public int maxGroups()
    {
        return maxGroups;
    }
}
