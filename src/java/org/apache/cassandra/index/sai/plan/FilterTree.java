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
package org.apache.cassandra.index.sai.plan;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.ListIterator;
import java.util.Set;

import com.google.common.collect.ListMultimap;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.ColumnMetadata.Kind;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.index.sai.plan.Operation.OperationType;

/**
 * Tree-like structure to filter base table data using indexed expressions and non-user-defined filters.
 *
 * This is needed because:
 * 1. SAI doesn't index tombstones, base data may have been shadowed.
 * 2. SAI indexes partition offset, not all rows in partition match index condition.
 * 3. Replica filter protecting may fetch data that doesn't match index expressions.
 */
public class FilterTree
{
    protected final OperationType op;
    protected final ListMultimap<Operation.ExpressionKey, Expression> expressions;

    /**
     * Nested element groups ({@code col CONTAINS ELEMENT (...)}, opensearch-catchup W2-T7) evaluated directly
     * against the merged row: the whole group must be satisfied by a single element, so it cannot be decomposed
     * into per-column {@link Expression} filters (a row-level AND would wrongly accept cross-element matches).
     */
    protected final List<RowFilter.NestedExpression> nestedExpressions;

    /**
     * Index scans that contribute to the referenced-indexes accounting ({@link #numSSTableIndexes()}) but not
     * to row evaluation: nested element groups evaluate through {@link #nestedExpressions}, so their
     * per-sub-predicate index scans would otherwise be invisible to the
     * {@code sai_sstable_indexes_per_query} guardrail.
     */
    protected final List<Expression> indexOnlyExpressions;

    protected final List<FilterTree> children = new ArrayList<>();

    FilterTree(OperationType operation,
               ListMultimap<Operation.ExpressionKey, Expression> expressions)
    {
        this(operation, expressions, Collections.emptyList(), Collections.emptyList());
    }

    FilterTree(OperationType operation,
               ListMultimap<Operation.ExpressionKey, Expression> expressions,
               List<RowFilter.NestedExpression> nestedExpressions)
    {
        this(operation, expressions, nestedExpressions, Collections.emptyList());
    }

    FilterTree(OperationType operation,
               ListMultimap<Operation.ExpressionKey, Expression> expressions,
               List<RowFilter.NestedExpression> nestedExpressions,
               List<Expression> indexOnlyExpressions)
    {
        this.op = operation;
        this.expressions = expressions;
        this.nestedExpressions = nestedExpressions;
        this.indexOnlyExpressions = indexOnlyExpressions;
    }

    void addChild(FilterTree child)
    {
        children.add(child);
    }

    public boolean isSatisfiedBy(DecoratedKey key, Unfiltered currentCluster, Row staticRow)
    {
        boolean result = localSatisfiedBy(key, currentCluster, staticRow);

        if (shouldReturnNow(result))
            return result;

        for (FilterTree child : children)
        {
            result = op.apply(result, child.isSatisfiedBy(key, currentCluster, staticRow));
            if (shouldReturnNow(result))
                return result;
        }

        return result;
    }

    private boolean localSatisfiedBy(DecoratedKey key, Unfiltered currentCluster, Row staticRow)
    {
        if (currentCluster == null || !currentCluster.isRow())
            return false;

        final long now = FBUtilities.nowInSeconds();
        boolean result = op == OperationType.AND;

        Iterator<Operation.ExpressionKey> keyIterator = expressions.keySet().iterator();
        while(keyIterator.hasNext())
        {
            Operation.ExpressionKey expressionKey = keyIterator.next();
            ColumnMetadata column = expressionKey.column;
            Row row = column.kind == Kind.STATIC ? staticRow : (Row)currentCluster;

            // If there is a column with multiple expressions that can mean an OR or (in the case of map
            // collections) it can mean different map indexes.
            List<Expression> filters = expressions.get(expressionKey);

            // A UDT field-path target always yields at most one value; the per-expression (path-aware)
            // IndexContext extracts it in getValueOf below. A non-frozen UDT column is multi-cell but not a
            // collection, so it correctly takes the single-value branch.
            boolean multiValued = expressionKey.fieldPath == null && TypeUtil.isNonFrozenCollection(column.type);

            // We do a reverse iteration over the filters because NOT_EQ operations will be at the end
            // of the filter list and we want to check them first.
            ListIterator<Expression> filterIterator = filters.listIterator(filters.size());
            while(filterIterator.hasPrevious())
            {
                Expression filter = filterIterator.previous();

                // PLAN_ONLY expressions (the gram candidate generators of the ngram-sibling infix rewrite,
                // opensearch-catchup PERF-FU6) are not row filters: their false positives are removed by the
                // FILTER_ONLY pattern expression of the same group.
                if (!filter.filterable())
                    continue;

                if (multiValued)
                {
                    Iterator<ByteBuffer> valueIterator = filter.context.getValuesOf(row, now);
                    result = op.apply(result, filter.isSatisfiedBy(valueIterator));
                }
                else
                {
                    ByteBuffer value = filter.context.getValueOf(key, row, now);
                    result = op.apply(result, filter.isSatisfiedBy(value));
                }

                if (shouldReturnNow(result))
                    return result;
            }
        }

        // Nested element groups are evaluated against the whole merged row (same-element semantics); one element
        // must satisfy all sub-predicates of a group. See RowFilter.NestedExpression#isSatisfiedBy.
        for (RowFilter.NestedExpression nested : nestedExpressions)
        {
            Row row = nested.column().kind == Kind.STATIC ? staticRow : (Row) currentCluster;
            result = op.apply(result, nested.isSatisfiedBy(row, now));

            if (shouldReturnNow(result))
                return result;
        }

        return result;
    }

    /**
     * When evaluating an AND expression, if the current result is false, we can return immediately.
     * When evaluating an OR expression, if the current result is true, we can return immediately.
     * @param result the current result
     * @return true if it is valid to return the current result
     */
    private boolean shouldReturnNow(boolean result) {
        return (op == OperationType.AND && !result) || (op == OperationType.OR && result);
    }

    /**
     * @return the number of unique SSTable indexes that are referenced by the expressions in this filter tree.
     */
    public int numSSTableIndexes()
    {
        Set<SSTableIndex> referencedIndexes = new HashSet<>();
        sstableIndexes(referencedIndexes);
        return referencedIndexes.size();
    }

    private void sstableIndexes(Set<SSTableIndex> indexes)
    {
        for (Expression expression : expressions.values())
        {
            // FILTER_ONLY expressions (the pattern post-filter of the ngram-sibling infix rewrite,
            // opensearch-catchup PERF-FU6) contribute no index scan, so counting their index's sstables would
            // overstate the referenced-indexes guardrail by the unscanned primary.
            if (!expression.plannable())
                continue;
            indexes.addAll(expression.context.getView().getIndexes());
        }
        for (Expression expression : indexOnlyExpressions)
        {
            if (expression.plannable())
                indexes.addAll(expression.context.getView().getIndexes());
        }
        for (FilterTree child : children)
            child.sstableIndexes(indexes);
    }
}
