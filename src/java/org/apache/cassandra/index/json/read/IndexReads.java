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

package org.apache.cassandra.index.json.read;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;

/**
 * The queries of a JSON index. None is answered yet: the index supports no expression and refuses its custom
 * expressions on the coordinator. A read that arrives at a replica with one gets a plan, so the replica stops at the
 * queryability check (the index is never queryable in this release); the plan itself also refuses it.
 */
public final class IndexReads
{
    private final Index index;

    public IndexReads(Index index)
    {
        this.index = index;
    }

    /** @see Index#supportsExpression(RowFilter.Expression) */
    public boolean supportsExpression(RowFilter.Expression expression)
    {
        return false;
    }

    /** @see Index#supportsExpression(ColumnMetadata, Operator) */
    public boolean supportsExpression(ColumnMetadata column, Operator operator)
    {
        return false;
    }

    /** @see Index#filtersMultipleContains() */
    public boolean filtersMultipleContains()
    {
        return true;
    }

    /** The expression is a JSON text. @see Index#customExpressionValueType() */
    public AbstractType<?> customExpressionValueType()
    {
        return UTF8Type.instance;
    }

    /**
     * @throws InvalidRequestException always: the index cannot be queried yet
     * @see Index#customExpressionFor(TableMetadata, ByteBuffer)
     */
    public RowFilter.CustomExpression customExpressionFor(TableMetadata table, ByteBuffer value)
    {
        throw notQueryable();
    }

    /**
     * @throws InvalidRequestException always: the index cannot be queried yet
     * @see Index#customExpressionForReplica(TableMetadata, ByteBuffer)
     */
    public RowFilter.CustomExpression customExpressionForReplica(TableMetadata table, ByteBuffer value)
    {
        throw notQueryable();
    }

    private InvalidRequestException notQueryable()
    {
        return new InvalidRequestException("The JSON index " + index.getIndexMetadata().name + " cannot be queried: " +
                                           "this release does not support queries on JSON indexes yet");
    }

    /** @see Index#customExpressionColumns() */
    public Set<ColumnMetadata> customExpressionColumns()
    {
        return Collections.emptySet();
    }

    /** @see Index#evaluatesCustomExpressions() */
    public boolean evaluatesCustomExpressions()
    {
        return false;
    }

    /** @see Index#partitionKeysFor(RowFilter.CustomExpression) */
    @Nullable
    public List<ByteBuffer> partitionKeysFor(RowFilter.CustomExpression expression)
    {
        return null;
    }

    /** @see Index#expressionUsesPartitionKey(RowFilter.CustomExpression) */
    public boolean expressionUsesPartitionKey(RowFilter.CustomExpression expression)
    {
        return false;
    }

    /** @see Index#isAnalyzed() */
    public boolean isAnalyzed()
    {
        return false;
    }

    /** @see Index#getAnalyzer(ByteBuffer) */
    public Optional<Index.Analyzer> getAnalyzer(ByteBuffer queriedValue)
    {
        return Optional.empty();
    }

    /** @see Index#getPostIndexQueryFilter(RowFilter) */
    public RowFilter getPostIndexQueryFilter(RowFilter filter)
    {
        return filter;
    }

    /** @see Index#getEstimatedResultRows() */
    public long getEstimatedResultRows()
    {
        return 0;
    }

    /** @see Index#validate(ReadCommand) */
    public void validate(ReadCommand command)
    {
    }

    /** @see Index#supportsReplicaFilteringProtection(RowFilter) */
    public boolean supportsReplicaFilteringProtection(RowFilter filter)
    {
        return true;
    }

    /** @see Index#searcherFor(ReadCommand) */
    @Nullable
    public Index.Searcher searcherFor(ReadCommand command)
    {
        return null;
    }

    /**
     * @return a plan that refuses the read if the filter has a custom expression of this index, null otherwise
     * @see Index.Group#queryPlanFor(RowFilter)
     */
    @Nullable
    public Index.QueryPlan queryPlanFor(RowFilter filter)
    {
        String name = index.getIndexMetadata().name;
        for (RowFilter.Expression expression : filter.expressions())
        {
            if (!expression.isCustom())
                continue;
            IndexMetadata target = ((RowFilter.CustomExpression) expression).getTargetIndex();
            if (target != null && target.name.equals(name))
                return new RefusingPlan(filter);
        }
        return null;
    }

    /** @see Index.Group#supportsMultipleContains() */
    public boolean supportsMultipleContains()
    {
        return false;
    }

    /** @see Index.Group#supportsDisjunction() */
    public boolean supportsDisjunction()
    {
        return false;
    }

    /**
     * The plan of a read with a custom expression of this index, which a coordinator of another release may send:
     * without a plan the replica would scan the range and accept every row. With it the replica first checks that
     * the index is queryable, which fails; {@link #validate} and {@link #searcherFor} refuse in any case.
     */
    private final class RefusingPlan implements Index.QueryPlan
    {
        private final RowFilter filter;

        private RefusingPlan(RowFilter filter)
        {
            this.filter = filter;
        }

        @Override
        public Set<Index> getIndexes()
        {
            return Collections.singleton(index);
        }

        @Override
        public void validate(ReadCommand command)
        {
            throw notQueryable();
        }

        @Override
        public Index.Searcher searcherFor(ReadCommand command)
        {
            throw notQueryable();
        }

        @Override
        public RowFilter postIndexQueryFilter()
        {
            return filter;
        }
    }
}
