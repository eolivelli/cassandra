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

import java.util.Collections;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexReadRequest;

/**
 * The plan of a range read with the custom expression of a JSON index: the searcher of the shards of this node, which
 * evaluates every row it returns with the matcher, so that the filter applied after it leaves the expression out. It
 * parses nothing, since a replica makes it while it reads the message. It accepts every index read result: their
 * tokens are Murmur3 by construction, and the index exists only on tables with that partitioner.
 */
final class JsonQueryPlan implements Index.QueryPlan
{
    private final IndexReads reads;
    private final Index index;
    private final RowFilter.CustomExpression expression;
    private final RowFilter postIndexFilter;
    /** Negative until computed; a race computes it twice. */
    private volatile long estimate = -1;

    /**
     * @param expression of the index, at the first level of {@code filter}
     */
    JsonQueryPlan(IndexReads reads, Index index, RowFilter filter, RowFilter.CustomExpression expression)
    {
        this.reads = reads;
        this.index = index;
        this.expression = expression;
        this.postIndexFilter = filter.restrictFirstLevel(e -> e != expression);
    }

    @Override
    public Set<Index> getIndexes()
    {
        return Collections.singleton(index);
    }

    /**
     * @return the matches on this node, which only the coordinator of a statement knows: 0 on a replica
     */
    @Override
    public long getEstimatedResultRows()
    {
        if (!(expression instanceof JsonExpression))
            return 0;
        long known = estimate;
        if (known < 0)
        {
            known = reads.estimate((JsonExpression) expression);
            estimate = known;
        }
        return known;
    }

    @Override
    public Index.Searcher searcherFor(ReadCommand command)
    {
        return reads.searcherFor(command, expression, null);
    }

    @Override
    public Index.Searcher searcherFor(ReadCommand command, @Nullable IndexReadRequest request)
    {
        return reads.searcherFor(command, expression, request);
    }

    @Override
    public RowFilter postIndexQueryFilter()
    {
        return postIndexFilter;
    }

    @Override
    public boolean supportsMultiRangeReadCommand()
    {
        return true;
    }

    @Override
    public int maxMovedAttempts()
    {
        return DatabaseDescriptor.getRawConfig().json_index.search_max_moved;
    }
}
