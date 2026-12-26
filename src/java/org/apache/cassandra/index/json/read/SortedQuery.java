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
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.EmptyIterators;
import org.apache.cassandra.db.PartitionRangeReadQuery;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.partitions.FilteredPartition;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.PartitionIterators;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.SortPosition;
import org.apache.cassandra.index.json.query.QuerySort;
import org.apache.cassandra.index.json.query.SortCursor;
import org.apache.cassandra.index.json.space.SearchSpace;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.service.pager.QueryPager;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.Closeable;

/**
 * A statement whose expression has a sort. Its first page starts at the {@code skip} or the {@code after} of the
 * expression; the paging state holds the position of the last row of a page, and the next page has the rows after it.
 * So a paging state is what an {@code after} would be, and it replaces the one of the expression.
 * <p>
 * It is executed only by a node that is the only replica of every row, and not internally.
 */
final class SortedQuery implements ReadQuery
{
    private final PartitionRangeReadQuery range;
    private final JsonExpression expression;
    private final Supplier<ReadShards> shards;
    private final Supplier<? extends SortCoordinator.Searches> searches;

    /**
     * @param range the read of the rows that match, in any order
     * @param shards of the index on this node, null when none is open
     * @throws InvalidRequestException if the statement has no limit or one too large, or its expression has a key not
     * supported with a sort
     */
    SortedQuery(PartitionRangeReadQuery range, JsonExpression expression, Supplier<ReadShards> shards)
    {
        this(range, expression, shards, NodeSearches::node);
    }

    @VisibleForTesting
    SortedQuery(PartitionRangeReadQuery range, JsonExpression expression, Supplier<ReadShards> shards,
                Supplier<? extends SortCoordinator.Searches> searches)
    {
        this.range = range;
        this.expression = expression;
        this.shards = shards;
        this.searches = searches;
        QuerySort sort = expression.sort();
        int limit = range.limits().count();
        int max = DatabaseDescriptor.getRawConfig().json_index.search_max_limit;
        if (limit == DataLimits.NO_LIMIT)
            throw refused(expression, "it needs a LIMIT");
        if (sort.skip() > max - (long) limit)
            throw refused(expression, "the LIMIT and the skip are more than search_max_limit (" + max + ") together");
        if (expression.ids().expression().waitsForRefresh())
            throw refused(expression, "this release does not support \"refresh\": \"wait_for\" with it");
        if (sort.after() != null && sort.after().key() == null)
            throw refused(expression, "this release does not support $hash in its cursor");
    }

    /**
     * @param reason the end of the message, whose beginning is a contract with the clients
     */
    static InvalidRequestException refused(JsonExpression expression, String reason)
    {
        return new InvalidRequestException("The expression of the JSON index " + expression.getTargetIndex().name +
                                           " has a sort: " + reason);
    }

    @Nullable
    private SortPosition cursor()
    {
        SortCursor after = expression.sort().after();
        if (after == null)
            return null;
        List<Bytes> sortKeys = new ArrayList<>(after.sortKeys().size());
        for (byte[] sortKey : after.sortKeys())
            sortKeys.add(Bytes.wrap(sortKey));
        return new SortPosition(sortKeys, after.token(), Bytes.wrap(array(after.key())));
    }

    private static byte[] array(ByteBuffer bytes)
    {
        byte[] array = new byte[bytes.remaining()];
        bytes.duplicate().get(array);
        return array;
    }

    private SortMerge.Page<FilteredPartition> page(@Nullable SortPosition pageStart, long skip, int wanted,
                                                   ConsistencyLevel consistency, ClientState state,
                                                   Dispatcher.RequestTime requestTime)
    {
        SortCoordinator.checkOnlyReplica(range, expression);
        SortCoordinator.checkAvailable(range, consistency);
        ReadShards open = shards.get();
        if (open == null)
            throw SortCoordinator.failure(consistency, RequestFailureReason.INDEX_NOT_AVAILABLE);
        try (Closeable statement = SortStatements.node().start();
             SortMemory memory = new SortMemory(SearchSpace.node()))
        {
            return new SortCoordinator(range, expression, open.documentSettings(), consistency, state, requestTime,
                                       searches.get(), memory).page(pageStart, skip, wanted);
        }
    }

    private static PartitionIterator iterator(SortMerge.Page<FilteredPartition> page)
    {
        if (page.rows.isEmpty())
            return EmptyIterators.partition();
        List<PartitionIterator> partitions = new ArrayList<>(page.rows.size());
        for (FilteredPartition partition : page.rows)
            partitions.add(PartitionIterators.singletonIterator(partition.rowIterator()));
        return PartitionIterators.concat(partitions);
    }

    @Override
    public PartitionIterator execute(ConsistencyLevel consistency, ClientState state,
                                     Dispatcher.RequestTime requestTime)
    {
        return iterator(page(cursor(), expression.sort().skip(), limits().count(), consistency, state, requestTime));
    }

    @Override
    public QueryPager getPager(@Nullable PagingState pagingState, ProtocolVersion protocolVersion)
    {
        return new SortPager(pagingState);
    }

    private InvalidRequestException notInternal()
    {
        return refused(expression, "it is not supported in an internal query");
    }

    @Override
    public ReadExecutionController executionController()
    {
        return ReadExecutionController.empty();
    }

    @Override
    public PartitionIterator executeInternal(ReadExecutionController controller)
    {
        throw notInternal();
    }

    @Override
    public UnfilteredPartitionIterator executeLocally(ReadExecutionController executionController)
    {
        throw notInternal();
    }

    @Override
    public TableMetadata metadata()
    {
        return range.metadata();
    }

    @Override
    public DataRange dataRange()
    {
        return range.dataRange();
    }

    @Override
    public DataLimits limits()
    {
        return range.limits();
    }

    @Override
    public boolean selectsKey(DecoratedKey key)
    {
        return range.selectsKey(key);
    }

    @Override
    public boolean selectsClustering(DecoratedKey key, Clustering<?> clustering)
    {
        return range.selectsClustering(key, clustering);
    }

    @Override
    public long nowInSec()
    {
        return range.nowInSec();
    }

    @Override
    public boolean selectsFullPartition()
    {
        return range.selectsFullPartition();
    }

    @Override
    public RowFilter rowFilter()
    {
        return range.rowFilter();
    }

    @Override
    public ColumnFilter columnFilter()
    {
        return range.columnFilter();
    }

    @Override
    @Nullable
    public Index.QueryPlan indexQueryPlan()
    {
        return range.indexQueryPlan();
    }

    private final class SortPager implements QueryPager
    {
        @Nullable
        private SortPosition pageStart;
        private long skip;
        private int remaining;
        private boolean isExhausted;

        SortPager(@Nullable PagingState state)
        {
            if (state == null)
            {
                pageStart = cursor();
                skip = expression.sort().skip();
                remaining = limits().count();
            }
            else
            {
                pageStart = SortPagingState.decode(state.partitionKey, expression, metadata().partitioner);
                remaining = Math.min(state.remaining, limits().count());
            }
        }

        @Override
        public PartitionIterator fetchPage(PageSize pageSize, ConsistencyLevel consistency, ClientState clientState,
                                           Dispatcher.RequestTime requestTime)
        {
            if (pageSize.isDefined() && pageSize.getUnit() == PageSize.PageUnit.BYTES)
                throw refused(expression, "it does not support pages of a size in bytes");
            if (isExhausted())
                return EmptyIterators.partition();
            int wanted = pageSize.minRowsCount(remaining);
            SortMerge.Page<FilteredPartition> page = page(pageStart, skip, wanted, consistency, clientState,
                                                          requestTime);
            remaining -= page.rows.size();
            isExhausted = page.isLast || page.rows.size() < wanted;
            pageStart = page.end;
            skip = 0;
            return iterator(page);
        }

        @Override
        public ReadExecutionController executionController()
        {
            return SortedQuery.this.executionController();
        }

        @Override
        public PartitionIterator fetchPageInternal(PageSize pageSize, ReadExecutionController executionController)
        {
            throw notInternal();
        }

        @Override
        public boolean isExhausted()
        {
            return isExhausted || remaining == 0;
        }

        @Override
        public int maxRemaining()
        {
            return remaining;
        }

        @Override
        @Nullable
        public PagingState state()
        {
            return isExhausted() || pageStart == null
                   ? null
                   : new PagingState(SortPagingState.encode(pageStart, expression), null, remaining, remaining);
        }

        @Override
        public QueryPager withUpdatedLimit(DataLimits newLimits)
        {
            throw new UnsupportedOperationException("Only aggregates change the limit of a pager");
        }
    }
}
