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
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionRangeReadQuery;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.partitions.FilteredPartition;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestExecutionException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.IndexOverloadedException;
import org.apache.cassandra.index.IndexResultTooLargeException;
import org.apache.cassandra.index.json.document.DocumentSettings;
import org.apache.cassandra.index.json.document.DocumentSort;
import org.apache.cassandra.index.json.engine.SortPosition;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.model.InvalidJsonException;
import org.apache.cassandra.locator.AbstractReplicationStrategy;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.Condition;

import static org.apache.cassandra.utils.MonotonicClock.Global.preciseTime;

/**
 * Reads one page of a sorted query whose rows this node alone has: {@link SortMerge} decides what to ask, this class
 * asks it. The thread of the request waits for the answers, and stops a search that it does not need any more.
 * <p>
 * With another replica the index of the one searched and the rows of the others could disagree, and a node that lost a
 * range could answer from its old documents: the page would lack rows without saying so.
 */
final class SortCoordinator implements SortMerge.Replicas, SortMerge.Rows<FilteredPartition>
{
    /** Where the searches run. */
    interface Searches
    {
        /** @see NodeSearches#search */
        void search(SortRequest request, long deadline, NodeSearches.Reply reply);

        /** @see NodeSearches#cancel */
        void cancel(TimeUUID id);
    }

    private final TableMetadata table;
    private final PartitionRangeReadQuery range;
    private final JsonExpression expression;
    private final DocumentSort sort;
    private final ConsistencyLevel consistency;
    private final ClientState state;
    private final Dispatcher.RequestTime requestTime;
    private final JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
    private final Searches searches;
    private final SortMemory memory;
    private long largestRow;
    @Nullable
    private SortPosition pageStart;

    /**
     * @param range the read of all the rows that match the expression, whose rows have the document
     */
    SortCoordinator(PartitionRangeReadQuery range,
                    JsonExpression expression,
                    DocumentSettings documents,
                    ConsistencyLevel consistency,
                    ClientState state,
                    Dispatcher.RequestTime requestTime,
                    Searches searches,
                    SortMemory memory)
    {
        this.table = range.metadata();
        this.range = range;
        this.expression = expression;
        this.sort = new DocumentSort(documents, expression.sort());
        this.consistency = consistency;
        this.state = state;
        this.requestTime = requestTime;
        this.searches = searches;
        this.memory = memory;
    }

    /**
     * @param pageStart only the rows after it are returned, null for all
     * @param skip how many rows are passed over first
     * @param wanted the rows of the page, at least 1
     */
    SortMerge.Page<FilteredPartition> page(@Nullable SortPosition pageStart, long skip, int wanted)
    {
        this.pageStart = pageStart;
        SortMerge.Page<FilteredPartition> page;
        try
        {
            page = new SortMerge<>(sort.order(), this, this, List.of(1.0), pageStart, skip, wanted,
                                   settings.fetch_window, settings.search_max_limit, memory).run();
        }
        catch (IndexResultTooLargeException e)
        {
            throw new SortTooLargeException(consistency, e);
        }
        catch (IndexOverloadedException e)
        {
            throw failure(consistency, e.getReason());
        }
        // a node that joined meanwhile can have rows that the search did not see
        checkOnlyReplica(range, expression);
        return page;
    }

    /**
     * @throws InvalidRequestException if this node is not the only replica of every row of the table
     */
    static void checkOnlyReplica(PartitionRangeReadQuery range, JsonExpression expression)
    {
        TableMetadata table = range.metadata();
        AbstractReplicationStrategy strategy = Keyspace.open(table.keyspace).getReplicationStrategy();
        for (Token end : rangeEnds(strategy.getTokenMetadata().sortedTokens(), table.partitioner.getMinimumToken()))
        {
            // those that are down count: they may have rows that this node does not
            EndpointsForRange replicas = strategy.getNaturalReplicas(end);
            if (replicas.size() != 1 || !replicas.get(0).isSelf())
                throw SortedQuery.refused(expression, "this release supports it only when the node that receives the " +
                                                      "statement is the only replica of all the rows of the keyspace " +
                                                      table.keyspace);
        }
    }

    /**
     * @throws RequestExecutionException if the consistency level or the state of the index does not allow the read
     */
    static void checkAvailable(PartitionRangeReadQuery range, ConsistencyLevel consistency)
    {
        Token minimum = range.metadata().partitioner.getMinimumToken();
        ReplicaPlans.forRangeRead(Keyspace.open(range.metadata().keyspace), range.indexQueryPlan(), consistency,
                                  Range.makeRowRange(new Range<>(minimum, minimum)), 1);
    }

    /**
     * @param ring the tokens of the nodes
     * @return a token of each range between them, the one that wraps around included
     */
    private static List<Token> rangeEnds(List<Token> ring, Token minimum)
    {
        List<Token> ends = new ArrayList<>(ring);
        ends.add(minimum);
        return ends;
    }

    /** The read failure of a sort that is too large, whose message says why. */
    private static final class SortTooLargeException extends ReadFailureException
    {
        SortTooLargeException(ConsistencyLevel consistency, IndexResultTooLargeException cause)
        {
            super("The sorted query cannot be answered: " + cause.getMessage(), consistency, 0, 1, false,
                  Collections.singletonMap(FBUtilities.getBroadcastAddressAndPort(), cause.getReason()));
            initCause(cause);
        }
    }

    private long deadline()
    {
        return requestTime.computeDeadline(Verb.JSON_INDEX_SEARCH_REQ.expiresAfterNanos());
    }

    @Override
    public List<SortAnswer> search(List<SortMerge.Request> requests)
    {
        long deadline = deadline();
        List<SortAnswer> answers = new ArrayList<>(requests.size());
        for (SortMerge.Request request : requests)
            answers.add(search(request, deadline));
        return answers;
    }

    private SortAnswer search(SortMerge.Request request, long deadline)
    {
        SortPosition from = request.continueAfter;
        SortRequest message = new SortRequest(TimeUUID.Generator.nextTimeUUID(), table.id,
                                              expression.getValue().duplicate(), TokenIntervals.ALL, pageStart, from,
                                              request.maxEntries, Math.max(1, memory.free() / 2), false,
                                              range.nowInSec(),
                                              Math.max(0, preciseTime.now() - requestTime.startedAtNanos()));
        Search search = new Search();
        try
        {
            searches.search(message, deadline, search);
            if (!search.ended.awaitUntilThrowUncheckedOnInterrupt(deadline))
                throw new ReadTimeoutException(consistency, 0, 1, false);
        }
        finally
        {
            if (!search.ended.isSignalled())
                searches.cancel(message.id);
        }
        if (search.failure != null)
            throw failure(consistency, search.failure);
        SortAnswer answer = search.answer;
        // their rows would be missing without a sign, and no other replica has them
        if (!answer.excluded.isEmpty())
            throw failure(consistency, reason(answer.excluded));
        // a search that does not advance would be repeated for ever
        if (answer.bound != null && from != null && sort.order().compare(answer.bound, from) <= 0)
            throw failure(consistency, RequestFailureReason.INDEX_NOT_AVAILABLE);
        return answer;
    }

    private static RequestFailureReason reason(List<SortAnswer.Report> excluded)
    {
        for (SortAnswer.Report report : excluded)
        {
            if (report.reason != SortAnswer.Reason.INCOMPLETE)
                return RequestFailureReason.INDEX_NOT_AVAILABLE;
        }
        return RequestFailureReason.INDEX_RANGE_INCOMPLETE;
    }

    static RuntimeException failure(ConsistencyLevel consistency, RequestFailureReason reason)
    {
        if (reason == RequestFailureReason.TIMEOUT)
            return new ReadTimeoutException(consistency, 0, 1, false);
        return new ReadFailureException(consistency, 0, 1, false,
                                        Collections.singletonMap(FBUtilities.getBroadcastAddressAndPort(), reason));
    }

    /**
     * Reads the rows at the level of the statement. The read leaves out those that do not match. It has the time of a
     * read by key from its start, as the statement, whose time is that of a range read, can search for longer than that.
     */
    @Override
    public Map<SortPosition, FilteredPartition> read(List<SortPosition> entries)
    {
        if (preciseTime.now() >= deadline())
            throw new ReadTimeoutException(consistency, 0, 1, false);
        List<SinglePartitionReadCommand> commands = new ArrayList<>(entries.size());
        for (SortPosition entry : entries)
        {
            DecoratedKey key = table.partitioner.decorateKey(ByteBuffer.wrap(entry.key().array()));
            commands.add(SinglePartitionReadCommand.create(table, range.nowInSec(), range.columnFilter(),
                                                           range.rowFilter(), DataLimits.NONE, key,
                                                           SortSearch.WHOLE_PARTITION));
        }
        Map<SortPosition, FilteredPartition> rows = new HashMap<>();
        SinglePartitionReadCommand.Group group = SinglePartitionReadCommand.Group.create(commands, DataLimits.NONE);
        Dispatcher.RequestTime now = Dispatcher.RequestTime.forImmediateExecution();
        try (PartitionIterator partitions = group.execute(consistency, state, now))
        {
            while (partitions.hasNext())
            {
                try (RowIterator partition = partitions.next())
                {
                    FilteredPartition row = FilteredPartition.create(partition);
                    largestRow = Math.max(largestRow, size(row));
                    SortPosition position = position(row);
                    if (position != null)
                        rows.put(position, row);
                }
            }
        }
        return rows;
    }

    @Override
    public long size(FilteredPartition partition)
    {
        Row row = partition.getRow(Clustering.EMPTY);
        return partition.partitionKey().getKey().remaining() + (row == null ? 0 : row.dataSize());
    }

    @Override
    public long largest()
    {
        return largestRow;
    }

    @Nullable
    private SortPosition position(FilteredPartition row)
    {
        ByteBuffer document = expression.document(row.getRow(Clustering.EMPTY), range.nowInSec());
        if (document == null)
            return null;
        DecoratedKey key = row.partitionKey();
        try
        {
            return sort.position(key.getKey(), key.getToken().getLongValue(), document);
        }
        catch (InvalidJsonException e)
        {
            throw new IllegalStateException("A document that matches is not valid", e);
        }
    }

    private static final class Search implements NodeSearches.Reply
    {
        final Condition ended = Condition.newOneTimeCondition();
        @Nullable
        private volatile SortAnswer answer;
        @Nullable
        private volatile RequestFailureReason failure;

        @Override
        public void answer(SortAnswer answer)
        {
            this.answer = answer;
            ended.signalAll();
        }

        @Override
        public void failure(RequestFailureReason reason)
        {
            this.failure = reason;
            ended.signalAll();
        }
    }
}
