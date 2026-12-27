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
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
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
import org.apache.cassandra.db.filter.RowFilter;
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
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.index.IndexOverloadedException;
import org.apache.cassandra.index.IndexResultTooLargeException;
import org.apache.cassandra.index.json.document.DocumentSettings;
import org.apache.cassandra.index.json.document.DocumentSort;
import org.apache.cassandra.index.json.engine.SortPosition;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.space.SearchSpace;
import org.apache.cassandra.locator.AbstractReplicationStrategy;
import org.apache.cassandra.locator.IEndpointSnitch;
import org.apache.cassandra.locator.InOurDc;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.NetworkTopologyStrategy;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.net.JsonIndexVerbs;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessageFlag;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.transport.Dispatcher.RequestTime;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.Condition;

import static org.apache.cassandra.utils.MonotonicClock.Global.preciseTime;

/**
 * Reads one page of a sorted query: {@link SortMerge} decides what to ask, {@link SortReplicas} which replica to ask,
 * and this class asks it. The thread of the request waits for the answers, and stops the searches that it does not
 * need any more.
 * <p>
 * The rows are read by key at the consistency level of the statement and matched here, so a page has no row that a read
 * at that level would not give. The keys are those that the index of one replica of each range has: the page lacks,
 * without a sign, a row that this replica did not receive or has not shown yet. With {@code sort_searches_quorum} as
 * many replicas are searched as the level reads, so each row written at a level that overlaps it is on one of them.
 */
final class SortCoordinator implements SortReplicas.Transport, SortMerge.Rows<FilteredPartition>
{
    /** With one of these, the rows read are those of the last writes at the same level. */
    private static final Set<ConsistencyLevel> MAJORITIES = EnumSet.of(ConsistencyLevel.QUORUM,
                                                                       ConsistencyLevel.LOCAL_QUORUM,
                                                                       ConsistencyLevel.EACH_QUORUM,
                                                                       ConsistencyLevel.ALL);

    /** Where the searches of this node run. */
    interface Searches
    {
        /** @see NodeSearches#search */
        void search(SortRequest request, long deadline, NodeSearches.Reply reply);

        /** @see NodeSearches#cancel */
        void cancel(TimeUUID id);
    }

    private static final BooleanSupplier NEVER_STOPPED = () -> false;
    /** How often a search that lasts is checked against the state of its node. */
    private static final long LIVENESS_CHECK_NANOS = TimeUnit.MILLISECONDS.toNanos(200);

    private final TableMetadata table;
    private final PartitionRangeReadQuery range;
    private final JsonExpression expression;
    private final DocumentSort sort;
    private final ConsistencyLevel consistency;
    private final ClientState state;
    private final RequestTime requestTime;
    private final JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
    private final Searches searches;
    private long largestRow;
    /** Of the page being read. */
    private SortMemory memory;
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
                    RequestTime requestTime,
                    Searches searches)
    {
        this.table = range.metadata();
        this.range = range;
        this.expression = expression;
        this.sort = new DocumentSort(documents, expression.sort());
        this.consistency = consistency;
        this.state = state;
        this.requestTime = requestTime;
        this.searches = searches;
    }

    /**
     * @param pageStart only the rows after it are returned, null for all
     * @param skip how many rows are passed over first
     * @param wanted the rows of the page, at least 1
     */
    SortMerge.Page<FilteredPartition> page(@Nullable SortPosition pageStart, long skip, int wanted)
    {
        this.pageStart = pageStart;
        TokenMetadata ring = Keyspace.open(table.keyspace).getReplicationStrategy().getTokenMetadata();
        while (true)
        {
            long version = ring.getRingVersion();
            SortReplicas replicas = new SortReplicas(ranges(), sort.order(), consistency,
                                                     FBUtilities.getBroadcastAddressAndPort(),
                                                     endpoint -> InOurDc.endpoints().test(endpoint), this);
            SortMerge.Page<FilteredPartition> page;
            try
            {
                page = page(replicas, pageStart, skip, wanted);
            }
            catch (ReadFailureException e)
            {
                // the replicas asked may not be those of the rows any more
                if (ring.getRingVersion() == version || preciseTime.now() >= deadline())
                    throw e;
                continue;
            }
            // else a node that joined meanwhile can have rows that the search did not see
            if (ring.getRingVersion() == version)
            {
                warn(replicas);
                return page;
            }
        }
    }

    private SortMerge.Page<FilteredPartition> page(SortReplicas replicas, @Nullable SortPosition pageStart, long skip,
                                                   int wanted)
    {
        try (SortMemory memory = new SortMemory(SearchSpace.node()))
        {
            this.memory = memory;
            return new SortMerge<>(sort.order(), replicas, this, replicas.start(), pageStart, skip, wanted,
                                   settings.fetch_window, settings.search_max_limit, memory).run();
        }
        catch (IndexResultTooLargeException e)
        {
            throw new SortTooLargeException(consistency, e);
        }
        catch (IndexOverloadedException e)
        {
            throw new ReadFailureException(consistency, 0, 1, false,
                                           Collections.singletonMap(FBUtilities.getBroadcastAddressAndPort(),
                                                                    e.getReason()));
        }
    }

    /** Tells the client which rows the page can lack. */
    private void warn(SortReplicas replicas)
    {
        String index = expression.getTargetIndex().name;
        if (replicas.hasIncomplete())
            ClientWarn.instance.warn("The JSON index " + index + " may lack a few rows of some token ranges on all " +
                                     "their replicas: the sorted query can lack them too");
        if (replicas.leftOut() > 0)
            ClientWarn.instance.warn("The sorted query leaves out up to " + replicas.leftOut() + " documents that " +
                                     "the JSON index " + index + " cannot sort");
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

    /**
     * @return the ranges between the nodes, with the replicas that can search each
     * @throws InvalidRequestException if a range has several replicas and the level does not read most of them
     * @throws RequestExecutionException if too few replicas are up, or have the index, for the level
     */
    private List<SortReplicas.RingRange> ranges()
    {
        Keyspace keyspace = Keyspace.open(table.keyspace);
        AbstractReplicationStrategy strategy = keyspace.getReplicationStrategy();
        IEndpointSnitch snitch = DatabaseDescriptor.getEndpointSnitch();
        Map<InetAddressAndPort, Boolean> knownVerbs = new HashMap<>();
        List<SortReplicas.RingRange> ranges = new ArrayList<>();
        for (Range<Token> part : ringParts(strategy.getTokenMetadata().sortedTokens()))
        {
            // the replicas that are down count: one of them may have rows that the others do not
            if (!MAJORITIES.contains(consistency) && strategy.getNaturalReplicas(part.right).size() > 1)
                throw SortedQuery.refused(expression, "this release supports it only at QUORUM, LOCAL_QUORUM, " +
                                                      "EACH_QUORUM and ALL when the rows of the keyspace " +
                                                      table.keyspace + " have several replicas, not at " + consistency);
            ReplicaPlan.ForRangeRead plan = ReplicaPlans.forRangeRead(keyspace, range.indexQueryPlan(), consistency,
                                                                      Range.makeRowRange(part), 1);
            List<InetAddressAndPort> candidates = new ArrayList<>();
            for (Replica replica : plan.readCandidates())
            {
                // a node that does not know the verb would close the connection
                if (knownVerbs.computeIfAbsent(replica.endpoint(), JsonIndexVerbs::isKnownBy))
                    candidates.add(replica.endpoint());
            }
            boolean isQuorum = settings.sort_searches_quorum;
            for (TokenIntervals tokens : ReadRanges.sliceParts(part))
            {
                if (isQuorum && consistency == ConsistencyLevel.EACH_QUORUM
                    && strategy instanceof NetworkTopologyStrategy)
                    ranges.addAll(SortReplicas.RingRange.ofDatacenters(tokens, candidates, plan.contacts().endpoints(),
                                                                       snitch::getDatacenter));
                else
                    ranges.add(new SortReplicas.RingRange(tokens, candidates, isQuorum ? plan.contacts().size() : 1));
            }
        }
        return ranges;
    }

    /**
     * @param ring the tokens of the nodes, in ascending order
     * @return the ranges between them, none of which wraps around
     */
    private List<Range<Token>> ringParts(List<Token> ring)
    {
        List<Range<Token>> parts = new ArrayList<>(ring.size() + 1);
        Token left = table.partitioner.getMinimumToken();
        for (Token right : ring)
        {
            if (right.isMinimum())
                continue;
            parts.add(new Range<>(left, right));
            left = right;
        }
        parts.add(new Range<>(left, table.partitioner.getMinimumToken()));
        return parts;
    }

    private long deadline()
    {
        return requestTime.computeDeadline(Verb.JSON_INDEX_SEARCH_REQ.expiresAfterNanos());
    }

    @Override
    public List<SortReplicas.Answer> search(List<SortReplicas.Request> requests,
                                            SortReplicas.Replacements replacements)
    {
        long deadline = deadline();
        long elapsedNanos = Math.max(0, preciseTime.now() - requestTime.startedAtNanos());
        List<Search> started = new ArrayList<>(requests.size());
        List<SortReplicas.Answer> answers = new ArrayList<>(requests.size());
        try
        {
            for (SortReplicas.Request request : requests)
            {
                // half of what is left, for the rows of the entries
                long maxBytes = Math.max(1, memory.free() / 2 / requests.size());
                SortRequest message = new SortRequest(TimeUUID.Generator.nextTimeUUID(), table.id,
                                                      expression.getValue().duplicate(), request.tokens, pageStart,
                                                      request.continueAfter, request.maxEntries, maxBytes,
                                                      request.acceptIncomplete, range.nowInSec(), elapsedNanos);
                Search search = new Search(request.endpoint, message);
                started.add(search);
                search.start(deadline);
            }
            // the other half is for the replicas that take the place of slow ones
            long now = preciseTime.now();
            long moveAt = now + (deadline - now) / 2;
            for (Search search : started)
                answers.add(search.awaitEnd(moveAt) ? search.result() : null);
            if (answers.contains(null))
                awaitThoseWithoutReplacement(started, answers, replacements, deadline);
            return answers;
        }
        finally
        {
            for (Search search : started)
                search.cancelIfRunning();
        }
    }

    /**
     * Waits for the slow replicas that no other one can replace. The others go on meanwhile, and are given up if they
     * have not ended then.
     *
     * @param answers null for each search that has not ended, which is set here
     */
    private void awaitThoseWithoutReplacement(List<Search> started,
                                              List<SortReplicas.Answer> answers,
                                              SortReplicas.Replacements replacements,
                                              long deadline)
    {
        int awaited = 0;
        while (awaited >= 0)
        {
            for (int i = 0; i < started.size(); i++)
            {
                if (answers.get(i) == null && started.get(i).ended.isSignalled())
                    answers.set(i, started.get(i).result());
            }
            boolean[] canReplace = replacements.canReplace(answers);
            awaited = -1;
            for (int i = 0; i < started.size() && awaited < 0; i++)
            {
                if (answers.get(i) == null && !canReplace[i])
                    awaited = i;
            }
            if (awaited < 0)
                continue;
            Search search = started.get(awaited);
            if (!search.awaitEnd(deadline) && preciseTime.now() >= deadline)
                throw new ReadTimeoutException(consistency, 0, started.size(), false);
            answers.set(awaited, search.result());
        }
        for (int i = 0; i < started.size(); i++)
        {
            if (answers.get(i) == null)
                answers.set(i, started.get(i).result());
        }
    }

    /**
     * Reads the rows at the level of the statement, and leaves out those that do not match. The filter is not given to
     * the replicas: one with an old version of a row could hide the new one.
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
                                                           RowFilter.none(), DataLimits.NONE, key,
                                                           SortSearch.WHOLE_PARTITION));
        }
        Map<SortPosition, FilteredPartition> rows = new HashMap<>();
        // the time of a read by key counts from its start, that of the statement is checked before each window
        try (PartitionIterator read = SinglePartitionReadCommand.Group.create(commands, DataLimits.NONE)
                                                                      .execute(consistency, state,
                                                                               RequestTime.forImmediateExecution()))
        {
            while (read.hasNext())
            {
                try (RowIterator partition = read.next())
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

    /**
     * @return where the row is now, null when it does not match. One on which the filter or the sort fails is left out,
     * as in a query without a sort
     */
    @Nullable
    private SortPosition position(FilteredPartition partition)
    {
        ByteBuffer document = expression.document(partition.getRow(Clustering.EMPTY), range.nowInSec());
        DecoratedKey key = partition.partitionKey();
        if (document == null || !expression.matches(key, document, NEVER_STOPPED))
            return null;
        return expression.position(sort, key, document);
    }

    /** A request to one replica, which can be this node. */
    private final class Search implements RequestCallback<SortAnswer>, NodeSearches.Reply
    {
        private final InetAddressAndPort endpoint;
        private final SortRequest request;
        final Condition ended = Condition.newOneTimeCondition();
        @Nullable
        private volatile SortAnswer answer;
        @Nullable
        private volatile RequestFailureReason failure;

        Search(InetAddressAndPort endpoint, SortRequest request)
        {
            this.endpoint = endpoint;
            this.request = request;
        }

        private boolean isLocal()
        {
            return endpoint.equals(FBUtilities.getBroadcastAddressAndPort());
        }

        void start(long deadline)
        {
            if (isLocal())
            {
                searches.search(request, deadline, this);
                return;
            }
            Message<SortRequest> message = Message.out(Verb.JSON_INDEX_SEARCH_REQ, request, deadline)
                                                  .withFlag(MessageFlag.CALL_BACK_ON_FAILURE);
            MessagingService.instance().sendWithCallback(message, endpoint, this);
        }

        /**
         * @return false when the search has not ended by then, or cannot, since its node is down
         */
        boolean awaitEnd(long until)
        {
            while (true)
            {
                long now = preciseTime.now();
                if (ended.awaitUntilThrowUncheckedOnInterrupt(Math.min(until, now + LIVENESS_CHECK_NANOS)))
                    return true;
                if (now >= until || !FailureDetector.instance.isAlive(endpoint))
                    return false;
            }
        }

        /** @return its answer or failure, a timeout when it has not ended */
        SortReplicas.Answer result()
        {
            return ended.isSignalled() ? new SortReplicas.Answer(answer, failure)
                                       : new SortReplicas.Answer(null, RequestFailureReason.TIMEOUT);
        }

        void cancelIfRunning()
        {
            if (ended.isSignalled())
                return;
            if (isLocal())
                searches.cancel(request.id);
            else
                MessagingService.instance().send(Message.out(Verb.JSON_INDEX_CANCEL_REQ, request.id), endpoint);
        }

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

        @Override
        public void onResponse(Message<SortAnswer> message)
        {
            answer(message.payload);
        }

        @Override
        public void onFailure(InetAddressAndPort from, RequestFailureReason reason)
        {
            failure(reason);
        }

        @Override
        public boolean invokeOnFailure()
        {
            return true;
        }
    }
}
