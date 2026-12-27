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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionRangeReadQuery;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestExecutionException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.index.json.engine.SortOrder;
import org.apache.cassandra.index.json.engine.TokenIntervals;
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
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.Condition;

import static org.apache.cassandra.utils.MonotonicClock.Global.preciseTime;

/**
 * Sends the searches of a statement to the replicas of its table. The thread of the statement waits for the answers,
 * and stops the searches that it does not need any more.
 */
final class ReplicaRequests
{
    /** Where the searches of this node run. */
    interface Searches
    {
        /** @see NodeSearches#search */
        void search(SortRequest request, long deadline, NodeSearches.Reply reply);

        /** @see NodeSearches#cancel */
        void cancel(TimeUUID id);
    }

    /** How often a search that lasts is checked against the state of its node. */
    private static final long LIVENESS_CHECK_NANOS = TimeUnit.MILLISECONDS.toNanos(200);

    private final TableMetadata table;
    private final PartitionRangeReadQuery range;
    private final JsonExpression expression;
    private final ConsistencyLevel consistency;
    private final Searches searches;

    /**
     * @param range the read of all the rows that match the expression
     */
    ReplicaRequests(PartitionRangeReadQuery range, JsonExpression expression, ConsistencyLevel consistency,
                    Searches searches)
    {
        this.table = range.metadata();
        this.range = range;
        this.expression = expression;
        this.consistency = consistency;
        this.searches = searches;
    }

    /**
     * Searches the whole ring, again when it changes meanwhile, and warns the client of the rows that the answer can
     * miss.
     *
     * @param order null for a search that is not continued
     * @param searchesEveryCopy whether as many replicas search each token as the level reads, rather than one
     * @param deadline after which it does not start again
     * @param search made on the replicas of the ring as it is
     */
    <T> T search(@Nullable SortOrder order, boolean searchesEveryCopy, SortReplicas.Transport transport, long deadline,
                 Function<SortReplicas, T> search)
    {
        TokenMetadata ring = Keyspace.open(table.keyspace).getReplicationStrategy().getTokenMetadata();
        while (true)
        {
            long version = ring.getRingVersion();
            SortReplicas replicas = new SortReplicas(ranges(searchesEveryCopy), order, consistency,
                                                     FBUtilities.getBroadcastAddressAndPort(),
                                                     endpoint -> InOurDc.endpoints().test(endpoint), transport);
            T result;
            try
            {
                result = search.apply(replicas);
            }
            catch (ReadFailureException e)
            {
                // the replicas asked may not be those of the rows any more
                if (ring.getRingVersion() == version || preciseTime.now() >= deadline)
                    throw e;
                continue;
            }
            // else a node that joined meanwhile can have rows that the search did not see
            if (ring.getRingVersion() == version)
            {
                expression.warnIncomplete(replicas.lacksReceivedRows(), replicas.leftOut());
                return result;
            }
        }
    }

    /**
     * @return the ranges between the nodes, with the replicas that can search each
     * @throws RequestExecutionException if too few replicas are up, or have the index, for the level
     */
    private List<SortReplicas.RingRange> ranges(boolean searchesEveryCopy)
    {
        Keyspace keyspace = Keyspace.open(table.keyspace);
        AbstractReplicationStrategy strategy = keyspace.getReplicationStrategy();
        IEndpointSnitch snitch = DatabaseDescriptor.getEndpointSnitch();
        Map<InetAddressAndPort, Boolean> knownVerbs = new HashMap<>();
        List<SortReplicas.RingRange> ranges = new ArrayList<>();
        for (Range<Token> part : ringParts())
        {
            ReplicaPlan.ForRangeRead plan = ReplicaPlans.forRangeRead(keyspace, range.indexQueryPlan(), consistency,
                                                                      Range.makeRowRange(part), 1);
            List<InetAddressAndPort> candidates = new ArrayList<>();
            for (Replica replica : plan.readCandidates())
            {
                // a node that does not know the verb would close the connection
                if (knownVerbs.computeIfAbsent(replica.endpoint(), JsonIndexVerbs::isKnownBy))
                    candidates.add(replica.endpoint());
            }
            for (TokenIntervals tokens : ReadRanges.sliceParts(part))
            {
                if (searchesEveryCopy && consistency == ConsistencyLevel.EACH_QUORUM
                    && strategy instanceof NetworkTopologyStrategy)
                    ranges.addAll(SortReplicas.RingRange.ofDatacenters(tokens, candidates, plan.contacts().endpoints(),
                                                                       snitch::getDatacenter));
                else
                    ranges.add(new SortReplicas.RingRange(tokens, candidates,
                                                          searchesEveryCopy ? plan.contacts().size() : 1));
            }
        }
        return ranges;
    }

    /**
     * @return the ranges between the tokens of the nodes, none of which wraps around
     */
    List<Range<Token>> ringParts()
    {
        TokenMetadata ring = Keyspace.open(table.keyspace).getReplicationStrategy().getTokenMetadata();
        List<Range<Token>> parts = new ArrayList<>();
        Token left = table.partitioner.getMinimumToken();
        for (Token right : ring.sortedTokens())
        {
            if (right.isMinimum())
                continue;
            parts.add(new Range<>(left, right));
            left = right;
        }
        parts.add(new Range<>(left, table.partitioner.getMinimumToken()));
        return parts;
    }

    /**
     * Sends the requests of a call of {@link SortReplicas.Transport#search} and waits for the answers.
     *
     * @param messages one for each of the requests
     * @param maxOwed while more replicas owe an answer, no slow one is replaced
     */
    List<SortReplicas.Answer> send(List<SortReplicas.Request> requests,
                                   List<SortRequest> messages,
                                   SortReplicas.Replacements replacements,
                                   long deadline,
                                   int maxOwed)
    {
        List<Search> started = new ArrayList<>(requests.size());
        List<SortReplicas.Answer> answers = new ArrayList<>(requests.size());
        try
        {
            for (int i = 0; i < requests.size(); i++)
            {
                Search search = new Search(requests.get(i).endpoint, messages.get(i));
                started.add(search);
                search.start(deadline);
            }
            // the other half is for the replicas that take the place of slow ones
            long now = preciseTime.now();
            long moveAt = now + (deadline - now) / 2;
            for (Search search : started)
                answers.add(search.awaitEnd(moveAt) ? search.result() : null);
            if (answers.contains(null))
                awaitThoseWithoutReplacement(started, answers, replacements, maxOwed, deadline);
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
     * @param maxOwed as in {@link #send}
     */
    private void awaitThoseWithoutReplacement(List<Search> started,
                                              List<SortReplicas.Answer> answers,
                                              SortReplicas.Replacements replacements,
                                              int maxOwed,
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
            boolean mayReplace = Collections.frequency(answers, null) <= maxOwed;
            boolean[] canReplace = mayReplace ? replacements.canReplace(answers) : new boolean[answers.size()];
            awaited = -1;
            for (int i = 0; i < started.size() && awaited < 0; i++)
            {
                if (answers.get(i) == null && !canReplace[i])
                    awaited = i;
            }
            if (awaited < 0)
                continue;
            Search search = started.get(awaited);
            // the end of another one can change which are replaced
            long until = mayReplace ? deadline : Math.min(deadline, preciseTime.now() + LIVENESS_CHECK_NANOS);
            if (!search.awaitEnd(until))
            {
                if (preciseTime.now() >= deadline)
                    throw new ReadTimeoutException(consistency, 0, started.size(), false);
                if (FailureDetector.instance.isAlive(search.endpoint))
                    continue;
            }
            answers.set(awaited, search.result());
        }
        for (int i = 0; i < started.size(); i++)
        {
            if (answers.get(i) == null)
                answers.set(i, started.get(i).result());
        }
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
