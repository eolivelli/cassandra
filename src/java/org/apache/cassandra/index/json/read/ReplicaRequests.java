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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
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
import org.apache.cassandra.utils.concurrent.BlockingQueues;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;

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

    /** The nodes that search. */
    @VisibleForTesting
    interface Nodes
    {
        void search(InetAddressAndPort endpoint, SortRequest request, long deadline, NodeSearches.Reply reply);

        void cancel(InetAddressAndPort endpoint, TimeUUID id);

        boolean isAlive(InetAddressAndPort endpoint);
    }

    /** This node, without a message, and the others. */
    private static final class ClusterNodes implements Nodes
    {
        private final Searches searches;

        private ClusterNodes(Searches searches)
        {
            this.searches = searches;
        }

        private static boolean isLocal(InetAddressAndPort endpoint)
        {
            return endpoint.equals(FBUtilities.getBroadcastAddressAndPort());
        }

        @Override
        public void search(InetAddressAndPort endpoint, SortRequest request, long deadline, NodeSearches.Reply reply)
        {
            if (isLocal(endpoint))
                searches.search(request, deadline, reply);
            else
                MessagingService.instance().sendWithCallback(
                    Message.out(Verb.JSON_INDEX_SEARCH_REQ, request, deadline)
                           .withFlag(MessageFlag.CALL_BACK_ON_FAILURE),
                    endpoint, new Callback(reply));
        }

        @Override
        public void cancel(InetAddressAndPort endpoint, TimeUUID id)
        {
            if (isLocal(endpoint))
                searches.cancel(id);
            else
                MessagingService.instance().send(Message.out(Verb.JSON_INDEX_CANCEL_REQ, id), endpoint);
        }

        @Override
        public boolean isAlive(InetAddressAndPort endpoint)
        {
            return FailureDetector.instance.isAlive(endpoint);
        }
    }

    private static final class Callback implements RequestCallback<SortAnswer>
    {
        private final NodeSearches.Reply reply;

        private Callback(NodeSearches.Reply reply)
        {
            this.reply = reply;
        }

        @Override
        public void onResponse(Message<SortAnswer> message)
        {
            reply.answer(message.payload);
        }

        @Override
        public void onFailure(InetAddressAndPort from, RequestFailureReason reason)
        {
            reply.failure(reason);
        }

        @Override
        public boolean invokeOnFailure()
        {
            return true;
        }
    }

    /** What is sent to a replica. */
    interface Messages
    {
        /**
         * @param parts as many answers of this size can be held at once
         */
        SortRequest create(SortReplicas.Request request, int parts);
    }

    /** The least time after which a replica is slow, and that another one is given to take its place. */
    private static final long LEAST_NANOS_FOR_A_MOVE = TimeUnit.MILLISECONDS.toNanos(100);
    /** A replica is slow after this many times the time expected. */
    private static final int SLOW_FACTOR = 3;
    /** How often a search that lasts is checked against the state of its node. */
    private static final long LIVENESS_CHECK_NANOS = TimeUnit.MILLISECONDS.toNanos(200);

    private final TableMetadata table;
    private final PartitionRangeReadQuery range;
    private final JsonExpression expression;
    private final ConsistencyLevel consistency;
    private final Nodes nodes;
    private final JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
    /** How long each answer of the statement took without its time in a queue, as if it were for the whole ring. */
    private final List<Double> timesOfRing = new ArrayList<>();

    /**
     * @param range the read of all the rows that match the expression
     */
    ReplicaRequests(PartitionRangeReadQuery range, JsonExpression expression, ConsistencyLevel consistency,
                    Searches searches)
    {
        this(range, expression, consistency, new ClusterNodes(searches));
    }

    @VisibleForTesting
    ReplicaRequests(PartitionRangeReadQuery range, JsonExpression expression, ConsistencyLevel consistency, Nodes nodes)
    {
        this.table = range.metadata();
        this.range = range;
        this.expression = expression;
        this.consistency = consistency;
        this.nodes = nodes;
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
     * <p>
     * Other replicas take the tokens of one that fails or excludes them at once, while the rest goes on. Those of one
     * that is only slow are given to others too, and it goes on beside them: what is used is either its answer or those
     * of all that took its place, whichever is complete first.
     *
     * @param isEnough whether the search can end with these answers, each of other tokens; null when all are needed
     * @return null when it ended early
     */
    @Nullable
    List<SortReplicas.Answer> send(List<SortReplicas.Request> requests,
                                   Messages messages,
                                   SortReplicas.Replacements replacements,
                                   long deadline,
                                   @Nullable Predicate<List<SortAnswer>> isEnough)
    {
        Round round = new Round(messages, replacements, deadline);
        try
        {
            return round.run(requests, isEnough);
        }
        finally
        {
            round.cancelAll();
        }
    }

    /** The searches of some tokens each, and those that took their places. Used by the thread of the statement. */
    private final class Round
    {
        private final Messages messages;
        private final SortReplicas.Replacements replacements;
        private final long deadline;
        /** After how long the first replica of some tokens is slow, and one that took its place, without any answer. */
        private final long firstLimit;
        private final long nextLimit;
        private final List<Search> all = new ArrayList<>();
        /** Those that have ended. */
        private final BlockingQueue<Search> ended = BlockingQueues.newBlockingQueue();

        private Round(Messages messages, SortReplicas.Replacements replacements, long deadline)
        {
            this.messages = messages;
            this.replacements = replacements;
            this.deadline = deadline;
            this.nextLimit = (deadline - preciseTime.now()) / 3;
            this.firstLimit = Math.min(nextLimit, settings.search_move_after.to(TimeUnit.NANOSECONDS));
        }

        @Nullable
        private List<SortReplicas.Answer> run(List<SortReplicas.Request> requests,
                                              @Nullable Predicate<List<SortAnswer>> isEnough)
        {
            List<Search> searches = start(requests, 1);
            while (true)
            {
                noteEnded();
                for (Search search : searches)
                    advance(search, searches);
                if (isEnough != null && isEnough.test(usable(searches)))
                    return null;
                if (areComplete(searches))
                    return answers(searches);
                long now = preciseTime.now();
                if (now >= deadline)
                    throw new ReadTimeoutException(consistency, 0, searches.size(), false);
                awaitEnd(Math.min(Math.min(deadline, now + LIVENESS_CHECK_NANOS), nextMove(now)) - now);
            }
        }

        private List<Search> start(List<SortReplicas.Request> requests, int parts)
        {
            List<Search> started = new ArrayList<>(requests.size());
            for (SortReplicas.Request request : requests)
            {
                Search search = new Search(request, parts * requests.size(), messages, ended);
                started.add(search);
                all.add(search);
                search.start(deadline);
            }
            return started;
        }

        private void awaitEnd(long nanos)
        {
            try
            {
                Search search = ended.poll(nanos, TimeUnit.NANOSECONDS);
                if (search != null)
                    ended.add(search);
            }
            catch (InterruptedException e)
            {
                throw new UncheckedInterruptedException(e);
            }
        }

        /** All of them first, so that no token is given to a replica that has just failed. */
        private void noteEnded()
        {
            for (Search search = ended.poll(); search != null; search = ended.poll())
                search.takeOutcome();
            for (Search search : all)
            {
                if (search.outcome == null && !search.isDropped && !nodes.isAlive(search.endpoint()))
                    search.giveUp();
                if (search.outcome != null && search.outcome.failure != null && !search.isNoted && !search.isDropped)
                {
                    search.isNoted = true;
                    replacements.failed(search.request, search.outcome.failure);
                }
            }
        }

        /** Gives the tokens that a replica does not answer for, or not soon, to others. */
        private void advance(Search search, List<Search> roots)
        {
            if (search.outcome == null && search.substitutes == null)
            {
                long now = preciseTime.now();
                if (now >= search.startedAt + limit(search) && deadline - now >= LEAST_NANOS_FOR_A_MOVE
                    && owing(roots).size() <= settings.search_max_moved)
                    replace(search, search.request.tokens, RequestFailureReason.TIMEOUT);
            }
            else if (search.outcome != null && !search.isReplaced)
            {
                search.isReplaced = true;
                if (search.outcome.answer != null)
                {
                    drop(search.substitutes);
                    search.substitutes = null;
                    if (!search.excluded().intervals().isEmpty())
                        replace(search, search.excluded(), RequestFailureReason.INDEX_NOT_AVAILABLE);
                }
                // else those that took its place already have its tokens
                else if (search.substitutes == null)
                {
                    replace(search, search.request.tokens, search.outcome.failure);
                }
            }
            if (search.substitutes == null)
                return;
            for (Search substitute : search.substitutes)
                advance(substitute, roots);
            if (search.outcome == null && haveAnswers(search.substitutes))
            {
                search.isReplaced = true;
                search.giveUp();
            }
        }

        private void replace(Search search, TokenIntervals tokens, RequestFailureReason reason)
        {
            List<SortReplicas.Request> requests = replacements.replace(search.request, tokens, reason);
            if (requests != null)
                search.substitutes = start(requests, search.parts);
        }

        private void drop(@Nullable List<Search> substitutes)
        {
            if (substitutes == null)
                return;
            for (Search substitute : substitutes)
            {
                substitute.isDropped = true;
                substitute.cancel();
                replacements.discard(substitute.request);
                drop(substitute.substitutes);
            }
        }

        /**
         * A multiple of what the answers of the statement took for the same part of the ring.
         */
        private long limit(Search search)
        {
            long limit = search.request.isSubstitute ? nextLimit : firstLimit;
            if (!timesOfRing.isEmpty())
            {
                List<Double> sorted = new ArrayList<>(timesOfRing);
                Collections.sort(sorted);
                double expected = sorted.get(sorted.size() / 2) * SortReplicas.share(search.request.tokens);
                limit = Math.max(LEAST_NANOS_FOR_A_MOVE, (long) (SLOW_FACTOR * expected));
            }
            if (expression.ids().expression().waitsForRefresh())
                limit += TimeUnit.MILLISECONDS.toNanos(settings.refresh_max_interval_ms);
            return limit;
        }

        /** @return when the next search is slow, after now */
        private long nextMove(long now)
        {
            long next = Long.MAX_VALUE;
            for (Search search : all)
            {
                long at = search.startedAt + limit(search);
                if (search.isPending() && search.substitutes == null && at > now)
                    next = Math.min(next, at);
            }
            return next;
        }

        /** @return the replicas that the searches wait for */
        private Set<InetAddressAndPort> owing(List<Search> searches)
        {
            Set<InetAddressAndPort> endpoints = new HashSet<>();
            for (Search search : searches)
            {
                if (search.isPending())
                    endpoints.add(search.endpoint());
                if (search.substitutes != null)
                    endpoints.addAll(owing(search.substitutes));
            }
            return endpoints;
        }

        /** Whether nothing is to come any more: what no replica answered for is a failure. */
        private boolean areComplete(List<Search> searches)
        {
            for (Search search : searches)
            {
                if (search.outcome == null || search.substitutes != null && !areComplete(search.substitutes))
                    return false;
            }
            return true;
        }

        /** Whether the searches have an answer for each of their tokens. */
        private boolean haveAnswers(List<Search> searches)
        {
            for (Search search : searches)
            {
                if (search.outcome == null)
                    return false;
                boolean isWhole = search.outcome.answer != null && search.excluded().intervals().isEmpty();
                if (!isWhole && (search.substitutes == null || !haveAnswers(search.substitutes)))
                    return false;
            }
            return true;
        }

        /** @return the answers so far, none of which has a token of another one */
        private List<SortAnswer> usable(List<Search> searches)
        {
            List<SortAnswer> answers = new ArrayList<>();
            for (Search search : searches)
            {
                if (search.outcome == null)
                    continue;
                if (search.outcome.answer != null)
                    answers.add(search.outcome.answer);
                if (search.substitutes != null)
                    answers.addAll(usable(search.substitutes));
            }
            return answers;
        }

        private List<SortReplicas.Answer> answers(List<Search> searches)
        {
            List<SortReplicas.Answer> answers = new ArrayList<>(searches.size());
            for (Search search : searches)
            {
                List<SortReplicas.Substitute> substitutes = null;
                if (search.substitutes != null)
                {
                    substitutes = new ArrayList<>(search.substitutes.size());
                    List<SortReplicas.Answer> theirs = answers(search.substitutes);
                    for (int i = 0; i < theirs.size(); i++)
                        substitutes.add(new SortReplicas.Substitute(search.substitutes.get(i).request, theirs.get(i)));
                }
                answers.add(new SortReplicas.Answer(search.outcome.answer, search.outcome.failure, substitutes));
            }
            return answers;
        }

        private void cancelAll()
        {
            for (Search search : all)
                search.cancel();
        }
    }

    /** A request to one replica, which can be this node. */
    private final class Search implements NodeSearches.Reply
    {
        final SortReplicas.Request request;
        /** How many searches share what the statement can hold. */
        final int parts;
        private final SortRequest message;
        private final BlockingQueue<Search> ended;
        /** Set by the thread that receives it, once. */
        private final AtomicReference<SortReplicas.Answer> received = new AtomicReference<>();
        private long endedAt;

        // used by the thread of the statement
        long startedAt;
        /** Null while it is waited for. */
        @Nullable
        SortReplicas.Answer outcome;
        /** Those that have the tokens for which the replica has not answered. */
        @Nullable
        List<Search> substitutes;
        /** Whether other replicas were looked for after its end. */
        boolean isReplaced;
        /** Whether its failure is known to {@link SortReplicas}. */
        boolean isNoted;
        /** Whether the replica whose place it took has answered. */
        boolean isDropped;
        private boolean isCancelled;

        Search(SortReplicas.Request request, int parts, Messages messages, BlockingQueue<Search> ended)
        {
            this.request = request;
            this.parts = parts;
            this.message = messages.create(request, parts);
            this.ended = ended;
        }

        InetAddressAndPort endpoint()
        {
            return request.endpoint;
        }

        void start(long deadline)
        {
            startedAt = preciseTime.now();
            nodes.search(endpoint(), message, deadline, this);
        }

        boolean isPending()
        {
            return outcome == null && !isDropped;
        }

        /** Uses what came, unless the search was given up before. */
        void takeOutcome()
        {
            if (!isPending())
                return;
            outcome = received.get();
            if (outcome.answer == null)
                return;
            long nanos = Math.max(1, endedAt - startedAt - outcome.answer.counters.queuedNanos);
            timesOfRing.add(nanos / SortReplicas.share(request.tokens));
        }

        /** It does not answer in time, or others have. */
        void giveUp()
        {
            outcome = new SortReplicas.Answer(null, RequestFailureReason.TIMEOUT);
            cancel();
        }

        /** @return the tokens that its answer leaves out */
        TokenIntervals excluded()
        {
            return SortReplicas.excluded(request.tokens, outcome.answer);
        }

        void cancel()
        {
            if (isCancelled || received.get() != null)
                return;
            isCancelled = true;
            nodes.cancel(endpoint(), message.id);
        }

        private void end(SortReplicas.Answer outcome)
        {
            long now = preciseTime.now();
            if (!received.compareAndSet(null, outcome))
                return;
            endedAt = now;
            // which makes the time visible too
            ended.add(this);
        }

        @Override
        public void answer(SortAnswer answer)
        {
            end(new SortReplicas.Answer(answer, null));
        }

        @Override
        public void failure(RequestFailureReason reason)
        {
            end(new SortReplicas.Answer(null, reason));
        }
    }
}
