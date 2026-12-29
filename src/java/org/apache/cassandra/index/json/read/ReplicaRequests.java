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
import org.apache.cassandra.exceptions.InvalidRequestException;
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
    private static final SortReplicas.Answer NOT_WAITED_FOR = new SortReplicas.Answer(null, null);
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
     * miss, or of the reasons of the index for which the statement fails.
     *
     * @param order null for a search that is not continued
     * @param searchesEveryCopy whether as many replicas search each token as the level reads, rather than one
     * @param deadline after which it does not start again
     * @param search made on the replicas of the ring as it is
     */
    <T> T search(@Nullable SortOrder order, boolean searchesEveryCopy, SortReplicas.Transport transport, long deadline,
                 Function<SortReplicas, T> search)
    {
        try
        {
            return searchRing(order, searchesEveryCopy, transport, deadline, search);
        }
        catch (ReadFailureException e)
        {
            FailureWarning.warn(expression, e);
            throw e;
        }
    }

    private <T> T searchRing(@Nullable SortOrder order, boolean searchesEveryCopy, SortReplicas.Transport transport,
                             long deadline, Function<SortReplicas, T> search)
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
                InvalidRequestException refused = ExpensiveQuery.refused(expression, e);
                if (refused != null)
                    throw refused;
                // the replicas asked may not be those of the rows any more
                if (ring.getRingVersion() == version || preciseTime.now() >= deadline)
                    throw e;
                continue;
            }
            // else a node that joined meanwhile can have rows that the search did not see
            if (ring.getRingVersion() == version)
            {
                expression.warnIncomplete(replicas.lacksReceivedRows(), replicas.lacksHintedRows(), replicas.leftOut());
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
     * of all that took its place, whichever is complete first. An answer that leaves out tokens is used when the others
     * cannot complete theirs. The search fails as soon as nobody is left for some tokens.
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
        /** Until when a replica that others wait for is not asked for the tokens of one that refused: it may refuse. */
        private final long refusalsUntil;
        /**
         * When tokens that a replica may still answer for are searched where a few of their rows may lack: not before
         * the first time, since a replica that has them complete can be a little slow, nor after the second one, so
         * that there is time left for it.
         */
        private final long incompleteFrom;
        private final long incompleteAtLast;
        /** From when a replica that had no room for a copy can be given a request that takes a place in its queue. */
        private final long refusedFrom;
        private List<Search> roots = List.of();
        private final List<Search> all = new ArrayList<>();
        /** Those that have ended. */
        private final BlockingQueue<Search> ended = BlockingQueues.newBlockingQueue();
        /** When something is to be done though no search ends. */
        private long wakeUpAt;
        /** Why some tokens can have no answer; null while each may have one. */
        @Nullable
        private RequestFailureReason nobodyIsLeft;

        private Round(Messages messages, SortReplicas.Replacements replacements, long deadline)
        {
            long now = preciseTime.now();
            this.messages = messages;
            this.replacements = replacements;
            this.deadline = deadline;
            this.nextLimit = (deadline - now) / 3;
            this.firstLimit = Math.min(nextLimit, settings.search_move_after.to(TimeUnit.NANOSECONDS));
            this.incompleteFrom = now + nextLimit;
            this.incompleteAtLast = now + 2 * nextLimit;
            this.refusedFrom = now + firstLimit;
            this.refusalsUntil = now + settings.search_queue_timeout.to(TimeUnit.NANOSECONDS);
        }

        @Nullable
        private List<SortReplicas.Answer> run(List<SortReplicas.Request> requests,
                                              @Nullable Predicate<List<SortAnswer>> isEnough)
        {
            roots = start(requests, 1);
            while (true)
            {
                noteEnded();
                wakeUpAt = Math.min(deadline, preciseTime.now() + LIVENESS_CHECK_NANOS);
                for (Search search : roots)
                    advance(search, false);
                if (isEnough != null && isEnough.test(usable(roots)))
                    return null;
                if (areAnswered(roots))
                    return answers(roots);
                if (nobodyIsLeft != null)
                    throw replacements.failure(nobodyIsLeft);
                long now = preciseTime.now();
                if (now >= deadline)
                    throw timeout();
                awaitEnd(wakeUpAt - now);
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

        /** All of them first, so that no token is given to a replica that has just failed or left it out. */
        private void noteEnded()
        {
            for (Search search = ended.poll(); search != null; search = ended.poll())
            {
                if (!search.isPending())
                    continue;
                search.takeOutcome();
                if (search.outcome.answer != null)
                    replacements.answered(search.request, search.outcome.answer);
                else
                    replacements.failed(search.request, search.outcome.failure);
                // no other replica can answer, also when this one only helped another that still may
                if (search.outcome.failure == RequestFailureReason.INDEX_RESULT_TOO_LARGE)
                    nobodyIsLeft = search.outcome.failure;
            }
            for (Search search : all)
            {
                if (search.isPending() && !nodes.isAlive(search.endpoint()))
                {
                    search.giveUp(RequestFailureReason.TIMEOUT);
                    replacements.failed(search.request, RequestFailureReason.TIMEOUT);
                }
            }
        }

        /**
         * Gives the tokens that a replica does not answer for, or not soon, to others.
         *
         * @param isBeside whether another replica may still answer for the tokens of the search
         */
        private void advance(Search search, boolean isBeside)
        {
            if (search.isPending())
            {
                if (search.substitutes == null)
                    replaceSlow(search);
            }
            else if (search.substitutes == null)
            {
                replaceMissing(search, isBeside);
            }
            else if (!search.isAside && !search.isSettled && search.outcome.answer != null)
            {
                // it was slow, and the others have not ended
                if (search.missing().intervals().isEmpty())
                    drop(search);
                else
                    search.isAside = true;
            }
            search.isSettled = search.outcome != null;
            if (search.substitutes == null)
                return;
            boolean mayAnswer = search.isPending() || search.isAside;
            for (Search substitute : search.substitutes)
                advance(substitute, isBeside || mayAnswer);
            if (!mayAnswer)
                return;
            if (areAnswered(search.substitutes))
            {
                search.isAside = false;
                replacements.beaten(search.request, search.notRefused());
                search.giveUp(null);
            }
            else if (search.isAside && isAnyExhausted(search.substitutes))
            {
                search.isAside = false;
                drop(search);
                replaceMissing(search, isBeside);
            }
        }

        private void replaceSlow(Search search)
        {
            long now = preciseTime.now();
            long limit = limit(search);
            long slowAt = search.startedAt + limit;
            long lateAt = lateAt(slowAt, limit);
            boolean isLate = now >= lateAt;
            if (now < slowAt)
                wakeUpAt(slowAt);
            else if (!isLate)
                wakeUpAt(lateAt);
            if (now < slowAt || deadline - now < LEAST_NANOS_FOR_A_MOVE
                || owing(roots).size() > settings.search_max_moved)
                return;
            TokenIntervals tokens = search.request.tokens;
            List<SortReplicas.Request> requests =
                replacements.replace(search.request, tokens, RequestFailureReason.TIMEOUT, true, Set.of());
            if (requests == null && isLate)
                requests = replaceLate(search, tokens, RequestFailureReason.TIMEOUT);
            long exhaustedAt = exhaustedAt(search);
            search.isExhausted = requests == null && now >= exhaustedAt;
            if (now < exhaustedAt)
                wakeUpAt(exhaustedAt);
            if (requests != null)
                startSubstitutes(search, requests);
        }

        /**
         * @return when a search that nobody could help at a time has not been answered for too long: after the time of
         * another slow one, but early enough for those that may lack a few rows
         */
        private long lateAt(long from, long limit)
        {
            return Math.max(from, Math.min(from + limit, incompleteAtLast));
        }

        /**
         * @return until when the work of a search that has not ended is not given up, though nobody can help it: not
         * sooner because the statement has little time
         */
        private long exhaustedAt(Search search)
        {
            return search.startedAt + 2 * (usualLimit(search) + refreshDelay());
        }

        /** For what a search that has ended does not answer for. */
        private void replaceMissing(Search search, boolean isBeside)
        {
            TokenIntervals missing = search.missing();
            if (missing.intervals().isEmpty())
                return;
            RequestFailureReason reason = search.reasonOfMissing();
            boolean isRefused = reason == RequestFailureReason.INDEX_OVERLOADED && !search.isRefusedCopy()
                                && !search.request.isAfterOverload;
            long now = preciseTime.now();
            Set<InetAddressAndPort> avoided = isRefused && now < refusalsUntil ? owing(roots) : Set.of();
            List<SortReplicas.Request> requests =
                replacements.replace(search.request, missing, reason, isBeside, avoided);
            if (requests == null && !avoided.isEmpty())
            {
                // also when none of them could be asked, which is only known then
                wakeUpAt(refusalsUntil);
                return;
            }
            if (requests == null)
            {
                search.isExhausted = true;
                if (!isBeside)
                {
                    requests = replacements.replaceIncomplete(search.request, missing, reason);
                    if (requests == null)
                        requests = replaceByCopies(search, missing, reason);
                }
                else
                {
                    long lateAt = lateAt(search.endedAt, limit(search));
                    if (now >= lateAt)
                        requests = replaceLate(search, missing, reason);
                    else
                        wakeUpAt(lateAt);
                }
            }
            if (requests != null)
                startSubstitutes(search, requests);
            else if (!isBeside)
                nobodyIsLeft = reason;
        }

        /**
         * No replica was left to help one that may still answer, and it has not for some time: those that others were
         * faster than, those that had no room for a copy, then those that may lack a few rows.
         */
        @Nullable
        private List<SortReplicas.Request> replaceLate(Search search, TokenIntervals tokens,
                                                       RequestFailureReason reason)
        {
            List<SortReplicas.Request> requests = null;
            if (replacements.releaseBeaten(search.request, tokens))
                requests = replacements.replace(search.request, tokens, reason, true, Set.of());
            long now = preciseTime.now();
            if (requests == null && now >= refusedFrom)
                requests = replacements.replaceRefused(search.request, tokens, reason);
            if (requests == null && now >= incompleteFrom)
                requests = replacements.replaceIncomplete(search.request, tokens, reason);
            // the first of them is not after the second one
            if (requests == null && now < incompleteFrom)
                wakeUpAt(now < refusedFrom ? refusedFrom : incompleteFrom);
            return requests;
        }

        /**
         * When several replicas search each token, one that only helps a slow one, or that was slower than others, can
         * be the last one left for the tokens of another that failed.
         */
        @Nullable
        private List<SortReplicas.Request> replaceByCopies(Search failed, TokenIntervals tokens,
                                                           RequestFailureReason reason)
        {
            List<SortReplicas.Request> requests = null;
            if (replacements.releaseBeaten(failed.request, tokens))
                requests = replacements.replaceIncomplete(failed.request, tokens, reason);
            for (Search search : all)
            {
                if (requests != null)
                    break;
                if (search.substitutes == null || !search.isPending() && !search.isAside
                    || TokenIntervals.intersection(search.request.tokens, tokens).intervals().isEmpty())
                    continue;
                search.isAside = false;
                drop(search);
                requests = replacements.replaceIncomplete(failed.request, tokens, reason);
            }
            return requests;
        }

        /** While both can answer, what they send together stays below what the first one could. */
        private void startSubstitutes(Search search, List<SortReplicas.Request> requests)
        {
            boolean holdsMemory = search.isPending() || search.outcome.answer != null;
            search.isExhausted = false;
            search.substitutes = start(requests, holdsMemory ? search.parts * 2 : search.parts);
        }

        private void wakeUpAt(long at)
        {
            wakeUpAt = Math.min(wakeUpAt, at);
        }

        /** Ends the searches that took the place of one whose answer is used. */
        private void drop(Search search)
        {
            for (Search substitute : search.substitutes)
            {
                if (substitute.substitutes != null)
                    drop(substitute);
                replacements.discard(substitute.request, substitute.notRefused());
                substitute.giveUp(null);
            }
            search.substitutes = null;
        }

        /** After how long another replica is to help, which must have the time for it. */
        private long limit(Search search)
        {
            return Math.min(nextLimit, usualLimit(search)) + refreshDelay();
        }

        private long refreshDelay()
        {
            return expression.ids().expression().waitsForRefresh()
                   ? TimeUnit.MILLISECONDS.toNanos(settings.refresh_max_interval_ms)
                   : 0;
        }

        /**
         * A multiple of what the answers of the statement took for the same part of the ring.
         */
        private long usualLimit(Search search)
        {
            // a replica that had no room has not worked: the time runs only for the one that it was to help
            long limit = search.request.isSubstitute && !search.isRefusedCopy() ? nextLimit : firstLimit;
            if (!timesOfRing.isEmpty())
            {
                List<Double> sorted = new ArrayList<>(timesOfRing);
                Collections.sort(sorted);
                double expected = sorted.get(sorted.size() / 2) * SortReplicas.share(search.request.tokens);
                limit = Math.max(LEAST_NANOS_FOR_A_MOVE, (long) (SLOW_FACTOR * expected));
            }
            return limit;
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

        /** Whether each token of the searches has an answer. */
        private boolean areAnswered(List<Search> searches)
        {
            for (Search search : searches)
            {
                if (search.isPending() || search.isAside)
                    return false;
                if (search.substitutes != null ? !areAnswered(search.substitutes)
                                               : !search.missing().intervals().isEmpty())
                    return false;
            }
            return true;
        }

        /**
         * Whether some token of the searches can have no answer, unless one that may lack rows, or that of a replica
         * that is slow and nobody can help.
         */
        private boolean isAnyExhausted(List<Search> searches)
        {
            for (Search search : searches)
            {
                if (search.isExhausted)
                    return true;
                // one that is not late may answer without those that were to help it
                if (search.substitutes != null && (!search.isPending() || preciseTime.now() >= exhaustedAt(search))
                    && isAnyExhausted(search.substitutes))
                    return true;
            }
            return false;
        }

        /**
         * A replica that failed says more than one that is silent.
         */
        private RuntimeException timeout()
        {
            RequestFailureReason last = RequestFailureReason.TIMEOUT;
            for (Search search : all)
            {
                if (search.isPending())
                    replacements.failed(search.request, RequestFailureReason.TIMEOUT);
                else if (search.isExhausted && !search.isRefusedCopy())
                    last = search.reasonOfMissing();
            }
            return replacements.failure(last);
        }

        /** @return the answers so far, none of which has a token of another one */
        private List<SortAnswer> usable(List<Search> searches)
        {
            List<SortAnswer> answers = new ArrayList<>();
            for (Search search : searches)
            {
                if (search.outcome != null && search.outcome.answer != null)
                    answers.add(search.outcome.answer);
                if (search.substitutes != null && !search.isAside)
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
        /** Set by the thread that receives it, or by that of the statement when nobody waits for it any more. */
        private final AtomicReference<SortReplicas.Answer> received = new AtomicReference<>();
        /** Written before it is in {@link #ended}. */
        private long receivedAt;

        // used by the thread of the statement
        long startedAt;
        long endedAt;
        /** Null while it is waited for. */
        @Nullable
        SortReplicas.Answer outcome;
        /** Null until it is needed. */
        @Nullable
        private TokenIntervals missing;
        /** Those that have the tokens for which the replica has not answered. */
        @Nullable
        List<Search> substitutes;
        /** Whether what became of it was compared with the substitutes. */
        boolean isSettled;
        /** Whether its answer leaves out tokens, and the substitutes may still answer for all of them. */
        boolean isAside;
        /** Whether no replica is left that has the tokens complete. */
        boolean isExhausted;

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
            return outcome == null;
        }

        void takeOutcome()
        {
            outcome = received.get();
            endedAt = receivedAt;
            if (outcome.answer == null)
                return;
            double searched = SortReplicas.share(TokenIntervals.difference(request.tokens, missing()));
            // one that leaves out all its tokens does not say how long a search takes
            if (searched > 0)
                timesOfRing.add(Math.max(1, endedAt - startedAt - outcome.answer.counters.queuedNanos) / searched);
        }

        /**
         * Cancels it unless it has ended. What it answered or will answer is not kept.
         *
         * @param reason null when others were faster
         */
        void giveUp(@Nullable RequestFailureReason reason)
        {
            outcome = new SortReplicas.Answer(null, reason);
            endedAt = preciseTime.now();
            missing = null;
            isExhausted = false;
            cancel();
        }

        /** @return the tokens that it does not answer for, once it has ended */
        TokenIntervals missing()
        {
            if (missing == null)
                missing = outcome.answer == null ? request.tokens
                                                 : SortReplicas.excluded(request.tokens, outcome.answer);
            return missing;
        }

        RequestFailureReason reasonOfMissing()
        {
            if (outcome == null)
                return RequestFailureReason.TIMEOUT;
            return outcome.answer == null ? outcome.failure : SortReplicas.reasonOfExcluded(outcome.answer);
        }

        /** Whether the replica had no room for a request that others may answer. */
        boolean isRefusedCopy()
        {
            return request.isCopy && outcome != null && outcome.failure == RequestFailureReason.INDEX_OVERLOADED;
        }

        /** @return the tokens that the replica has not said that it cannot search */
        TokenIntervals notRefused()
        {
            if (outcome != null && outcome.failure != null)
                return TokenIntervals.NONE;
            return outcome == null || outcome.answer == null ? request.tokens
                                                             : TokenIntervals.difference(request.tokens, missing());
        }

        /** Sends nothing when it has ended. */
        void cancel()
        {
            if (received.getAndSet(NOT_WAITED_FOR) == null)
                nodes.cancel(endpoint(), message.id);
        }

        private void end(SortReplicas.Answer outcome)
        {
            long now = preciseTime.now();
            if (!received.compareAndSet(null, outcome))
                return;
            receivedAt = now;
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
