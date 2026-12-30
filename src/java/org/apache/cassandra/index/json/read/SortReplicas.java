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
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.json.engine.SortOrder;
import org.apache.cassandra.index.json.engine.SortPosition;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.locator.InetAddressAndPort;

/**
 * Which replica of a sorted query or of a count searches which tokens. Each token of the ring is given to as many
 * replicas as its range asks for. When one fails, or says that some of its tokens are not indexed, those tokens go to
 * other replicas, never to one that had them before; when none is left the query fails, with the reason of each replica
 * that failed. Those that a replica left out since its index may lack a few of their rows are the exception: when no
 * other replica is left, it searches them.
 */
final class SortReplicas implements SortMerge.Replicas
{
    private static final Logger logger = LoggerFactory.getLogger(SortReplicas.class);
    private static final double RING = size(TokenIntervals.ALL);

    /** Sends the requests. */
    interface Transport
    {
        /**
         * Sends every request and waits for the answers.
         *
         * @param replacements gives the requests to send in place of those that are slow or fail
         * @return the answer of each request, in the same order; null when the search can end without them
         * @throws ReadTimeoutException if the time of the query is over
         */
        @Nullable
        List<Answer> search(List<Request> requests, Replacements replacements);
    }

    /** The replicas that are left while a {@link Transport} waits. Used by the thread that waits. */
    interface Replacements
    {
        /**
         * The replica is the last choice for other tokens from now on. One that refused a copy gets no other copy, but
         * can be asked for the same tokens once they are needed.
         */
        void failed(Request request, RequestFailureReason reason);

        /**
         * Others were faster than the replica, which is the last choice for other tokens from now on.
         *
         * @param tokens those that it could still be asked for, with {@link #releaseBeaten}
         */
        void beaten(Request request, TokenIntervals tokens);

        /**
         * Takes back the tokens for which others were faster, in this search or in an earlier one of the query, from
         * the replicas that can take the place of the one of the request.
         *
         * @return whether some replica can be asked for some of the tokens again
         */
        boolean releaseBeaten(Request request, TokenIntervals tokens);

        /**
         * Tells which tokens the replica left out, and why.
         */
        void answered(Request request, SortAnswer answer);

        /**
         * Gives tokens of a request to replicas that did not have them, or to none.
         *
         * @param reason why others are to search them, a timeout for a request that is only slow
         * @param areCopies whether the new requests are {@link Request#isCopy copies}
         * @param avoided replicas that get no token
         * @return requests that have all the tokens, null when no replica is left for some of them or when no other one
         * is to be asked after such a failure
         */
        @Nullable
        List<Request> replace(Request request, TokenIntervals tokens, RequestFailureReason reason, boolean areCopies,
                              Set<InetAddressAndPort> avoided);

        /**
         * As {@link #replace}, some time after replicas refused copies: these are asked too, with requests that wait
         * until there is room.
         */
        @Nullable
        List<Request> replaceRefused(Request request, TokenIntervals tokens, RequestFailureReason reason);

        /**
         * As {@link #replaceRefused}, and what is left goes to replicas that said that their index may lack a few rows
         * of it.
         */
        @Nullable
        List<Request> replaceIncomplete(Request request, TokenIntervals tokens, RequestFailureReason reason);

        /**
         * Takes tokens back that the methods above gave to a request, whose answer is not used.
         */
        void discard(Request request, TokenIntervals tokens);

        /**
         * @return what the search ends with when nobody is left after this failure
         */
        RuntimeException failure(RequestFailureReason last);
    }

    static final class Request
    {
        final InetAddressAndPort endpoint;
        final TokenIntervals tokens;
        @Nullable
        final SortPosition continueAfter;
        final int maxEntries;
        /** See {@link SortMerge.Request#takesAllBytes}. */
        final boolean takesAllBytes;
        /** Whether the tokens whose index may lack a few rows are searched, as no other replica has them complete. */
        final boolean acceptIncomplete;
        /** Whether it takes the place of another one that a {@link Transport} waited for. */
        final boolean isSubstitute;
        /** Whether another replica may still answer for its tokens: one that has no room at once refuses it. */
        final boolean isCopy;
        /** Whether it took the place of a replica that had no room for it. */
        final boolean isAfterOverload;

        private Request(Attempt attempt, @Nullable SortPosition continueAfter, int maxEntries, boolean takesAllBytes)
        {
            this.endpoint = attempt.endpoint;
            this.tokens = attempt.tokens;
            this.continueAfter = continueAfter;
            this.maxEntries = maxEntries;
            this.takesAllBytes = takesAllBytes;
            this.acceptIncomplete = attempt.acceptIncomplete;
            this.isSubstitute = false;
            this.isCopy = false;
            this.isAfterOverload = attempt.isAfterOverload;
        }

        /** From the start, as what the other replica has sent means nothing on this one. */
        private Request(InetAddressAndPort endpoint, TokenIntervals tokens, int maxEntries, boolean acceptIncomplete,
                        boolean isCopy, boolean isAfterOverload)
        {
            this.endpoint = endpoint;
            this.tokens = tokens;
            this.continueAfter = null;
            this.maxEntries = maxEntries;
            this.takesAllBytes = false;
            this.acceptIncomplete = acceptIncomplete;
            this.isSubstitute = true;
            this.isCopy = isCopy;
            this.isAfterOverload = isAfterOverload;
        }
    }

    /** An answer or the reason of a failure; neither when the substitutes were faster. */
    static final class Answer
    {
        @Nullable
        final SortAnswer answer;
        @Nullable
        final RequestFailureReason failure;
        /**
         * Those that {@link Replacements#replace} gave for the tokens that the replica does not answer for: all of
         * them without an answer, else those that the answer excludes. Null when others are still to be found.
         */
        @Nullable
        final List<Substitute> substitutes;

        Answer(@Nullable SortAnswer answer, @Nullable RequestFailureReason failure)
        {
            this(answer, failure, null);
        }

        Answer(@Nullable SortAnswer answer, @Nullable RequestFailureReason failure,
               @Nullable List<Substitute> substitutes)
        {
            this.answer = answer;
            this.failure = failure;
            this.substitutes = substitutes;
        }
    }

    /** A request that took the place of another one, and its answer. */
    static final class Substitute
    {
        final Request request;
        final Answer answer;

        Substitute(Request request, Answer answer)
        {
            this.request = request;
            this.answer = answer;
        }
    }

    /** The tokens between two nodes of the ring, which have the same replicas. */
    static final class RingRange
    {
        private final TokenIntervals tokens;
        /** In the order of preference. */
        private final List<InetAddressAndPort> candidates;
        private final int copies;
        /** The tokens that each replica was given, those that it failed for included. */
        private final Map<InetAddressAndPort, TokenIntervals> given = new HashMap<>();
        /** The tokens that each replica left out as incomplete. */
        private final Map<InetAddressAndPort, TokenIntervals> incomplete = new HashMap<>();
        /** Those of them that it was asked for again. */
        private final Map<InetAddressAndPort, TokenIntervals> givenIncomplete = new HashMap<>();
        /** The given tokens that others were faster for. */
        private final Map<InetAddressAndPort, TokenIntervals> beaten = new HashMap<>();
        private final Map<InetAddressAndPort, TokenIntervals> beatenIncomplete = new HashMap<>();

        /**
         * @param copies how many of the candidates search each token
         */
        RingRange(TokenIntervals tokens, List<InetAddressAndPort> candidates, int copies)
        {
            this.tokens = tokens;
            this.candidates = candidates;
            this.copies = copies;
        }

        /**
         * The range once for each datacenter: with one range for all of them, the copies of one could be searched in
         * another.
         *
         * @param contacts the replicas that the level reads, as many in each datacenter as it asks
         */
        static List<RingRange> ofDatacenters(TokenIntervals tokens,
                                             List<InetAddressAndPort> candidates,
                                             Collection<InetAddressAndPort> contacts,
                                             Function<InetAddressAndPort, String> datacenterOf)
        {
            Map<String, Integer> copies = new LinkedHashMap<>();
            for (InetAddressAndPort contact : contacts)
                copies.merge(datacenterOf.apply(contact), 1, Integer::sum);
            List<RingRange> ranges = new ArrayList<>(copies.size());
            for (Map.Entry<String, Integer> datacenter : copies.entrySet())
            {
                List<InetAddressAndPort> local = new ArrayList<>();
                for (InetAddressAndPort candidate : candidates)
                {
                    if (datacenterOf.apply(candidate).equals(datacenter.getKey()))
                        local.add(candidate);
                }
                ranges.add(new RingRange(tokens, local, datacenter.getValue()));
            }
            return ranges;
        }
    }

    /** The search of some tokens by a replica, which can take several requests. */
    private static final class Attempt
    {
        final InetAddressAndPort endpoint;
        /** Without those that it left out. */
        TokenIntervals tokens;
        /** Whether it took the place of a replica that had no room. */
        final boolean isAfterOverload;
        final boolean acceptIncomplete;
        /** The documents that it could not sort: each answer counts them again. */
        long leftOut;
        /** The answer to its first request, when it came before {@link SortMerge} knew of the replica. */
        @Nullable
        Answer first;

        Attempt(InetAddressAndPort endpoint, TokenIntervals tokens, boolean isAfterOverload, boolean acceptIncomplete)
        {
            this.endpoint = endpoint;
            this.tokens = tokens;
            this.isAfterOverload = isAfterOverload;
            this.acceptIncomplete = acceptIncomplete;
        }
    }

    private final List<RingRange> ranges;
    @Nullable
    private final SortOrder order;
    private final ConsistencyLevel consistency;
    private final Transport transport;
    private final Predicate<InetAddressAndPort> isNear;
    /** By the numbers that {@link SortMerge} gives them. */
    private final List<Attempt> attempts = new ArrayList<>();
    /** Those that have tokens, by the order in which they got the first ones. */
    private final Map<InetAddressAndPort, Integer> used = new HashMap<>();
    /** Why each replica did not search some tokens, or any. */
    private final Map<InetAddressAndPort, RequestFailureReason> failures = new HashMap<>();
    /** Those that did not answer a request. */
    private final Set<InetAddressAndPort> failed = new HashSet<>();
    /** Those that wait for hints: the last choice, as they can lack all the rows of the time when they were down. */
    private final Set<InetAddressAndPort> awaitingHints = new HashSet<>();
    private boolean lacksReceivedRows;
    private boolean lacksHintedRows;

    /**
     * @param ranges the whole ring
     * @param order null when no request is continued
     * @param self this node, preferred to the others
     * @param isNear whether a replica that searches some tokens is worth more tokens, before those that the order of
     * the candidates prefers
     */
    SortReplicas(List<RingRange> ranges,
                 @Nullable SortOrder order,
                 ConsistencyLevel consistency,
                 InetAddressAndPort self,
                 Predicate<InetAddressAndPort> isNear,
                 Transport transport)
    {
        this.ranges = ranges;
        this.order = order;
        this.consistency = consistency;
        this.isNear = isNear;
        this.transport = transport;
        used.put(self, 0);
    }

    /**
     * Gives every token to its first replicas.
     *
     * @return the part of the ring of each replica
     */
    List<Double> start()
    {
        Assignment assignment = new Assignment();
        for (RingRange range : ranges)
        {
            for (int copy = 0; copy < range.copies; copy++)
                assign(range, range.tokens, assignment, null, false);
        }
        return add(assignment, false);
    }

    /** The tokens given to each replica at once. */
    private static final class Assignment
    {
        final Map<InetAddressAndPort, List<TokenIntervals.Interval>> complete = new LinkedHashMap<>();
        /** Those that the replicas search although incomplete. */
        final Map<InetAddressAndPort, List<TokenIntervals.Interval>> incomplete = new LinkedHashMap<>();
    }

    /**
     * Gives the tokens of a range to replicas that did not have them, and what is left to those that said that theirs
     * are incomplete.
     *
     * @param reason why another one does not search them, null at the start
     * @param onlyIncomplete whether to give them only to the latter
     */
    private void assign(RingRange range, TokenIntervals tokens, Assignment assignment,
                        @Nullable RequestFailureReason reason, boolean onlyIncomplete)
    {
        List<InetAddressAndPort> candidates = byPreference(range.candidates);
        TokenIntervals left = onlyIncomplete ? tokens : assignComplete(range, tokens, candidates, assignment);
        left = assignIncomplete(range, left, candidates, assignment);
        if (!left.intervals().isEmpty())
            throw failure(reason);
    }

    /**
     * Those that wait for hints come after the others.
     *
     * @return the tokens that no candidate is left for
     */
    private TokenIntervals assignIncomplete(RingRange range, TokenIntervals tokens,
                                            List<InetAddressAndPort> candidates, Assignment assignment)
    {
        List<InetAddressAndPort> ordered = new ArrayList<>(candidates);
        ordered.sort(Comparator.comparing(awaitingHints::contains));
        TokenIntervals left = tokens;
        for (InetAddressAndPort candidate : ordered)
        {
            TokenIntervals before = range.givenIncomplete.getOrDefault(candidate, TokenIntervals.NONE);
            TokenIntervals incomplete = range.incomplete.getOrDefault(candidate, TokenIntervals.NONE);
            TokenIntervals taken = TokenIntervals.intersection(left, TokenIntervals.difference(incomplete, before));
            if (taken.intervals().isEmpty())
                continue;
            range.givenIncomplete.put(candidate, TokenIntervals.union(before, taken));
            assignment.incomplete.computeIfAbsent(candidate, c -> new ArrayList<>()).addAll(taken.intervals());
            left = TokenIntervals.difference(left, taken);
        }
        return left;
    }

    /**
     * @return the tokens that every candidate had
     */
    private TokenIntervals assignComplete(RingRange range, TokenIntervals tokens, List<InetAddressAndPort> candidates,
                                          Assignment assignment)
    {
        TokenIntervals left = tokens;
        for (InetAddressAndPort candidate : candidates)
        {
            TokenIntervals before = range.given.getOrDefault(candidate, TokenIntervals.NONE);
            TokenIntervals taken = TokenIntervals.difference(left, before);
            if (taken.intervals().isEmpty())
                continue;
            range.given.put(candidate, TokenIntervals.union(before, taken));
            used.putIfAbsent(candidate, used.size());
            assignment.complete.computeIfAbsent(candidate, c -> new ArrayList<>()).addAll(taken.intervals());
            left = TokenIntervals.intersection(left, before);
        }
        return left;
    }

    /**
     * This node, then the near ones that search already, so that there are few requests. Those that failed are last:
     * for some tokens there may be no other.
     */
    private List<InetAddressAndPort> byPreference(List<InetAddressAndPort> candidates)
    {
        List<InetAddressAndPort> ordered = new ArrayList<>(candidates);
        ordered.sort(Comparator.comparingInt(this::rank));
        return ordered;
    }

    private int rank(InetAddressAndPort candidate)
    {
        if (failed.contains(candidate))
            return Integer.MAX_VALUE;
        Integer order = used.get(candidate);
        return order != null && isNear.test(candidate) ? order : Integer.MAX_VALUE - 1;
    }

    private List<Double> add(Assignment assignment, boolean isAfterOverload)
    {
        List<Double> shares = new ArrayList<>();
        add(assignment.complete, isAfterOverload, false, shares);
        add(assignment.incomplete, isAfterOverload, true, shares);
        return shares;
    }

    private void add(Map<InetAddressAndPort, List<TokenIntervals.Interval>> assigned, boolean isAfterOverload,
                     boolean acceptIncomplete, List<Double> shares)
    {
        for (Map.Entry<InetAddressAndPort, List<TokenIntervals.Interval>> replica : assigned.entrySet())
        {
            TokenIntervals tokens = TokenIntervals.of(replica.getValue());
            attempts.add(new Attempt(replica.getKey(), tokens, isAfterOverload, acceptIncomplete));
            shares.add(share(tokens));
        }
    }

    /**
     * The requests of the substitutes are among those of {@link SortMerge} from now on, their answers known.
     *
     * @return the part of the ring of each
     */
    private List<Double> adopt(List<Substitute> substitutes)
    {
        List<Double> shares = new ArrayList<>(substitutes.size());
        for (Substitute substitute : substitutes)
        {
            Request request = substitute.request;
            Attempt attempt = new Attempt(request.endpoint, request.tokens, request.isAfterOverload,
                                          request.acceptIncomplete);
            attempt.first = substitute.answer;
            attempts.add(attempt);
            shares.add(share(request.tokens));
        }
        return shares;
    }

    /** @return the part of the ring that the tokens are */
    static double share(TokenIntervals tokens)
    {
        return size(tokens) / RING;
    }

    private static double size(TokenIntervals tokens)
    {
        double size = 0;
        for (TokenIntervals.Interval interval : tokens.intervals())
            size += (double) interval.last() - interval.first() + 1;
        return size;
    }

    @Override
    @Nullable
    public SortMerge.Answers search(List<SortMerge.Request> asked)
    {
        List<Request> requests = new ArrayList<>(asked.size());
        for (SortMerge.Request request : asked)
        {
            Attempt attempt = attempts.get(request.replica);
            requests.add(new Request(attempt, request.continueAfter, request.maxEntries, request.takesAllBytes));
        }
        List<Answer> received = send(asked, requests);
        if (received == null)
            return null;
        // all of them first, so that no token is given to a replica that has just failed or left it out
        List<RequestFailureReason> reasons = new ArrayList<>(asked.size());
        for (int i = 0; i < asked.size(); i++)
        {
            Attempt attempt = attempts.get(asked.get(i).replica);
            RequestFailureReason reason = received.get(i).failure;
            if (reason == null && received.get(i).answer == null)
            {
                // its substitutes were faster
                failed.add(attempt.endpoint);
                reasons.add(null);
                continue;
            }
            if (reason == null && !isAdvancing(requests.get(i), received.get(i).answer))
            {
                logger.warn("The JSON index of {} answered a search without a step after its start",
                            attempt.endpoint);
                reason = RequestFailureReason.INDEX_NOT_AVAILABLE;
            }
            reasons.add(reason);
            if (reason == null)
            {
                noteExcluded(attempt.endpoint, attempt.tokens, attempt.acceptIncomplete, received.get(i).answer);
                continue;
            }
            noteFailure(attempt.endpoint, reason);
            failed.add(attempt.endpoint);
        }
        List<SortAnswer> answers = new ArrayList<>(asked.size());
        List<Double> added = new ArrayList<>();
        for (int i = 0; i < asked.size(); i++)
        {
            Attempt attempt = attempts.get(asked.get(i).replica);
            SortAnswer answer = received.get(i).answer;
            RequestFailureReason reason = reasons.get(i);
            if (reason != null)
            {
                List<Substitute> substitutes = received.get(i).failure == null ? null : received.get(i).substitutes;
                if (substitutes == null && !isServedByOthers(reason))
                    throw failure(reason);
                added.addAll(substitutes != null ? adopt(substitutes) : replace(attempt, attempt.tokens, reason));
                answers.add(null);
                continue;
            }
            if (answer == null)
            {
                added.addAll(adopt(received.get(i).substitutes));
                answers.add(null);
                continue;
            }
            for (SortAnswer.Report report : answer.incomplete)
            {
                if (report.reason == SortAnswer.Reason.AWAITS_HINTS)
                    lacksHintedRows |= isOnlyCopy(attempt.endpoint, report.tokens);
                else
                    lacksReceivedRows |= report.scope == SortAnswer.Scope.ALL_QUERIES;
            }
            attempt.leftOut = Math.max(attempt.leftOut,
                                       answer.notes.getOrDefault(SortAnswer.Note.UNSORTED_DOCUMENTS_LEFT_OUT, 0L));
            added.addAll(replaceExcluded(attempt, answer, received.get(i).substitutes));
            answers.add(attempt.tokens.intervals().isEmpty() ? null : answer);
        }
        return new SortMerge.Answers(answers, added);
    }

    /**
     * @return the answers of the requests, in the same order, those that are known already included
     */
    @Nullable
    private List<Answer> send(List<SortMerge.Request> asked, List<Request> requests)
    {
        List<Answer> answers = new ArrayList<>(requests.size());
        List<Request> unknown = new ArrayList<>(requests.size());
        for (int i = 0; i < requests.size(); i++)
        {
            Attempt attempt = attempts.get(asked.get(i).replica);
            answers.add(attempt.first);
            if (attempt.first == null)
                unknown.add(requests.get(i));
            attempt.first = null;
        }
        if (unknown.isEmpty())
            return answers;
        List<Answer> received = transport.search(unknown, new RangeReplacements());
        if (received == null)
            return null;
        Iterator<Answer> next = received.iterator();
        for (int i = 0; i < answers.size(); i++)
        {
            if (answers.get(i) == null)
                answers.set(i, next.next());
        }
        return answers;
    }

    /** The last reason of a replica stays, unless it found the query too expensive, which ends the statement. */
    private void noteFailure(InetAddressAndPort endpoint, RequestFailureReason reason)
    {
        if (failures.get(endpoint) != RequestFailureReason.INDEX_RESULT_TOO_LARGE)
            failures.put(endpoint, reason);
    }

    /** What is noted twice counts once. */
    private void noteExcluded(InetAddressAndPort endpoint, TokenIntervals tokens, boolean acceptIncomplete,
                              SortAnswer answer)
    {
        for (SortAnswer.Report report : answer.excluded)
        {
            noteFailure(endpoint, reasonOf(report));
            // a replica that leaves them out again would be asked for ever
            if (acceptIncomplete || !isIncomplete(report))
                continue;
            if (report.reason == SortAnswer.Reason.AWAITS_HINTS)
                awaitingHints.add(endpoint);
            for (RingRange range : rangesOf(endpoint))
            {
                TokenIntervals inRange = TokenIntervals.intersection(range.tokens, report.tokens);
                TokenIntervals part = TokenIntervals.intersection(inRange, tokens);
                if (!part.intervals().isEmpty())
                    range.incomplete.merge(endpoint, part, TokenIntervals::union);
            }
        }
    }

    private static RequestFailureReason reasonOf(SortAnswer.Report report)
    {
        return isIncomplete(report) ? RequestFailureReason.INDEX_RANGE_INCOMPLETE
                                    : RequestFailureReason.INDEX_NOT_AVAILABLE;
    }

    /** @return whether the replica can be searched for the tokens when no other one is left */
    private static boolean isIncomplete(SortAnswer.Report report)
    {
        return report.reason == SortAnswer.Reason.INCOMPLETE || report.reason == SortAnswer.Reason.AWAITS_HINTS;
    }

    /**
     * @return whether no other replica is searched for some of the tokens, in any datacenter: with one that is, the
     * rows written at a level that overlaps that of the read are not missed
     */
    private boolean isOnlyCopy(InetAddressAndPort endpoint, TokenIntervals tokens)
    {
        for (RingRange range : rangesOf(endpoint))
        {
            if (copiesOf(range.tokens) == 1
                && !TokenIntervals.intersection(range.tokens, tokens).intervals().isEmpty())
                return true;
        }
        return false;
    }

    /** Two ranges with the same tokens are those of two datacenters. */
    private int copiesOf(TokenIntervals tokens)
    {
        int copies = 0;
        for (RingRange range : ranges)
        {
            if (range.tokens.equals(tokens))
                copies += range.copies;
        }
        return copies;
    }

    /** @return why others are to search the tokens that the answer leaves out, null when there are none */
    @Nullable
    static RequestFailureReason reasonOfExcluded(SortAnswer answer)
    {
        return answer.excluded.isEmpty() ? null : reasonOf(answer.excluded.get(answer.excluded.size() - 1));
    }

    /** Gives the tokens that a replica left out to others, unless substitutes have them. */
    private List<Double> replaceExcluded(Attempt attempt, SortAnswer answer, @Nullable List<Substitute> substitutes)
    {
        if (answer.excluded.isEmpty())
            return List.of();
        TokenIntervals excluded = excluded(attempt.tokens, answer);
        attempt.tokens = TokenIntervals.difference(attempt.tokens, excluded);
        return substitutes != null ? adopt(substitutes) : replace(attempt, excluded, reasonOfExcluded(answer));
    }

    /** @return those of the tokens that the answer leaves out */
    static TokenIntervals excluded(TokenIntervals tokens, SortAnswer answer)
    {
        TokenIntervals excluded = TokenIntervals.NONE;
        for (SortAnswer.Report report : answer.excluded)
            excluded = TokenIntervals.union(excluded, TokenIntervals.intersection(tokens, report.tokens));
        return excluded;
    }

    /**
     * @return whether tokens were searched whose index may lack a few rows that the table has, since no replica had
     * them complete. The rows that only a sort lacks are {@link #leftOut}
     */
    boolean lacksReceivedRows()
    {
        return lacksReceivedRows;
    }

    /**
     * @return whether some tokens were searched only on a replica that was down and still waits for its hints
     */
    boolean lacksHintedRows()
    {
        return lacksHintedRows;
    }

    /** @return the replicas that were asked */
    Set<InetAddressAndPort> searched()
    {
        return used.keySet();
    }

    /**
     * @return how many documents the replicas could not sort and left out at most: two replicas can count the same one
     */
    long leftOut()
    {
        long leftOut = 0;
        for (Attempt attempt : attempts)
            leftOut += attempt.leftOut;
        return leftOut;
    }

    /**
     * @return whether another request will find something new: a search that stays at its start would last for ever
     */
    private boolean isAdvancing(Request request, SortAnswer answer)
    {
        // a search by score starts again, and asks for more entries at most until it asks for as many as it may
        return answer.bound == null
               || request.continueAfter == null
               || order.isByScore()
               || order.compare(answer.bound, request.continueAfter) > 0;
    }

    /**
     * {@link RequestFailureReason#INDEX_RANGE_INCOMPLETE} is about the data of a request, which every replica has: in
     * general another one would fail too. The documents that a replica cannot sort are different after a crash or an
     * import, so a sort asks the others.
     */
    private static boolean isServedByOthers(RequestFailureReason reason)
    {
        return reason.mayBeServedByAnotherReplica() || reason == RequestFailureReason.INDEX_RANGE_INCOMPLETE;
    }

    /** Two ranges can have the same tokens, one for each datacenter: a replica is a candidate of one of them. */
    private List<RingRange> rangesOf(InetAddressAndPort endpoint)
    {
        List<RingRange> of = new ArrayList<>();
        for (RingRange range : ranges)
        {
            if (range.candidates.contains(endpoint))
                of.add(range);
        }
        return of;
    }

    private final class RangeReplacements implements Replacements
    {
        /** Those that have no room for a copy. */
        private final Set<InetAddressAndPort> busy = new HashSet<>();

        @Override
        public void failed(Request request, RequestFailureReason reason)
        {
            failed.add(request.endpoint);
            noteFailure(request.endpoint, reason);
            if (request.isCopy && reason == RequestFailureReason.INDEX_OVERLOADED)
            {
                busy.add(request.endpoint);
                discard(request, request.tokens);
            }
        }

        @Override
        public void beaten(Request request, TokenIntervals tokens)
        {
            failed.add(request.endpoint);
            for (RingRange range : rangesOf(request.endpoint))
            {
                TokenIntervals part = TokenIntervals.intersection(range.tokens, tokens);
                if (!part.intervals().isEmpty())
                    (request.acceptIncomplete ? range.beatenIncomplete : range.beaten)
                    .merge(request.endpoint, part, TokenIntervals::union);
            }
        }

        @Override
        public boolean releaseBeaten(Request request, TokenIntervals tokens)
        {
            boolean isAnyReleased = false;
            for (RingRange range : rangesOf(request.endpoint))
            {
                TokenIntervals part = TokenIntervals.intersection(range.tokens, tokens);
                isAnyReleased |= release(range.beaten, part, false);
                isAnyReleased |= release(range.beatenIncomplete, part, true);
            }
            return isAnyReleased;
        }

        private boolean release(Map<InetAddressAndPort, TokenIntervals> beaten, TokenIntervals tokens,
                                boolean areIncomplete)
        {
            boolean isAnyReleased = false;
            for (InetAddressAndPort endpoint : List.copyOf(beaten.keySet()))
            {
                TokenIntervals released = TokenIntervals.intersection(beaten.get(endpoint), tokens);
                if (released.intervals().isEmpty())
                    continue;
                takeBack(endpoint, released, areIncomplete);
                isAnyReleased = true;
            }
            return isAnyReleased;
        }

        @Override
        public void answered(Request request, SortAnswer answer)
        {
            noteExcluded(request.endpoint, request.tokens, request.acceptIncomplete, answer);
        }

        @Override
        @Nullable
        public List<Request> replace(Request request, TokenIntervals tokens, RequestFailureReason reason,
                                     boolean areCopies, Set<InetAddressAndPort> avoided)
        {
            return replace(request, tokens, reason, areCopies, avoided, false);
        }

        @Override
        @Nullable
        public List<Request> replaceRefused(Request request, TokenIntervals tokens, RequestFailureReason reason)
        {
            List<Request> requests = replace(request, tokens, reason, false, Set.of(), false);
            // they may have room for the copies that these requests need in turn
            if (requests != null)
                busy.clear();
            return requests;
        }

        @Override
        @Nullable
        public List<Request> replaceIncomplete(Request request, TokenIntervals tokens, RequestFailureReason reason)
        {
            return replace(request, tokens, reason, false, Set.of(), true);
        }

        @Nullable
        private List<Request> replace(Request request, TokenIntervals tokens, RequestFailureReason reason,
                                      boolean areCopies, Set<InetAddressAndPort> avoided, boolean acceptIncomplete)
        {
            // the refusal of a copy only says that the replica is busy
            boolean isOverloaded = reason == RequestFailureReason.INDEX_OVERLOADED && !request.isCopy;
            boolean isOverloadedAgain = isOverloaded && request.isAfterOverload;
            if (!isServedByOthers(reason) || isOverloadedAgain && !acceptIncomplete)
                return null;
            Assignment assignment = new Assignment();
            for (RingRange range : rangesOf(request.endpoint))
            {
                List<InetAddressAndPort> candidates = byPreference(range.candidates);
                candidates.removeAll(avoided);
                if (areCopies)
                    candidates.removeAll(busy);
                TokenIntervals left = TokenIntervals.intersection(range.tokens, tokens);
                if (!isOverloadedAgain)
                    left = assignComplete(range, left, candidates, assignment);
                if (acceptIncomplete)
                    left = assignIncomplete(range, left, candidates, assignment);
                if (!left.intervals().isEmpty())
                {
                    assignment.complete.forEach((e, given) -> takeBack(e, TokenIntervals.of(given), false));
                    assignment.incomplete.forEach((e, given) -> takeBack(e, TokenIntervals.of(given), true));
                    return null;
                }
            }
            List<Request> requests = new ArrayList<>(assignment.complete.size() + assignment.incomplete.size());
            boolean isAfterOverload = isOverloaded || request.isAfterOverload;
            assignment.complete.forEach((endpoint, given) -> requests.add(
                new Request(endpoint, TokenIntervals.of(given), request.maxEntries, false, areCopies,
                            isAfterOverload)));
            assignment.incomplete.forEach((endpoint, given) -> requests.add(
                new Request(endpoint, TokenIntervals.of(given), request.maxEntries, true, areCopies,
                            isAfterOverload)));
            return requests;
        }

        @Override
        public void discard(Request request, TokenIntervals tokens)
        {
            takeBack(request.endpoint, tokens, request.acceptIncomplete);
        }

        private void takeBack(InetAddressAndPort endpoint, TokenIntervals tokens, boolean areIncomplete)
        {
            for (RingRange range : rangesOf(endpoint))
            {
                TokenIntervals part = TokenIntervals.intersection(range.tokens, tokens);
                (areIncomplete ? range.givenIncomplete : range.given)
                .computeIfPresent(endpoint, (e, given) -> TokenIntervals.difference(given, part));
                (areIncomplete ? range.beatenIncomplete : range.beaten)
                .computeIfPresent(endpoint, (e, beaten) -> TokenIntervals.difference(beaten, part));
            }
        }

        @Override
        public RuntimeException failure(RequestFailureReason last)
        {
            return SortReplicas.this.failure(last);
        }
    }

    /**
     * Gives tokens of a replica to others. After a second overload only to those that left them out as incomplete,
     * which are not known to be busy.
     */
    private List<Double> replace(Attempt attempt, TokenIntervals tokens, RequestFailureReason reason)
    {
        boolean isOverloaded = reason == RequestFailureReason.INDEX_OVERLOADED;
        Assignment assignment = new Assignment();
        for (RingRange range : rangesOf(attempt.endpoint))
        {
            TokenIntervals part = TokenIntervals.intersection(range.tokens, tokens);
            if (!part.intervals().isEmpty())
                assign(range, part, assignment, reason, isOverloaded && attempt.isAfterOverload);
        }
        return add(assignment, attempt.isAfterOverload || isOverloaded);
    }

    /**
     * @param last the reason after which no replica is left
     */
    private RuntimeException failure(@Nullable RequestFailureReason last)
    {
        // what is wrong with the query counts more than what is wrong with a replica
        if (last == RequestFailureReason.TIMEOUT
            && !failures.containsValue(RequestFailureReason.INDEX_RESULT_TOO_LARGE))
            return new ReadTimeoutException(consistency, 0, 1, false);
        return new ReadFailureException(consistency, 0, 1, false, failures);
    }
}
