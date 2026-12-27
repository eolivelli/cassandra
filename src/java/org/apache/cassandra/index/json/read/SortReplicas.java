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
 * Which replica of a sorted query searches which tokens. Each token of the ring is given to as many replicas as its
 * range asks for. When one fails, or says that some of its tokens are not indexed, those tokens go to other replicas,
 * never to one that had them before; when none is left the query fails, with the reason of each replica that failed.
 * Those that a replica left out since its index may lack a few of their rows are the exception: when no other replica
 * is left, it searches them.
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
         * @param replacements tells which of the slow replicas need not be waited for
         * @return the answer of each request, in the same order
         * @throws ReadTimeoutException if the time of the query is over
         */
        List<Answer> search(List<Request> requests, Replacements replacements);
    }

    /** The replicas that are left for the requests of a call. */
    interface Replacements
    {
        /**
         * @param answers those of the requests, in the same order, null for one that has not come
         * @return for each request without an answer, whether other replicas can search all its tokens: besides those
         * that the answers leave to them, and those of the requests before it for which it is so. One that took the
         * place of a slow replica is not replaced when it is slow too
         */
        boolean[] canReplace(List<Answer> answers);
    }

    static final class Request
    {
        final InetAddressAndPort endpoint;
        final TokenIntervals tokens;
        @Nullable
        final SortPosition continueAfter;
        final int maxEntries;
        /** Whether the tokens whose index may lack a few rows are searched, as no other replica has them complete. */
        final boolean acceptIncomplete;

        private Request(Attempt attempt, @Nullable SortPosition continueAfter, int maxEntries)
        {
            this.endpoint = attempt.endpoint;
            this.tokens = attempt.tokens;
            this.continueAfter = continueAfter;
            this.maxEntries = maxEntries;
            this.acceptIncomplete = attempt.acceptIncomplete;
        }
    }

    /** An answer or the reason of a failure. */
    static final class Answer
    {
        @Nullable
        final SortAnswer answer;
        @Nullable
        final RequestFailureReason failure;

        Answer(@Nullable SortAnswer answer, @Nullable RequestFailureReason failure)
        {
            this.answer = answer;
            this.failure = failure;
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
        /** The tokens that each replica left out as incomplete, and was not asked for again. */
        private final Map<InetAddressAndPort, TokenIntervals> incomplete = new HashMap<>();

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
        /** Whether it took the place of a replica that did not answer in time. */
        final boolean isAfterTimeout;
        final boolean acceptIncomplete;
        /** The documents that it could not sort: each answer counts them again. */
        long leftOut;

        Attempt(InetAddressAndPort endpoint, TokenIntervals tokens, boolean isAfterOverload, boolean isAfterTimeout,
                boolean acceptIncomplete)
        {
            this.endpoint = endpoint;
            this.tokens = tokens;
            this.isAfterOverload = isAfterOverload;
            this.isAfterTimeout = isAfterTimeout;
            this.acceptIncomplete = acceptIncomplete;
        }
    }

    private final List<RingRange> ranges;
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
    private boolean lacksReceivedRows;

    /**
     * @param ranges the whole ring
     * @param self this node, preferred to the others
     * @param isNear whether a replica that searches some tokens is worth more tokens, before those that the order of
     * the candidates prefers
     */
    SortReplicas(List<RingRange> ranges,
                 SortOrder order,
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
                assign(range, range.tokens, assignment, null);
        }
        return add(assignment, false, false);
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
     */
    private void assign(RingRange range, TokenIntervals tokens, Assignment assignment,
                        @Nullable RequestFailureReason reason)
    {
        TokenIntervals left = tokens;
        List<InetAddressAndPort> candidates = byPreference(range.candidates);
        for (InetAddressAndPort candidate : candidates)
        {
            TokenIntervals before = range.given.getOrDefault(candidate, TokenIntervals.NONE);
            TokenIntervals taken = ReadRanges.difference(left, before);
            if (taken.intervals().isEmpty())
                continue;
            range.given.put(candidate, union(before, taken));
            used.putIfAbsent(candidate, used.size());
            assignment.complete.computeIfAbsent(candidate, c -> new ArrayList<>()).addAll(taken.intervals());
            left = ReadRanges.intersection(left, before);
        }
        for (InetAddressAndPort candidate : candidates)
        {
            TokenIntervals incomplete = range.incomplete.getOrDefault(candidate, TokenIntervals.NONE);
            TokenIntervals taken = ReadRanges.intersection(left, incomplete);
            if (taken.intervals().isEmpty())
                continue;
            range.incomplete.put(candidate, ReadRanges.difference(incomplete, taken));
            assignment.incomplete.computeIfAbsent(candidate, c -> new ArrayList<>()).addAll(taken.intervals());
            left = ReadRanges.difference(left, taken);
        }
        if (!left.intervals().isEmpty())
            throw failure(reason);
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

    static TokenIntervals union(TokenIntervals a, TokenIntervals b)
    {
        List<TokenIntervals.Interval> all = new ArrayList<>(a.intervals());
        all.addAll(b.intervals());
        return TokenIntervals.of(all);
    }

    private List<Double> add(Assignment assignment, boolean isAfterOverload, boolean isAfterTimeout)
    {
        List<Double> shares = new ArrayList<>();
        add(assignment.complete, isAfterOverload, isAfterTimeout, false, shares);
        add(assignment.incomplete, isAfterOverload, isAfterTimeout, true, shares);
        return shares;
    }

    private void add(Map<InetAddressAndPort, List<TokenIntervals.Interval>> assigned, boolean isAfterOverload,
                     boolean isAfterTimeout, boolean acceptIncomplete, List<Double> shares)
    {
        for (Map.Entry<InetAddressAndPort, List<TokenIntervals.Interval>> replica : assigned.entrySet())
        {
            TokenIntervals tokens = TokenIntervals.of(replica.getValue());
            attempts.add(new Attempt(replica.getKey(), tokens, isAfterOverload, isAfterTimeout, acceptIncomplete));
            shares.add(size(tokens) / RING);
        }
    }

    private static double size(TokenIntervals tokens)
    {
        double size = 0;
        for (TokenIntervals.Interval interval : tokens.intervals())
            size += (double) interval.last() - interval.first() + 1;
        return size;
    }

    @Override
    public SortMerge.Answers search(List<SortMerge.Request> asked)
    {
        List<Request> requests = new ArrayList<>(asked.size());
        for (SortMerge.Request request : asked)
        {
            Attempt attempt = attempts.get(request.replica);
            requests.add(new Request(attempt, request.continueAfter, request.maxEntries));
        }
        List<Answer> received = transport.search(requests, answers -> canReplace(asked, answers));
        // all of them first, so that no token is given to a replica that has just failed or left it out
        List<RequestFailureReason> reasons = new ArrayList<>(asked.size());
        for (int i = 0; i < asked.size(); i++)
        {
            Attempt attempt = attempts.get(asked.get(i).replica);
            RequestFailureReason reason = received.get(i).failure;
            if (reason == null && !isAdvancing(requests.get(i), received.get(i).answer))
            {
                logger.warn("The JSON index of {} answered a sorted search without a step after its start",
                            attempt.endpoint);
                reason = RequestFailureReason.INDEX_NOT_AVAILABLE;
            }
            reasons.add(reason);
            if (reason == null)
            {
                rememberIncomplete(attempt, received.get(i).answer);
                continue;
            }
            failures.put(attempt.endpoint, reason);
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
                boolean isOverloaded = reason == RequestFailureReason.INDEX_OVERLOADED;
                if (!isServedByOthers(reason) || isOverloaded && attempt.isAfterOverload)
                    throw failure(reason);
                added.addAll(replace(attempt, attempt.tokens, reason));
                answers.add(null);
                continue;
            }
            for (SortAnswer.Report report : answer.incomplete)
                lacksReceivedRows |= report.scope == SortAnswer.Scope.ALL_QUERIES;
            attempt.leftOut = Math.max(attempt.leftOut,
                                       answer.notes.getOrDefault(SortAnswer.Note.UNSORTED_DOCUMENTS_LEFT_OUT, 0L));
            added.addAll(replaceExcluded(attempt, answer));
            answers.add(attempt.tokens.intervals().isEmpty() ? null : answer);
        }
        return new SortMerge.Answers(answers, added);
    }

    private void rememberIncomplete(Attempt attempt, SortAnswer answer)
    {
        // a replica that leaves them out again would be asked for ever
        if (attempt.acceptIncomplete)
            return;
        for (SortAnswer.Report report : answer.excluded)
        {
            if (report.reason != SortAnswer.Reason.INCOMPLETE)
                continue;
            for (RingRange range : rangesOf(attempt))
            {
                TokenIntervals part = ReadRanges.intersection(ReadRanges.intersection(range.tokens, report.tokens),
                                                              attempt.tokens);
                if (!part.intervals().isEmpty())
                    range.incomplete.merge(attempt.endpoint, part, SortReplicas::union);
            }
        }
    }

    /** Gives the tokens that a replica left out to others. */
    private List<Double> replaceExcluded(Attempt attempt, SortAnswer answer)
    {
        if (answer.excluded.isEmpty())
            return List.of();
        TokenIntervals excluded = excluded(attempt, answer);
        RequestFailureReason reason = null;
        for (SortAnswer.Report report : answer.excluded)
        {
            reason = report.reason == SortAnswer.Reason.INCOMPLETE ? RequestFailureReason.INDEX_RANGE_INCOMPLETE
                                                                  : RequestFailureReason.INDEX_NOT_AVAILABLE;
            failures.put(attempt.endpoint, reason);
        }
        attempt.tokens = ReadRanges.difference(attempt.tokens, excluded);
        return replace(attempt, excluded, reason);
    }

    private static TokenIntervals excluded(Attempt attempt, SortAnswer answer)
    {
        TokenIntervals excluded = TokenIntervals.NONE;
        for (SortAnswer.Report report : answer.excluded)
            excluded = union(excluded, ReadRanges.intersection(attempt.tokens, report.tokens));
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
        return answer.bound == null
               || request.continueAfter == null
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
    private List<RingRange> rangesOf(Attempt attempt)
    {
        List<RingRange> of = new ArrayList<>();
        for (RingRange range : ranges)
        {
            if (range.candidates.contains(attempt.endpoint))
                of.add(range);
        }
        return of;
    }

    /** @see Replacements#canReplace */
    private boolean[] canReplace(List<SortMerge.Request> asked, List<Answer> answers)
    {
        // by range, the tokens of each replica that are not to be given to it any more
        Map<RingRange, Map<InetAddressAndPort, TokenIntervals>> given = new HashMap<>();
        for (RingRange range : ranges)
            given.put(range, new HashMap<>(range.given));
        for (int i = 0; i < asked.size(); i++)
        {
            Answer answer = answers.get(i);
            if (answer == null)
                continue;
            Attempt attempt = attempts.get(asked.get(i).replica);
            reserve(attempt, answer.answer == null ? attempt.tokens : excluded(attempt, answer.answer), given, false);
        }
        boolean[] canReplace = new boolean[asked.size()];
        for (int i = 0; i < asked.size(); i++)
        {
            Attempt attempt = attempts.get(asked.get(i).replica);
            canReplace[i] = answers.get(i) == null
                            && !attempt.isAfterTimeout
                            && reserve(attempt, attempt.tokens, given, true);
        }
        return canReplace;
    }

    /**
     * Counts tokens of a replica as given to others.
     *
     * @param allOrNothing whether nothing is given when no replica is left for some of them
     * @return whether there is another replica for all of them
     */
    private boolean reserve(Attempt attempt,
                            TokenIntervals tokens,
                            Map<RingRange, Map<InetAddressAndPort, TokenIntervals>> given,
                            boolean allOrNothing)
    {
        boolean isComplete = true;
        Map<RingRange, Map<InetAddressAndPort, TokenIntervals>> changed = new HashMap<>();
        for (RingRange range : rangesOf(attempt))
        {
            TokenIntervals left = ReadRanges.intersection(range.tokens, tokens);
            Map<InetAddressAndPort, TokenIntervals> ofRange = new HashMap<>(given.get(range));
            for (InetAddressAndPort candidate : range.candidates)
            {
                TokenIntervals before = ofRange.getOrDefault(candidate, TokenIntervals.NONE);
                ofRange.put(candidate, union(before, left));
                left = ReadRanges.intersection(left, before);
            }
            isComplete &= left.intervals().isEmpty();
            changed.put(range, ofRange);
        }
        if (isComplete || !allOrNothing)
            given.putAll(changed);
        return isComplete;
    }

    /** Gives tokens of a replica to others. */
    private List<Double> replace(Attempt attempt, TokenIntervals tokens, RequestFailureReason reason)
    {
        Assignment assignment = new Assignment();
        for (RingRange range : rangesOf(attempt))
        {
            TokenIntervals part = ReadRanges.intersection(range.tokens, tokens);
            if (!part.intervals().isEmpty())
                assign(range, part, assignment, reason);
        }
        return add(assignment, attempt.isAfterOverload || reason == RequestFailureReason.INDEX_OVERLOADED,
                   attempt.isAfterTimeout || reason == RequestFailureReason.TIMEOUT);
    }

    /**
     * @param last the reason after which no replica is left
     */
    private RuntimeException failure(@Nullable RequestFailureReason last)
    {
        if (last == RequestFailureReason.TIMEOUT)
            return new ReadTimeoutException(consistency, 0, 1, false);
        return new ReadFailureException(consistency, 0, 1, false, failures);
    }
}
