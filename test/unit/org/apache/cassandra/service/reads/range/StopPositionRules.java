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

package org.apache.cassandra.service.reads.range;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.service.reads.range.StopPositionCoordinator.Attempt;

/**
 * Counts how often each rule of the retries and of the discards of a {@link StopPositionCoordinator} applied, so that a
 * randomized test can tell which ones it never reached. It compares the attempts after an event with those after the
 * event before; events of other threads in between are merged, so a rule counts only when the difference proves it.
 */
final class StopPositionRules
{
    enum Rule
    {
        /** A failed attempt was replaced for a range it had completed too. */
        SUBSTITUTE_TAKES_COMPLETED_RANGES,
        /** An attempt failed for a place that another one was open for, which needed no new one. */
        NO_SUBSTITUTE_NEXT_TO_AN_OPEN_ATTEMPT,
        /** A substitute started after the start of its ranges, at the stop position of the attempt before it. */
        SUBSTITUTE_STARTS_AT_THE_STOP_POSITION,
        /** A range reported not indexed after a first answer was given alone to a substitute, from before it. */
        NOT_INDEXED_RANGE_READ_ALONE,
        /** The same for a range reported incomplete, which the plan refuses. */
        INCOMPLETE_RANGE_READ_ALONE,
        /** The substitute of a slow attempt won a place. */
        SUBSTITUTE_WINS,
        /** A slow attempt won a place over its substitute. */
        SLOW_ATTEMPT_WINS,
        /** Two places of one range had substitutes: neither got a replica of the other. */
        TWO_PLACES_OF_A_RANGE_REPLACED,
        /** The read failed because a range had no replica left. */
        FAILS_WITHOUT_REPLICAS,
        /** An attempt was slow, and a range of it stayed for lack of another replica. */
        SLOW_RANGE_WITHOUT_REPLICAS_STAYS,
        /** A substitute that failed was replaced. */
        SUBSTITUTE_REPLACED,
        /** The same, while the slow attempt it was made for was still open. */
        SUBSTITUTE_OF_A_SLOW_ATTEMPT_REPLACED,
        /** Two attempts closed for a place both keep rows there. */
        ROWS_OF_TWO_EARLIER_ATTEMPTS_KEPT,
        /** Rows after the frontier were discarded. */
        DISCARD,
        /** After a discard, a token after the frontier is all that an open attempt holds there. */
        FIRST_TOKEN_KEPT,
        /** The same for a closed attempt. */
        FIRST_TOKEN_OF_A_CLOSED_ATTEMPT_KEPT,
        /** Rows of a replaced attempt were discarded in a range that it had completed. */
        DISCARD_IN_A_COMPLETED_RANGE,
        /** Two closed attempts discarded rows at once: the place that they gave them for is read again. */
        TWO_CLOSED_ATTEMPTS_DISCARD,
        /** Rows of a replaced attempt were discarded, and the open attempt of the place moved back. */
        SUBSTITUTE_MOVES_BACK_WITH_THE_ROWS_IT_FOLLOWS,
        /** Two attempts open for a place moved back together. */
        COMPETING_ATTEMPTS_MOVE_BACK,
        /** An answer was ignored, for its attempt had moved back or lost its places. */
        ANSWER_IGNORED,
        /** An attempt that moved back was continued. */
        MOVED_BACK_ATTEMPT_CONTINUED,
        /** An attempt that had completed its ranges moved back. */
        COMPLETE_ATTEMPT_MOVES_BACK,
        /** An attempt at the frontier waited for space, then was sent a request. */
        FRONTIER_WAITS_FOR_SPACE,
        /** A request was sent beyond a space that could not hold it. */
        SENT_BEYOND_THE_SPACE,
        /** A slow attempt got substitutes. */
        SLOW_MOVE,
        /** A substitute that was slow itself got one, both still open. */
        SLOW_SUBSTITUTE_MOVED,
        /** A substitute was asked for less than the floor. */
        UNDER_THE_FLOOR
    }

    private static final Field ATTEMPTS = field(StopPositionCoordinator.class, "attempts");

    private final Map<Rule, Integer> fired = new EnumMap<>(Rule.class);

    // of the coordinator observed last
    private StopPositionCoordinator coordinator;
    private Map<Attempt, State> before = new IdentityHashMap<>();
    private final Set<Attempt> waited = new HashSet<>();
    private long space;
    private int discardedTokens;
    private int ignoredAnswers;
    private int slowMoves;
    private int discardedOfReplaced;

    /** An attempt after an event. */
    private static final class State
    {
        final Set<Object> open;
        final PartitionPosition answeredUpTo;
        final boolean complete;
        final boolean movedBack;
        final boolean waiting;
        final int answers;
        final int held;
        final PartitionPosition last;

        State(Attempt attempt)
        {
            open = new HashSet<>(attempt.openPlaces());
            answeredUpTo = attempt.answeredUpTo;
            complete = attempt.complete;
            movedBack = attempt.movedBack;
            waiting = attempt.unanswered != null;
            answers = attempt.answers;
            held = attempt.held.size();
            last = attempt.held.isEmpty() ? null : attempt.held.lastKey();
        }
    }

    synchronized void fired(Rule rule)
    {
        fired.merge(rule, 1, Integer::sum);
    }

    synchronized List<Rule> missing()
    {
        List<Rule> missing = new ArrayList<>();
        for (Rule rule : Rule.values())
        {
            if (!fired.containsKey(rule))
                missing.add(rule);
        }
        return missing;
    }

    synchronized boolean applied(Rule rule)
    {
        return fired.containsKey(rule);
    }

    @Override
    public synchronized String toString()
    {
        return fired.toString();
    }

    /**
     * Starts with a coordinator before it is started.
     */
    void start(StopPositionCoordinator started, long spaceSize)
    {
        synchronized (started)
        {
            synchronized (this)
            {
                coordinator = started;
                space = spaceSize;
                before = new IdentityHashMap<>();
                waited.clear();
                discardedTokens = 0;
                ignoredAnswers = 0;
                slowMoves = 0;
                discardedOfReplaced = 0;
                for (Attempt attempt : attempts(started))
                    before.put(attempt, new State(attempt));
            }
        }
    }

    /**
     * Called before a slow replica answers or fails.
     *
     * @param fails whether its request fails
     */
    void beforeLateAnswer(StopPositionCoordinator observed, InetAddressAndPort endpoint, boolean fails)
    {
        synchronized (observed)
        {
            for (Attempt attempt : attempts(observed))
            {
                if (!attempt.endpoint.equals(endpoint) || !attempt.isOpen() || attempt.unanswered == null)
                    continue;
                boolean moved = false;
                for (Object place : attempt.openPlaces())
                    moved |= open(place).size() > 1;
                for (Object place : attempt.openPlaces())
                {
                    if (open(place).size() > 1 && fails)
                        fired(Rule.NO_SUBSTITUTE_NEXT_TO_AN_OPEN_ATTEMPT);
                    // it was moved for other ranges, so the check found it slow
                    if (open(place).size() == 1 && moved && hasNoReplicaLeft(range(place)))
                        fired(Rule.SLOW_RANGE_WITHOUT_REPLICAS_STAYS);
                }
            }
        }
    }

    /**
     * Called after an event of a coordinator.
     */
    void observe(StopPositionCoordinator observed)
    {
        synchronized (observed)
        {
            synchronized (this)
            {
                // a late answer to a read that ended
                if (observed != coordinator)
                    return;
                List<Attempt> attempts = attempts(observed);
                Map<Attempt, State> after = new IdentityHashMap<>();
                for (Attempt attempt : attempts)
                    after.put(attempt, new State(attempt));
                for (Attempt attempt : attempts)
                {
                    if (!before.containsKey(attempt))
                        onSubstitute(attempt);
                }
                PartitionPosition frontier = null;
                for (Attempt attempt : attempts)
                {
                    if (attempt.isOpen() && !attempt.complete
                        && (frontier == null || attempt.answeredUpTo.compareTo(frontier) < 0))
                        frontier = attempt.answeredUpTo;
                }
                boolean discarded = observed.discardedTokens() > discardedTokens;
                boolean newRequest = false;
                int answers = 0;
                int closedDiscards = 0;
                for (Attempt attempt : attempts)
                {
                    State was = before.get(attempt);
                    newRequest |= attempt.unanswered != null && (was == null || !was.waiting);
                    answers += attempt.answers - (was == null ? 0 : was.answers);
                    // the last row of a closed attempt went, and it was after the frontier: it was not emitted
                    if (was != null && was.open.isEmpty() && was.last != null && frontier != null
                        && was.last.compareTo(frontier) > 0 && !attempt.held.containsKey(was.last))
                        closedDiscards++;
                    if (before.containsKey(attempt))
                        onChange(attempt, before.get(attempt), after.get(attempt), after, discarded);
                    if (discarded && frontier != null)
                    {
                        Map<PartitionPosition, ?> ahead = attempt.held.tailMap(frontier, false);
                        if (ahead.size() == 1)
                            fired(attempt.isOpen() ? Rule.FIRST_TOKEN_KEPT : Rule.FIRST_TOKEN_OF_A_CLOSED_ATTEMPT_KEPT);
                    }
                    boolean atFrontier = attempt.isOpen() && !attempt.complete
                                         && attempt.answeredUpTo.equals(frontier);
                    if (attempt.unanswered != null)
                    {
                        if (waited.remove(attempt))
                            fired(Rule.FRONTIER_WAITS_FOR_SPACE);
                        if (attempt.substitute && attempt.unanswered.byteLimit < observed.firstByteLimit())
                            fired(Rule.UNDER_THE_FLOOR);
                    }
                    else if (atFrontier)
                    {
                        waited.add(attempt);
                    }
                }
                // an answer is taken before the requests are sent: only one sent beyond the space passes it
                if (newRequest && answers <= 1 && observed.accountedBytes() > space)
                    fired(Rule.SENT_BEYOND_THE_SPACE);
                if (closedDiscards > 1)
                    fired(Rule.TWO_CLOSED_ATTEMPTS_DISCARD);
                if (discarded)
                    fired(Rule.DISCARD);
                if (observed.ignoredAnswers() > ignoredAnswers)
                    fired(Rule.ANSWER_IGNORED);
                if (observed.slowMoves() > slowMoves)
                    fired(Rule.SLOW_MOVE);
                discardedTokens = observed.discardedTokens();
                ignoredAnswers = observed.ignoredAnswers();
                slowMoves = observed.slowMoves();
                if (observed.discardedOfReplaced() > discardedOfReplaced)
                    fired(Rule.DISCARD_IN_A_COMPLETED_RANGE);
                discardedOfReplaced = observed.discardedOfReplaced();
                before = after;
            }
        }
    }

    private void onSubstitute(Attempt substitute)
    {
        for (Object place : substitute.places)
        {
            int at = holders(place).indexOf(substitute);
            Attempt replaced = holders(place).get(at - 1);
            if (replaced.substitute && !replaced.isOpen())
            {
                fired(Rule.SUBSTITUTE_REPLACED);
                if (open(place).size() > 1)
                    fired(Rule.SUBSTITUTE_OF_A_SLOW_ATTEMPT_REPLACED);
            }
            if (replaced.substitute && open(place).contains(replaced))
                fired(Rule.SLOW_SUBSTITUTE_MOVED);
            int withRows = 0;
            for (Attempt holder : holders(place))
            {
                if (!open(place).contains(holder) && !holder.held.isEmpty())
                    withRows++;
            }
            if (withRows > 1)
                fired(Rule.ROWS_OF_TWO_EARLIER_ATTEMPTS_KEPT);
            if (otherPlaceReplaced(place))
                fired(Rule.TWO_PLACES_OF_A_RANGE_REPLACED);
            if (substitute.answers > 0 || substitute.movedBack)
                continue;
            AbstractBounds<PartitionPosition> bounds = bounds(place);
            if (!bounds.right.isMinimum() && bounds.right.compareTo(substitute.answeredUpTo) <= 0)
                fired(Rule.SUBSTITUTE_TAKES_COMPLETED_RANGES);
            if (replaced.answers > 0 && !replaced.isOpen()
                && replaced.answeredUpTo.equals(substitute.answeredUpTo))
                fired(Rule.SUBSTITUTE_STARTS_AT_THE_STOP_POSITION);
        }
    }

    /**
     * Called when an answer that reported a range was taken.
     */
    void afterReport(StopPositionCoordinator observed, InetAddressAndPort endpoint, boolean incomplete)
    {
        synchronized (observed)
        {
            for (Attempt substitute : attempts(observed))
            {
                if (!substitute.substitute)
                    continue;
                for (Object place : substitute.places)
                {
                    Attempt reporter = holders(place).get(holders(place).indexOf(substitute) - 1);
                    // the position before the answer is after the start of the ranges when there was an answer before
                    if (reporter.endpoint.equals(endpoint) && reporter.answers > 1 && substitute.answers == 0
                        && !open(place).contains(reporter)
                        && (reporter.complete || reporter.answeredUpTo.compareTo(substitute.answeredUpTo) > 0))
                        fired(incomplete ? Rule.INCOMPLETE_RANGE_READ_ALONE : Rule.NOT_INDEXED_RANGE_READ_ALONE);
                }
            }
        }
    }

    private void onChange(Attempt attempt, State was, State is, Map<Attempt, State> after, boolean discarded)
    {
        boolean movedBack = is.movedBack && (!was.movedBack || is.answeredUpTo.compareTo(was.answeredUpTo) < 0);
        if (was.movedBack && !is.movedBack && is.waiting)
            fired(Rule.MOVED_BACK_ATTEMPT_CONTINUED);
        if (was.complete && !is.complete && movedBack)
            fired(Rule.COMPLETE_ATTEMPT_MOVES_BACK);
        for (Object place : was.open)
        {
            // the place had two attempts, and one of them won it with an answer
            if (is.open.contains(place) && open(place).size() == 1 && is.answers > was.answers)
            {
                for (Map.Entry<Attempt, State> other : before.entrySet())
                {
                    if (other.getKey() != attempt && other.getValue().open.contains(place))
                        fired(attempt.substitute ? Rule.SUBSTITUTE_WINS : Rule.SLOW_ATTEMPT_WINS);
                }
            }
            if (!movedBack || !discarded || !is.open.contains(place))
                continue;
            for (Attempt other : holders(place))
            {
                State otherWas = before.get(other);
                State otherIs = after.get(other);
                if (other == attempt || otherWas == null)
                    continue;
                if (!otherWas.open.contains(place) && !other.isOpen() && otherIs.held < otherWas.held
                    && other.held.tailMap(attempt.answeredUpTo, false).isEmpty())
                    fired(Rule.SUBSTITUTE_MOVES_BACK_WITH_THE_ROWS_IT_FOLLOWS);
                if (otherIs.open.contains(place) && otherIs.movedBack
                    && otherIs.answeredUpTo.equals(is.answeredUpTo))
                    fired(Rule.COMPETING_ATTEMPTS_MOVE_BACK);
            }
        }
    }

    private static boolean otherPlaceReplaced(Object place)
    {
        Object range = range(place);
        int replaced = 0;
        for (Object other : (Object[]) get(field(range.getClass(), "places"), range))
        {
            if (holders(other).size() > 1)
                replaced++;
        }
        return replaced > 1;
    }

    private static boolean hasNoReplicaLeft(Object range)
    {
        ReplicaPlan.ForRangeRead plan = (ReplicaPlan.ForRangeRead) get(field(range.getClass(), "plan"), range);
        return ((Set<?>) get(field(range.getClass(), "contacted"), range)).size() == plan.readCandidates().size();
    }

    @SuppressWarnings("unchecked")
    private static AbstractBounds<PartitionPosition> bounds(Object place)
    {
        Object range = range(place);
        return (AbstractBounds<PartitionPosition>) get(field(range.getClass(), "bounds"), range);
    }

    // a place is a private class of the coordinator
    @SuppressWarnings("unchecked")
    private static List<Attempt> open(Object place)
    {
        return (List<Attempt>) get(field(place.getClass(), "open"), place);
    }

    @SuppressWarnings("unchecked")
    private static List<Attempt> holders(Object place)
    {
        return (List<Attempt>) get(field(place.getClass(), "holders"), place);
    }

    private static Object range(Object place)
    {
        return get(field(place.getClass(), "range"), place);
    }

    @SuppressWarnings("unchecked")
    private static List<Attempt> attempts(StopPositionCoordinator coordinator)
    {
        return (List<Attempt>) get(ATTEMPTS, coordinator);
    }

    private static Field field(Class<?> type, String name)
    {
        try
        {
            Field field = type.getDeclaredField(name);
            field.setAccessible(true);
            return field;
        }
        catch (NoSuchFieldException e)
        {
            throw new AssertionError(e);
        }
    }

    private static Object get(Field field, Object owner)
    {
        try
        {
            return field.get(owner);
        }
        catch (IllegalAccessException e)
        {
            throw new AssertionError(e);
        }
    }
}
