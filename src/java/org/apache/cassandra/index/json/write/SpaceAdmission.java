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

package org.apache.cassandra.index.json.write;

import java.util.concurrent.TimeUnit;

/**
 * Whether a replica asks the coordinators to refuse the writes for it alone, as its table has little room left in the
 * space of the write entries: a write that finds none is dropped, and its slice is refused until it is built again.
 * <p>
 * It asks from {@link #CLOSES_AT} on, until the table is back under the mark of the admission, and for {@link #LONGEST}
 * at most. After that it does not ask again before the table has been under the mark: a replica that is too slow does
 * not hold up the writes by staying full.
 * <p>
 * Thread-safe. It changes only when it is asked, which every write does, and takes its lock only to change.
 */
final class SpaceAdmission
{
    /** The part of what the table can hold, in percent, from which the admission is closed. */
    static final int CLOSES_AT = 80;
    /** How long the admission is closed at most, in nanoseconds. */
    static final long LONGEST = TimeUnit.SECONDS.toNanos(30);

    private enum State
    {
        OPEN, CLOSED,
        /** Open again although the table has not been under the mark since. */
        EXPIRED
    }

    private volatile State state = State.OPEN;
    /** When the admission was last closed; written before the state. */
    private volatile long closedSince;
    /** How long it was closed, without the present time. Guarded by this. */
    private long closedNanos;

    /**
     * @param fill what the table holds in the space, in percent of what it can hold
     * @param mark the mark of the admission, in percent
     * @return whether the writes are to be refused for this replica alone
     */
    boolean isClosed(int fill, int mark, long now)
    {
        State current = state;
        if (next(current, fill, mark, now) != current)
            current = update(fill, mark, now);
        return current == State.CLOSED;
    }

    private synchronized State update(int fill, int mark, long now)
    {
        State next = next(state, fill, mark, now);
        if (next == state)
            return next;
        if (state == State.CLOSED)
            closedNanos += Math.min(now - closedSince, LONGEST);
        if (next == State.CLOSED)
            closedSince = now;
        state = next;
        return next;
    }

    private State next(State current, int fill, int mark, long now)
    {
        if (current == State.OPEN)
            return fill >= Math.max(CLOSES_AT, mark) ? State.CLOSED : State.OPEN;
        if (fill < mark)
            return State.OPEN;
        return current == State.CLOSED && now - closedSince >= LONGEST ? State.EXPIRED : current;
    }

    /** @return how long the writes were to be refused so far, in nanoseconds */
    synchronized long closedNanos(long now)
    {
        return closedNanos + (state == State.CLOSED ? Math.min(now - closedSince, LONGEST) : 0);
    }
}
