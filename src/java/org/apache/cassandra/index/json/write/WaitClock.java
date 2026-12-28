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

import org.apache.cassandra.utils.Clock;

/**
 * The time that counts as waited by what is queued: the monotonic time between two ticks of the pool, each for
 * {@link #LONGEST_NANOS} at the most. So a pause of the whole process (a long garbage collection, a machine that is
 * frozen) counts as one tick, and a thread that is stuck in a call counts in full, as the ticks go on.
 */
final class WaitClock
{
    /** As much as a tick that is late counts. */
    static final long LONGEST_NANOS = 2 * IndexerPool.TICK_NANOS;

    private static final class Tick
    {
        /** The time counted until this tick. */
        private final long counted;
        /** When the tick was, in the time of {@code Clock.Global.nanoTime()}. */
        private final long at;

        private Tick(long counted, long at)
        {
            this.counted = counted;
            this.at = at;
        }

        private long countedUntil(long now)
        {
            return counted + Math.max(0, Math.min(now - at, LONGEST_NANOS));
        }
    }

    private volatile Tick last = new Tick(0, Clock.Global.nanoTime());

    /** By one thread at a time. */
    void tick(long now)
    {
        last = new Tick(last.countedUntil(now), now);
    }

    /** @return the time counted since the clock was made, which never goes back. Without a lock. */
    long nanos()
    {
        // before the time: a tick in between does not count twice
        Tick tick = last;
        return tick.countedUntil(Clock.Global.nanoTime());
    }
}
