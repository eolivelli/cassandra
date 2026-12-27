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

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.IntSupplier;

/**
 * The counts of this node that run, and those that wait for one of them to end, in the order in which they came.
 */
final class CountQueue
{
    private final IntSupplier maxRunning;
    private final IntSupplier maxWaiting;
    /** Guarded by this. */
    private final Set<Runnable> running = new HashSet<>();
    /** Guarded by this. */
    private final Deque<Runnable> waiting = new ArrayDeque<>();

    /**
     * @param maxRunning at least 1; both are read each time, since they can change
     */
    CountQueue(IntSupplier maxRunning, IntSupplier maxWaiting)
    {
        this.maxRunning = maxRunning;
        this.maxWaiting = maxWaiting;
    }

    /**
     * Runs a count, now or when others have ended.
     *
     * @param count runs once at most, in this thread or in one that calls {@link #leave}. It is not in the queue yet
     * @param mayWait whether it runs later when it cannot run now
     * @return false when it may not wait or too many do: the count is not in the queue and does not run
     */
    boolean enter(Runnable count, boolean mayWait)
    {
        synchronized (this)
        {
            if (running.size() >= maxRunning.getAsInt() || !waiting.isEmpty())
            {
                if (!mayWait || waiting.size() >= maxWaiting.getAsInt())
                    return false;
                waiting.add(count);
                return true;
            }
            running.add(count);
        }
        count.run();
        return true;
    }

    /**
     * Takes away a count that waits.
     *
     * @return false when it does not wait, or not any more
     */
    synchronized boolean withdraw(Runnable count)
    {
        return waiting.remove(count);
    }

    /**
     * Ends a count, which runs unless it was refused or withdrawn, and runs those that take its place.
     */
    void leave(Runnable count)
    {
        List<Runnable> next = new ArrayList<>(1);
        synchronized (this)
        {
            running.remove(count);
            while (!waiting.isEmpty() && running.size() < maxRunning.getAsInt())
            {
                Runnable first = waiting.poll();
                running.add(first);
                next.add(first);
            }
        }
        for (Runnable first : next)
            first.run();
    }
}
