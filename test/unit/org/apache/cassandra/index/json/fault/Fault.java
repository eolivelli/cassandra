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

package org.apache.cassandra.index.json.fault;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;

import org.apache.cassandra.utils.Shared;

/**
 * A fault that a test has armed with {@link FaultPoints} or {@link FileFaults}. Closing it disarms it, releases the
 * threads it holds, and fails when it was never applied: a wrong point, rule or file filter injects nothing.
 */
@Shared
public final class Fault implements AutoCloseable
{
    private static final long HIT_TIMEOUT_SECONDS = 60;

    private static final Set<Fault> armed = ConcurrentHashMap.newKeySet();

    interface Effect
    {
        void apply(Fault fault) throws Throwable;
    }

    private final String description;
    private final Effect effect;
    private final CountDownLatch closed = new CountDownLatch(1);
    private int hits;
    private volatile boolean mayBeMissed;

    Fault(String description, Effect effect)
    {
        this.description = description;
        this.effect = effect;
        armed.add(this);
    }

    /** Applies the fault to the calling thread; whatever the effect throws is thrown as it is. */
    void apply()
    {
        if (isClosed())
            return;
        synchronized (this)
        {
            hits++;
            notifyAll();
        }
        try
        {
            effect.apply(this);
        }
        catch (Throwable t)
        {
            throw sneakyThrow(t);
        }
    }

    /** Holds the calling thread, which cannot be interrupted, until the fault is closed. */
    void hold()
    {
        Uninterruptibles.awaitUninterruptibly(closed);
    }

    /** Lets {@link #close} succeed when the fault was never applied. */
    public Fault mayBeMissed()
    {
        mayBeMissed = true;
        return this;
    }

    /** @return how many times the fault was applied */
    public synchronized int hits()
    {
        return hits;
    }

    /** Waits until the fault is applied for the first time. */
    public void awaitHit()
    {
        awaitHits(1);
    }

    /** Waits until the fault has been applied this many times. */
    public synchronized void awaitHits(int count)
    {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(HIT_TIMEOUT_SECONDS);
        while (hits < count)
        {
            long left = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            if (left <= 0)
                throw new AssertionError(description + " was reached " + hits + " times in " + HIT_TIMEOUT_SECONDS +
                                         " seconds, not " + count);
            try
            {
                wait(left);
            }
            catch (InterruptedException e)
            {
                throw new AssertionError(e);
            }
        }
    }

    boolean isClosed()
    {
        return closed.getCount() == 0;
    }

    private void release()
    {
        armed.remove(this);
        closed.countDown();
    }

    @Override
    public void close()
    {
        if (isClosed())
            return;
        release();
        if (hits() == 0 && !mayBeMissed)
            throw new AssertionError(description + " was never applied");
    }

    /** Closes the faults that are still armed. */
    static List<Fault> closeAll()
    {
        List<Fault> left = new ArrayList<>(armed);
        left.forEach(Fault::release);
        return left;
    }

    @Override
    public String toString()
    {
        return description;
    }

    @SuppressWarnings("unchecked")
    private static <T extends Throwable> RuntimeException sneakyThrow(Throwable t) throws T
    {
        throw (T) t;
    }
}
