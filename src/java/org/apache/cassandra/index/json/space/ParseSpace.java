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

package org.apache.cassandra.index.json.space;

import java.util.ArrayDeque;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;

import org.apache.cassandra.config.DatabaseDescriptor;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * Bytes of heap for parsed documents, handed out as permits in the order of the requests, so that small requests do
 * not overtake a large one for ever. A request for more than the whole space takes the whole space: its document is
 * parsed alone.
 * <p>
 * The node has two: one for the indexer threads and one for the validation of the writes that it coordinates, so that
 * a stuck indexer cannot hold client writes.
 */
public final class ParseSpace
{
    private static volatile ParseSpace validation;
    private static volatile ParseSpace indexing;

    private final long capacity;
    /** Guarded by this. */
    private long available;
    /** The requests that wait, oldest first. Guarded by this. */
    private final ArrayDeque<Object> waiting = new ArrayDeque<>();

    public ParseSpace(long capacity)
    {
        Preconditions.checkArgument(capacity > 0, "A space of %s bytes", capacity);
        this.capacity = capacity;
        this.available = capacity;
    }

    /**
     * @return the space of the validation of the writes that the node coordinates, of {@code parse_space} bytes
     */
    public static ParseSpace validation()
    {
        if (validation == null)
            createSpaces();
        return validation;
    }

    /**
     * @return the space of the indexer threads, of {@code parse_space} bytes
     */
    public static ParseSpace indexing()
    {
        if (indexing == null)
            createSpaces();
        return indexing;
    }

    private static synchronized void createSpaces()
    {
        if (validation != null)
            return;
        long bytes = DatabaseDescriptor.getRawConfig().json_index.parse_space.toBytes();
        indexing = new ParseSpace(bytes);
        validation = new ParseSpace(bytes);
    }

    public long capacity()
    {
        return capacity;
    }

    public synchronized long available()
    {
        return available;
    }

    /**
     * @return the requests that wait for a permit
     */
    @VisibleForTesting
    public synchronized int waiting()
    {
        return waiting.size();
    }

    /**
     * Waits for a permit, at most the given time, in the order of the requests.
     *
     * @param bytes the bytes wanted; more than the whole space takes the whole space
     * @return the permit, or null if the time passed first
     * @throws InterruptedException if the thread is interrupted while it waits; it then has no permit
     */
    @Nullable
    public Permit acquire(long bytes, long timeout, TimeUnit unit) throws InterruptedException
    {
        return acquire(bytes, nanoTime() + unit.toNanos(timeout), () -> false);
    }

    /**
     * Waits for a permit without a time limit, in the order of the requests: the request keeps its place until it is
     * granted or cancelled.
     *
     * @param bytes the bytes wanted; more than the whole space takes the whole space
     * @param cancelled read before the request is queued and at every wake-up; {@link #wakeUp} wakes it
     * @return the permit, or null once cancelled
     * @throws InterruptedException if the thread is interrupted while it waits; it then has no permit
     */
    @Nullable
    public Permit acquire(long bytes, BooleanSupplier cancelled) throws InterruptedException
    {
        return acquire(bytes, Long.MAX_VALUE, cancelled);
    }

    @Nullable
    private Permit acquire(long bytes, long deadline, BooleanSupplier cancelled) throws InterruptedException
    {
        Preconditions.checkArgument(bytes >= 0, "%s bytes", bytes);
        long amount = Math.min(bytes, capacity);
        Object request = new Object();
        synchronized (this)
        {
            if (cancelled.getAsBoolean())
                return null;
            if (waiting.isEmpty() && available >= amount)
                return grant(amount);

            waiting.addLast(request);
            try
            {
                while (waiting.peekFirst() != request || available < amount)
                {
                    if (cancelled.getAsBoolean())
                        return null;
                    if (deadline == Long.MAX_VALUE)
                    {
                        wait();
                        continue;
                    }
                    long left = deadline - nanoTime();
                    if (left <= 0)
                        return null;
                    TimeUnit.NANOSECONDS.timedWait(this, left);
                }
                return grant(amount);
            }
            finally
            {
                // granted, cancelled, timed out or interrupted: the next request may go now
                waiting.remove(request);
                notifyAll();
            }
        }
    }

    /**
     * Wakes the requests that wait, so that they read whether they are cancelled.
     */
    public synchronized void wakeUp()
    {
        notifyAll();
    }

    private Permit grant(long amount)
    {
        available -= amount;
        return new Permit(amount);
    }

    private synchronized void release(long amount)
    {
        available += amount;
        notifyAll();
    }

    /**
     * Bytes taken from the space, given back once by {@link #close}.
     */
    public final class Permit implements AutoCloseable
    {
        private final long bytes;
        private final AtomicBoolean released = new AtomicBoolean();

        private Permit(long bytes)
        {
            this.bytes = bytes;
        }

        public long bytes()
        {
            return bytes;
        }

        @Override
        public void close()
        {
            if (released.compareAndSet(false, true))
                release(bytes);
        }
    }
}
