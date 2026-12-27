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

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;

/**
 * The heap of the entries of one kind that wait in the queues of the indexed tables of the node.
 * <p>
 * Every table is guaranteed an equal share of half of the space, never less than its own minimum, and competes with
 * the other tables for the rest: a table first uses its share, then the common part. So one table cannot take the room
 * of another. When the tables change, the shares are computed again, and what a table holds is counted against its new
 * share.
 * <p>
 * A table that holds nothing gets an entry of any size, also beyond the space left: an entry larger than the space
 * is taken alone.
 * <p>
 * Thread-safe. A reservation is granted at once or refused, but for the commit log replay and the builds, which wait
 * for room.
 * Locks are taken in the order load (which one thread at a time holds to measure the pool), {@link IndexerPool},
 * {@link ShardQueue}, space: a queue gives charges back under its own lock, so the lock of a space is the last one; a
 * reservation that waits asks whether to stop without it.
 */
public final class QueueSpace
{
    /** How often a reservation that waits for room asks whether to stop. */
    static final long STOP_CHECK_NANOS = TimeUnit.MILLISECONDS.toNanos(100);

    private static volatile QueueSpace writes;
    private static volatile QueueSpace refreshes;
    private static volatile QueueSpace builds;

    private final long capacity;
    /** Guarded by this. */
    private final List<Share> shares = new ArrayList<>();
    /** The bytes that the tables hold beyond their guaranteed shares. Written under this. */
    private volatile long commonUsed;
    /** The space minus the guaranteed shares. Written under this. */
    private volatile long commonCapacity;
    /** The reservations that found no room and wait. Guarded by this. */
    private int waiting;
    /** Changes when a reservation that waits may be granted. Guarded by this. */
    private long changes;

    @VisibleForTesting
    public QueueSpace(long capacity)
    {
        Preconditions.checkArgument(capacity > 0, "A space of %s bytes", capacity);
        this.capacity = capacity;
        this.commonCapacity = capacity;
    }

    /**
     * @return the space of the write entries of the node, of {@code queue_space} bytes
     */
    public static QueueSpace writes()
    {
        if (writes == null)
            createSpaces();
        return writes;
    }

    /**
     * @return the space of the refresh entries of the node, of {@code refresh_queue_space} bytes
     */
    public static QueueSpace refreshes()
    {
        if (refreshes == null)
            createSpaces();
        return refreshes;
    }

    /**
     * @return the space of the entries of the builds of the node, of {@code build_queue_space} bytes
     */
    public static QueueSpace builds()
    {
        if (builds == null)
            createSpaces();
        return builds;
    }

    private static synchronized void createSpaces()
    {
        if (writes != null)
            return;
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        refreshes = new QueueSpace(settings.refresh_queue_space.toBytes());
        builds = new QueueSpace(settings.build_queue_space.toBytes());
        writes = new QueueSpace(settings.queue_space.toBytes());
    }

    public long capacity()
    {
        return capacity;
    }

    /**
     * @param minimum the share that the table is guaranteed at least
     * @return the share of a table that has entries to queue, until it is {@linkplain Share#close closed}
     */
    public synchronized Share register(String table, long minimum)
    {
        Preconditions.checkArgument(minimum >= 0, "A minimum of %s bytes", minimum);
        Share share = new Share(table, minimum);
        shares.add(share);
        computeShares();
        return share;
    }

    /** @return the reservations that wait for room now */
    @VisibleForTesting
    synchronized int waiting()
    {
        return waiting;
    }

    /** A reservation that waits may be granted now. Guarded by this. */
    private void changed()
    {
        changes++;
        notifyAll();
    }

    /** Guarded by this. */
    private void computeShares()
    {
        // the room of a table that waits can grow
        changed();
        long equal = shares.isEmpty() ? 0 : capacity / 2 / shares.size();
        long guaranteed = 0;
        long beyond = 0;
        for (Share share : shares)
        {
            share.guaranteed = Math.max(equal, share.minimum);
            guaranteed += share.guaranteed;
            beyond += share.beyondShare();
        }
        commonUsed = beyond;
        // the statement that creates an index refuses shares that pass half of the space; the rest is always common
        commonCapacity = Math.max(0, capacity - guaranteed);
    }

    /** @return the bytes held by all the tables */
    public synchronized long used()
    {
        long used = 0;
        for (Share share : shares)
            used += share.used;
        return used;
    }

    /**
     * The part of the space of one table.
     */
    public final class Share implements AutoCloseable
    {
        private final String table;
        private final long minimum;
        /** Written under the space. */
        private volatile long guaranteed;
        /** Written under the space. */
        private volatile long used;
        /** Written under the space. */
        private volatile boolean closed;
        /** The reservations that wait, in the order in which they are granted. Guarded by the space. */
        private final ArrayDeque<Place> waiters = new ArrayDeque<>();

        private Share(String table, long minimum)
        {
            this.table = table;
            this.minimum = minimum;
        }

        private long beyondShare()
        {
            return Math.max(0, used - guaranteed);
        }

        /**
         * @return whether the bytes were reserved: when they fit, or when the table holds nothing; a closed share
         * reserves nothing
         */
        public boolean tryReserve(long bytes)
        {
            Preconditions.checkArgument(bytes >= 0, "%s bytes", bytes);
            synchronized (QueueSpace.this)
            {
                if (closed)
                    return false;
                long common = Math.max(0, used + bytes - guaranteed) - beyondShare();
                if (commonUsed + common > commonCapacity && used > 0)
                    return false;
                used += bytes;
                commonUsed += common;
                return true;
            }
        }

        /**
         * As {@link #tryReserve}, but waits while it is not granted. The reservations that wait are granted in their
         * order, so small ones do not overtake a large one for ever; one takes its place once {@code ready} answers
         * true. The wait ends without the bytes when the share is closed or {@code stop} answers true, unless the
         * bytes can be reserved then.
         *
         * @param ready whether the bytes may be reserved now, asked under the lock of the space: it takes no lock
         * @param stop whether to stop waiting, asked without that lock when the reservation starts to wait, then at
         * least once a {@link #STOP_CHECK_NANOS}
         * @return whether the bytes were reserved
         */
        public boolean reserve(long bytes, BooleanSupplier ready, BooleanSupplier stop) throws InterruptedException
        {
            Place place = new Place(bytes);
            boolean placed = false;
            boolean taken = false;
            boolean waits = false;
            boolean stopped = false;
            try
            {
                while (true)
                {
                    long seen;
                    synchronized (QueueSpace.this)
                    {
                        if (!placed && ready.getAsBoolean())
                        {
                            waiters.addLast(place);
                            placed = true;
                        }
                        grantWaiting(place);
                        if (place.granted)
                        {
                            taken = true;
                            return true;
                        }
                        if (closed || stopped)
                            return false;
                        if (!waits)
                        {
                            waits = true;
                            waiting++;
                        }
                        seen = changes;
                    }
                    // outside the lock of the space, which the callers of stop never wait for
                    stopped = stop.getAsBoolean();
                    if (stopped)
                        continue;
                    synchronized (QueueSpace.this)
                    {
                        if (changes == seen)
                            TimeUnit.NANOSECONDS.timedWait(QueueSpace.this, STOP_CHECK_NANOS);
                    }
                }
            }
            finally
            {
                synchronized (QueueSpace.this)
                {
                    if (waits)
                        waiting--;
                    if (place.granted)
                    {
                        // it can be granted until here, also when it has stopped or failed
                        if (!taken)
                            release(bytes);
                    }
                    else if (placed)
                    {
                        waiters.remove(place);
                        // the next one may be granted
                        changed();
                    }
                }
            }
        }

        /**
         * Reserves the bytes of those that wait, in their order, while they fit: also of the ones whose threads have
         * not run since there is room, or they would hold up all those that follow. Guarded by the space.
         *
         * @param own the place of this thread, which needs no signal
         */
        private void grantWaiting(Place own)
        {
            boolean others = false;
            while (!waiters.isEmpty() && tryReserve(waiters.peekFirst().bytes))
            {
                Place place = waiters.removeFirst();
                place.granted = true;
                others |= place != own;
            }
            if (others)
                changed();
        }

        /**
         * @return the bytes held by the table over what it can hold now, its own and the room left to all, in
         * percent: 100 when it can reserve nothing more. Without the lock of the space, so the numbers of a
         * reservation made meanwhile can be missing.
         */
        public int fill()
        {
            long held = used;
            long free = Math.max(0, guaranteed - held) + Math.max(0, commonCapacity - commonUsed);
            return closed ? 0 : Pressure.percent(held, held + free);
        }

        /**
         * Gives back bytes that {@link #tryReserve} reserved, also after the share was closed.
         */
        public void release(long bytes)
        {
            synchronized (QueueSpace.this)
            {
                changed();
                Preconditions.checkState(bytes >= 0 && bytes <= used, "%s bytes released of %s held by %s",
                                         bytes, used, table);
                long before = beyondShare();
                used -= bytes;
                commonUsed -= before - beyondShare();
                if (closed && used == 0)
                    remove();
            }
        }

        /** @return the bytes held by the table */
        public long used()
        {
            synchronized (QueueSpace.this)
            {
                return used;
            }
        }

        /** @return the share that the table is guaranteed now */
        public long guaranteed()
        {
            synchronized (QueueSpace.this)
            {
                return guaranteed;
            }
        }

        /**
         * The table queues nothing more. It keeps its share until what it holds has been given back with
         * {@link #release}.
         */
        @Override
        public void close()
        {
            synchronized (QueueSpace.this)
            {
                if (closed)
                    return;
                closed = true;
                changed();
                if (used == 0)
                    remove();
            }
        }

        /** Guarded by the space. */
        private void remove()
        {
            shares.remove(this);
            computeShares();
        }

        @Override
        public String toString()
        {
            return table;
        }
    }

    /** The place of a reservation in the line of its table. */
    private static final class Place
    {
        final long bytes;
        /** Whether the bytes are reserved. Guarded by the space. */
        boolean granted;

        Place(long bytes)
        {
            this.bytes = bytes;
        }
    }
}
