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

import java.util.ArrayList;
import java.util.List;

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
 * Thread-safe. A reservation never waits: it is granted at once or refused.
 */
public final class QueueSpace
{
    private static volatile QueueSpace writes;
    private static volatile QueueSpace refreshes;

    private final long capacity;
    /** Guarded by this. */
    private final List<Share> shares = new ArrayList<>();
    /** The bytes that the tables hold beyond their guaranteed shares. Guarded by this. */
    private long commonUsed;
    /** The space minus the guaranteed shares. Guarded by this. */
    private long commonCapacity;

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

    private static synchronized void createSpaces()
    {
        if (writes != null)
            return;
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        refreshes = new QueueSpace(settings.refresh_queue_space.toBytes());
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

    /** Guarded by this. */
    private void computeShares()
    {
        long equal = shares.isEmpty() ? 0 : capacity / 2 / shares.size();
        long guaranteed = 0;
        commonUsed = 0;
        for (Share share : shares)
        {
            share.guaranteed = Math.max(equal, share.minimum);
            guaranteed += share.guaranteed;
            commonUsed += share.beyondShare();
        }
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
        /** Guarded by the space. */
        private long guaranteed;
        /** Guarded by the space. */
        private long used;
        /** Guarded by the space. */
        private boolean closed;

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
         * @return whether the bytes were reserved; a closed share reserves nothing
         */
        public boolean tryReserve(long bytes)
        {
            Preconditions.checkArgument(bytes >= 0, "%s bytes", bytes);
            synchronized (QueueSpace.this)
            {
                if (closed)
                    return false;
                long common = Math.max(0, used + bytes - guaranteed) - beyondShare();
                if (commonUsed + common > commonCapacity)
                    return false;
                used += bytes;
                commonUsed += common;
                return true;
            }
        }

        /**
         * Gives back bytes that {@link #tryReserve} reserved, also after the share was closed.
         */
        public void release(long bytes)
        {
            synchronized (QueueSpace.this)
            {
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
}
