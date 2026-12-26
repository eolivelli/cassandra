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

import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.LongSupplier;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.index.Index;

/**
 * The bytes that the coordinator of one round of a range read with stop positions reserves from the
 * {@link Index.RowSpace} of its index for the rows it holds, those it emitted and that are not consumed yet, and the
 * byte limits of its unanswered requests. It reserves a first amount when it starts, grows up to
 * {@link Index.RowSpace#maxPerStatement()} when it needs more, reserves anyway what it must hold beyond, and gives
 * everything back when it is closed. Without a space, nothing is reserved and every amount is granted.
 * <p>
 * Not thread safe: its coordinator guards it. Once closed, it takes and gives nothing.
 */
final class RowReservation implements AutoCloseable
{
    /** The smallest first reservation, and the smallest byte limit of a first request. */
    static final long FLOOR = 64 * 1024;

    private static final long MAX_PARK_NANOS = TimeUnit.MILLISECONDS.toNanos(10);

    @Nullable
    private final Index.RowSpace space;
    private final long maxPerStatement;

    // reserved through reserveUpTo
    private long reserved;
    // reserved through reserveAnyway, beyond the reservation
    private long beyond;
    // the part of both in use
    private long used;
    private boolean closed;

    private RowReservation(@Nullable Index.RowSpace space, long maxPerStatement, long reserved)
    {
        this.space = space;
        this.maxPerStatement = maxPerStatement;
        this.reserved = reserved;
    }

    /**
     * Reserves what a read expects to need, {@code wanted} bounded by the floor and the most per statement, or what is
     * free if less but at least the floor, repeating the attempt for up to {@link Index.RowSpace#maxWaitNanos()}, and
     * not after the deadline of the request.
     *
     * @return the reservation, or {@code null} if the floor did not become free in time
     */
    @Nullable
    static RowReservation start(@Nullable Index.RowSpace space, long wanted, LongSupplier nanoTime, long deadlineNanos)
    {
        if (space == null)
            return new RowReservation(null, Long.MAX_VALUE, Math.max(FLOOR, wanted));

        long max = Math.max(FLOOR, space.maxPerStatement());
        long first = Math.min(max, Math.max(FLOOR, wanted));
        long start = nanoTime.getAsLong();
        long waitNanos = Math.min(space.maxWaitNanos(), deadlineNanos - start);
        long park = TimeUnit.MICROSECONDS.toNanos(100);
        while (true)
        {
            long got = space.reserveUpTo(FLOOR, first);
            if (got > 0)
                return new RowReservation(space, max, got);
            long left = waitNanos - (nanoTime.getAsLong() - start);
            if (left <= 0)
                return null;
            LockSupport.parkNanos(Math.min(left, park));
            park = Math.min(MAX_PARK_NANOS, park * 2);
        }
    }

    /**
     * @return the bytes reserved and not in use
     */
    long free()
    {
        return Math.max(0, reserved - used);
    }

    /**
     * Takes bytes for use, from the reservation or by growing it.
     *
     * @return true if they were taken
     */
    boolean tryTake(long bytes)
    {
        if (closed)
            return false;
        if (used + bytes > reserved && !grow(used + bytes - reserved))
            return false;
        used += bytes;
        return true;
    }

    /**
     * @param released the bytes in use that would be given back first
     * @return whether the reservation could ever hold the bytes, if the space had enough free
     */
    boolean canHold(long bytes, long released)
    {
        return used - released + bytes <= Math.max(maxPerStatement, reserved);
    }

    /**
     * Takes bytes for use whatever is free: what the reservation cannot hold is reserved anyway.
     */
    void take(long bytes)
    {
        if (closed)
            return;
        if (used + bytes > reserved + beyond)
            grow(used + bytes - reserved - beyond);
        long missing = used + bytes - reserved - beyond;
        if (missing > 0)
        {
            if (space != null)
                space.reserveAnyway(missing);
            beyond += missing;
        }
        used += bytes;
    }

    /**
     * Gives back bytes in use; what was reserved anyway beyond the reservation and is no longer used is released.
     */
    void give(long bytes)
    {
        if (closed)
            return;
        assert bytes <= used : bytes + " > " + used;
        used -= bytes;
        long unused = Math.min(beyond, reserved + beyond - used);
        if (unused > 0)
        {
            beyond -= unused;
            if (space != null)
                space.release(unused);
        }
    }

    private boolean grow(long missing)
    {
        if (space == null)
        {
            reserved += missing;
            return true;
        }
        if (closed || reserved >= maxPerStatement)
            return false;
        long room = maxPerStatement - reserved;
        if (missing > room)
            return false;
        // grows by at least what is missing, and doubles the reservation if it can
        long got = space.reserveUpTo(missing, Math.min(room, Math.max(missing, reserved)));
        reserved += got;
        return got >= missing;
    }

    /**
     * Gives back everything to the space. Bytes taken afterwards are not reserved.
     */
    @Override
    public void close()
    {
        if (closed)
            return;
        closed = true;
        if (space != null)
            space.release(reserved + beyond);
        reserved = 0;
        beyond = 0;
        used = 0;
    }

    boolean isClosed()
    {
        return closed;
    }

    @VisibleForTesting
    long used()
    {
        return used;
    }

    @VisibleForTesting
    long reserved()
    {
        return reserved + beyond;
    }
}
