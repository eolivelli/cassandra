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

import java.util.concurrent.atomic.AtomicLong;

import org.junit.Test;

import org.apache.cassandra.index.Index;

import static org.apache.cassandra.service.reads.range.RowReservation.FLOOR;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class RowReservationTest
{
    private static final long NO_DEADLINE = Long.MAX_VALUE;

    /**
     * The first reservation is what the read expects, bounded by the floor and the most per statement, or what is free.
     */
    @Test
    public void firstReservationIsBoundedByTheFloorAndTheMostPerStatement()
    {
        Space space = new Space(10 * FLOOR, 4 * FLOOR);
        try (RowReservation reservation = RowReservation.start(space, 1, new AtomicLong()::get, NO_DEADLINE))
        {
            assertNotNull(reservation);
            assertEquals(FLOOR, space.total);
        }
        assertEquals(0, space.total);

        try (RowReservation reservation = RowReservation.start(space, 100 * FLOOR, new AtomicLong()::get, NO_DEADLINE))
        {
            assertEquals(4 * FLOOR, space.total);
            assertEquals(4 * FLOOR, reservation.free());
        }

        space.total = 8 * FLOOR + 1;
        try (RowReservation reservation = RowReservation.start(space, 4 * FLOOR, new AtomicLong()::get, NO_DEADLINE))
        {
            assertEquals(2 * FLOOR - 1, reservation.free());
        }
    }

    /**
     * Without the floor free the reservation is repeated until the wait of the space has passed, and then refused.
     */
    @Test
    public void floorNotFreeInTimeIsRefused()
    {
        Space space = new Space(FLOOR - 1, FLOOR);
        space.waitNanos = 1000;
        AtomicLong clock = new AtomicLong();
        space.onReserve = () -> clock.addAndGet(300);
        assertNull(RowReservation.start(space, FLOOR, clock::get, NO_DEADLINE));
        assertEquals(4, space.attempts);
        assertEquals(0, space.total);

        // freed during the wait
        clock.set(0);
        space.attempts = 0;
        space.onReserve = () -> { if (clock.addAndGet(300) > 600) space.size = FLOOR; };
        try (RowReservation reservation = RowReservation.start(space, FLOOR, clock::get, NO_DEADLINE))
        {
            assertNotNull(reservation);
            assertEquals(3, space.attempts);
        }
    }

    /**
     * Bytes are taken from the reservation, which grows up to the most per statement, doubling when it can.
     */
    @Test
    public void reservationGrowsUpToTheMostPerStatement()
    {
        Space space = new Space(100 * FLOOR, 5 * FLOOR);
        try (RowReservation reservation = RowReservation.start(space, FLOOR, new AtomicLong()::get, NO_DEADLINE))
        {
            assertTrue(reservation.tryTake(FLOOR));
            assertEquals(FLOOR, space.total);
            assertTrue(reservation.tryTake(1));
            assertEquals(2 * FLOOR, space.total);
            assertTrue(reservation.tryTake(3 * FLOOR - 1));
            assertEquals(4 * FLOOR, space.total);
            assertTrue(reservation.tryTake(FLOOR));
            assertEquals(5 * FLOOR, space.total);
            assertFalse(reservation.tryTake(1));
            assertEquals(5 * FLOOR, reservation.used());

            reservation.give(2 * FLOOR);
            assertEquals(2 * FLOOR, reservation.free());
            assertEquals(5 * FLOOR, space.total);
        }
        assertEquals(0, space.total);
    }

    /**
     * A space that refuses to grow leaves the first reservation; what must be held beyond is reserved anyway and given
     * back once it is no longer used.
     */
    @Test
    public void beyondTheReservationIsReservedAnyway()
    {
        Space space = new Space(FLOOR, FLOOR);
        try (RowReservation reservation = RowReservation.start(space, FLOOR, new AtomicLong()::get, NO_DEADLINE))
        {
            space.size = 0;
            assertTrue(reservation.tryTake(FLOOR / 2));
            assertFalse(reservation.tryTake(FLOOR));
            reservation.take(FLOOR);
            assertEquals(FLOOR + FLOOR / 2, space.total);
            assertEquals(FLOOR / 2, space.anyway);

            reservation.give(FLOOR / 4);
            assertEquals(FLOOR + FLOOR / 4, space.total);
            reservation.give(FLOOR);
            assertEquals(FLOOR, space.total);
            assertEquals(FLOOR - FLOOR / 4, reservation.free());
        }
        assertEquals(0, space.total);
    }

    /**
     * The wait for the floor ends at the deadline of the request when that comes before the wait of the space.
     */
    @Test
    public void waitForTheFloorEndsAtTheDeadline()
    {
        Space space = new Space(FLOOR - 1, FLOOR);
        space.waitNanos = 10_000;
        AtomicLong clock = new AtomicLong(5000);
        space.onReserve = () -> clock.addAndGet(300);
        assertNull(RowReservation.start(space, FLOOR, clock::get, 6000));
        assertEquals(4, space.attempts);

        // a deadline already passed: one attempt
        space.attempts = 0;
        assertNull(RowReservation.start(space, FLOOR, clock::get, 0));
        assertEquals(1, space.attempts);
        assertEquals(0, space.total);
    }

    /**
     * Once closed, a reservation gives everything back and takes nothing more.
     */
    @Test
    public void closedReservationTakesNothing()
    {
        Space space = new Space(10 * FLOOR, 10 * FLOOR);
        RowReservation reservation = RowReservation.start(space, FLOOR, new AtomicLong()::get, NO_DEADLINE);
        reservation.take(3 * FLOOR);
        reservation.close();
        assertEquals(0, space.total);
        assertFalse(reservation.tryTake(1));
        reservation.take(FLOOR);
        reservation.give(FLOOR);
        reservation.close();
        assertEquals(0, space.total);
    }

    /**
     * A space of a given size, which counts what it reserved.
     */
    static final class Space implements Index.RowSpace
    {
        volatile long size;
        final long maxPerStatement;
        volatile long waitNanos;
        long total;
        long anyway;
        long max;
        int attempts;
        Runnable onReserve = () -> {};

        Space(long size, long maxPerStatement)
        {
            this.size = size;
            this.maxPerStatement = maxPerStatement;
        }

        @Override
        public synchronized long reserveUpTo(long min, long wanted)
        {
            attempts++;
            onReserve.run();
            long free = size - total;
            if (free < min)
                return 0;
            long got = Math.min(wanted, free);
            total += got;
            max = Math.max(max, total);
            return got;
        }

        @Override
        public synchronized void reserveAnyway(long bytes)
        {
            total += bytes;
            anyway += bytes;
            max = Math.max(max, total);
        }

        @Override
        public synchronized void release(long bytes)
        {
            total -= bytes;
            anyway = Math.max(0, anyway - bytes);
            assert total >= 0 : total;
        }

        @Override
        public long maxPerStatement()
        {
            return maxPerStatement;
        }

        @Override
        public long maxWaitNanos()
        {
            return waitNanos;
        }

        @Override
        public String name()
        {
            return "test_row_space";
        }
    }
}
