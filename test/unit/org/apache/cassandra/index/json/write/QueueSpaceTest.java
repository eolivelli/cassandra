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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

public class QueueSpaceTest
{
    @Test
    public void testEachTableHasItsShareOfHalfTheSpace()
    {
        QueueSpace space = new QueueSpace(100);
        QueueSpace.Share first = space.register("first", 10);
        assertThat(first.guaranteed()).isEqualTo(50);
        QueueSpace.Share second = space.register("second", 10);
        assertThat(first.guaranteed()).isEqualTo(25);
        assertThat(second.guaranteed()).isEqualTo(25);

        // the first table takes its share and the whole common part
        assertThat(first.tryReserve(75)).isTrue();
        assertThat(first.tryReserve(1)).isFalse();
        // the second one still has its share, and no more
        assertThat(second.tryReserve(25)).isTrue();
        assertThat(second.tryReserve(1)).isFalse();
        assertThat(space.used()).isEqualTo(100);

        // what the first one gives back from the common part is for both
        first.release(10);
        assertThat(second.tryReserve(10)).isTrue();
        assertThat(first.tryReserve(1)).isFalse();
        first.release(65);
        second.release(35);
        assertThat(space.used()).isZero();
    }

    @Test
    public void testMinimumAboveTheEqualShare()
    {
        QueueSpace space = new QueueSpace(100);
        QueueSpace.Share large = space.register("large", 40);
        QueueSpace.Share small = space.register("small", 0);
        assertThat(large.guaranteed()).isEqualTo(40);
        assertThat(small.guaranteed()).isEqualTo(25);

        // the common part is what the shares leave
        assertThat(small.tryReserve(25 + 35)).isTrue();
        assertThat(small.tryReserve(1)).isFalse();
        assertThat(large.tryReserve(40)).isTrue();
        assertThat(large.tryReserve(1)).isFalse();
    }

    @Test
    public void testClosedShareCountsUntilReleased()
    {
        QueueSpace space = new QueueSpace(100);
        QueueSpace.Share gone = space.register("gone", 0);
        QueueSpace.Share kept = space.register("kept", 0);
        assertThat(gone.tryReserve(60)).isTrue();

        gone.close();
        assertThat(gone.tryReserve(1)).isFalse();
        assertThat(kept.guaranteed()).isEqualTo(25);
        assertThat(kept.tryReserve(40)).isTrue();
        assertThat(kept.tryReserve(1)).isFalse();

        // once it holds nothing, its share goes to the others
        gone.release(60);
        assertThat(kept.guaranteed()).isEqualTo(50);
        assertThat(kept.tryReserve(60)).isTrue();
        assertThat(kept.tryReserve(1)).isFalse();
    }

    @Test
    public void testNewTableShrinksTheShares()
    {
        QueueSpace space = new QueueSpace(100);
        QueueSpace.Share first = space.register("first", 0);
        assertThat(first.tryReserve(50)).isTrue();
        QueueSpace.Share second = space.register("second", 0);

        // the first table holds 25 beyond its new share, out of the common part of 50
        assertThat(second.tryReserve(25 + 25)).isTrue();
        assertThat(second.tryReserve(1)).isFalse();
        assertThat(first.tryReserve(1)).isFalse();
    }

    /**
     * A table that holds nothing gets an entry of any size, also larger than the space left or than the space; then it
     * gets nothing more until it holds nothing again.
     */
    @Test
    public void testTableThatHoldsNothingTakesAnEntryOfAnySize()
    {
        QueueSpace space = new QueueSpace(100);
        QueueSpace.Share full = space.register("full", 0);
        QueueSpace.Share empty = space.register("empty", 0);
        assertThat(full.tryReserve(75)).isTrue();
        assertThat(full.tryReserve(1)).isFalse();
        assertThat(full.fill()).isEqualTo(100);
        assertThat(empty.fill()).isZero();

        assertThat(empty.tryReserve(200)).isTrue();
        assertThat(space.used()).isEqualTo(275);
        assertThat(empty.tryReserve(1)).isFalse();
        assertThat(empty.fill()).isEqualTo(100);
        empty.release(200);
        assertThat(empty.tryReserve(10)).isTrue();
        assertThat(empty.fill()).isEqualTo(40);
        empty.release(10);
        full.release(75);
        assertThat(space.used()).isZero();
    }

    /**
     * A reservation that waits gets its bytes once room is given back, and stops when it is told to, unless there is
     * room by then, or when its share is closed.
     */
    @Test
    public void testReservationWaitsForRoom() throws Exception
    {
        QueueSpace space = new QueueSpace(100);
        QueueSpace.Share share = space.register("t", 0);
        assertThat(share.tryReserve(100)).isTrue();

        // no room: until the stop
        AtomicInteger asked = new AtomicInteger();
        assertThat(share.reserve(1, () -> true, () -> asked.incrementAndGet() > 1)).isFalse();
        assertThat(asked.get()).isEqualTo(2);
        // room that came when it stops
        assertThat(share.reserve(1, () -> true, () -> {
            share.release(1);
            return true;
        })).isTrue();

        // room given back while it waits
        CompletableFuture<Boolean> waiting = CompletableFuture.supplyAsync(() -> reserve(share, 10));
        await().atMost(1, TimeUnit.MINUTES).until(() -> space.waiting() == 1);
        share.release(10);
        assertThat(waiting.get(1, TimeUnit.MINUTES)).isTrue();
        assertThat(space.used()).isEqualTo(100);

        // the share closed while it waits
        waiting = CompletableFuture.supplyAsync(() -> reserve(share, 10));
        await().atMost(1, TimeUnit.MINUTES).until(() -> space.waiting() == 1);
        share.close();
        assertThat(waiting.get(1, TimeUnit.MINUTES)).isFalse();
    }

    /**
     * A reservation that waits asks whether to stop without the lock of the space: the stop may wait for a lock, such
     * as that of a queue, whose holder gives bytes back to the space meanwhile.
     */
    @Test
    public void testStopIsAskedWithoutTheLockOfTheSpace() throws Exception
    {
        QueueSpace space = new QueueSpace(100);
        QueueSpace.Share share = space.register("t", 0);
        assertThat(share.tryReserve(100)).isTrue();
        Object queue = new Object();
        CountDownLatch asked = new CountDownLatch(1);
        CompletableFuture<Boolean> waiting = CompletableFuture.supplyAsync(() -> {
            try
            {
                return share.reserve(10, () -> true, () -> {
                    asked.countDown();
                    synchronized (queue)
                    {
                        return false;
                    }
                });
            }
            catch (InterruptedException e)
            {
                throw new AssertionError(e);
            }
        });
        CompletableFuture<Void> holder = CompletableFuture.runAsync(() -> {
            synchronized (queue)
            {
                Uninterruptibles.awaitUninterruptibly(asked);
                share.release(10);
            }
        });
        holder.get(1, TimeUnit.MINUTES);
        assertThat(waiting.get(1, TimeUnit.MINUTES)).isTrue();
        assertThat(space.used()).isEqualTo(100);
    }

    /**
     * The reservations that wait are granted in their order: a small one does not overtake a large one. One that is not
     * ready has no place yet, and holds up no other; one that stops leaves its place to the next.
     */
    @Test
    public void testReservationsAreGrantedInOrder() throws Exception
    {
        QueueSpace space = new QueueSpace(100);
        QueueSpace.Share share = space.register("t", 0);
        assertThat(share.tryReserve(100)).isTrue();
        ExecutorService threads = Executors.newCachedThreadPool();
        AtomicBoolean ready = new AtomicBoolean();
        CompletableFuture<Boolean> notReady = CompletableFuture.supplyAsync(() -> reserve(share, 20, ready::get,
                                                                                          () -> false), threads);
        await().atMost(1, TimeUnit.MINUTES).until(() -> space.waiting() == 1);
        AtomicBoolean stop = new AtomicBoolean();
        CompletableFuture<Boolean> stopped = CompletableFuture.supplyAsync(() -> reserve(share, 90, () -> true,
                                                                                         stop::get), threads);
        await().atMost(1, TimeUnit.MINUTES).until(() -> space.waiting() == 2);
        CompletableFuture<Boolean> large = CompletableFuture.supplyAsync(() -> reserve(share, 60), threads);
        await().atMost(1, TimeUnit.MINUTES).until(() -> space.waiting() == 3);
        CompletableFuture<Boolean> small = CompletableFuture.supplyAsync(() -> reserve(share, 10), threads);
        await().atMost(1, TimeUnit.MINUTES).until(() -> space.waiting() == 4);

        // room for the small one, then for the large one only
        share.release(50);
        stop.set(true);
        assertThat(stopped.get(1, TimeUnit.MINUTES)).isFalse();
        share.release(10);
        assertThat(large.get(1, TimeUnit.MINUTES)).isTrue();
        assertThat(small.isDone()).isFalse();
        assertThat(share.used()).isEqualTo(100);
        share.release(30);
        assertThat(small.get(1, TimeUnit.MINUTES)).isTrue();
        assertThat(notReady.isDone()).isFalse();
        ready.set(true);
        assertThat(notReady.get(1, TimeUnit.MINUTES)).isTrue();
        assertThat(share.used()).isEqualTo(100);
        assertThat(space.waiting()).isZero();
        threads.shutdown();
    }

    /** One that waited for the end of another would hold up all those that follow it. */
    @Test
    public void testReservationsThatFitDoNotWaitForEachOther() throws Exception
    {
        int threadCount = 16;
        QueueSpace space = new QueueSpace(threadCount);
        QueueSpace.Share share = space.register("t", 0);
        AtomicInteger waits = new AtomicInteger();
        CyclicBarrier start = new CyclicBarrier(threadCount);
        ExecutorService threads = Executors.newFixedThreadPool(threadCount);
        List<Future<?>> done = new ArrayList<>();
        for (int i = 0; i < threadCount; i++)
        {
            done.add(threads.submit(() -> {
                start.await();
                for (int j = 0; j < 10_000; j++)
                {
                    // stop is only asked when the reservation waits
                    assertThat(share.reserve(1, () -> true, () -> {
                        waits.incrementAndGet();
                        return false;
                    })).isTrue();
                    share.release(1);
                }
                return null;
            }));
        }
        try
        {
            for (Future<?> thread : done)
                thread.get(5, TimeUnit.MINUTES);
        }
        finally
        {
            threads.shutdownNow();
        }
        assertThat(waits.get()).isZero();
        assertThat(share.used()).isZero();
    }

    /** The next one does not wait until the threads of those before it, which fit too, have run. */
    @Test
    public void testReservationsThatWaitedAndFitDoNotHoldUpTheNext() throws Exception
    {
        QueueSpace space = new QueueSpace(100);
        QueueSpace.Share share = space.register("t", 0);
        assertThat(share.tryReserve(100)).isTrue();
        ExecutorService threads = Executors.newCachedThreadPool();
        CountDownLatch asked = new CountDownLatch(1);
        CountDownLatch blocked = new CountDownLatch(1);
        try
        {
            BooleanSupplier firstStop = () -> {
                asked.countDown();
                Uninterruptibles.awaitUninterruptibly(blocked);
                return false;
            };
            CompletableFuture<Boolean> first =
            CompletableFuture.supplyAsync(() -> reserve(share, 10, () -> true, firstStop), threads);
            assertThat(asked.await(1, TimeUnit.MINUTES)).isTrue();
            share.release(100);
            AtomicInteger waits = new AtomicInteger();
            BooleanSupplier secondStop = () -> waits.incrementAndGet() > 0;
            CompletableFuture<Boolean> second =
            CompletableFuture.supplyAsync(() -> reserve(share, 10, () -> true, secondStop), threads);
            assertThat(second.get(1, TimeUnit.MINUTES)).isTrue();
            assertThat(waits.get()).isZero();
            assertThat(first.isDone()).isFalse();
            assertThat(share.used()).isEqualTo(20);
            blocked.countDown();
            assertThat(first.get(1, TimeUnit.MINUTES)).isTrue();
            assertThat(share.used()).isEqualTo(20);
            assertThat(space.waiting()).isZero();
        }
        finally
        {
            blocked.countDown();
            threads.shutdownNow();
        }
    }

    /** One that fails after another thread has granted it its bytes. */
    @Test
    public void testReservationThatFailsGivesBackWhatItWasGranted() throws Exception
    {
        QueueSpace space = new QueueSpace(100);
        QueueSpace.Share share = space.register("t", 0);
        assertThat(share.tryReserve(100)).isTrue();
        ExecutorService threads = Executors.newCachedThreadPool();
        CountDownLatch asked = new CountDownLatch(1);
        CountDownLatch blocked = new CountDownLatch(1);
        try
        {
            BooleanSupplier stop = () -> {
                asked.countDown();
                Uninterruptibles.awaitUninterruptibly(blocked);
                throw new IllegalStateException("stop");
            };
            CompletableFuture<Boolean> fails = CompletableFuture.supplyAsync(() -> reserve(share, 10, () -> true, stop),
                                                                             threads);
            assertThat(asked.await(1, TimeUnit.MINUTES)).isTrue();
            share.release(100);
            CompletableFuture<Boolean> next = CompletableFuture.supplyAsync(() -> reserve(share, 10), threads);
            assertThat(next.get(1, TimeUnit.MINUTES)).isTrue();
            assertThat(share.used()).isEqualTo(20);
            blocked.countDown();
            assertThatThrownBy(() -> fails.get(1, TimeUnit.MINUTES)).hasRootCauseMessage("stop");
            assertThat(share.used()).isEqualTo(10);
            assertThat(space.waiting()).isZero();
        }
        finally
        {
            blocked.countDown();
            threads.shutdownNow();
        }
    }

    @Test
    public void testReservationsThatStopAsOthersAreGrantedLoseNothing() throws Exception
    {
        int threadCount = 16;
        QueueSpace space = new QueueSpace(5);
        QueueSpace.Share share = space.register("t", 0);
        ExecutorService threads = Executors.newFixedThreadPool(threadCount);
        List<Future<?>> done = new ArrayList<>();
        for (int i = 0; i < threadCount; i++)
        {
            int bytes = 1 + i % 3;
            boolean stops = i % 2 == 0;
            done.add(threads.submit(() -> {
                for (int j = 0; j < 5_000; j++)
                {
                    boolean reserved = share.reserve(bytes, () -> true, () -> stops);
                    assertThat(reserved || stops).isTrue();
                    if (reserved)
                    {
                        assertThat(share.used()).isBetween((long) bytes, 5L);
                        share.release(bytes);
                    }
                }
                return null;
            }));
        }
        try
        {
            for (Future<?> thread : done)
                thread.get(5, TimeUnit.MINUTES);
        }
        finally
        {
            threads.shutdownNow();
        }
        assertThat(share.used()).isZero();
        assertThat(space.waiting()).isZero();
    }

    private static boolean reserve(QueueSpace.Share share, long bytes)
    {
        return reserve(share, bytes, () -> true, () -> false);
    }

    private static boolean reserve(QueueSpace.Share share, long bytes, BooleanSupplier ready, BooleanSupplier stop)
    {
        try
        {
            return share.reserve(bytes, ready, stop);
        }
        catch (InterruptedException e)
        {
            throw new AssertionError(e);
        }
    }

    @Test
    public void testReleaseMoreThanHeld()
    {
        QueueSpace space = new QueueSpace(100);
        QueueSpace.Share share = space.register("t", 0);
        assertThat(share.tryReserve(5)).isTrue();
        assertThatThrownBy(() -> share.release(6)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> new QueueSpace(0)).isInstanceOf(IllegalArgumentException.class);
    }
}
