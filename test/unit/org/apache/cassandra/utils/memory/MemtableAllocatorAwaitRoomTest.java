/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.utils.memory;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.cassandra.utils.concurrent.ImmediateFuture;

import org.awaitility.Awaitility;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.utils.concurrent.OpOrder;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * CASSANDRA-21019: heap_buffers / unslabbed_heap_buffers create their pool with an
 * off-heap limit of 0; a zero-limit sub-pool is never allocated from and never
 * signalled, so awaitRoom() must skip it, and configured limits must still gate.
 * awaitRoom() is also the only place that waits: accounting an allocation must not.
 */
public class MemtableAllocatorAwaitRoomTest
{
    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test(timeout = 30_000)
    public void zeroLimitPoolDoesNotBlock() throws Exception
    {
        SlabPool pool = new SlabPool(1 << 20, 0, 1.0f, () -> ImmediateFuture.success(true));
        try
        {
            assertFalse(pool.hasBlockedWrites());
            MemtableAllocator allocator = pool.newAllocator("test");
            OpOrder.Group g = new OpOrder().start();
            Thread gate = run(() -> allocator.awaitRoomToStart(g));
            gate.join(5_000);
            assertFalse("awaitRoomToStart hung on the unused zero-limit off-heap pool", gate.isAlive());
            g.close();
        }
        finally
        {
            pool.shutdownAndWait(1, TimeUnit.MINUTES);
        }
    }

    @Test(timeout = 30_000)
    public void configuredLimitStillGates() throws Exception
    {
        SlabPool pool = new SlabPool(1 << 20, 1 << 20, 1.0f, () -> ImmediateFuture.success(true));
        try
        {
            MemtableAllocator allocator = pool.newAllocator("test");
            OpOrder.Group g = new OpOrder().start();
            pool.onHeap.allocated(pool.onHeap.limit);
            Thread gate = run(() -> allocator.awaitRoomToStart(g));
            gate.join(2_000);
            assertTrue("gate did not wait while the on-heap pool was at its limit", gate.isAlive());
            pool.onHeap.released(pool.onHeap.limit);
            gate.join(10_000);
            assertFalse("gate did not wake after room was released", gate.isAlive());
            g.close();
        }
        finally
        {
            pool.shutdownAndWait(1, TimeUnit.MINUTES);
        }
    }

    /**
     * The path Memtable.markExtraOnHeapUsed takes, and with it every allocation an already-started mutation
     * makes. SAI and SASI both account index memory from an indexer callback, under the
     * base table's memtable-internal locks, so this path must record and return however far over the limit the
     * pool is; parking here is what CASSANDRA-21019 removed.
     */
    @Test(timeout = 30_000)
    public void accountingDoesNotWaitAboveTheLimit() throws Exception
    {
        SlabPool pool = new SlabPool(1 << 20, 1 << 20, 1.0f, () -> ImmediateFuture.success(true));
        try
        {
            MemtableAllocator allocator = pool.newAllocator("test");
            OpOrder.Group g = new OpOrder().start();
            pool.onHeap.allocated(pool.onHeap.limit);
            Thread mark = run(() -> allocator.onHeap().allocate(1024, g));
            mark.join(5_000);
            assertFalse("accounting waited for room while the on-heap pool was over its limit", mark.isAlive());
            assertTrue("the accounting was not recorded", allocator.onHeap().owns() >= 1024);
            g.close();
        }
        finally
        {
            pool.shutdownAndWait(1, TimeUnit.MINUTES);
        }
    }

    @Test(timeout = 30_000)
    public void writeParkedOnEitherSideIsBlockedUntilItGoesOn() throws Exception
    {
        SlabPool pool = new SlabPool(1 << 20, 1 << 20, 1.0f, () -> ImmediateFuture.success(true));
        try
        {
            MemtableAllocator allocator = pool.newAllocator("test");
            for (MemtablePool.SubPool full : new MemtablePool.SubPool[]{ pool.onHeap, pool.offHeap })
            {
                OpOrder.Group g = new OpOrder().start();
                full.allocated(full.limit);
                assertFalse(pool.hasBlockedWrites());
                Thread gate = run(() -> allocator.awaitRoomToStart(g));
                Awaitility.await().atMost(10, TimeUnit.SECONDS).until(pool::hasBlockedWrites);
                assertTrue(gate.isAlive());
                full.released(full.limit);
                gate.join(10_000);
                assertFalse("gate did not wake after room was released", gate.isAlive());
                assertFalse(pool.hasBlockedWrites());
                g.close();
            }
        }
        finally
        {
            pool.shutdownAndWait(1, TimeUnit.MINUTES);
        }
    }

    /**
     * The barrier of a flush releases the writes of the groups it waits for without a release of memory: the signal
     * of such a write stays registered on the pool, the write itself is no longer blocked.
     */
    @Test(timeout = 30_000)
    public void writeReleasedByTheBarrierOfAFlushIsNoLongerBlocked() throws Exception
    {
        SlabPool pool = new SlabPool(1 << 20, 1 << 20, 1.0f, () -> ImmediateFuture.success(true));
        try
        {
            MemtableAllocator allocator = pool.newAllocator("test");
            OpOrder order = new OpOrder();
            OpOrder.Group g = order.start();
            pool.onHeap.allocated(pool.onHeap.limit);
            Thread gate = run(() -> allocator.awaitRoomToStart(g));
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(pool::hasBlockedWrites);

            OpOrder.Barrier barrier = order.newBarrier();
            barrier.issue();
            barrier.markBlocking();
            gate.join(10_000);
            assertFalse("the barrier did not release the gate", gate.isAlive());
            assertFalse(pool.hasBlockedWrites());
            g.close();
            barrier.await();
            pool.onHeap.released(pool.onHeap.limit);
        }
        finally
        {
            pool.shutdownAndWait(1, TimeUnit.MINUTES);
        }
    }

    @Test(timeout = 30_000)
    public void parkedWriteThatIsInterruptedIsNoLongerBlocked() throws Exception
    {
        SlabPool pool = new SlabPool(1 << 20, 1 << 20, 1.0f, () -> ImmediateFuture.success(true));
        try
        {
            MemtableAllocator allocator = pool.newAllocator("test");
            OpOrder.Group g = new OpOrder().start();
            pool.onHeap.allocated(pool.onHeap.limit);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread gate = run(() -> {
                try
                {
                    allocator.awaitRoomToStart(g);
                }
                catch (Throwable t)
                {
                    failure.set(t);
                }
            });
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(pool::hasBlockedWrites);

            gate.interrupt();
            gate.join(10_000);
            assertFalse("the interrupt did not end the wait", gate.isAlive());
            assertTrue(failure.get() instanceof UncheckedInterruptedException);
            assertFalse(pool.hasBlockedWrites());
            g.close();
            pool.onHeap.released(pool.onHeap.limit);
        }
        finally
        {
            pool.shutdownAndWait(1, TimeUnit.MINUTES);
        }
    }

    @Test(timeout = 30_000)
    public void writesStayBlockedUntilTheLastParkedOneGoesOn() throws Exception
    {
        SlabPool pool = new SlabPool(1 << 20, 1 << 20, 1.0f, () -> ImmediateFuture.success(true));
        try
        {
            MemtableAllocator allocator = pool.newAllocator("test");
            OpOrder released = new OpOrder();
            OpOrder.Group g1 = released.start();
            OpOrder.Group g2 = new OpOrder().start();
            pool.onHeap.allocated(pool.onHeap.limit);
            Thread gate1 = run(() -> allocator.awaitRoomToStart(g1));
            Thread gate2 = run(() -> allocator.awaitRoomToStart(g2));
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> gate1.getState() == Thread.State.WAITING &&
                                                                         gate2.getState() == Thread.State.WAITING);

            // the barrier of a flush of the first group releases one write only
            OpOrder.Barrier barrier = released.newBarrier();
            barrier.issue();
            barrier.markBlocking();
            gate1.join(10_000);
            assertFalse("the barrier did not release the first gate", gate1.isAlive());
            assertTrue(gate2.isAlive());
            assertTrue(pool.hasBlockedWrites());

            pool.onHeap.released(pool.onHeap.limit);
            gate2.join(10_000);
            assertFalse("the second gate did not wake after room was released", gate2.isAlive());
            assertFalse(pool.hasBlockedWrites());
            g1.close();
            g2.close();
            barrier.await();
        }
        finally
        {
            pool.shutdownAndWait(1, TimeUnit.MINUTES);
        }
    }

    private static Thread run(Runnable r)
    {
        Thread t = new Thread(r, "await-room");
        t.setDaemon(true);
        t.start();
        return t;
    }
}
