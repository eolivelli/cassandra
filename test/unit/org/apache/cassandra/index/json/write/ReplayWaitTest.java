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

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.utils.concurrent.CountDownLatch;

import static org.apache.cassandra.index.json.write.IndexerPool.STALL_NANOS;
import static org.apache.cassandra.index.json.write.IndexerPool.TICK_NANOS;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The writes of the commit log replay wait for room in the queue, which no other write does: until the entries ahead
 * are applied, until the directory of the shard is stalled, or no batch left it for {@code flush_wait_timeout}; a shard
 * that is stuck holds up no other; an entry of any size is taken when its table holds nothing.
 */
public class ReplayWaitTest
{
    private static final long NO_TARGET = Long.MAX_VALUE;

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private QueueFixture fixture;
    private QueueFixture.Shard shard;
    private final AtomicLong timestamps = new AtomicLong();

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @After
    public void close() throws Exception
    {
        if (fixture != null)
            fixture.close();
    }

    /** A queue whose space takes one entry. */
    private void open() throws IOException
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 30, NO_TARGET, 1);
        long entry = QueueEntry.of(update(0), QueueFixture.COLUMN).bytes();
        fixture.writes = new QueueSpace(entry * 3 / 2);
        fixture.tableMinimum = 0;
        shard = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
    }

    private PartitionUpdate update(int key)
    {
        return QueueFixture.update(key, "{\"a\": \"" + "x".repeat(2 << 10) + "\"}", timestamps.incrementAndGet());
    }

    /** Queues an entry that holds the whole space of the table. */
    private void holdTheSpace()
    {
        PreparedEntry held = fixture.table.prepare(update(shard.key(0)));
        assertThat(held.isReserved()).isTrue();
        held.begin();
        held.completed(true);
        assertThat(fixture.table.prepare(update(shard.key(1))).isReserved()).isFalse();
    }

    private CompletableFuture<PreparedEntry> replay(int key)
    {
        PartitionUpdate update = update(key);
        return CompletableFuture.supplyAsync(() -> fixture.table.prepare(update, true, false));
    }

    @Test
    public void testReplayWaitsForTheEntriesAhead() throws Exception
    {
        open();
        holdTheSpace();
        CompletableFuture<PreparedEntry> replayed = replay(shard.key(10));
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.writes.waiting() == 1);
        assertThat(replayed.isDone()).isFalse();
        fixture.pool.start();
        PreparedEntry prepared = replayed.get(1, TimeUnit.MINUTES);
        assertThat(prepared.isReserved()).isTrue();
        prepared.begin();
        prepared.completed(true);
        await().atMost(1, TimeUnit.MINUTES).until(() -> shard.queue.pending() == 0);
        assertThat(fixture.table.droppedEntries()).isZero();
    }

    @Test
    public void testReplayStopsForAStalledDirectory() throws Exception
    {
        open();
        // longer than the test waits: only the stall ends the wait
        fixture.flushWaitNanos.set(TimeUnit.HOURS.toNanos(1));
        CountDownLatch disk = CountDownLatch.newCountDownLatch(1);
        shard.hook = updates -> disk.awaitUninterruptibly();
        fixture.pool.start();
        try
        {
            holdTheSpace();
            await().atMost(1, TimeUnit.MINUTES).until(() -> shard.applied.isEmpty() && shard.queue.pending() == 1
                                                            && fixture.pool.busyThreads() == 1);
            CompletableFuture<PreparedEntry> replayed = replay(shard.key(10));
            await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.writes.waiting() == 1);
            long now = 1;
            for (long ticks = 0; ticks <= STALL_NANOS / TICK_NANOS + 1; ticks++)
                fixture.pool.tick(now += TICK_NANOS);
            assertThat(fixture.pool.isStalled(shard.dataDirectory)).isTrue();
            PreparedEntry prepared = replayed.get(1, TimeUnit.MINUTES);
            assertThat(prepared.isReserved()).isFalse();
            // the epoch of the memtable that the write goes to
            prepared.entry().setEpoch(5);
            prepared.begin();
            prepared.completed(true);
            assertThat(fixture.table.droppedEntries()).isEqualTo(1);
            assertThat(shard.queue.hasGap(5)).isTrue();
        }
        finally
        {
            disk.decrement();
        }
    }

    /**
     * The entries of a shard on a stalled directory hold the room of the table: it gets a gap for their epochs, which
     * gives the room to the writes of the shard on the other directory. That one gets no gap.
     */
    @Test
    public void testStalledDirectoryDoesNotHoldUpAnotherShard() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 2, 1L << 30, NO_TARGET, 2);
        fixture.writes = new QueueSpace(4 * QueueEntry.of(update(0), QueueFixture.COLUMN).bytes());
        fixture.tableMinimum = 0;
        QueueFixture.Shard stuck = fixture.addShard("stuck", ShardRole.SERVING, 10);
        QueueFixture.Shard healthy = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        // longer than the test waits: only the gap of the stuck shard gives room
        fixture.flushWaitNanos.set(TimeUnit.HOURS.toNanos(1));
        CountDownLatch disk = CountDownLatch.newCountDownLatch(1);
        stuck.hook = updates -> disk.awaitUninterruptibly();
        fixture.pool.start();
        try
        {
            queued(fixture.table.prepare(update(stuck.key(0))), 3);
            await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.pool.busyThreads() == 1);
            for (int i = 1; i < 4; i++)
                queued(fixture.table.prepare(update(stuck.key(1000 * i))), 3);
            assertThat(stuck.queue.pending()).isEqualTo(4);

            CompletableFuture<PreparedEntry> replayed = replay(healthy.key(0));
            await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.writes.waiting() == 1);
            assertThat(stuck.queue.hasGap(3)).isFalse();
            long now = 1;
            for (long ticks = 0; ticks <= STALL_NANOS / TICK_NANOS + 1; ticks++)
                fixture.pool.tick(now += TICK_NANOS);
            queued(replayed.get(1, TimeUnit.MINUTES), 3);
            assertThat(stuck.queue.hasGap(3)).isTrue();
            assertThat(healthy.queue.hasGap(3)).isFalse();
            assertThat(fixture.table.droppedEntries()).isEqualTo(3);
            await().atMost(1, TimeUnit.MINUTES).until(() -> healthy.applied.size() == 1);
        }
        finally
        {
            disk.decrement();
        }
    }

    private static void queued(PreparedEntry prepared, long epoch)
    {
        assertThat(prepared.isReserved()).isTrue();
        prepared.entry().setEpoch(epoch);
        prepared.begin();
        prepared.completed(true);
    }

    /**
     * The wait ends when the shard has not moved for {@code flush_wait_timeout}, however long the write has waited: one
     * whose batches go on waits on. A shard that has stopped ends the wait at once for the next write too.
     */
    @Test
    public void testReplayWaitsWhileItsShardMoves() throws Exception
    {
        open();
        long timeout = TimeUnit.HOURS.toNanos(1);
        fixture.flushWaitNanos.set(timeout);
        ShardQueue queue = shard.queue;
        long start = nanoTime();
        // nothing queued: from the start of the wait
        assertThat(fixture.table.stopsReplay(queue, start, start + timeout - 1)).isFalse();
        assertThat(fixture.table.stopsReplay(queue, start, start + timeout)).isTrue();

        for (int i = 0; i < 2; i++)
            queue.offer(QueueEntry.of(update(shard.key(1000 * i)), QueueFixture.COLUMN), Lane.LIVE);
        long queued = queue.lastMoveNanos();
        assertThat(queued).isGreaterThan(start);
        int part = queue.claim(1, NO_TARGET);
        queue.release(part, queue.take(part, 1, Long.MAX_VALUE));
        long moved = queue.lastMoveNanos();
        assertThat(moved).isGreaterThan(queued);
        assertThat(queue.pending()).isEqualTo(1);
        assertThat(fixture.table.stopsReplay(queue, start, moved + timeout - 1)).isFalse();
        assertThat(fixture.table.stopsReplay(queue, start, moved + timeout)).isTrue();
        // a write that comes now, while the shard has stopped long ago
        assertThat(fixture.table.stopsReplay(queue, moved + timeout, moved + timeout)).isTrue();
    }

    @Test
    public void testReplayStopsAfterTheTimeout() throws Exception
    {
        open();
        fixture.flushWaitNanos.set(TimeUnit.MILLISECONDS.toNanos(200));
        holdTheSpace();
        PreparedEntry prepared = replay(shard.key(10)).get(1, TimeUnit.MINUTES);
        assertThat(prepared.isReserved()).isFalse();
    }

    @Test
    public void testEntryOfAnySizeWhenTheTableHoldsNothing() throws Exception
    {
        open();
        PartitionUpdate large = QueueFixture.update(shard.key(0), "{\"a\": \"" + "x".repeat(64 << 10) + "\"}", 1);
        PreparedEntry prepared = fixture.table.prepare(large);
        assertThat(prepared.isReserved()).isTrue();
        assertThat(fixture.table.prepare(update(shard.key(1))).isReserved()).isFalse();
        prepared.begin();
        prepared.completed(false);
        assertThat(fixture.writes.used()).isZero();
    }
}
