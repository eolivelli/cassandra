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
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongUnaryOperator;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.index.json.engine.InMemoryMergeExecutor;
import org.apache.cassandra.index.json.engine.LuceneShards;
import org.apache.cassandra.index.json.engine.MergeGuard;
import org.apache.cassandra.index.json.engine.MergeSettings;
import org.apache.cassandra.index.json.engine.MergeTask;
import org.apache.cassandra.index.json.engine.NodeMergeExecutor;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.engine.ShardStatistics;
import org.apache.cassandra.utils.Clock;

import static org.apache.cassandra.index.json.write.QueueFixture.COLUMN;
import static org.apache.cassandra.index.json.write.QueueFixture.decorated;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The pressure on a shard: its four terms, when the queue is full, the merge backlog against the effective backlog
 * limit of the node with its hysteresis, and what a full shard drops.
 */
public class PressureTest
{
    private static final long NO_TARGET = Long.MAX_VALUE;
    /** A third of it, the bound of the time to apply what a shard holds, is ten seconds. */
    private static final long FLUSH_WAIT_NANOS = TimeUnit.SECONDS.toNanos(30);

    /** The times of batches that wrote out a segment, as recorded. */
    private static final int[] SEGMENT_MILLIS_ALONE = {
        105, 1219, 682, 564, 405, 376, 388, 395, 368, 382, 373, 463, 378, 371, 374, 371, 387, 435, 390, 383, 397,
        377, 374, 377, 374, 376, 387, 373, 375, 372, 371, 402, 402, 471, 409, 460, 378, 372, 371, 371, 373, 365,
        367, 410, 373, 374, 376, 364, 412, 401, 379, 384, 367
    };
    private static final int[] SEGMENT_MILLIS_BUSY = {
        860, 775, 502, 897, 678, 749, 592, 676, 1362, 174, 1390, 1155, 913, 1245, 397, 857, 959, 877, 805, 604, 620,
        812, 797, 737, 870, 720, 1022, 954, 805, 879, 697, 666, 1038, 787, 313, 975, 757, 989, 849, 737, 1159, 1190,
        1111, 1076, 1277, 2948
    };

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private QueueFixture fixture;
    private long now = 1;
    private final Clock clock = Clock.Global.clock();
    private int opened;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @After
    public void close() throws Exception
    {
        Clock.Global.unsafeSet(clock);
        if (fixture != null)
            fixture.close();
    }

    private QueueFixture.Shard open(int shards, ShardRole role) throws IOException
    {
        fixture = new QueueFixture(folder.getRoot().toPath().resolve(String.valueOf(++opened)), 1, 1L << 30, NO_TARGET,
                                   shards);
        fixture.flushWaitNanos.set(FLUSH_WAIT_NANOS);
        QueueFixture.Shard first = fixture.addShard("data", role, 10);
        for (int i = 1; i < shards; i++)
            fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        return first;
    }

    /** Makes the shard measure 10 ms per live entry. */
    private void serviceOfTenMilliseconds(ShardQueue queue)
    {
        serviceOf(queue, TimeUnit.MILLISECONDS.toNanos(10));
    }

    /** Makes the shard, which has measured no live entry, measure this time for each. */
    private void serviceOf(ShardQueue queue, long nanos)
    {
        queue.drainNanos(nanos);
        served(queue, 80, 80 * nanos);
    }

    /** A batch of live entries. */
    private static void served(ShardQueue queue, int entries, long nanos)
    {
        queue.served(new long[]{ entries, 0, 0 }, nanos, new long[]{ 0, 0, 0 });
    }

    private static void offer(QueueFixture.Shard shard, int entries)
    {
        int key = 0;
        for (int i = 0; i < entries; i++)
        {
            key = shard.key(key + 1);
            assertThat(shard.queue.offer(QueueEntry.of(QueueFixture.update(key, "{}", 1), COLUMN), Lane.LIVE))
            .isTrue();
        }
    }

    private void measure()
    {
        now += TimeUnit.SECONDS.toNanos(1);
        fixture.pool.measure(now);
    }

    /** Stops the clock of the node. */
    private static StoppedClock stopClock()
    {
        StoppedClock stopped = new StoppedClock();
        Clock.Global.unsafeSet(stopped);
        return stopped;
    }

    /** Lets the time pass with the ticks of the pool, one a second. */
    private void pass(StoppedClock stopped, long time, TimeUnit unit)
    {
        long left = unit.toNanos(time);
        for (; left > IndexerPool.TICK_NANOS; left -= IndexerPool.TICK_NANOS)
        {
            stopped.advance(IndexerPool.TICK_NANOS, TimeUnit.NANOSECONDS);
            fixture.pool.tick(stopped.nanoTime());
        }
        stopped.advance(left, TimeUnit.NANOSECONDS);
    }

    /** A monotonic clock that the test moves. */
    private static final class StoppedClock extends Clock.Default
    {
        private volatile long nanos = super.nanoTime();

        @Override
        public long nanoTime()
        {
            return nanos;
        }

        private void advance(long time, TimeUnit unit)
        {
            nanos += unit.toNanos(time);
        }
    }

    /** Under the mark by a margin, and always one that a shard with nothing to do is under. */
    @Test
    public void testMaxBuildPressure()
    {
        JsonIndexOptions options = DatabaseDescriptor.getRawConfig().json_index;
        int mark = options.admission_high_mark;
        try
        {
            int[][] expected = { { 100, 50 }, { 60, 50 }, { 59, 49 }, { 12, 2 }, { 11, 1 }, { 1, 1 } };
            for (int[] of : expected)
            {
                options.admission_high_mark = of[0];
                assertThat(ShardQueue.maxBuildPressure()).as("mark " + of[0]).isEqualTo(of[1]);
            }
        }
        finally
        {
            options.admission_high_mark = mark;
        }
    }

    /**
     * The first term is the time one indexer thread needs to apply what the shard holds, from the service time it
     * measured, over a third of {@code flush_wait_timeout}; at 100% the shard is full. However high the estimate is,
     * of the shard or of the node, it drops no live entry and no refresh entry.
     */
    @Test
    public void testTimeToApplyWhatTheShardHolds() throws Exception
    {
        QueueFixture.Shard shard = open(1, ShardRole.SERVING);
        ShardQueue queue = shard.queue;
        serviceOfTenMilliseconds(queue);
        offer(shard, 500);
        Pressure pressure = queue.pressure();
        assertThat(pressure.drain).isEqualTo(50);
        assertThat(pressure.isFull()).isFalse();

        offer(shard, 500);
        assertThat(queue.pressure().drain).isEqualTo(100);
        assertThat(queue.pressure().isFull()).isTrue();
        offer(shard, 9000);
        measure();
        assertThat(queue.pressure().drain).isEqualTo(1000);
        assertThat(queue.pressure().node).isEqualTo(1000);
        assertThat(queue.dropsLiveEntries()).isFalse();
        long queued = queue.pending();
        fixture.table.enqueue(live(shard, 1000, 7), false);
        fixture.table.enqueueRefresh(decorated(shard.key(2_000_000)), 8);
        assertThat(queue.pending()).isEqualTo(queued + 2);
        assertThat(queue.hasGap(7)).isFalse();
        assertThat(queue.hasGap(8)).isFalse();
        assertThat(fixture.table.droppedEntries()).isZero();
    }

    /**
     * A live entry and a refresh entry are dropped, with a gap of the epoch of their write, once a live write of the
     * shard has waited as long as a flush waits, however little the shard holds.
     */
    @Test
    public void testWriteAfterOneThatWaitedAsLongAsAFlushIsDropped() throws Exception
    {
        StoppedClock stopped = stopClock();
        QueueFixture.Shard shard = open(1, ShardRole.SERVING);
        ShardQueue queue = shard.queue;
        // the live writes are applied first
        fixture.refreshShare.set(0);
        // an idle shard has nothing that waits
        pass(stopped, 1, TimeUnit.HOURS);
        fixture.table.enqueue(live(shard, 0, 5), false);
        pass(stopped, 24_999, TimeUnit.MILLISECONDS);
        fixture.table.enqueue(live(shard, 1, 6), false);
        fixture.table.enqueueRefresh(decorated(shard.key(2000)), 6);
        assertThat(queue.pending()).isEqualTo(3);
        assertThat(fixture.table.droppedEntries()).isZero();

        pass(stopped, 1, TimeUnit.MILLISECONDS);
        assertThat(queue.pressure().percent()).isLessThan(1);
        fixture.table.enqueue(live(shard, 3, 7), false);
        fixture.table.enqueueRefresh(decorated(shard.key(4000)), 8);
        fixture.table.enqueueRefresh(decorated(shard.key(5000)), 0);
        assertThat(queue.pending()).isEqualTo(3);
        assertThat(fixture.table.droppedEntries()).isEqualTo(3);
        assertThat(fixture.table.droppedOverCeiling()).isEqualTo(3);
        assertThat(queue.hasGap(5)).isFalse();
        assertThat(queue.hasGap(7)).isTrue();
        assertThat(queue.hasGap(8)).isTrue();
        assertThat(fixture.refreshes.used()).isEqualTo(QueueEntry.refresh(decorated(shard.key(2000)), 6).bytes());

        // the writes of the next memtables are queued again once the old one is applied
        applyOne(queue);
        fixture.table.enqueue(live(shard, 6, 9), false);
        assertThat(queue.hasGap(9)).isFalse();
        assertThat(fixture.table.droppedEntries()).isEqualTo(3);
    }

    /**
     * The write that waits longest counts also while a thread applies it and once its memtable is being flushed, and
     * the one that waits next takes its place.
     */
    @Test
    public void testOldestWriteWhereverItIs() throws Exception
    {
        StoppedClock stopped = stopClock();
        QueueFixture.Shard shard = open(1, ShardRole.SERVING);
        ShardQueue queue = shard.queue;
        fixture.table.enqueue(live(shard, 0, 5), false);
        pass(stopped, 10, TimeUnit.SECONDS);
        fixture.table.enqueue(live(shard, 1, 6), false);
        queue.flushing(6);
        int part = queue.claim(1, NO_TARGET);
        // the entry of the memtable that is flushed first
        List<QueueEntry> flushed = queue.take(part, 1, Long.MAX_VALUE);
        assertThat(flushed).extracting(QueueEntry::epoch).containsExactly(6L);
        pass(stopped, 15, TimeUnit.SECONDS);
        assertThat(queue.dropsLiveEntries()).as("queued").isTrue();
        queue.release(part, flushed);
        part = queue.claim(1, NO_TARGET);
        List<QueueEntry> last = queue.take(part, 1, Long.MAX_VALUE);
        assertThat(last).extracting(QueueEntry::epoch).containsExactly(5L);
        assertThat(queue.dropsLiveEntries()).as("taken").isTrue();
        queue.release(part, last);
        assertThat(queue.dropsLiveEntries()).as("none left").isFalse();

        queue.flushed(6);
        queue.flushing(7);
        fixture.table.enqueue(live(shard, 2, 7), false);
        pass(stopped, 20, TimeUnit.SECONDS);
        fixture.table.enqueue(live(shard, 3, 8), false);
        pass(stopped, 5, TimeUnit.SECONDS);
        assertThat(queue.dropsLiveEntries()).as("of a memtable that is flushed").isTrue();
        applyOne(queue);
        assertThat(queue.dropsLiveEntries()).as("5 seconds old").isFalse();
        pass(stopped, 20, TimeUnit.SECONDS);
        assertThat(queue.dropsLiveEntries()).as("25 seconds old").isTrue();
    }

    /** What a build queues and the refresh entries can wait for longer: nothing is dropped for them. */
    @Test
    public void testOtherEntriesThatWaitDropNothing() throws Exception
    {
        StoppedClock stopped = stopClock();
        QueueFixture.Shard shard = open(1, ShardRole.SERVING);
        ShardQueue queue = shard.queue;
        fixture.table.enqueueRefresh(decorated(shard.key(1)), 5);
        assertThat(queue.placeBuild(live(shard, 2, 0), 0)).isTrue();
        pass(stopped, 1, TimeUnit.HOURS);
        fixture.table.enqueue(live(shard, 3, 6), false);
        fixture.table.enqueueRefresh(decorated(shard.key(4000)), 6);
        assertThat(queue.pending()).isEqualTo(4);
        assertThat(fixture.table.droppedEntries()).isZero();
    }

    /** As {@link #testOtherEntriesThatWaitDropNothing}, while a thread applies them. */
    @Test
    public void testOtherEntriesThatAreAppliedForLongDropNothing() throws Exception
    {
        StoppedClock stopped = stopClock();
        QueueFixture.Shard shard = open(1, ShardRole.SERVING);
        ShardQueue queue = shard.queue;
        fixture.table.enqueueRefresh(decorated(shard.key(1)), 5);
        assertThat(queue.placeBuild(live(shard, 2, 0), 0)).isTrue();
        assertThat(queue.take(queue.claim(1, NO_TARGET), 10, Long.MAX_VALUE)).hasSize(2);
        pass(stopped, 1, TimeUnit.HOURS);
        fixture.table.enqueue(live(shard, 3, 6), false);
        assertThat(queue.pending()).isEqualTo(3);
        assertThat(fixture.table.droppedEntries()).isZero();
        assertThat(queue.reportedPressure()).isLessThan(1);
    }

    /** While the whole process stands still nothing waits: the pause counts as one late tick. */
    @Test
    public void testPauseOfTheProcessDropsNothing() throws Exception
    {
        StoppedClock stopped = stopClock();
        QueueFixture.Shard shard = open(1, ShardRole.SERVING);
        fixture.table.enqueue(live(shard, 0, 5), false);
        for (int pause = 0; pause < 3; pause++)
        {
            stopped.advance(25, TimeUnit.SECONDS);
            // before the first tick, and after it
            fixture.table.enqueue(live(shard, 1 + 2 * pause, 6), false);
            fixture.pool.tick(stopped.nanoTime());
            fixture.table.enqueue(live(shard, 2 + 2 * pause, 6), false);
            assertThat(shard.queue.reportedPressure()).isEqualTo(20 * (pause + 1));
        }
        assertThat(fixture.table.droppedEntries()).isZero();
        // the rest of the 25 seconds passes with the ticks
        pass(stopped, 19, TimeUnit.SECONDS);
        fixture.table.enqueue(live(shard, 10, 7), false);
        assertThat(fixture.table.droppedOverCeiling()).isEqualTo(1);
    }

    /**
     * A shard whose thread is stuck in a batch reaches the mark of the admission once a write has waited for 6 seconds,
     * although by the estimate it holds the work of a moment, and leaves it once that write is applied.
     */
    @Test
    public void testStuckShardClosesAdmissionByItsRealWait() throws Exception
    {
        StoppedClock stopped = stopClock();
        QueueFixture.Shard shard = open(1, ShardRole.SERVING);
        ShardQueue queue = shard.queue;
        serviceOf(queue, 100_000);
        fixture.table.enqueue(live(shard, 0, 5), false);
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 1, Long.MAX_VALUE);
        fixture.table.enqueue(live(shard, 1, 5), false);
        pass(stopped, 5, TimeUnit.SECONDS);
        fixture.pool.tick(stopped.nanoTime());
        assertThat(queue.reportedPressure()).isEqualTo(50);
        pass(stopped, 1, TimeUnit.SECONDS);
        fixture.pool.tick(stopped.nanoTime());
        assertThat(queue.reportedPressure()).isEqualTo(60);
        assertThat(queue.pressure().percent()).as("by the estimate").isLessThan(1);
        fixture.table.enqueue(live(shard, 2, 6), false);
        assertThat(fixture.table.droppedEntries()).isZero();

        queue.release(part, batch);
        applyOne(queue);
        fixture.pool.tick(stopped.nanoTime());
        assertThat(queue.reportedPressure()).isLessThan(1);
    }

    /**
     * A shard that takes 1,000 writes a second at 100 us each becomes 30 times slower for good, or stands still for 24
     * seconds: admission refuses the writes in time, but for one a second that asks how it is, and none is dropped.
     */
    @Test
    public void testNoWriteIsDroppedWhileAdmissionCanRefuse() throws Exception
    {
        for (int still : new int[]{ 0, 24 })
        {
            StoppedClock stopped = stopClock();
            ShardQueue queue = open(1, ShardRole.SERVING).queue;
            serviceOf(queue, 100_000);
            long start = stopped.nanoTime();
            long tick = start;
            long slowFrom = start + TimeUnit.SECONDS.toNanos(5);
            long end = start + TimeUnit.SECONDS.toNanos(90);
            long asked = start;
            long refused = 0;
            long lastWrite = start;
            boolean stood = false;
            int key = 0;
            while (stopped.nanoTime() < end)
            {
                int part = queue.claim(1, NO_TARGET);
                List<QueueEntry> batch = part < 0 ? List.of() : queue.take(part, 64, Long.MAX_VALUE);
                long nanos = batch.size() * 100_000L;
                if (stopped.nanoTime() >= slowFrom)
                {
                    if (still == 0)
                        nanos *= 30;
                    else if (!stood && part >= 0)
                        nanos = TimeUnit.SECONDS.toNanos(still);
                    stood |= part >= 0;
                }
                // the writes and the ticks that come while the batch is applied
                long until = stopped.nanoTime() + Math.max(nanos, 1_000_000);
                while (stopped.nanoTime() < until)
                {
                    stopped.advance(Math.min(until - stopped.nanoTime(), 1_000_000), TimeUnit.NANOSECONDS);
                    long now = stopped.nanoTime();
                    if (now - tick >= IndexerPool.TICK_NANOS)
                    {
                        tick = now;
                        fixture.pool.tick(now);
                    }
                    if (now - lastWrite < 1_000_000)
                        continue;
                    lastWrite = now;
                    if (queue.reportedPressure() >= 60)
                    {
                        refused++;
                        if (now - asked < TimeUnit.SECONDS.toNanos(1))
                            continue;
                        asked = now;
                    }
                    fixture.table.enqueue(QueueEntry.of(QueueFixture.update(key++, "{}", 1), COLUMN), false);
                    assertThat(fixture.table.droppedEntries()).as("after %s ms, still for %s s",
                                                                  TimeUnit.NANOSECONDS.toMillis(now - start), still)
                                                              .isZero();
                }
                if (part < 0)
                    continue;
                served(queue, batch.size(), nanos);
                queue.release(part, batch);
            }
            assertThat(refused).isPositive();
            close();
        }
    }

    private static void applyOne(ShardQueue queue)
    {
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 1, Long.MAX_VALUE);
        assertThat(batch).hasSize(1);
        queue.release(part, batch);
    }

    /**
     * The estimate of the time of an entry grows with each slow batch of a short measure, while a write that got its
     * room is on its way to the queue: it is queued although the shard is full by time now, without a gap. One that
     * finds the merge backlog full is dropped.
     */
    @Test
    public void testWriteIsQueuedAfterTheEstimateGrows() throws Exception
    {
        QueueFixture.Shard shard = open(1, ShardRole.SERVING);
        ShardQueue queue = shard.queue;
        serviceOfTenMilliseconds(queue);
        offer(shard, 590);
        assertThat(queue.reportedPressure()).isEqualTo(59);
        PreparedEntry prepared = prepare(shard, 1);

        served(queue, 42, TimeUnit.SECONDS.toNanos(20));
        served(queue, 42, TimeUnit.SECONDS.toNanos(20));
        assertThat(queue.pressure().drain).isGreaterThanOrEqualTo(100);
        long queued = queue.pending();
        complete(prepared, 5);
        assertThat(queue.pending()).isEqualTo(queued + 1);
        assertThat(queue.hasGap(5)).isFalse();
        assertThat(fixture.table.droppedEntries()).isZero();

        PreparedEntry late = prepare(shard, 2);
        shard.statistics = statistics(1000, 1000, 0);
        measure();
        assertThat(queue.isBacklogFull()).isTrue();
        complete(late, 7);
        assertThat(queue.hasGap(7)).isTrue();
        assertThat(fixture.table.droppedEntries()).isEqualTo(1);
        assertThat(fixture.table.droppedOverCeiling()).isZero();
    }

    private PreparedEntry prepare(QueueFixture.Shard shard, int key)
    {
        PreparedEntry prepared = fixture.table.prepare(QueueFixture.update(shard.key(100_000 * key), "{}", 1));
        assertThat(prepared.isReserved()).isTrue();
        return prepared;
    }

    /** The ceiling is the longest wait of a flush for the shards. */
    @Test
    public void testCeilingFollowsTheFlushWait() throws Exception
    {
        checkCeiling(15, 10);
        checkCeiling(30, 25);
        checkCeiling(60, 55);
    }

    private void checkCeiling(int flushWaitSeconds, int seconds) throws Exception
    {
        StoppedClock stopped = stopClock();
        QueueFixture.Shard shard = open(1, ShardRole.SERVING);
        fixture.flushWaitNanos.set(TimeUnit.SECONDS.toNanos(flushWaitSeconds));
        fixture.table.enqueue(live(shard, 0, 5), false);
        pass(stopped, TimeUnit.SECONDS.toNanos(seconds) - 1, TimeUnit.NANOSECONDS);
        assertThat(shard.queue.dropsLiveEntries()).as("%s s", flushWaitSeconds).isFalse();
        pass(stopped, 1, TimeUnit.NANOSECONDS);
        assertThat(shard.queue.dropsLiveEntries()).as("%s s", flushWaitSeconds).isTrue();
        close();
    }

    /** The reason counts the writes dropped since the last truncate only, each kind for itself. */
    @Test
    public void testReasonAfterATruncate() throws Exception
    {
        QueueFixture.Shard shard = open(1, ShardRole.SERVING);
        shard.queue.setLiveWaitFloor(25, TimeUnit.SECONDS);
        complete(prepare(shard, 1), 5);
        complete(prepare(shard, 2), 5);
        String overCeiling = " of them because an older write of their shard had waited as long as a flush waits";
        assertThat(fixture.table.losses()).isEqualTo("2 writes of the table were dropped without being indexed, 2" +
                                                      overCeiling);
        fixture.table.truncate(fixture.table.truncating(), 1, TimeUnit.MINUTES, 1, 0);
        assertThat(fixture.table.losses()).isNull();

        shard.queue.setLiveWaitFloor(0, TimeUnit.SECONDS);
        QueueEntry entry = QueueEntry.of(QueueFixture.update(shard.key(1), "{}", 1), COLUMN);
        entry.setEpoch(6);
        fixture.table.dropWithoutRoom(entry, false);
        String withoutRoom = ", 1 of them because the table had no room left for its queued writes";
        assertThat(fixture.table.losses()).isEqualTo("1 writes of the table were dropped without being indexed" +
                                                      withoutRoom);
        QueueEntry replayed = QueueEntry.of(QueueFixture.update(shard.key(1), "{}", 1), COLUMN);
        replayed.setEpoch(6);
        fixture.table.dropWithoutRoom(replayed, true);
        assertThat(fixture.table.losses()).isEqualTo("2 writes of the table were dropped without being indexed" +
                                                      withoutRoom + ", 1 of them because the replay of the commit " +
                                                      "log stopped waiting for the shards to apply what they held");
        fixture.table.truncate(fixture.table.truncating(), 1, TimeUnit.MINUTES, 1, 0);
        shard.queue.setLiveWaitFloor(25, TimeUnit.SECONDS);
        complete(prepare(shard, 3), 7);
        assertThat(fixture.table.losses()).isEqualTo("1 writes of the table were dropped without being indexed, 1" +
                                                      overCeiling);
    }

    /**
     * A live entry that a full shard drops opens a gap for its epoch: the queued entries of that epoch are dropped
     * too, and so are the later ones when the shard is no longer full. Those of the next epoch are queued.
     */
    @Test
    public void testDropOfAFullShardOpensAGap() throws Exception
    {
        QueueFixture.Shard shard = open(1, ShardRole.SERVING);
        ShardQueue queue = shard.queue;
        fixture.table.enqueue(live(shard, 0, 5), false);
        fixture.table.enqueue(live(shard, 1, 6), false);
        assertThat(queue.pending()).isEqualTo(2);

        queue.setLiveWaitFloor(25, TimeUnit.SECONDS);
        fixture.table.enqueue(live(shard, 2, 5), false);
        assertThat(queue.hasGap(5)).isTrue();
        assertThat(queue.hasGap(6)).isFalse();
        assertThat(queue.queuedEntries()).extracting(QueueEntry::epoch).containsExactly(6L);

        queue.setLiveWaitFloor(0, TimeUnit.SECONDS);
        fixture.table.enqueue(live(shard, 3, 5), false);
        fixture.table.enqueue(live(shard, 4, 6), false);
        assertThat(queue.queuedEntries()).extracting(QueueEntry::epoch).containsExactly(6L, 6L);
        assertThat(fixture.table.droppedEntries()).isEqualTo(3);
        assertThat(fixture.table.droppedByGaps()).isEqualTo(2);
    }

    /**
     * A write of the commit log replay waits while the shard is full by the time that it needs, then is queued; it is
     * dropped, as any other, when the merge backlog makes the shard count as full.
     */
    @Test
    public void testReplayedWriteWaitsForTheTimeAndIsDroppedForTheMergeBacklog() throws Exception
    {
        QueueFixture.Shard shard = open(1, ShardRole.SERVING);
        fixture.flushWaitNanos.set(TimeUnit.HOURS.toNanos(1));
        ShardQueue queue = shard.queue;
        fixture.maxBacklogSegments.set(10);
        int limit = limitWithBacklog(shard, 10);
        queue.setPressureFloor(100);
        assertThat(queue.isFullByTime()).isTrue();
        CompletableFuture<PreparedEntry> waiting = CompletableFuture.supplyAsync(() -> prepareReplayed(shard, 0));
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.writes.waiting() == 1);
        assertThat(fixture.writes.used()).isZero();
        queue.setPressureFloor(0);
        PreparedEntry prepared = waiting.get(1, TimeUnit.MINUTES);
        // over the ceiling of the live writes since it got its room
        queue.setLiveWaitFloor(1, TimeUnit.HOURS);
        assertThat(queue.dropsLiveEntries()).isTrue();
        complete(prepared, 5);
        queue.setLiveWaitFloor(0, TimeUnit.SECONDS);
        assertThat(queue.pending()).isEqualTo(1);
        assertThat(fixture.table.droppedEntries()).isZero();

        backlog(shard, 3 * limit + 1);
        complete(prepareReplayed(shard, 1), 6);
        assertThat(queue.queuedEntries()).extracting(QueueEntry::epoch).containsExactly(5L);
        assertThat(queue.hasGap(6)).isTrue();
        assertThat(fixture.table.droppedEntries()).isEqualTo(1);
    }

    private PreparedEntry prepareReplayed(QueueFixture.Shard shard, int key)
    {
        return fixture.table.prepare(QueueFixture.update(shard.key(key * 1000), "{}", 1), true);
    }

    private static void complete(PreparedEntry prepared, long epoch)
    {
        assertThat(prepared.isReserved()).isTrue();
        prepared.entry().setEpoch(epoch);
        prepared.begin();
        prepared.completed(true);
    }

    /**
     * What a new process does, from its first write on: the first batch takes 154 ms, the next entries 1.6 ms each
     * down to 80 microseconds after 500 of them. The time that the first batches take does not close admission.
     */
    @Test
    public void testColdStartDropsNothing() throws Exception
    {
        for (int rate : new int[]{ 1_000, 5_000, 10_000 })
        {
            Load load = new Load(rate, 4, entry -> 80_000 + Math.max(0, 1_500_000 - entry * 3_000L)).stopAt(0, 154);
            assertThat(load.run()).as("%s writes per second", rate).isLessThan(60);
            close();
        }
    }

    /** A pause of the process of 3 seconds in one batch, over entries of three costs, early and late. */
    @Test
    public void testPauseDropsNothing() throws Exception
    {
        assertThat(new Load(60, 14, entry -> 10_000_000L).stopAt(7_000, 3_000).run()).isLessThan(60);
        close();
        assertThat(new Load(300, 14, entry -> 1_000_000L).stopAt(7_000, 3_000).run()).isLessThan(60);
        close();
        assertThat(new Load(5_000, 14, entry -> 100_000L).stopAt(7_000, 3_000).run()).isLessThan(60);
        close();
        assertThat(new Load(1_000, 4, entry -> 100_000L).stopAt(500, 3_000).run()).isLessThan(60);
    }

    /** Writes at a steady rate to one shard with one thread, on a clock of its own, with the default flush wait. */
    private final class Load
    {
        private final int rate;
        private final int writes;
        private final LongUnaryOperator cost;
        private long stopAtNanos;
        private long stopNanos;

        /** @param cost the time to apply an entry, by its number */
        private Load(int rate, int seconds, LongUnaryOperator cost)
        {
            this.rate = rate;
            this.writes = rate * seconds;
            this.cost = cost;
        }

        /** The first batch that starts at the time or later takes so much longer. */
        private Load stopAt(int millis, int forMillis)
        {
            stopAtNanos = TimeUnit.MILLISECONDS.toNanos(millis);
            stopNanos = TimeUnit.MILLISECONDS.toNanos(forMillis);
            return this;
        }

        /** @return the highest pressure; no entry was dropped */
        private int run() throws IOException
        {
            ShardQueue queue = open(1, ShardRole.SERVING).queue;
            fixture.flushWaitNanos.set(TimeUnit.SECONDS.toNanos(30));
            long clock = 0;
            long measured = 0;
            int written = 0;
            int applied = 0;
            int highest = 0;
            while (applied < writes)
            {
                for (; written < writes && written * TimeUnit.SECONDS.toNanos(1) / rate <= clock; written++)
                {
                    fixture.table.enqueue(QueueEntry.of(QueueFixture.update(written, "{}", 1), COLUMN), false);
                    highest = Math.max(highest, queue.pressure().percent());
                }
                assertThat(fixture.table.droppedEntries()).isZero();
                if (clock - measured >= TimeUnit.SECONDS.toNanos(1))
                {
                    measured = clock;
                    measure();
                }
                int part = queue.claim(1, NO_TARGET);
                if (part < 0)
                {
                    clock = written * TimeUnit.SECONDS.toNanos(1) / rate;
                    continue;
                }
                List<QueueEntry> batch = queue.take(part, 64, Long.MAX_VALUE);
                long nanos = clock >= stopAtNanos ? stopNanos : 0;
                if (clock >= stopAtNanos)
                    stopAtNanos = Long.MAX_VALUE;
                for (int i = 0; i < batch.size(); i++)
                    nanos += cost.applyAsLong(applied++);
                clock += nanos;
                served(queue, batch.size(), nanos);
                queue.release(part, batch);
            }
            return highest;
        }
    }

    /**
     * One batch at most doubles the estimate of the time of an entry, which starts at the average of the node: a new
     * shard whose batches are all a hundred times slower is known to be slow after eight of them. One that was fast
     * before is measured anew after as many, and known after about as many more.
     */
    @Test
    public void testSlowShardIsKnown() throws Exception
    {
        ShardQueue queue = open(1, ShardRole.SERVING).queue;
        fixture.table.enqueue(QueueEntry.of(QueueFixture.update(1, "{}", 1), COLUMN), false);
        assertThat(estimateOfOneEntry(queue)).isEqualTo(IndexerPool.UNMEASURED_SERVICE_NANOS);
        for (int batch = 0; batch < 8; batch++)
        {
            long before = estimateOfOneEntry(queue);
            served(queue, 64, 64 * 10_000_000L);
            assertThat(estimateOfOneEntry(queue)).isBetween(before, 2 * before + 1);
        }
        assertThat(estimateOfOneEntry(queue)).isBetween(5_000_000L, 10_000_000L);

        for (int batch = 0; batch < 20_000; batch++)
            served(queue, 64, 64 * 100_000L);
        assertThat(estimateOfOneEntry(queue)).isBetween(99_000L, 101_000L);
        int batches = 0;
        for (; estimateOfOneEntry(queue) < 5_000_000; batches++)
            served(queue, 64, 64 * 10_000_000L);
        // of 0.64 seconds each
        assertThat(batches).isBetween(ShardQueue.SLOW_BATCHES, 2 * ShardQueue.SLOW_BATCHES);
    }

    /**
     * A shard that took 5,000 writes a second at 100 us each becomes 10 times slower for good: its pressure is at the
     * mark of the admission after a second and a half of its work, with 7 seconds of it queued.
     */
    @Test
    public void testShardThatBecomesSlowReachesTheMark() throws Exception
    {
        ShardQueue queue = open(1, ShardRole.SERVING).queue;
        fixture.table.enqueue(QueueEntry.of(QueueFixture.update(1, "{}", 1), COLUMN), false);
        for (int batch = 0; batch < 10_000; batch++)
            served(queue, 64, 64 * 100_000L);
        long nanos = 0;
        long held = 0;
        // 60% of a third of the time that a flush waits
        while (held * estimateOfOneEntry(queue) < 6_000_000_000L)
        {
            served(queue, 64, 64 * 1_000_000L);
            nanos += 64 * 1_000_000L;
            // 5,000 a second come, and the batch leaves
            held += 5 * 64 - 64;
        }
        assertThat(TimeUnit.NANOSECONDS.toMillis(nanos)).isBetween(1_000L, 2_000L);
        assertThat(held).isBetween(6_000L, 8_000L);
    }

    /**
     * Slow batches with a fast one among them, as those that write out segments, leave the measure as long as it was.
     */
    @Test
    public void testSlowBatchesApartDoNotRestartTheMeasure() throws Exception
    {
        ShardQueue queue = open(1, ShardRole.SERVING).queue;
        fixture.table.enqueue(QueueEntry.of(QueueFixture.update(1, "{}", 1), COLUMN), false);
        for (int batch = 0; batch < 10_000; batch++)
            served(queue, 64, 64 * 100_000L);
        for (int round = 0; round < 3; round++)
        {
            for (int batch = 1; batch < ShardQueue.SLOW_BATCHES; batch++)
                served(queue, 64, 64 * 1_000_000L);
            served(queue, 64, 64 * 100_000L);
        }
        // 1.3 of the 5 to 10 seconds measured are of the slow ones
        assertThat(estimateOfOneEntry(queue)).isBetween(100_000L, 130_000L);
        for (int batch = 0; batch < ShardQueue.SLOW_BATCHES + 2; batch++)
            served(queue, 64, 64 * 1_000_000L);
        assertThat(estimateOfOneEntry(queue)).isGreaterThan(400_000L);
    }

    /**
     * A pause of the process of 3 seconds hits the batches of both threads of a shard: the estimate grows, by the time
     * they took in the measure, and is back after two windows.
     */
    @Test
    public void testEstimateAfterAPause() throws Exception
    {
        ShardQueue queue = open(1, ShardRole.SERVING).queue;
        fixture.table.enqueue(QueueEntry.of(QueueFixture.update(1, "{}", 1), COLUMN), false);
        for (int batch = 0; batch < 5_000; batch++)
            served(queue, 64, 6_400_000);
        served(queue, 64, TimeUnit.SECONDS.toNanos(3));
        served(queue, 64, TimeUnit.SECONDS.toNanos(3));
        assertThat(estimateOfOneEntry(queue)).isBetween(150_000L, 230_000L);
        for (int batch = 0; batch < 3_200; batch++)
            served(queue, 64, 6_400_000);
        assertThat(estimateOfOneEntry(queue)).isBetween(100_000L, 125_000L);
    }

    /**
     * The batch that fills the buffer of the shard writes out a segment, which takes as long as hundreds of others. The
     * estimate is the mean over several segments, neither the time of the batches in between nor that of these.
     */
    @Test
    public void testEstimateWithTheBatchesThatWriteASegment() throws Exception
    {
        // every batch over 100 ms of one thread that applied documents of 4 KB for a minute, 3,090 entries apart
        checkEstimate(309, 1_890_000, SEGMENT_MILLIS_ALONE);
        // those that doubled the estimate of a shard of a node that five threads kept busy, 2,900 entries apart
        checkEstimate(290, 5_500_000, SEGMENT_MILLIS_BUSY);
        close();
    }

    /** @param fast the batches of 10 entries that take the given time, between two that write a segment */
    private void checkEstimate(int fast, long fastNanos, int[] segmentMillis) throws Exception
    {
        ShardQueue queue = open(1, ShardRole.SERVING).queue;
        fixture.table.enqueue(QueueEntry.of(QueueFixture.update(1, "{}", 1), COLUMN), false);
        long total = 0;
        for (int millis : segmentMillis)
            total += fast * fastNanos + TimeUnit.MILLISECONDS.toNanos(millis);
        double mean = (double) total / ((fast + 1) * 10L * segmentMillis.length);
        List<Double> ratios = new ArrayList<>();
        for (int round = 0; round < 4; round++)
        {
            for (int millis : segmentMillis)
            {
                for (int batch = 0; batch <= fast; batch++)
                {
                    served(queue, 10, batch < fast ? fastNanos : TimeUnit.MILLISECONDS.toNanos(millis));
                    // from the second round on the measure is full
                    if (round > 0)
                        ratios.add(estimateOfOneEntry(queue) / mean);
                }
            }
        }
        Collections.sort(ratios);
        assertThat(ratios.get(0)).isGreaterThan(0.8);
        assertThat(ratios.get(ratios.size() / 2)).isBetween(0.9, 1.1);
        assertThat(ratios.get(ratios.size() * 99 / 100)).isLessThan(1.25);
        assertThat(ratios.get(ratios.size() - 1)).isLessThan(1.4);
        close();
    }

    /** The work of a build does not change the estimate of the live writes, however much of the time it takes. */
    @Test
    public void testEstimateBesideABuild() throws Exception
    {
        for (int builds : new int[]{ 0, 4, 19 })
        {
            ShardQueue queue = open(1, ShardRole.SERVING).queue;
            fixture.table.enqueue(QueueEntry.of(QueueFixture.update(1, "{}", 1), COLUMN), false);
            // a segment of 0.8 s for 290 batches of 5.5 ms, of 10 entries each
            double mean = (290 * 5_500_000L + 800_000_000L) / 2_910.0;
            for (int round = 0; round < 30; round++)
            {
                for (int batch = 0; batch <= 290; batch++)
                {
                    served(queue, 10, batch < 290 ? 5_500_000 : 800_000_000);
                    if (builds > 0)
                        queue.served(new long[]{ 0, 0, 10L * builds }, builds * 8_270_000L, new long[]{ 0, 0, 0 });
                    if (round > 10)
                        assertThat(estimateOfOneEntry(queue) / mean).as("builds %s", builds).isBetween(0.88, 1.15);
                }
            }
            close();
        }
    }

    /**
     * Batches of one entry, one in ten a hundred times slower, 1.09 ms on average: the estimate is near the average,
     * not the time of the fast ones nor of the slow ones.
     */
    @Test
    public void testEstimateOfAMixedLoad() throws Exception
    {
        ShardQueue queue = open(1, ShardRole.SERVING).queue;
        fixture.table.enqueue(QueueEntry.of(QueueFixture.update(1, "{}", 1), COLUMN), false);
        for (int i = 1; i <= 5_000; i++)
        {
            served(queue, 1, i % 10 == 0 ? 10_000_000 : 100_000);
            assertThat(estimateOfOneEntry(queue)).isLessThan(1_500_000);
        }
        assertThat(estimateOfOneEntry(queue)).isBetween(1_000_000L, 1_200_000L);
    }

    /** While a shard serves entries of another kind only, however long, the estimate stays. */
    @Test
    public void testEstimateOfAKindThatIsNotServed() throws Exception
    {
        ShardQueue queue = open(1, ShardRole.SERVING).queue;
        serviceOf(queue, 150_000);
        fixture.table.enqueue(QueueEntry.of(QueueFixture.update(1, "{}", 1), COLUMN), false);
        for (int second = 0; second < 60; second++)
        {
            queue.served(new long[]{ 0, 1_000, 0 }, 0, new long[]{ 0, TimeUnit.SECONDS.toNanos(1), 0 });
            assertThat(estimateOfOneEntry(queue)).isBetween(149_999L, 150_000L);
        }
    }

    /** @return the estimate of the time of a live entry, the only one that the queue holds, in nanoseconds */
    private static long estimateOfOneEntry(ShardQueue queue)
    {
        assertThat(queue.pending()).isEqualTo(1);
        return queue.drainNanos(IndexerPool.UNMEASURED_SERVICE_NANOS);
    }

    private static QueueEntry live(QueueFixture.Shard shard, int key, long epoch)
    {
        QueueEntry entry = QueueEntry.of(QueueFixture.update(shard.key(key * 1000), "{}", 1), COLUMN);
        entry.setEpoch(epoch);
        return entry;
    }

    /**
     * The second term is the time all the queues of the node need over the indexer threads, as last measured: the
     * queue is full on it for the shards that hold more than the average only.
     */
    @Test
    public void testTimeToApplyWhatTheNodeHolds() throws Exception
    {
        QueueFixture.Shard first = open(2, ShardRole.SERVING);
        QueueFixture.Shard second = fixture.shards.get(1);
        serviceOfTenMilliseconds(first.queue);
        serviceOfTenMilliseconds(second.queue);
        offer(first, 700);
        offer(second, 300);
        assertThat(first.queue.pressure().node).isZero();
        measure();
        Pressure busy = first.queue.pressure();
        Pressure quiet = second.queue.pressure();
        assertThat(busy.node).isEqualTo(100);
        assertThat(quiet.node).isEqualTo(100);
        assertThat(busy.drain).isEqualTo(70);
        assertThat(busy.isFull()).isTrue();
        assertThat(quiet.isFull()).isFalse();
        assertThat(first.queue.isFullByTime()).isTrue();
        assertThat(second.queue.isFullByTime()).isFalse();
    }

    /** When the node is full by time and its shards hold the same, none holds more than the average. */
    @Test
    public void testNodeFullWithEqualShards() throws Exception
    {
        QueueFixture.Shard first = open(2, ShardRole.SERVING);
        QueueFixture.Shard second = fixture.shards.get(1);
        serviceOfTenMilliseconds(first.queue);
        serviceOfTenMilliseconds(second.queue);
        offer(first, 600);
        offer(second, 600);
        measure();
        assertThat(first.queue.pressure().node).isEqualTo(120);
        assertThat(first.queue.isFullByTime()).isFalse();
        assertThat(second.queue.isFullByTime()).isFalse();
        offer(second, 1);
        assertThat(second.queue.isFullByTime()).isTrue();
        assertThat(second.queue.pressure().isFull()).isTrue();
    }

    /**
     * An entry of a kind that the shard has not measured counts for the average service time of the node, measured
     * over every shard.
     */
    @Test
    public void testUnmeasuredServiceTime() throws Exception
    {
        QueueFixture.Shard first = open(2, ShardRole.SERVING);
        QueueFixture.Shard second = fixture.shards.get(1);
        offer(second, 100);
        assertThat(second.queue.pressure().drain)
        .isEqualTo(Pressure.percent(100 * IndexerPool.UNMEASURED_SERVICE_NANOS, FLUSH_WAIT_NANOS / 3));
        serviceOf(first.queue, TimeUnit.MILLISECONDS.toNanos(50));
        measure();
        assertThat(second.queue.pressure().drain).isEqualTo(50);
    }

    /**
     * The third term is the bytes the table holds in the space of the write entries over what it can hold now, near
     * 100% once its next entry does not fit.
     */
    @Test
    public void testRoomOfTheTable() throws Exception
    {
        QueueFixture.Shard shard = open(1, ShardRole.SERVING);
        assertThat(shard.queue.pressure().space).isZero();
        List<PreparedEntry> held = new ArrayList<>();
        int key = 0;
        while (shard.queue.pressure().space < 100)
        {
            key = shard.key(key + 1);
            PreparedEntry prepared = fixture.table.prepare(QueueFixture.update(key, "{\"a\": \"" + "x".repeat(1 << 16)
                                                                                + "\"}", 1));
            held.add(prepared);
            if (!prepared.isReserved())
                break;
        }
        // the last entry did not fit: what is left is less than an entry
        assertThat(held.get(held.size() - 1).isReserved()).isFalse();
        assertThat(shard.queue.pressure().space).isEqualTo(fixture.table.spaceFill()).isGreaterThanOrEqualTo(99);
        for (PreparedEntry prepared : held)
        {
            prepared.begin();
            prepared.completed(false);
        }
    }

    /**
     * The merge backlog against the effective limit: a serving shard counts as full above 3 times, until it is back
     * under 1.5 times; the fourth term closes admission above 1.5 times; builds wait above the limit.
     */
    @Test
    public void testBacklogOfAServingShard() throws Exception
    {
        QueueFixture.Shard shard = open(1, ShardRole.SERVING);
        fixture.maxBacklogSegments.set(100);
        int limit = limitWithBacklog(shard, 100);
        assertThat(limit).isEqualTo(100);
        assertThat(shard.queue.mayBuild()).isTrue();
        assertThat(shard.queue.pressure().backlog).isZero();

        backlog(shard, 101);
        assertThat(shard.queue.mayBuild()).isFalse();
        assertThat(shard.queue.pressure().backlog).isZero();
        backlog(shard, 151);
        assertThat(shard.queue.pressure().backlog).isEqualTo(100);
        assertThat(shard.queue.pressure().isFull()).isFalse();
        backlog(shard, 301);
        assertThat(shard.queue.pressure().isFull()).isTrue();
        assertThat(shard.queue.dropsLiveEntries()).isTrue();
        backlog(shard, 150);
        assertThat(shard.queue.pressure().isFull()).isTrue();
        backlog(shard, 149);
        assertThat(shard.queue.pressure().isFull()).isFalse();
        assertThat(shard.queue.dropsLiveEntries()).isFalse();
        assertThat(shard.queue.pressure().backlog).isZero();
    }

    /**
     * A shard full by its merge backlog is not full any more once a truncate starts: the writes queued while it runs
     * and just after it are not dropped for the segments that it deletes.
     */
    @Test
    public void testTruncateEndsTheBacklogOfAFullShard() throws Exception
    {
        QueueFixture.Shard shard = open(1, ShardRole.SERVING);
        int limit = limitWithBacklog(shard, 100);
        backlog(shard, 3 * limit + 1);
        assertThat(shard.queue.dropsLiveEntries()).isTrue();

        List<ShardQueue.Barrier> barriers = fixture.table.truncating();
        assertThat(shard.queue.dropsLiveEntries()).isFalse();
        // a tick while the segments are still there
        measure();
        assertThat(shard.queue.dropsLiveEntries()).isFalse();

        shard.statistics = statistics(0, 0, 0);
        fixture.table.truncate(barriers, 1, TimeUnit.MINUTES, 1, 0);
        // before the shard is measured by a tick
        shard.queue.updateBacklog(limit);
        assertThat(shard.queue.dropsLiveEntries()).isFalse();
        assertThat(fixture.table.losses()).isNull();
    }

    /**
     * What was measured of a shard before a truncate emptied it does not count after it: neither a measure that ends
     * after the truncate, nor the last one when the truncate cannot measure the shard.
     */
    @Test
    public void testMeasureFromBeforeATruncateDoesNotCount() throws Exception
    {
        QueueFixture.Shard shard = open(1, ShardRole.SERVING);
        int limit = limitWithBacklog(shard, 100);
        ShardStatistics old = statistics(3L * limit + 1, 3L * limit + 1, 0);
        shard.beforeStatistics = () -> {
            // the truncate runs while the old statistics are on their way
            shard.beforeStatistics = () -> {};
            shard.statistics = statistics(0, 0, 0);
            fixture.truncate(1, TimeUnit.MINUTES);
            shard.statistics = old;
        };
        shard.queue.measure();
        shard.queue.updateBacklog(limit);
        assertThat(shard.queue.dropsLiveEntries()).isFalse();

        measure();
        assertThat(shard.queue.dropsLiveEntries()).isTrue();
        shard.statisticsFailure = new IllegalStateException("cannot tell");
        fixture.truncate(1, TimeUnit.MINUTES);
        shard.queue.updateBacklog(limit);
        assertThat(shard.queue.dropsLiveEntries()).isFalse();
        assertThat(fixture.table.losses()).isNull();
    }

    /**
     * A shard that does not serve yet counts as full above the limit itself, until it is back at it, and reports no
     * pressure to coordinators.
     */
    @Test
    public void testBacklogOfAShardThatDoesNotServe() throws Exception
    {
        QueueFixture.Shard shard = open(1, ShardRole.BUILDING);
        limitWithBacklog(shard, 100);
        backlog(shard, 101);
        assertThat(shard.queue.pressure().isFull()).isTrue();
        assertThat(shard.queue.reportedPressure()).isZero();
        shard.queue.setPressureFloor(90);
        assertThat(shard.queue.reportedPressure()).isZero();
        backlog(shard, 100);
        assertThat(shard.queue.pressure().isFull()).isFalse();
    }

    /** A serving shard reports the highest of its terms. */
    @Test
    public void testReportedPressure() throws Exception
    {
        QueueFixture.Shard shard = open(1, ShardRole.SERVING);
        assertThat(shard.queue.reportedPressure()).isZero();
        shard.queue.setPressureFloor(70);
        assertThat(shard.queue.reportedPressure()).isEqualTo(70);
        limitWithBacklog(shard, 100);
        backlog(shard, 151);
        assertThat(shard.queue.reportedPressure()).isEqualTo(100);
    }

    /**
     * The metrics of the node: the bytes that all the shards have to merge, as measured at the last tick, without those
     * of a shard that is being emptied or has failed, and the effective limit.
     */
    @Test
    public void testMetricsOfTheMergeBacklog() throws Exception
    {
        QueueFixture.Shard first = open(2, ShardRole.SERVING);
        QueueFixture.Shard second = fixture.shards.get(1);
        limitWithBacklog(first, 100);
        assertThat(fixture.pool.metrics().mergeBacklogLimit()).isEqualTo(100);
        assertThat(fixture.pool.metrics().mergeBacklogBytes()).isZero();

        first.statistics = new ShardStatistics.Builder().segments(5).backlogSegments(3).backlogBytes(1000).build();
        second.statistics = new ShardStatistics.Builder().segments(5).backlogSegments(2).backlogBytes(1L << 40).build();
        assertThat(fixture.pool.metrics().mergeBacklogBytes()).isZero();
        measure();
        assertThat(fixture.pool.metrics().mergeBacklogBytes()).isEqualTo((1L << 40) + 1000);

        List<ShardQueue.Barrier> barriers = fixture.table.truncating();
        measure();
        assertThat(fixture.pool.metrics().mergeBacklogBytes()).isZero();
        fixture.table.truncate(barriers, 1, TimeUnit.MINUTES, 1, 0);

        measure();
        assertThat(fixture.pool.metrics().mergeBacklogBytes()).isEqualTo((1L << 40) + 1000);
        second.queue.fail(new IOException("test"));
        measure();
        assertThat(fixture.pool.metrics().mergeBacklogBytes()).isEqualTo(1000);
    }

    /** The table reports the highest pressure of its shards. */
    @Test
    public void testPressureOfATable() throws Exception
    {
        open(2, ShardRole.SERVING);
        assertThat(fixture.table.reportedPressure()).isZero();
        fixture.shards.get(1).queue.setPressureFloor(70);
        assertThat(fixture.table.reportedPressure()).isEqualTo(70);
        fixture.shards.get(0).queue.setPressureFloor(80);
        assertThat(fixture.table.reportedPressure()).isEqualTo(80);
    }

    /** The effective limit is given to its listener at once, then when it changes. */
    @Test
    public void testEffectiveLimitIsGivenToTheMerges() throws Exception
    {
        QueueFixture.Shard shard = open(1, ShardRole.SERVING);
        List<Integer> given = new ArrayList<>();
        int first = fixture.pool.backlogLimit();
        fixture.pool.onBacklogLimit(given::add);
        shard.statistics = statistics(25, 0, 0);
        // 1,000 segments of maps: (1,000 - 25) / 3
        fixture.pool.setNodeLimits(1000L * BacklogLimit.MAPS_PER_SEGMENT, Long.MAX_VALUE);
        fixture.maxBacklogSegments.set(1000);
        measure();
        assertThat(fixture.pool.backlogLimit()).isEqualTo(325);
        // not computed again before a minute, unless the shards change
        fixture.pool.setNodeLimits(50L * BacklogLimit.MAPS_PER_SEGMENT, Long.MAX_VALUE);
        assertThat(given).containsExactly(first, 325);
        measure();
        assertThat(given).containsExactly(first, 325, BacklogLimit.FLOOR);
        assertThat(fixture.pool.backlogLimit()).isEqualTo(BacklogLimit.FLOOR);
    }

    /** On a node where the shards fit with the largest limit, the listener learns it too. */
    @Test
    public void testLargestLimitIsGivenToTheMerges() throws Exception
    {
        QueueFixture.Shard shard = open(1, ShardRole.SERVING);
        limitWithBacklog(shard, 100);
        List<Integer> given = new ArrayList<>();
        fixture.pool.onBacklogLimit(given::add);
        assertThat(given).containsExactly(100);
        measure();
        assertThat(given).containsExactly(100);
    }

    /** The limit follows the segments of the shards, and {@code max_mapped_files_percent}, once a minute. */
    @Test
    public void testLimitIsComputedOnceAMinute() throws Exception
    {
        QueueFixture.Shard shard = open(1, ShardRole.SERVING);
        fixture.maxBacklogSegments.set(1000);
        shard.statistics = statistics(25, 0, 0);
        fixture.pool.setNodeLimits(1000L * BacklogLimit.MAPS_PER_SEGMENT, Long.MAX_VALUE);
        measure();
        assertThat(fixture.pool.backlogLimit()).isEqualTo(325);
        shard.statistics = statistics(100, 0, 0);
        for (int second = 1; second < 60; second++)
        {
            measure();
            assertThat(fixture.pool.backlogLimit()).isEqualTo(325);
        }
        measure();
        assertThat(fixture.pool.backlogLimit()).isEqualTo(300);
        fixture.maxMappedFilesPercent.set(70);
        for (int second = 0; second < 60; second++)
            measure();
        assertThat(fixture.pool.backlogLimit()).isEqualTo(200);
    }

    /** A table that opens while a tick measures the shards is counted in the limit once it is open. */
    @Test
    public void testTableThatOpensDuringATickIsCounted() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 30, NO_TARGET, 1);
        QueueFixture.Shard first = fixture.addWholeShard("data");
        QueueFixture.Shard second = fixture.addWholeShard("data");
        first.statistics = statistics(25, 0, 0);
        second.statistics = statistics(500, 0, 0);
        fixture.maxBacklogSegments.set(1000);
        fixture.pool.setNodeLimits(1000L * BacklogLimit.MAPS_PER_SEGMENT, Long.MAX_VALUE);
        try (TableQueues one = fixture.openTable("ks.one", first))
        {
            assertThat(fixture.pool.backlogLimit()).isEqualTo(325);
            AtomicReference<TableQueues> other = new AtomicReference<>();
            Thread opens = new Thread(() -> other.set(fixture.openTable("ks.other", second)));
            first.beforeStatistics = () -> {
                first.beforeStatistics = () -> {};
                opens.start();
                await().atMost(1, TimeUnit.MINUTES).until(() -> opens.getState() == Thread.State.BLOCKED);
            };
            // a tick that computes the limit
            now = nanoTime() + IndexerPool.BACKLOG_LIMIT_INTERVAL_NANOS;
            measure();
            opens.join();
            assertThat(fixture.pool.backlogLimit()).isEqualTo((1000 - 525) / 6);
            other.get().close();
            assertThat(fixture.pool.backlogLimit()).isEqualTo(325);
        }
    }

    /**
     * A shard with many small segments is full, and drops its live entries, until its merges have caught up: then the
     * next tick of the pool finds it under the limit, without a write, and it takes live entries again.
     */
    @Test
    public void testShardWithManySegmentsRecoversWithoutAWrite() throws Exception
    {
        AtomicBoolean merges = new AtomicBoolean();
        MergeGuard guard = new MergeGuard()
        {
            @Override
            public boolean tryStart(MergeTask task)
            {
                return merges.get();
            }

            @Override
            public void ended(MergeTask task)
            {
            }
        };
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 30, NO_TARGET, 1,
                                   listener -> new LuceneShards(QueueFixture.settings(), listener,
                                                                new InMemoryMergeExecutor(guard)));
        QueueFixture.Shard shard = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        fixture.maxBacklogSegments.set(30);
        fixture.pool.setNodeLimits(Long.MAX_VALUE, Long.MAX_VALUE);
        int key = 0;
        for (int i = 0; i < 320; i++)
        {
            key = shard.key(key + 1);
            fixture.write(key, "{\"a\": " + i + '}');
            int part = shard.queue.claim(1, NO_TARGET);
            List<QueueEntry> batch = shard.queue.take(part, 100, Long.MAX_VALUE);
            shard.queue.release(part, batch, shard.queue.apply(batch));
            shard.shard.engine().refresh();
        }
        measure();
        assertThat(shard.shard.engine().statistics().segments()).isGreaterThan(300);
        assertThat(shard.queue.pressure().isFull()).isTrue();
        int dropped = shard.key(key + 1);
        fixture.write(dropped, "{}");
        assertThat(fixture.table.droppedEntries()).isEqualTo(1);

        // a tick of the refreshes asks the full shard for its merges, with nothing written
        RefreshScheduler scheduler = new RefreshScheduler(() -> 0, noRefresh(), Runnable::run, (task, delay) -> {});
        scheduler.register(fixture.table, () -> Long.MAX_VALUE, reason -> {}, IllegalStateException::new);
        merges.set(true);
        scheduler.tick(1);
        measure();
        assertThat(shard.queue.pressure().isFull()).isFalse();
        fixture.write(shard.key(dropped + 1), "{}");
        assertThat(fixture.table.droppedEntries()).isEqualTo(1);
        assertThat(shard.queue.pending()).isEqualTo(1);
    }

    /** Settings with which no tick is due for a refresh. */
    private static RefreshScheduler.Settings noRefresh()
    {
        return new RefreshScheduler.Settings()
        {
            @Override
            public long intervalNanos()
            {
                return Long.MAX_VALUE;
            }

            @Override
            public long maxIntervalNanos()
            {
                return Long.MAX_VALUE;
            }

            @Override
            public long minBytes()
            {
                return Long.MAX_VALUE;
            }

            @Override
            public long waitDelayNanos()
            {
                return 0;
            }

            @Override
            public int maxWaits()
            {
                return 0;
            }

            @Override
            public boolean isStopping()
            {
                return false;
            }
        };
    }

    /**
     * Many small shards whose merges are stopped, each new batch a segment more: once their backlogs reach 3 times the
     * effective limit they take nothing more, so the segments of the node stay inside the budgets of the maps and of
     * the reader state, but for what was queued when each became full. With equal backlogs, and with half of the
     * shards starting far behind.
     */
    @Test
    public void testSmallShardsWithMergesStoppedStayInsideTheBudgets() throws Exception
    {
        stayInsideTheBudgets(0);
        close();
        stayInsideTheBudgets(40);
    }

    private void stayInsideTheBudgets(int unevenBacklog) throws Exception
    {
        int shards = 16;
        int outside = 25;
        long readerStatePerSegment = 100_000;
        QueueFixture.Shard first = open(shards, ShardRole.SERVING);
        // the maps take 1,360 segments: (1,360 - 16 * 25) / (3 * 16) = 20; the heap 1,500
        long budgetSegments = 1360;
        fixture.maxBacklogSegments.set(100);
        fixture.pool.setNodeLimits(budgetSegments * BacklogLimit.MAPS_PER_SEGMENT, 8 * 1500 * readerStatePerSegment);
        long[] backlogs = new long[shards];
        for (int i = 0; i < shards; i++)
        {
            int index = i;
            QueueFixture.Shard shard = fixture.shards.get(i);
            backlogs[i] = i % 2 == 0 ? unevenBacklog : 0;
            shard.statistics = statistics(outside + backlogs[i], backlogs[i],
                                          (outside + backlogs[i]) * readerStatePerSegment);
            shard.hook = updates -> {
                backlogs[index]++;
                shard.statistics = statistics(outside + backlogs[index], backlogs[index],
                                              (outside + backlogs[index]) * readerStatePerSegment);
            };
        }
        measure();
        assertThat(fixture.pool.backlogLimit()).isEqualTo(20);
        int[] keys = new int[shards];
        for (int round = 0; round < 200; round++)
        {
            for (int i = 0; i < shards; i++)
            {
                QueueFixture.Shard shard = fixture.shards.get(i);
                keys[i] = shard.key(keys[i] + 1);
                fixture.write(keys[i], "{}");
                int part = shard.queue.claim(1, NO_TARGET);
                if (part < 0)
                    continue;
                List<QueueEntry> batch = shard.queue.take(part, 100, Long.MAX_VALUE);
                shard.queue.release(part, batch, shard.queue.apply(batch));
            }
            measure();
        }
        long segments = 0;
        long readerState = 0;
        for (int i = 0; i < shards; i++)
        {
            assertThat(fixture.shards.get(i).queue.pressure().isFull()).isTrue();
            segments += outside + backlogs[i];
            readerState += (outside + backlogs[i]) * readerStatePerSegment;
        }
        assertThat(fixture.table.droppedEntries()).isPositive();
        // what was queued when a shard became full: one batch here
        assertThat(segments).isLessThanOrEqualTo(budgetSegments + shards);
        assertThat(readerState).isLessThanOrEqualTo((budgetSegments + shards) * readerStatePerSegment);
        assertThat(first.queue.pressure().isFull()).isTrue();
    }

    /**
     * Merges far slower than the writes: the shard stops taking entries once its backlog passes 3 times the effective
     * limit, so its segments stay under the limit, but for what was queued.
     */
    @Test
    public void testSlowMergesKeepTheSegmentsUnderTheLimit() throws Exception
    {
        // a merge, which removes at most 9 segments, for every 90 that the writes make
        AtomicInteger permits = new AtomicInteger();
        MergeGuard guard = new MergeGuard()
        {
            @Override
            public boolean tryStart(MergeTask task)
            {
                return permits.getAndUpdate(left -> Math.max(0, left - 1)) > 0;
            }

            @Override
            public void ended(MergeTask task)
            {
            }
        };
        NodeMergeExecutor merges = new NodeMergeExecutor(1, new MergeSettings()
        {
            @Override
            public Path dataDirectory(Path shardDirectory)
            {
                return shardDirectory.getParent();
            }

            @Override
            public long throughput(Path dataDirectory)
            {
                return 1L << 30;
            }

            @Override
            public int liveSharePercent()
            {
                return 60;
            }
        }, guard);
        try
        {
            fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 30, NO_TARGET, 1,
                                       listener -> new LuceneShards(QueueFixture.settings(), listener, merges));
            QueueFixture.Shard shard = fixture.addShard("data", ShardRole.SERVING, 10);
            fixture.open();
            fixture.maxBacklogSegments.set(10);
            fixture.pool.setNodeLimits(Long.MAX_VALUE, Long.MAX_VALUE);
            fixture.pool.onBacklogLimit(merges::setEffectiveBacklogLimit);
            measure();
            int limit = fixture.pool.backlogLimit();
            assertThat(limit).isEqualTo(10);
            String document = "{\"a\": 1}";
            long maxBacklog = 0;
            int key = 0;
            for (int i = 0; i < 300; i++)
            {
                if (i % 90 == 0)
                    permits.incrementAndGet();
                key = shard.key(key + 1);
                fixture.write(key, document);
                int part = shard.queue.claim(1, NO_TARGET);
                if (part >= 0)
                {
                    List<QueueEntry> batch = shard.queue.take(part, 100, Long.MAX_VALUE);
                    shard.queue.release(part, batch, shard.queue.apply(batch));
                }
                shard.shard.engine().refresh();
                measure();
                maxBacklog = Math.max(maxBacklog, shard.shard.engine().statistics().backlogSegments());
            }
            assertThat(fixture.table.droppedEntries()).isPositive();
            // one batch was queued when the shard became full
            assertThat(maxBacklog).isLessThanOrEqualTo(3L * limit + 1);
        }
        finally
        {
            if (fixture != null)
                fixture.close();
            fixture = null;
            assertThat(merges.shutdown(1, TimeUnit.MINUTES)).isTrue();
        }
    }

    /** Sets budgets that the shard fits in with its backlog, and the limit to the most it can be. */
    private int limitWithBacklog(QueueFixture.Shard shard, int maxBacklog)
    {
        fixture.maxBacklogSegments.set(maxBacklog);
        fixture.pool.setNodeLimits(Long.MAX_VALUE, Long.MAX_VALUE);
        shard.statistics = statistics(10, 0, 0);
        measure();
        return fixture.pool.backlogLimit();
    }

    private void backlog(QueueFixture.Shard shard, long segments)
    {
        shard.statistics = statistics(10 + segments, segments, 0);
        measure();
    }

    private static ShardStatistics statistics(long segments, long backlog, long readerState)
    {
        return new ShardStatistics.Builder().segments(segments).backlogSegments(backlog)
                                            .readerStateBytes(readerState).build();
    }
}
