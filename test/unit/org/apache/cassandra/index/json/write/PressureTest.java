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
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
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

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private QueueFixture fixture;
    private long now = 1;
    private final Clock clock = Clock.Global.clock();
    /** When the last batch of {@link #served} ended. */
    private long servedAt;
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

    /** A batch of live entries that starts when the one before has ended. */
    private void served(ShardQueue queue, int entries, long nanos)
    {
        long started = servedAt;
        servedAt += nanos;
        served(queue, entries, started, servedAt);
    }

    private static void served(ShardQueue queue, int entries, long started, long ended)
    {
        queue.served(new long[]{ entries, 0, 0 }, ended - started, new long[]{ 0, 0, 0 }, started, ended);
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
        stopped.advance(1, TimeUnit.HOURS);
        fixture.table.enqueue(live(shard, 0, 5), false);
        stopped.advance(24_999, TimeUnit.MILLISECONDS);
        fixture.table.enqueue(live(shard, 1, 6), false);
        fixture.table.enqueueRefresh(decorated(shard.key(2000)), 6);
        assertThat(queue.pending()).isEqualTo(3);
        assertThat(fixture.table.droppedEntries()).isZero();

        stopped.advance(1, TimeUnit.MILLISECONDS);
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
        stopped.advance(10, TimeUnit.SECONDS);
        fixture.table.enqueue(live(shard, 1, 6), false);
        queue.flushing(6);
        int part = queue.claim(1, NO_TARGET);
        // the entry of the memtable that is flushed first
        List<QueueEntry> flushed = queue.take(part, 1, Long.MAX_VALUE);
        assertThat(flushed).extracting(QueueEntry::epoch).containsExactly(6L);
        stopped.advance(15, TimeUnit.SECONDS);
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
        stopped.advance(20, TimeUnit.SECONDS);
        fixture.table.enqueue(live(shard, 3, 8), false);
        stopped.advance(5, TimeUnit.SECONDS);
        assertThat(queue.dropsLiveEntries()).as("of a memtable that is flushed").isTrue();
        applyOne(queue);
        assertThat(queue.dropsLiveEntries()).as("5 seconds old").isFalse();
        stopped.advance(20, TimeUnit.SECONDS);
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
        stopped.advance(1, TimeUnit.HOURS);
        fixture.table.enqueue(live(shard, 3, 6), false);
        fixture.table.enqueueRefresh(decorated(shard.key(4000)), 6);
        assertThat(queue.pending()).isEqualTo(4);
        assertThat(fixture.table.droppedEntries()).isZero();
    }

    private static void applyOne(ShardQueue queue)
    {
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 1, Long.MAX_VALUE);
        assertThat(batch).hasSize(1);
        queue.release(part, batch);
    }

    /**
     * The estimate of the time of an entry doubles after two slow batches in a row, while a write that got its room is
     * on its way to the queue: it is queued although the shard is full by time now, without a gap. One that finds the
     * merge backlog full is dropped.
     */
    @Test
    public void testWriteIsQueuedAfterTheEstimateDoubles() throws Exception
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
        stopped.advance(TimeUnit.SECONDS.toNanos(seconds) - 1, TimeUnit.NANOSECONDS);
        assertThat(shard.queue.dropsLiveEntries()).as("%s s", flushWaitSeconds).isFalse();
        stopped.advance(1, TimeUnit.NANOSECONDS);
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
        assertThat(fixture.table.failure()).isEqualTo("2 writes of the table were dropped without being indexed, 2" +
                                                      overCeiling);
        fixture.table.truncate(fixture.table.truncating(), 1, TimeUnit.MINUTES, 1, 0);
        assertThat(fixture.table.failure()).isNull();

        shard.queue.setLiveWaitFloor(0, TimeUnit.SECONDS);
        QueueEntry entry = QueueEntry.of(QueueFixture.update(shard.key(1), "{}", 1), COLUMN);
        entry.setEpoch(6);
        fixture.table.dropWithoutRoom(entry);
        assertThat(fixture.table.failure()).isEqualTo("1 writes of the table were dropped without being indexed, 1 " +
                                                      "of them because the table had no room left for its queued " +
                                                      "writes");
        fixture.table.truncate(fixture.table.truncating(), 1, TimeUnit.MINUTES, 1, 0);
        shard.queue.setLiveWaitFloor(25, TimeUnit.SECONDS);
        complete(prepare(shard, 3), 7);
        assertThat(fixture.table.failure()).isEqualTo("1 writes of the table were dropped without being indexed, 1" +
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
     * down to 80 microseconds after 500 of them. The time that the first batches take does not fill the queue.
     */
    @Test
    public void testColdStartDropsNothing() throws Exception
    {
        for (int rate : new int[]{ 1_000, 5_000, 10_000 })
        {
            Load load = new Load(rate, 4, entry -> 80_000 + Math.max(0, 1_500_000 - entry * 3_000L)).stopAt(0, 154);
            assertThat(load.run()).as("%s writes per second", rate).isLessThan(100);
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
     * One batch at most doubles the estimate of the time of an entry, so a shard whose batches are all a hundred times
     * slower than the estimate is known after seven batches, and after a few more when many entries were measured
     * before.
     */
    @Test
    public void testSlowShardIsKnownAfterSevenBatches() throws Exception
    {
        ShardQueue queue = open(1, ShardRole.SERVING).queue;
        fixture.table.enqueue(QueueEntry.of(QueueFixture.update(1, "{}", 1), COLUMN), false);
        long estimate = IndexerPool.UNMEASURED_SERVICE_NANOS;
        assertThat(estimateOfOneEntry(queue)).isEqualTo(estimate);
        for (int batch = 1; batch <= 6; batch++)
        {
            served(queue, 64, 64 * 10_000_000L);
            estimate *= 2;
            assertThat(estimateOfOneEntry(queue)).as("batch %s", batch).isBetween(estimate - 1, estimate + 1);
        }
        // not over twice the estimate: it counts as it is
        served(queue, 64, 64 * 10_000_000L);
        assertThat(estimateOfOneEntry(queue)).isBetween(6_500_000L, 10_000_000L);

        for (int batch = 0; batch < 1_000; batch++)
            served(queue, 64, 64 * 100_000L);
        assertThat(estimateOfOneEntry(queue)).isBetween(99_000L, 110_000L);
        for (int batch = 0; batch < 10; batch++)
        {
            long before = estimateOfOneEntry(queue);
            served(queue, 64, 64 * 10_000_000L);
            assertThat(estimateOfOneEntry(queue)).isBetween(before, 2 * before + 1);
        }
        assertThat(estimateOfOneEntry(queue)).isGreaterThan(5_000_000);
    }

    /**
     * The batches that a pause of the process hits together count as slow once, and an ordinary batch after them, a
     * little over the estimate, does not double it.
     */
    @Test
    public void testBatchesOfOnePauseCountOnce() throws Exception
    {
        ShardQueue queue = open(1, ShardRole.SERVING).queue;
        fixture.table.enqueue(QueueEntry.of(QueueFixture.update(1, "{}", 1), COLUMN), false);
        for (int batch = 0; batch < 100; batch++)
            served(queue, 64, 6_400_000);
        long start = servedAt;
        long pause = TimeUnit.SECONDS.toNanos(3);
        for (int thread = 1; thread <= 8; thread++)
            served(queue, 64, start + thread, start + thread + pause);
        servedAt = start + pause + 9;
        served(queue, 64, 6_500_000);
        assertThat(estimateOfOneEntry(queue)).isBetween(100_000L, 103_000L);

        // the next one that starts after them and is slow itself is slow again
        served(queue, 64, 64_000_000);
        assertThat(estimateOfOneEntry(queue)).isGreaterThan(190_000);
    }

    /**
     * A shard a hundred times slower with two threads, whose batches overlap all the time, is known to be slow as fast
     * as with one: the batches of one of them follow one another.
     */
    @Test
    public void testSlowShardWithTwoThreadsIsKnown() throws Exception
    {
        ShardQueue queue = open(1, ShardRole.SERVING).queue;
        fixture.table.enqueue(QueueEntry.of(QueueFixture.update(1, "{}", 1), COLUMN), false);
        long batch = 64 * 10_000_000L;
        for (int i = 0; i < 10; i++)
        {
            served(queue, 64, i * batch, (i + 1) * batch);
            served(queue, 64, i * batch + batch / 2, (i + 1) * batch + batch / 2);
        }
        assertThat(estimateOfOneEntry(queue)).isGreaterThan(5_000_000);
    }

    /**
     * A shard that is slow in one batch of a few is known to be slow, as a slow batch is remembered for 32 fast ones;
     * with more fast ones in between it is not.
     */
    @Test
    public void testSlowBatchIsRememberedForSomeFastOnes() throws Exception
    {
        assertThat(estimateWithSlowBatches(ShardQueue.SLOW_MEMORY)).isGreaterThan(180_000);
        close();
        assertThat(estimateWithSlowBatches(ShardQueue.SLOW_MEMORY + 1)).isLessThan(110_000);
    }

    /** @return the estimate after two slow batches with this many fast ones, of 100 microseconds, before and between */
    private long estimateWithSlowBatches(int fast) throws IOException
    {
        ShardQueue queue = open(1, ShardRole.SERVING).queue;
        fixture.table.enqueue(QueueEntry.of(QueueFixture.update(1, "{}", 1), COLUMN), false);
        for (int slow = 0; slow < 2; slow++)
        {
            for (int batch = 0; batch < fast; batch++)
                served(queue, 64, 6_400_000);
            served(queue, 64, TimeUnit.SECONDS.toNanos(1));
        }
        return estimateOfOneEntry(queue);
    }

    /**
     * Two threads of the pool apply a batch each of one shard when the process stops: the estimate does not double.
     */
    @Test
    public void testPauseWithTwoThreadsOnOneShard() throws Exception
    {
        QueueFixture.Shard shard = openWithTwoParts();
        ShardQueue queue = shard.queue;
        double before = estimate(queue);
        CyclicBarrier both = new CyclicBarrier(2);
        shard.hook = updates -> {
            both.await(1, TimeUnit.MINUTES);
            pause();
        };
        offer(shard, 64);
        ShardQueue.Barrier applied = queue.barrier();
        fixture.pool.start();
        assertThat(applied.await(1, TimeUnit.MINUTES)).isTrue();
        assertThat(shard.threads).doesNotHaveDuplicates().hasSize(2);
        assertThat(estimate(queue)).isBetween(before, 1.2 * before);
    }

    /**
     * A batch runs from its base reads on: one that waits for its permit while another is slow is not slow again.
     */
    @Test
    public void testBatchStartsWithItsReads() throws Exception
    {
        QueueFixture.Shard shard = openWithTwoParts();
        ShardQueue queue = shard.queue;
        double before = estimate(queue);
        shard.hook = updates -> pause();
        offer(shard, 64);
        int first = queue.claim(2, 1);
        int second = queue.claim(2, 1);
        List<QueueEntry> firstBatch = queue.take(first, 64, Long.MAX_VALUE);
        List<QueueEntry> secondBatch = queue.take(second, 64, Long.MAX_VALUE);
        assertThat(firstBatch).isNotEmpty();
        assertThat(secondBatch).isNotEmpty();
        ShardQueue.BaseReads firstReads = queue.readBase(firstBatch, Long.MAX_VALUE);
        ShardQueue.BaseReads secondReads = queue.readBase(secondBatch, Long.MAX_VALUE);
        queue.apply(firstBatch, firstReads);
        queue.apply(secondBatch, secondReads);
        queue.release(first, firstBatch);
        queue.release(second, secondBatch);
        assertThat(estimate(queue)).isBetween(before, 1.2 * before);
    }

    /** A shard that two threads can serve, as any size is over half of the target, with 1 microsecond per entry. */
    private QueueFixture.Shard openWithTwoParts() throws IOException
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 2, 1L << 30, 1, 1);
        QueueFixture.Shard shard = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        shard.statistics = new ShardStatistics.Builder().segments(1).diskBytes(1000).build();
        shard.queue.measure();
        for (int batch = 0; batch < 40; batch++)
        {
            long end = nanoTime();
            served(shard.queue, 64, end - 64_000, end);
        }
        return shard;
    }

    /** Takes hundreds of times what a batch is expected to take. */
    private static void pause()
    {
        long resumes = nanoTime() + TimeUnit.MILLISECONDS.toNanos(20);
        while (nanoTime() < resumes)
            Thread.onSpinWait();
    }

    private static double estimate(ShardQueue queue)
    {
        double[] nanosAndEntries = new double[2];
        queue.addServed(nanosAndEntries);
        return nanosAndEntries[0] / nanosAndEntries[1];
    }

    /**
     * Batches of one entry, one in ten a hundred times slower, 1.09 ms on average: the estimate is between half of the
     * average and a little over twice the average, not the time of the fast ones nor of the slow ones.
     */
    @Test
    public void testEstimateOfAMixedLoad() throws Exception
    {
        ShardQueue queue = open(1, ShardRole.SERVING).queue;
        fixture.table.enqueue(QueueEntry.of(QueueFixture.update(1, "{}", 1), COLUMN), false);
        for (int i = 1; i <= 5_000; i++)
        {
            served(queue, 1, i % 10 == 0 ? 10_000_000 : 100_000);
            assertThat(estimateOfOneEntry(queue)).isLessThan(2_500_000);
        }
        assertThat(estimateOfOneEntry(queue)).isGreaterThan(500_000);
    }

    /** While a shard serves entries of another kind only, the estimate stays, then becomes the average of the node. */
    @Test
    public void testEstimateOfAKindThatIsNotServed() throws Exception
    {
        ShardQueue queue = open(1, ShardRole.SERVING).queue;
        serviceOf(queue, 150_000);
        fixture.table.enqueue(QueueEntry.of(QueueFixture.update(1, "{}", 1), COLUMN), false);
        for (int second = 0; second < 40; second++)
        {
            queue.served(new long[]{ 0, 1_000, 0 }, 0, new long[]{ 0, TimeUnit.SECONDS.toNanos(1), 0 }, 0, 0);
            assertThat(estimateOfOneEntry(queue)).isIn(149_999L, 150_000L, IndexerPool.UNMEASURED_SERVICE_NANOS);
        }
        assertThat(estimateOfOneEntry(queue)).isEqualTo(IndexerPool.UNMEASURED_SERVICE_NANOS);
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
        assertThat(fixture.table.failure()).isNull();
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
        assertThat(fixture.table.failure()).isNull();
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
