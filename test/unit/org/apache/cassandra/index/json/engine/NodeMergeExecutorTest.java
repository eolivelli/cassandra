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

package org.apache.cassandra.index.json.engine;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.assertj.core.data.Offset;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;

import static org.assertj.core.api.Assertions.assertThat;

public class NodeMergeExecutorTest
{
    private static final long THROUGHPUT = 1000;
    private static final Path FIRST_DIRECTORY = Paths.get("/data1");
    private static final Path SECOND_DIRECTORY = Paths.get("/data2");

    private final ShardEngineTester.Guard guard = new ShardEngineTester.Guard();
    private final Settings settings = new Settings();
    private final FakeClock clock = new FakeClock();
    private final List<Merge> ran = new CopyOnWriteArrayList<>();
    private NodeMergeExecutor executor;

    @BeforeClass
    public static void initialize()
    {
        // for the errors that the executor catches
        DatabaseDescriptor.daemonInitialization();
    }

    private static class Settings implements MergeSettings
    {
        volatile int liveShare = 60;
        final Map<Path, Long> throughputs = new ConcurrentHashMap<>();

        @Override
        public Path dataDirectory(Path shardDirectory)
        {
            return shardDirectory.getParent();
        }

        @Override
        public long throughput(Path dataDirectory)
        {
            return throughputs.getOrDefault(dataDirectory, THROUGHPUT);
        }

        @Override
        public int liveSharePercent()
        {
            return liveShare;
        }
    }

    /** Time that passes only when a merge waits. */
    private static class FakeClock implements NodeMergeExecutor.Time
    {
        final AtomicLong now = new AtomicLong();
        final AtomicInteger sleeps = new AtomicInteger();
        volatile Runnable onSleep = () -> {};

        @Override
        public long nanoTime()
        {
            return now.get();
        }

        @Override
        public void sleep(long nanos)
        {
            assertThat(nanos).isLessThanOrEqualTo(TimeUnit.MILLISECONDS.toNanos(NodeMergeExecutor.STOP_CHECK_MILLIS));
            sleeps.incrementAndGet();
            now.addAndGet(nanos);
            onSleep.run();
        }
    }

    /** Waits in its run until it is released, or stopped when it does not ignore that. */
    private class Merge implements MergeTask
    {
        final String name;
        final Path directory;
        final String table;
        final long bytes;
        final Kind kind;
        volatile long backlog;
        volatile boolean ignoresStop;
        volatile boolean stopped;
        volatile MergeThrottle throttle;
        volatile long[] writes = {};
        volatile Runnable onRun = () -> {};
        volatile long startedNanos;
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final CountDownLatch ended = new CountDownLatch(1);

        Merge(String name, Path directory, String table, long bytes, Kind kind)
        {
            this.name = name;
            this.directory = directory;
            this.table = table;
            this.bytes = bytes;
            this.kind = kind;
        }

        Merge(String name, String table, long bytes)
        {
            this(name, FIRST_DIRECTORY, table, bytes, Kind.LIVE);
        }

        @Override
        public Path shardDirectory()
        {
            return directory.resolve(table);
        }

        @Override
        public String tableName()
        {
            return table;
        }

        @Override
        public Kind kind()
        {
            return kind;
        }

        @Override
        public long estimatedBytes()
        {
            return bytes;
        }

        @Override
        public long writtenBytes()
        {
            return 0;
        }

        @Override
        public long backlogSegments()
        {
            return backlog;
        }

        @Override
        public void run(MergeThrottle mergeThrottle)
        {
            throttle = mergeThrottle;
            ran.add(this);
            startedNanos = System.nanoTime();
            onRun.run();
            started.countDown();
            try
            {
                for (long write : writes)
                    mergeThrottle.beforeWrite(write);
                while (!release.await(1, TimeUnit.MILLISECONDS))
                {
                    if (stopped && !ignoresStop)
                        return;
                }
            }
            catch (Exception e)
            {
                throw new AssertionError(e);
            }
            finally
            {
                ended.countDown();
            }
        }

        @Override
        public void stop()
        {
            stopped = true;
        }

        @Override
        public boolean isStopped()
        {
            return stopped;
        }

        @Override
        public String toString()
        {
            return name;
        }
    }

    private NodeMergeExecutor start(int threads)
    {
        executor = new NodeMergeExecutor(threads, settings, guard, clock);
        return executor;
    }

    @After
    public void shutdown() throws InterruptedException
    {
        if (executor != null)
            assertThat(executor.shutdown(1, TimeUnit.MINUTES)).isTrue();
        assertThat(guard.ended).containsExactlyInAnyOrderElementsOf(guard.started);
    }

    private static void await(CountDownLatch latch) throws InterruptedException
    {
        assertThat(latch.await(1, TimeUnit.MINUTES)).isTrue();
    }

    private static void finish(Merge... merges) throws InterruptedException
    {
        for (Merge merge : merges)
        {
            merge.release.countDown();
            await(merge.ended);
        }
    }

    private void awaitEnded(Merge merge)
    {
        ShardEngineTester.await(() -> guard.ended.contains(merge), "the end of " + merge);
    }

    private void awaitNoMerge()
    {
        ShardEngineTester.await(() -> executor.merges().isEmpty(), "no merge");
    }

    @Test(timeout = 60_000)
    public void testSmallestFirstAndTablesTakeTurns() throws Exception
    {
        start(1);
        Merge blocker = new Merge("blocker", "x", 1);
        executor.submit(blocker);
        await(blocker.started);
        Merge a1 = new Merge("a1", "a", 300);
        Merge a2 = new Merge("a2", "a", 100);
        Merge b1 = new Merge("b1", "b", 200);
        Merge a3 = new Merge("a3", "a", 50);
        for (Merge merge : List.of(a1, a2, b1, a3))
        {
            merge.release.countDown();
            executor.submit(merge);
        }
        assertThat(executor.merges()).containsExactlyInAnyOrder(blocker, a1, a2, b1, a3);
        finish(blocker);
        for (Merge merge : List.of(a1, a2, b1, a3))
            await(merge.ended);
        assertThat(ran).containsExactly(blocker, a3, b1, a2, a1);
    }

    @Test(timeout = 60_000)
    public void testSmallMergesAreNotHeldUpByLargeOnes() throws Exception
    {
        start(2);
        Merge large = new Merge("large", "a", NodeMergeExecutor.SMALL_MERGE_BYTES + 1);
        Merge otherLarge = new Merge("other large", "b", NodeMergeExecutor.SMALL_MERGE_BYTES + 1);
        executor.submit(large);
        await(large.started);
        executor.submit(otherLarge);
        // the thread kept for small merges leaves it
        Merge small = new Merge("small", "c", NodeMergeExecutor.SMALL_MERGE_BYTES);
        executor.submit(small);
        await(small.started);
        assertThat(otherLarge.started.getCount()).isEqualTo(1);
        finish(small);
        assertThat(otherLarge.started.getCount()).isEqualTo(1);
        finish(large);
        await(otherLarge.started);
        finish(otherLarge);
    }

    @Test(timeout = 60_000)
    public void testOneThreadRunsAnyMerge() throws Exception
    {
        start(1);
        Merge large = new Merge("large", "a", Long.MAX_VALUE);
        executor.submit(large);
        await(large.started);
        finish(large);
    }

    @Test(timeout = 60_000)
    public void testRefusedMergeIsStopped() throws Exception
    {
        start(1);
        guard.decision = task -> false;
        Merge refused = new Merge("refused", "a", 1);
        executor.submit(refused);
        ShardEngineTester.await(refused::isStopped, "the refusal");
        awaitNoMerge();
        assertThat(guard.asked).containsExactly(refused);
        assertThat(guard.ended).isEmpty();
        assertThat(ran).isEmpty();
    }

    @Test(timeout = 60_000)
    public void testMergeIsStoppedWhenTheGuardFails() throws Exception
    {
        start(1);
        guard.decision = task -> {
            throw new IllegalStateException("The guard fails");
        };
        Merge failed = new Merge("failed", "a", 1);
        executor.submit(failed);
        ShardEngineTester.await(failed::isStopped, "the failure of the guard");
        guard.decision = task -> true;
        Merge next = new Merge("next", "b", 1);
        next.release.countDown();
        executor.submit(next);
        await(next.ended);
        assertThat(ran).containsExactly(next);
    }

    @Test(timeout = 60_000)
    public void testMergeStoppedWhileItWaitsIsDroppedWithoutTheGuard() throws Exception
    {
        start(1);
        Merge blocker = new Merge("blocker", "a", 1);
        executor.submit(blocker);
        await(blocker.started);
        Merge waiting = new Merge("waiting", "b", 1);
        executor.submit(waiting);
        waiting.stop();
        assertThat(executor.merges()).containsExactly(blocker);
        finish(blocker);
        Merge next = new Merge("next", "c", 1);
        next.release.countDown();
        executor.submit(next);
        await(next.ended);
        assertThat(guard.asked).containsExactly(blocker, next);
        assertThat(ran).containsExactly(blocker, next);
    }

    @Test(timeout = 60_000)
    public void testMergeIsListedUntilItHasEnded() throws Exception
    {
        start(1);
        Merge merge = new Merge("merge", "a", 1);
        executor.submit(merge);
        await(merge.started);
        assertThat(executor.merges()).containsExactly(merge);
        finish(merge);
        awaitEnded(merge);
        awaitNoMerge();
    }

    @Test(timeout = 60_000)
    public void testShutdownReturnsFalseWhileAMergeIsStuck() throws Exception
    {
        start(2);
        Merge stuck = new Merge("stuck", "a", Long.MAX_VALUE);
        stuck.ignoresStop = true;
        executor.submit(stuck);
        await(stuck.started);
        Merge waiting = new Merge("waiting", "a", Long.MAX_VALUE);
        executor.submit(waiting);
        assertThat(executor.shutdown(10, TimeUnit.MILLISECONDS)).isFalse();
        assertThat(stuck.isStopped()).isTrue();
        assertThat(waiting.isStopped()).isTrue();
        assertThat(executor.merges()).containsExactly(stuck);
        finish(stuck);
        assertThat(executor.shutdown(1, TimeUnit.MINUTES)).isTrue();
        assertThat(executor.merges()).isEmpty();

        // and the merges given afterwards are stopped at once
        Merge late = new Merge("late", "a", 1);
        executor.submit(late);
        assertThat(late.isStopped()).isTrue();
        assertThat(guard.asked).containsExactly(stuck);
    }

    @Test(timeout = 60_000)
    public void testShutdownStopsRunningMerges() throws Exception
    {
        start(2);
        Merge running = new Merge("running", "a", 1);
        executor.submit(running);
        await(running.started);
        assertThat(executor.shutdown(1, TimeUnit.MINUTES)).isTrue();
        assertThat(running.isStopped()).isTrue();
        assertThat(guard.ended).containsExactly(running);
    }

    private Merge startMerge(String name, Path directory, MergeTask.Kind kind, long backlog)
    throws InterruptedException
    {
        Merge merge = new Merge(name, directory, name, 1, kind);
        merge.backlog = backlog;
        executor.submit(merge);
        await(merge.started);
        return merge;
    }

    @Test(timeout = 60_000)
    public void testLiveShareAndLending() throws Exception
    {
        start(4);
        Merge live = startMerge("live", FIRST_DIRECTORY, MergeTask.Kind.LIVE, 1000);
        // alone, a kind takes the whole rate of the directory
        assertThat(executor.bytesPerSecond(live)).isEqualTo((double) THROUGHPUT);
        Merge background = startMerge("background", FIRST_DIRECTORY, MergeTask.Kind.BACKGROUND, 1000);
        assertThat(executor.bytesPerSecond(live)).isEqualTo(THROUGHPUT * 0.6);
        assertThat(executor.bytesPerSecond(background)).isEqualTo(THROUGHPUT * 0.4, within());
        // out of range: the nearest value of the range, so that both kinds keep a share
        settings.liveShare = 100;
        assertThat(executor.bytesPerSecond(live)).isEqualTo(THROUGHPUT * 0.9, within());
        assertThat(executor.bytesPerSecond(background)).isEqualTo(THROUGHPUT * 0.1, within());
        settings.liveShare = 0;
        assertThat(executor.bytesPerSecond(live)).isEqualTo(THROUGHPUT * 0.1, within());
        settings.liveShare = 60;
        // no limit rather than no merge
        settings.throughputs.put(FIRST_DIRECTORY, 0L);
        assertThat(executor.bytesPerSecond(live)).isInfinite();
        settings.throughputs.remove(FIRST_DIRECTORY);

        // another directory has its own rate
        settings.throughputs.put(SECOND_DIRECTORY, 2 * THROUGHPUT);
        Merge elsewhere = startMerge("elsewhere", SECOND_DIRECTORY, MergeTask.Kind.BACKGROUND, 0);
        assertThat(executor.bytesPerSecond(elsewhere)).isEqualTo(2.0 * THROUGHPUT);

        finish(live);
        awaitEnded(live);
        assertThat(executor.bytesPerSecond(background)).isEqualTo((double) THROUGHPUT);
        finish(background, elsewhere);
    }

    @Test(timeout = 60_000)
    public void testMergesThatAreNotLiveProgressBesideLiveOnesAtTheLargestShare() throws Exception
    {
        settings.liveShare = 100;
        start(2);
        Merge live = startMerge("live", FIRST_DIRECTORY, MergeTask.Kind.LIVE, 0);
        Merge background = new Merge("background", FIRST_DIRECTORY, "background", 1, MergeTask.Kind.BACKGROUND);
        background.writes = new long[]{ THROUGHPUT, THROUGHPUT, THROUGHPUT };
        background.release.countDown();
        executor.submit(background);
        await(background.ended);
        // the first write goes at once, the others at a tenth of the rate
        assertThat(clock.now.get()).isEqualTo(TimeUnit.SECONDS.toNanos(20));
        finish(live);
    }

    private static Offset<Double> within()
    {
        return Offset.offset(1e-6);
    }

    @Test(timeout = 60_000)
    public void testMergesThatAreNotLiveDoNotStartWhileALiveOneIsAboveTheLimit() throws Exception
    {
        // a thread stays free
        start(6);
        Merge live = startMerge("live", FIRST_DIRECTORY, MergeTask.Kind.LIVE, 30);
        // no limit before the first one is set
        Merge before = startMerge("before", FIRST_DIRECTORY, MergeTask.Kind.BACKGROUND, 0);
        executor.setEffectiveBacklogLimit(22);
        Merge background = new Merge("background", FIRST_DIRECTORY, "background", 1, MergeTask.Kind.BACKGROUND);
        executor.submit(background);
        // the merges of other directories, and the live ones, start
        Merge elsewhere = startMerge("elsewhere", SECOND_DIRECTORY, MergeTask.Kind.BACKGROUND, 0);
        Merge otherLive = startMerge("other live", FIRST_DIRECTORY, MergeTask.Kind.LIVE, 0);
        // and so do those of a shard above the limit, which bring its backlog down
        Merge own = new Merge("own", FIRST_DIRECTORY, "own", 1, MergeTask.Kind.BACKGROUND);
        own.backlog = 30;
        executor.submit(own);
        await(own.started);
        // which a thread would have taken before them, as it waited longer
        // the background merge that runs keeps its share
        assertThat(executor.bytesPerSecond(before)).isEqualTo(THROUGHPUT * 0.4, within());
        assertThat(background.started.getCount()).isEqualTo(1);

        finish(live);
        await(background.started);
        finish(before, background, elsewhere, otherLive, own);
    }

    @Test(timeout = 60_000)
    public void testLiveMergesAboveTheLimitGoFirstInTheirTable() throws Exception
    {
        start(1);
        executor.setEffectiveBacklogLimit(22);
        Merge blocker = new Merge("blocker", "x", 1);
        executor.submit(blocker);
        await(blocker.started);
        Merge small = new Merge("small", "a", 1);
        Merge above = new Merge("above", "a", 100);
        above.backlog = 30;
        for (Merge merge : List.of(small, above))
        {
            merge.release.countDown();
            executor.submit(merge);
        }
        finish(blocker);
        await(small.ended);
        assertThat(ran).containsExactly(blocker, above, small);
    }

    @Test(timeout = 60_000)
    public void testLargeMergeStartsWithinBoundedPasses() throws Exception
    {
        start(1);
        Merge blocker = new Merge("blocker", "x", 1);
        executor.submit(blocker);
        await(blocker.started);
        Merge large = new Merge("large", "a", Long.MAX_VALUE);
        large.release.countDown();
        executor.submit(large);
        // a stream of smaller merges of the same table, which are always there when a thread is free
        List<Merge> stream = new ArrayList<>();
        for (int i = 0; i < 3 * NodeMergeExecutor.MAX_PASSES; i++)
        {
            Merge merge = new Merge("small " + i, "a", 1);
            merge.release.countDown();
            stream.add(merge);
            executor.submit(merge);
        }
        finish(blocker);
        for (Merge merge : stream)
            await(merge.ended);
        await(large.ended);
        assertThat(ran.indexOf(large)).isEqualTo(1 + NodeMergeExecutor.MAX_PASSES);
    }

    @Test(timeout = 60_000)
    public void testMergesPassedOverStartWhileShardsAreAboveTheLimit() throws Exception
    {
        start(1);
        executor.setEffectiveBacklogLimit(22);
        Merge blocker = new Merge("blocker", "x", 1);
        executor.submit(blocker);
        await(blocker.started);
        Merge large = new Merge("large", "a", Long.MAX_VALUE);
        large.release.countDown();
        executor.submit(large);
        // a stream of merges of a shard of the table that stays above the limit
        List<Merge> stream = new ArrayList<>();
        for (int i = 0; i < 3 * NodeMergeExecutor.MAX_PASSES; i++)
        {
            Merge merge = new Merge("above " + i, "a", 1);
            merge.backlog = 30;
            merge.release.countDown();
            stream.add(merge);
            executor.submit(merge);
        }
        finish(blocker);
        for (Merge merge : stream)
            await(merge.ended);
        await(large.ended);
        assertThat(ran.indexOf(large)).isEqualTo(1 + NodeMergeExecutor.MAX_PASSES);
    }

    @Test(timeout = 60_000)
    public void testShardAboveTheLimitDoesNotWaitForAllTheMergesPassedOver() throws Exception
    {
        start(1);
        executor.setEffectiveBacklogLimit(22);
        Merge blocker = new Merge("blocker", "x", 1);
        executor.submit(blocker);
        await(blocker.started);
        List<Merge> all = new ArrayList<>();
        List<Merge> large = new ArrayList<>();
        for (int i = 0; i < 4; i++)
        {
            Merge merge = new Merge("large " + i, "a", Long.MAX_VALUE);
            large.add(merge);
            all.add(merge);
        }
        Merge above = new Merge("above", "a", 1);
        above.backlog = 30;
        all.add(above);
        List<Merge> stream = new ArrayList<>();
        for (int i = 0; i < 3 * NodeMergeExecutor.MAX_PASSES; i++)
        {
            Merge merge = new Merge("small " + i, "a", 1);
            stream.add(merge);
            all.add(merge);
        }
        // the merge above the limit comes once the large merges have been passed over enough times to go first
        stream.get(NodeMergeExecutor.MAX_PASSES - 1).onRun = () -> executor.submit(above);
        for (Merge merge : all)
        {
            merge.release.countDown();
            if (merge != above)
                executor.submit(merge);
        }
        finish(blocker);
        for (Merge merge : all)
            await(merge.ended);
        // it takes every other turn with them
        assertThat(ran.get(1 + NodeMergeExecutor.MAX_PASSES)).isSameAs(large.get(0));
        assertThat(ran.indexOf(above)).isEqualTo(2 + NodeMergeExecutor.MAX_PASSES);
        assertThat(ran.get(3 + NodeMergeExecutor.MAX_PASSES)).isSameAs(large.get(1));
    }

    @Test(timeout = 60_000)
    public void testWritesWaitForTheRate() throws Exception
    {
        start(1);
        Merge merge = new Merge("merge", "a", 1);
        merge.writes = new long[]{ 500, 500, 500 };
        merge.release.countDown();
        executor.submit(merge);
        await(merge.ended);
        // the first write goes at once, each of the others waits for the bytes before it
        assertThat(clock.now.get()).isEqualTo(TimeUnit.SECONDS.toNanos(1));
        assertThat(executor.writtenBytes(FIRST_DIRECTORY, MergeTask.Kind.LIVE)).isEqualTo(1500);
        assertThat(executor.writtenBytes(FIRST_DIRECTORY, MergeTask.Kind.BACKGROUND)).isZero();
        assertThat(executor.writtenBytes(SECOND_DIRECTORY, MergeTask.Kind.LIVE)).isZero();
    }

    @Test(timeout = 60_000)
    public void testShortWaitsAreAddedUp() throws Exception
    {
        start(1);
        Merge merge = new Merge("merge", "a", 1);
        // a millisecond each
        merge.writes = new long[2 * (int) NodeMergeExecutor.MIN_PAUSE_MILLIS];
        Arrays.fill(merge.writes, THROUGHPUT / 1000);
        merge.release.countDown();
        executor.submit(merge);
        await(merge.ended);
        // one pause, once the merge is far enough ahead, for all the writes before it
        assertThat(clock.sleeps.get()).isEqualTo(1);
        assertThat(clock.now.get()).isEqualTo(TimeUnit.MILLISECONDS.toNanos(NodeMergeExecutor.MIN_PAUSE_MILLIS));
    }

    @Test(timeout = 60_000)
    public void testRateChangeHoldsForTheMergesThatWait() throws Exception
    {
        settings.throughputs.put(FIRST_DIRECTORY, 1L);
        start(1);
        Merge merge = new Merge("merge", "a", 1);
        // the second write waits 8192 s at the first rate
        merge.writes = new long[]{ 8192, 8192 };
        merge.release.countDown();
        clock.onSleep = () -> settings.throughputs.put(FIRST_DIRECTORY, 8192L);
        executor.submit(merge);
        await(merge.ended);
        // the raised rate holds at the next step of the wait
        long step = TimeUnit.MILLISECONDS.toNanos(NodeMergeExecutor.STOP_CHECK_MILLIS);
        assertThat(clock.now.get()).isEqualTo(step);

        // the 16384 bytes written take their time at the new rate, 2 s, and not at the old one
        clock.onSleep = () -> {};
        Merge next = new Merge("next", "a", 1);
        next.writes = new long[]{ 1 };
        next.release.countDown();
        executor.submit(next);
        await(next.ended);
        assertThat(clock.now.get()).isBetween(step + TimeUnit.MILLISECONDS.toNanos(1950),
                                              step + TimeUnit.MILLISECONDS.toNanos(2000));
    }

    @Test(timeout = 60_000)
    public void testDebtOwedAfterAnExtremeRateChangeIsNotForgiven() throws Exception
    {
        settings.throughputs.put(FIRST_DIRECTORY, Long.MAX_VALUE);
        start(1);
        Merge merge = new Merge("merge", "a", 1);
        // half a second at the first rate, then a wait for it
        merge.writes = new long[]{ Long.MAX_VALUE / 2, 1, 1 };
        merge.release.countDown();
        clock.onSleep = () -> {
            if (clock.sleeps.get() == 1)
                settings.throughputs.put(FIRST_DIRECTORY, 1L);
            if (clock.sleeps.get() == 3)
                merge.stop();
        };
        executor.submit(merge);
        await(merge.ended);
        // the debt, far beyond what a long holds at the new rate, still makes the last write wait
        assertThat(clock.sleeps.get()).isEqualTo(3);
    }

    @Test(timeout = 60_000)
    public void testRateWithTheRealClock() throws Exception
    {
        // fast enough that the wait before each write of 8 KiB is shorter than a sleep can be
        long throughput = 256 << 20;
        settings.throughputs.put(FIRST_DIRECTORY, throughput);
        executor = new NodeMergeExecutor(1, settings, guard);
        Merge merge = new Merge("merge", "a", 1);
        merge.writes = new long[(int) (throughput / 8192)];
        Arrays.fill(merge.writes, 8192);
        merge.release.countDown();
        executor.submit(merge);
        await(merge.ended);
        double seconds = (System.nanoTime() - merge.startedNanos) / 1e9;
        // a second of writes, within the tolerance of a loaded machine; the burst is 10 ms of rate
        assertThat(throughput / seconds).isBetween(0.5 * throughput, 1.05 * throughput);
    }

    @Test(timeout = 60_000)
    public void testMergeThatWaitsForTheRateSeesItIsStopped() throws Exception
    {
        start(1);
        Merge merge = new Merge("merge", "a", 1);
        merge.writes = new long[]{ THROUGHPUT * 3600, 1 };
        merge.release.countDown();
        clock.onSleep = () -> {
            if (clock.sleeps.get() == 3)
                merge.stop();
        };
        executor.submit(merge);
        await(merge.ended);
        assertThat(clock.sleeps.get()).isEqualTo(3);
    }
}
