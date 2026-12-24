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
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.json.document.DocumentBuilder;
import org.apache.cassandra.index.json.engine.CommitData;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.EngineFailedException;
import org.apache.cassandra.index.json.engine.IoListener;
import org.apache.cassandra.index.json.engine.ShardEngine;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.utils.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The refreshes of the shards of a table, driven by the clock and the ticks of the test, on an executor that the test
 * runs.
 */
public class RefreshSchedulerTest
{
    private static final long INTERVAL = 1000;

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    /** Called before the engine of a shard refreshes. */
    private interface Hook
    {
        void beforeRefresh() throws Exception;
    }

    private final AtomicInteger refreshes = new AtomicInteger();
    private final List<Runnable> pending = new ArrayList<>();
    private volatile Hook hook = () -> {};
    private long now;
    private QueueFixture fixture;
    private RefreshScheduler scheduler;
    private RefreshScheduler.Refreshes registered;
    private TableQueues table;
    /** What the table was told of its failures. */
    private final List<String> failed = new ArrayList<>();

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

    /**
     * Two shards of a table, registered at time 0. The refreshes run when the test runs {@link #pending}.
     */
    private void register() throws IOException
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 30, Long.MAX_VALUE, 2, this::factory);
        fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.addShard("data", ShardRole.SERVING, 10);
        table = fixture.open();
        scheduler = new RefreshScheduler(() -> now, () -> INTERVAL, pending::add);
        registered = scheduler.register(table, failed::add);
    }

    /** @return the refreshes started by a tick at this time, which have run */
    private int tick(long time)
    {
        int before = refreshes.get();
        Future<?> done = scheduler.tick(time);
        runPending();
        assertThat(done.isDone()).isTrue();
        return refreshes.get() - before;
    }

    private void runPending()
    {
        List<Runnable> tasks = new ArrayList<>(pending);
        pending.clear();
        tasks.forEach(Runnable::run);
    }

    @Test
    public void testShardsAreRefreshedEveryInterval() throws Exception
    {
        register();
        assertThat(tick(INTERVAL - 1)).isZero();
        assertThat(tick(INTERVAL)).isEqualTo(2);
        assertThat(tick(2 * INTERVAL - 1)).isZero();
        assertThat(tick(2 * INTERVAL)).isEqualTo(2);
        // a late tick refreshes once, and the next interval counts from it
        assertThat(tick(10 * INTERVAL)).isEqualTo(2);
        assertThat(tick(11 * INTERVAL - 1)).isZero();
        assertThat(tick(11 * INTERVAL)).isEqualTo(2);
        assertThat(scheduler.failures()).isZero();
    }

    /**
     * A refresh makes the documents applied before it visible, and the version map of the queue forgets them.
     */
    @Test
    public void testRefreshMakesAppliedDocumentsVisible() throws Exception
    {
        register();
        QueueFixture.Shard shard = fixture.shards.get(0);
        fixture.write(shard.key(0), "{\"a\":1}");
        ShardQueue queue = shard.queue;
        int part = queue.claim(1, Long.MAX_VALUE);
        List<QueueEntry> batch = queue.take(part, 10, Long.MAX_VALUE);
        queue.apply(batch);
        queue.release(part, batch);

        try (ShardReader reader = shard.shard.engine().acquireReader())
        {
            assertThat(reader.lookup(key(shard.key(0)))).isNull();
        }
        assertThat(queue.versions().bytes()).isPositive();
        tick(INTERVAL);
        try (ShardReader reader = shard.shard.engine().acquireReader())
        {
            assertThat(reader.lookup(key(shard.key(0)))).isNotNull();
        }
        // refreshed through the queue, whose version map forgets what the reader shows
        assertThat(queue.versions().bytes()).isZero();
    }

    private static DocumentKey key(int key)
    {
        return DocumentBuilder.key(QueueFixture.decorated(key).getKey(), QueueFixture.token(key).getLongValue());
    }

    @Test
    public void testSlowRefreshDoesNotPileUp() throws Exception
    {
        register();
        Future<?> first = scheduler.tick(INTERVAL);
        assertThat(pending).hasSize(2);
        assertThat(registered.isRunning()).isTrue();
        // the refreshes have not ended: later ticks start none
        assertThat(scheduler.tick(5 * INTERVAL).isDone()).isTrue();
        assertThat(scheduler.tick(9 * INTERVAL).isDone()).isTrue();
        assertThat(pending).hasSize(2);
        assertThat(first.isDone()).isFalse();

        runPending();
        assertThat(first.isDone()).isTrue();
        assertThat(refreshes.get()).isEqualTo(2);
        assertThat(registered.isRunning()).isFalse();
        // due one interval after the tick that started them
        assertThat(tick(2 * INTERVAL)).isEqualTo(2);
    }

    @Test
    public void testFailedRefreshIsCountedAndTriedAgain() throws Exception
    {
        register();
        AtomicInteger failing = new AtomicInteger(1);
        hook = () -> {
            if (failing.getAndDecrement() > 0)
                throw new IllegalStateException("refresh failed");
        };
        assertThat(tick(INTERVAL)).isEqualTo(1);
        assertThat(scheduler.failures()).isEqualTo(1);
        for (QueueFixture.Shard shard : fixture.shards)
            assertThat(shard.queue.hasFailed()).isFalse();

        assertThat(tick(2 * INTERVAL)).isEqualTo(2);
        assertThat(scheduler.failures()).isEqualTo(1);
    }

    @Test
    public void testFailedEngineIsNotRefreshedAgain() throws Exception
    {
        register();
        AtomicInteger failing = new AtomicInteger(1);
        hook = () -> {
            if (failing.getAndDecrement() > 0)
                throw new EngineFailedException("damaged", EngineFailedException.Reason.CORRUPT, null);
        };
        assertThat(tick(INTERVAL)).isEqualTo(1);
        assertThat(scheduler.failures()).isEqualTo(1);
        List<Boolean> failed = new ArrayList<>();
        for (QueueFixture.Shard shard : fixture.shards)
            failed.add(shard.queue.hasFailed());
        assertThat(failed).containsExactlyInAnyOrder(true, false);

        // the shard whose engine failed takes no entry and is not refreshed; the other one goes on
        assertThat(tick(2 * INTERVAL)).isEqualTo(1);
        assertThat(tick(3 * INTERVAL)).isEqualTo(1);
        assertThat(scheduler.failures()).isEqualTo(1);
    }

    @Test
    public void testCloseStopsRefreshesAndWaitsForTheRunningOnes() throws Exception
    {
        register();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        hook = () -> {
            entered.countDown();
            release.await();
        };
        Future<?> started = scheduler.tick(INTERVAL);
        assertThat(pending).hasSize(2);
        Runnable blocked = pending.remove(0);
        Thread refresh = new Thread(blocked);
        refresh.start();
        entered.await();

        // a refresh runs, the other one has not started
        assertThat(registered.close(0, TimeUnit.MILLISECONDS)).isFalse();
        assertThat(scheduler.tables()).isEmpty();
        hook = () -> {};
        runPending();
        assertThat(registered.close(0, TimeUnit.MILLISECONDS)).isFalse();

        CompletableFuture<Boolean> closed = CompletableFuture.supplyAsync(() -> registered.close(1, TimeUnit.MINUTES));
        release.countDown();
        assertThat(closed.get(1, TimeUnit.MINUTES)).isTrue();
        refresh.join();
        assertThat(started.isDone()).isTrue();

        // closed: no tick refreshes the table again
        assertThat(tick(100 * INTERVAL)).isZero();
        assertThat(pending).isEmpty();
        assertThat(registered.close(0, TimeUnit.MILLISECONDS)).isTrue();
    }

    @Test
    public void testFailedShardIsToldOnceBeforeTheRefreshes() throws Exception
    {
        register();
        assertThat(tick(INTERVAL)).isEqualTo(2);
        assertThat(failed).isEmpty();

        QueueFixture.Shard shard = fixture.shards.get(1);
        shard.queue.fail(new IllegalStateException("broken"));
        Future<?> done = scheduler.tick(2 * INTERVAL);
        // told by the tick, before the refreshes it starts run
        assertThat(failed).containsExactly("The shard " + shard.queue + " failed and takes no entry any more");
        runPending();
        assertThat(done.isDone()).isTrue();
        tick(3 * INTERVAL);
        assertThat(failed).hasSize(1);
    }

    @Test
    public void testDroppedWriteIsToldOnce() throws Exception
    {
        register();
        table.drop(QueueEntry.refresh(QueueFixture.decorated(fixture.shards.get(0).key(0)), 0));
        tick(INTERVAL);
        assertThat(failed).containsExactly("1 writes of the table were dropped without being indexed");
        table.drop(QueueEntry.refresh(QueueFixture.decorated(fixture.shards.get(0).key(0)), 0));
        tick(2 * INTERVAL);
        assertThat(failed).hasSize(1);
    }

    @Test
    public void testClosedTableIsNotToldOfFailures() throws Exception
    {
        register();
        assertThat(registered.close(0, TimeUnit.MILLISECONDS)).isTrue();
        fixture.shards.get(0).queue.fail(new IllegalStateException("broken"));
        tick(INTERVAL);
        assertThat(failed).isEmpty();
    }

    @Test
    public void testRefusedRefreshIsCounted() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 30, Long.MAX_VALUE, 1, this::factory);
        fixture.addShard("data", ShardRole.SERVING, 10);
        TableQueues queues = fixture.open();
        scheduler = new RefreshScheduler(() -> now, () -> INTERVAL, task -> {
            throw new RejectedExecutionException("shut down");
        });
        RefreshScheduler.Refreshes refused = scheduler.register(queues, failed::add);
        Future<?> done = scheduler.tick(INTERVAL);
        assertThat(done.isDone()).isTrue();
        assertThat(scheduler.failures()).isEqualTo(1);
        assertThat(refused.isRunning()).isFalse();
        assertThat(refused.close(0, TimeUnit.MILLISECONDS)).isTrue();
    }

    @Test
    public void testInterruptedCloseReturnsAndKeepsTheInterrupt() throws Exception
    {
        register();
        scheduler.tick(INTERVAL);
        assertThat(pending).hasSize(2);
        Thread.currentThread().interrupt();
        try
        {
            assertThat(registered.close(1, TimeUnit.MINUTES)).isFalse();
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        }
        finally
        {
            Thread.interrupted();
        }
        runPending();
        assertThat(registered.close(0, TimeUnit.MILLISECONDS)).isTrue();
    }

    /**
     * The timer schedules the next tick after each one, one interval later, also when a tick fails, and stops when it
     * takes no task.
     */
    @Test
    public void testTimerTicksAgainAfterAFailedTick() throws Exception
    {
        register();
        List<Runnable> ticks = new ArrayList<>();
        List<Long> delays = new ArrayList<>();
        AtomicInteger refusals = new AtomicInteger();
        RefreshScheduler.Timer timer = (task, delay) -> {
            if (refusals.get() > 0)
            {
                refusals.decrementAndGet();
                throw new RejectedExecutionException("shut down");
            }
            ticks.add(task);
            delays.add(delay);
        };
        AtomicInteger clockFailures = new AtomicInteger(1);
        RefreshScheduler failing = new RefreshScheduler(() -> {
            if (clockFailures.getAndDecrement() > 0)
                throw new IllegalStateException("no time");
            return now;
        }, () -> INTERVAL, pending::add);
        failing.scheduleTick(timer);
        assertThat(ticks).hasSize(1);
        assertThat(delays).containsExactly(INTERVAL);

        // the tick fails, and the next one is scheduled
        ticks.remove(0).run();
        assertThat(ticks).hasSize(1);
        // the next one ticks, and the timer refuses the one after it: the ticks end
        refusals.set(1);
        ticks.remove(0).run();
        assertThat(ticks).isEmpty();
    }

    /** @return in-memory shards whose engines call the hook before they refresh */
    private ShardEngine.Factory factory(IoListener listener)
    {
        ShardEngine.Factory real = QueueFixture.factory(listener);
        return new ShardEngine.Factory()
        {
            @Override
            public ShardEngine create(Path directory, CommitData data, ShardRole role) throws IOException
            {
                return hooked(real.create(directory, data, role));
            }

            @Override
            public ShardEngine open(Path directory, ShardRole role) throws IOException
            {
                return hooked(real.open(directory, role));
            }

            @Override
            public CommitData readLastCommit(Path directory) throws IOException
            {
                return real.readLastCommit(directory);
            }
        };
    }

    private ShardEngine hooked(ShardEngine engine)
    {
        return (ShardEngine) Proxy.newProxyInstance(ShardEngine.class.getClassLoader(),
                                                    new Class<?>[]{ ShardEngine.class }, (proxy, method, args) -> {
            if (method.getName().equals("refresh"))
            {
                hook.beforeRefresh();
                refreshes.incrementAndGet();
            }
            try
            {
                return method.invoke(engine, args);
            }
            catch (InvocationTargetException e)
            {
                throw e.getCause();
            }
        });
    }
}
