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
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Predicate;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.index.IndexExpressionUnavailableException;
import org.apache.cassandra.index.IndexOverloadedException;
import org.apache.cassandra.index.json.document.DocumentBuilder;
import org.apache.cassandra.index.json.engine.CommitData;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.EngineFailedException;
import org.apache.cassandra.index.json.engine.InMemoryMergeExecutor;
import org.apache.cassandra.index.json.engine.IoListener;
import org.apache.cassandra.index.json.engine.LuceneShards;
import org.apache.cassandra.index.json.engine.MergeGuard;
import org.apache.cassandra.index.json.engine.MergeTask;
import org.apache.cassandra.index.json.engine.ShardEngine;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.concurrent.Future;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * The refreshes of the shards of a table, driven by the clock and the ticks of the test, on an executor that the test
 * runs, over Lucene shards whose merges run at once when they are let start.
 */
public class RefreshSchedulerTest
{
    private static final long INTERVAL = 1000;
    private static final long NO_DEADLINE = nanoTime() + TimeUnit.DAYS.toNanos(1);

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    /** Called before or after the engine of a shard refreshes. */
    private interface Hook
    {
        void run() throws Exception;
    }

    private final AtomicInteger refreshes = new AtomicInteger();
    private final AtomicInteger mergeRequests = new AtomicInteger();
    private final AtomicBoolean mergesStart = new AtomicBoolean(true);
    private final List<Runnable> pending = new ArrayList<>();
    private long interval = INTERVAL;
    private long maxInterval = 5 * INTERVAL;
    private long minBytes;
    private long waitDelay;
    private int maxWaits = 2;
    private boolean stopping;
    /** Called when a read is about to wait, after it has looked at its shards. */
    private Hook beforeWait = () -> {};
    private long bufferShare = Long.MAX_VALUE;
    private Predicate<ShardQueue> full = queue -> false;
    private int written;
    private volatile Hook hook = () -> {};
    private volatile Hook refreshed = () -> {};
    private volatile Hook beforeMerge = () -> {};
    /** What the engines of the shards of these directories tell as their failure. */
    private final Map<Path, EngineFailedException> engineFailures = new ConcurrentHashMap<>();
    private final BiConsumer<Throwable, Boolean> errorHandler = JVMStabilityInspector.getGlobalErrorHandler();
    /** What the failure policies of the node were given. */
    private final List<Throwable> inspected = new ArrayList<>();
    /** What the failure policies throw for what they are given. */
    private volatile Consumer<Throwable> policy = failure -> {};
    /** What the work of the scheduler threw. */
    private final List<Throwable> thrown = new ArrayList<>();
    /** The wakes that the timer has to run, and their delays. */
    private final List<Runnable> wakes = new ArrayList<>();
    private final List<Long> delays = new ArrayList<>();
    private final RefreshScheduler.Timer timer = (task, delay) -> {
        wakes.add(task);
        delays.add(delay);
    };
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

    @Before
    public void recordFailures()
    {
        JVMStabilityInspector.setGlobalErrorHandler((failure, uncaught) -> {
            inspected.add(failure);
            policy.accept(failure);
        });
    }

    @After
    public void close() throws Exception
    {
        JVMStabilityInspector.setGlobalErrorHandler(errorHandler);
        assertThat(thrown).isEmpty();
        if (fixture != null)
            fixture.close();
    }

    /**
     * Two shards of a table, in two data directories, registered at time 0. The work of the shards of each directory
     * runs when the test runs {@link #pending}.
     */
    private void register() throws IOException
    {
        register(ShardRole.SERVING, "data1", "data2");
    }

    private void register(ShardRole role, String... dataDirectories) throws IOException
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 30, Long.MAX_VALUE, dataDirectories.length,
                                   this::factory);
        for (String directory : dataDirectories)
            fixture.addShard(directory, role, 10);
        table = fixture.open();
        scheduler = scheduler(pending::add);
        registered = scheduler.register(table, () -> bufferShare, failed::add,
                                        IndexExpressionUnavailableException::new);
    }

    private RefreshScheduler scheduler(Executor executor)
    {
        RefreshScheduler.Settings settings = new RefreshScheduler.Settings()
        {
            @Override
            public long intervalNanos()
            {
                return interval;
            }

            @Override
            public long maxIntervalNanos()
            {
                return maxInterval;
            }

            @Override
            public long minBytes()
            {
                return minBytes;
            }

            @Override
            public long waitDelayNanos()
            {
                return waitDelay;
            }

            @Override
            public int maxWaits()
            {
                try
                {
                    beforeWait.run();
                }
                catch (Exception e)
                {
                    throw new AssertionError(e);
                }
                return maxWaits;
            }

            @Override
            public boolean isStopping()
            {
                return stopping;
            }
        };
        return new RefreshScheduler(() -> now, settings, executor, timer, queue -> full.test(queue));
    }

    /** Applies a new document to each shard, which the shard does not show until it is refreshed. */
    private void changeAll() throws IOException
    {
        for (QueueFixture.Shard shard : fixture.shards)
            change(shard);
    }

    private void change(QueueFixture.Shard shard) throws IOException
    {
        change(fixture, shard);
    }

    private void change(QueueFixture of, QueueFixture.Shard shard) throws IOException
    {
        int key = shard.key(written);
        written = key + 1;
        of.write(key, "{\"a\":" + key + "}");
        applyQueued(shard.queue);
    }

    private static void applyQueued(ShardQueue queue) throws IOException
    {
        for (int part = queue.claim(1, Long.MAX_VALUE); part >= 0; part = queue.claim(1, Long.MAX_VALUE))
        {
            List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
            queue.release(part, batch, queue.apply(batch));
        }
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
        for (Runnable task : tasks)
        {
            try
            {
                task.run();
            }
            catch (Throwable t)
            {
                thrown.add(t);
            }
        }
    }

    /**
     * With {@code refresh_min_bytes} at 0, a shard with changes is refreshed every interval; one without is not.
     */
    @Test
    public void testShardsAreRefreshedEveryInterval() throws Exception
    {
        register();
        changeAll();
        assertThat(tick(INTERVAL - 1)).isZero();
        assertThat(tick(INTERVAL)).isEqualTo(2);
        changeAll();
        assertThat(tick(2 * INTERVAL - 1)).isZero();
        assertThat(tick(2 * INTERVAL)).isEqualTo(2);
        // nothing changed since
        assertThat(tick(3 * INTERVAL)).isZero();
        // a late tick refreshes once, and the next interval counts from it
        changeAll();
        assertThat(tick(10 * INTERVAL)).isEqualTo(2);
        changeAll();
        assertThat(tick(11 * INTERVAL - 1)).isZero();
        assertThat(tick(11 * INTERVAL)).isEqualTo(2);
        assertThat(scheduler.failures()).isZero();
    }

    /**
     * With {@code refresh_min_bytes} at 0, the next tick shows a write, also one made after a refresh for a read that
     * waited.
     */
    @Test
    public void testRefreshForAReadDoesNotDelayTheNextTick() throws Exception
    {
        register(ShardRole.SERVING, "data1");
        // the reads wait in real time
        maxInterval = TimeUnit.MINUTES.toNanos(10);
        QueueFixture.Shard shard = fixture.shards.get(0);
        for (int i = 1; i <= 3; i++)
        {
            change(shard);
            Future<?> wait = registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE);
            now = i * INTERVAL - 1;
            runWakes();
            assertThat(wait.isSuccess()).isTrue();
            change(shard);
            assertThat(tick(i * INTERVAL)).isEqualTo(1);
            assertThat(shard.queue.pendingBytes()).isZero();
        }
        // nothing is left for the next one
        assertThat(tick(4 * INTERVAL)).isZero();
    }

    /**
     * A serving shard is refreshed after an interval once {@code refresh_min_bytes} are pending, and after
     * {@code refresh_max_interval_ms} with fewer; the bytes count from the last refresh.
     */
    @Test
    public void testFewChangesWaitForTheMaxInterval() throws Exception
    {
        register();
        QueueFixture.Shard shard = fixture.shards.get(0);
        change(shard);
        long one = shard.queue.pendingBytes();
        assertThat(one).isPositive();
        minBytes = 2 * one;
        assertThat(tick(INTERVAL)).isZero();
        assertThat(tick(5 * INTERVAL - 1)).isZero();
        assertThat(tick(5 * INTERVAL)).isEqualTo(1);
        assertThat(shard.queue.pendingBytes()).isZero();

        change(shard);
        assertThat(tick(6 * INTERVAL)).isZero();
        change(shard);
        assertThat(shard.queue.pendingBytes()).isGreaterThanOrEqualTo(minBytes);
        assertThat(tick(6 * INTERVAL)).isEqualTo(1);
        maxInterval = Long.MAX_VALUE;
        change(shard);
        assertThat(tick(100 * INTERVAL)).isZero();
    }

    /**
     * A read waits for the shards that it uses and that do not show the entries queued before it: these are refreshed
     * at the next tick, whatever is pending, and a queued entry that is not applied holds the wait.
     */
    @Test
    public void testReadWaitsForItsShards() throws Exception
    {
        register();
        maxInterval = TimeUnit.MINUTES.toNanos(10);
        minBytes = Long.MAX_VALUE;
        QueueFixture.Shard shard = fixture.shards.get(0);
        assertThat(registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE)).isNull();

        change(shard);
        assertThat(registered.awaitVisible(read -> read != shard.shard, nanoTime(), NO_DEADLINE)).isNull();
        assertThat(scheduler.waits()).isZero();
        Future<?> applied = registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE);
        assertThat(applied).isNotNull();
        assertThat(applied.isDone()).isFalse();
        assertThat(scheduler.waits()).isEqualTo(1);
        assertThat(tick(1)).isEqualTo(1);
        assertThat(applied.isSuccess()).isTrue();
        assertThat(scheduler.waits()).isZero();
        try (ShardReader reader = shard.shard.engine().acquireReader())
        {
            assertThat(reader.lookup(key(written - 1))).isNotNull();
        }
        assertThat(registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE)).isNull();

        int queuedKey = shard.key(written);
        written = queuedKey + 1;
        fixture.write(queuedKey, "{\"a\":1}");
        Future<?> queued = registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE);
        tick(2);
        assertThat(queued.isDone()).isFalse();
        applyQueued(shard.queue);
        assertThat(tick(3)).isEqualTo(1);
        assertThat(queued.isSuccess()).isTrue();
        // no refresh once nothing waits
        change(shard);
        assertThat(tick(4)).isZero();
    }

    /** A read does not wait for what was queued after the time it gives. */
    @Test
    public void testReadWaitsForTheWritesBeforeATime() throws Exception
    {
        register();
        maxInterval = TimeUnit.MINUTES.toNanos(10);
        QueueFixture.Shard shard = fixture.shards.get(0);
        long before = nanoTime();
        fixture.write(shard.key(written), "{\"a\":1}");
        assertThat(registered.awaitVisible(any -> true, before - 1, NO_DEADLINE)).isNull();
        assertThat(registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE)).isNotNull();
        applyQueued(shard.queue);
        assertThat(tick(1)).isEqualTo(1);
    }

    /**
     * What a build has queued or applied holds no read, and costs a read no refresh: a read waits for the writes only.
     */
    @Test
    public void testReadDoesNotWaitForABuild() throws Exception
    {
        register(ShardRole.SERVING, "data1");
        maxInterval = TimeUnit.MINUTES.toNanos(10);
        minBytes = Long.MAX_VALUE;
        ShardQueue queue = fixture.shards.get(0).queue;
        queueBuild(row(1));
        queueBuild(QueueEntry.refresh(row(2).key(), 0));
        assertThat(registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE)).isNull();
        // a batch of the build that is being applied
        int part = queue.claim(1, Long.MAX_VALUE);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        assertThat(batch).hasSize(2);
        assertThat(registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE)).isNull();
        queue.release(part, batch, queue.apply(batch));
        assertThat(queue.appliedChanges()).isEqualTo(1);
        assertThat(registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE)).isNull();

        // a write beside what the build has queued since: only the refresh that shows it is waited for
        change(fixture.shards.get(0));
        queueBuild(row(3));
        Future<?> wait = registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE);
        assertThat(wait).isNotNull();
        assertThat(tick(1)).isEqualTo(1);
        assertThat(wait.isSuccess()).isTrue();
        assertThat(queue.queuedEntries()).hasSize(1);
    }

    /**
     * A refresh entry that a build made necessary belongs to no write: no read waits for the row to be read again, as
     * the placeholder that stands for it is in the answers.
     */
    @Test
    public void testReadDoesNotWaitForTheRowsThatABuildReadsAgain() throws Exception
    {
        register(ShardRole.SERVING, "data1");
        maxInterval = TimeUnit.MINUTES.toNanos(10);
        ShardQueue queue = fixture.shards.get(0).queue;
        fixture.table.enqueueRefresh(row(1).key(), 0);
        assertThat(registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE)).isNull();
        // a write that the queued entry stands for from now on
        fixture.table.enqueueRefresh(row(1).key(), 7);
        assertThat(queue.queuedEntries()).hasSize(1);
        assertThat(registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE)).isNotNull();
    }

    /**
     * A write that changes nothing, because a build has applied its row before, is visible only once the shard shows
     * what the build applied.
     */
    @Test
    public void testReadWaitsForAWriteThatABuildHasApplied() throws Exception
    {
        register(ShardRole.SERVING, "data1");
        maxInterval = TimeUnit.MINUTES.toNanos(10);
        minBytes = Long.MAX_VALUE;
        QueueFixture.Shard shard = fixture.shards.get(0);
        fixture.write(1, "{\"a\":1}");
        QueueEntry write = shard.queue.queuedEntries().get(0);
        int part = shard.queue.claim(1, Long.MAX_VALUE);
        List<QueueEntry> written = shard.queue.take(part, 100, Long.MAX_VALUE);
        // the build has read the row from the table meanwhile, and another thread applies it first
        QueueEntry row = row(1, write.timestamp());
        row.lane = Lane.BUILD;
        shard.queue.apply(List.of(row));
        assertThat(shard.queue.appliedChanges()).isEqualTo(1);
        assertThat(registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE)).isNotNull();
        shard.queue.release(part, written, shard.queue.apply(written));
        assertThat(shard.queue.appliedChanges()).as("the write changes nothing").isEqualTo(1);

        assertThat(registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE)).isNotNull();
        assertThat(tick(1)).isEqualTo(1);
        assertThat(registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE)).isNull();
        try (ShardReader reader = shard.shard.engine().acquireReader())
        {
            assertThat(reader.lookup(key(1))).isNotNull();
        }
    }

    /**
     * A refresh entry of a build that a write coalesces into while a thread has it taken is of that write from then
     * on, also once it is queued again: reads wait for it until the shard shows its row.
     */
    @Test
    public void testReadWaitsForAWriteInARefreshEntryOfABuild() throws Exception
    {
        register(ShardRole.SERVING, "data1");
        maxInterval = TimeUnit.MINUTES.toNanos(10);
        maxWaits = 3;
        ShardQueue queue = fixture.shards.get(0).queue;
        QueueEntry entry = QueueEntry.refresh(row(1).key(), 0);
        fixture.rows.put(row(1), 7);
        queueBuild(entry);
        // queued again, as for the bound of a batch: requests coalesce into it from now on
        int part = queue.claim(1, Long.MAX_VALUE);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        queue.release(part, batch, List.of(), batch);
        assertThat(registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE)).isNull();

        part = queue.claim(1, Long.MAX_VALUE);
        batch = queue.take(part, 100, Long.MAX_VALUE);
        fixture.table.enqueueRefresh(entry.key(), 7);
        assertThat(registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE)).isNotNull();
        queue.release(part, batch, List.of(), batch);
        assertThat(queue.queuedEntries()).containsExactly(entry);
        assertThat(entry.lane).isEqualTo(Lane.REFRESH);
        assertThat(registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE)).isNotNull();
        applyQueued(queue);
        assertThat(queue.pending()).isZero();
        assertThat(registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE)).isNotNull();
        queue.refresh();
        assertThat(registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE)).isNull();
    }

    private void queueBuild(QueueEntry entry) throws InterruptedException
    {
        ShardQueue queue = fixture.shards.get(0).queue;
        assertThat(fixture.table.enqueueBuild(queue, entry, () -> false, queue.startedTruncates(),
                                              () -> false)).isTrue();
    }

    private static QueueEntry row(int key)
    {
        return row(key, 1);
    }

    /** @return the entry of a row as a build reads it */
    private static QueueEntry row(int key, long timestamp)
    {
        ByteBuffer value = ByteBufferUtil.bytes("{\"a\":" + key + "}");
        return QueueEntry.of(QueueFixture.decorated(key), BufferCell.live(QueueFixture.COLUMN, timestamp, value));
    }

    @Test
    public void testLimitsOfTheWaits() throws Exception
    {
        register();
        maxInterval = TimeUnit.MINUTES.toNanos(10);
        QueueFixture.Shard shard = fixture.shards.get(0);
        fixture.write(shard.key(written), "{\"a\":1}");
        Future<?> first = registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE);
        Future<?> second = registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE);
        assertThatThrownBy(() -> registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE))
        .isInstanceOf(IndexOverloadedException.class)
        .hasMessageContaining("refresh_wait_max_requests");
        assertThat(scheduler.waits()).isEqualTo(2);
        // one that is cancelled leaves its place
        assertThat(second.cancel(false)).isTrue();
        assertThat(scheduler.waits()).isEqualTo(1);
        second = registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE);
        tick(1);
        assertThat(first.isDone()).isFalse();

        maxInterval = 1;
        tick(2);
        for (Future<?> wait : List.of(first, second))
            assertThat(wait.cause()).isInstanceOf(IndexOverloadedException.class)
                                    .hasMessageContaining("refresh_max_interval_ms");
        assertThat(scheduler.waits()).isZero();
        assertThat(registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE)).isNotNull();
    }

    /** A dropped entry does not hold the watermark, so nothing tells whether a write is visible. */
    @Test
    public void testNoReadWaitsForAFailedOrClosedTable() throws Exception
    {
        register();
        maxInterval = TimeUnit.MINUTES.toNanos(10);
        QueueFixture.Shard shard = fixture.shards.get(0);
        fixture.write(shard.key(written), "{\"a\":1}");
        Future<?> failing = registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE);
        shard.queue.fail(new IllegalStateException("broken"));
        tick(1);
        assertThat(failing.cause()).isInstanceOf(IndexExpressionUnavailableException.class);
        assertThatThrownBy(() -> registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE))
        .isInstanceOf(IndexExpressionUnavailableException.class);
        assertThat(scheduler.waits()).isZero();
    }

    /** An entry dropped while a read looks at its shards does not hold the watermark any more. */
    @Test
    public void testNoReadMissesADropOfItsShards() throws Exception
    {
        register();
        QueueFixture.Shard shard = fixture.shards.get(0);
        fixture.write(shard.key(written), "{\"a\":1}");
        assertThatThrownBy(() -> registered.awaitVisible(any -> {
            shard.queue.fail(new IllegalStateException("broken"));
            return true;
        }, nanoTime(), NO_DEADLINE)).isInstanceOf(IndexExpressionUnavailableException.class);
    }

    @Test
    public void testNoReadMissesAGapOfItsShards() throws Exception
    {
        register();
        QueueFixture.Shard shard = fixture.shards.get(0);
        long epoch = 5;
        table.enqueueRefresh(QueueFixture.decorated(shard.key(0)), epoch);
        assertThat(shard.queue.missesWrites()).isFalse();
        assertThatThrownBy(() -> registered.awaitVisible(any -> {
            shard.queue.gap(epoch);
            return true;
        }, nanoTime(), NO_DEADLINE)).isInstanceOf(IndexExpressionUnavailableException.class);
        assertThat(shard.queue.missesWrites()).isTrue();
    }

    /** Only the waits for the writes of the shard that dropped one fail, until its rows are built. */
    @Test
    public void testDroppedWriteFailsTheWaitsForItsShardAlone() throws Exception
    {
        register();
        maxInterval = TimeUnit.MINUTES.toNanos(10);
        QueueFixture.Shard dropping = fixture.shards.get(0);
        QueueFixture.Shard other = fixture.shards.get(1);
        for (QueueFixture.Shard shard : List.of(dropping, other))
            table.enqueueRefresh(QueueFixture.decorated(shard.key(0)), 5);
        Future<?> failing = registered.awaitVisible(read -> read == dropping.shard, nanoTime(), NO_DEADLINE);
        Future<?> waiting = registered.awaitVisible(read -> read == other.shard, nanoTime(), NO_DEADLINE);
        dropping.queue.gap(5);
        tick(1);
        assertThat(failing.cause()).isInstanceOf(IndexExpressionUnavailableException.class)
                                   .hasMessageContaining("dropped without being indexed");
        assertThat(waiting.isDone()).isFalse();
        assertThatThrownBy(() -> registered.awaitVisible(read -> read == dropping.shard, nanoTime(), NO_DEADLINE))
            .isInstanceOf(IndexExpressionUnavailableException.class);

        assertThat(dropping.queue.endMisses(() -> true)).as("the memtable is not flushed").isFalse();
        dropping.queue.endEpoch(5);
        assertThat(dropping.queue.endMisses(() -> false)).isFalse();
        assertThat(dropping.queue.endMisses(() -> true)).isTrue();
        assertThat(registered.awaitVisible(read -> read == dropping.shard, nanoTime(), NO_DEADLINE)).isNull();
    }

    /** A drop between the ends of two waits fails those that waited for the dropped entry. */
    @Test
    public void testNoWaitEndsWithADrop() throws Exception
    {
        register();
        maxWaits = 100;
        maxInterval = TimeUnit.MINUTES.toNanos(10);
        QueueFixture.Shard visible = fixture.shards.get(0);
        QueueFixture.Shard dropping = fixture.shards.get(1);
        change(visible);
        fixture.write(dropping.key(written), "{\"a\":1}");
        Future<?> first = registered.awaitVisible(read -> read == visible.shard, nanoTime(), NO_DEADLINE);
        first.addListener(() -> dropping.queue.fail(new IllegalStateException("broken")));
        List<Future<?>> others = new ArrayList<>();
        for (int i = 0; i < 50; i++)
            others.add(registered.awaitVisible(read -> read == dropping.shard, nanoTime(), NO_DEADLINE));
        tick(1);
        assertThat(first.isSuccess()).isTrue();
        tick(2);
        for (Future<?> other : others)
            assertThat(other.cause()).isInstanceOf(IndexExpressionUnavailableException.class);
        assertThat(scheduler.waits()).isZero();
    }

    /** Each directory has its own round: the first one to end does not end the wait. */
    @Test
    public void testReadWaitsForAllItsShards() throws Exception
    {
        register();
        maxInterval = TimeUnit.MINUTES.toNanos(10);
        minBytes = Long.MAX_VALUE;
        changeAll();
        Future<?> wait = registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE);
        scheduler.tick(1);
        assertThat(pending).hasSize(2);
        pending.remove(0).run();
        assertThat(refreshes).hasValue(1);
        assertThat(wait.isDone()).isFalse();
        pending.remove(0).run();
        assertThat(wait.isSuccess()).isTrue();
    }

    private void runWakes()
    {
        List<Runnable> tasks = new ArrayList<>(wakes);
        wakes.clear();
        for (Runnable task : tasks)
            task.run();
        runPending();
    }

    /** The reads that wait share one refresh, a delay after the first of them, before any tick. */
    @Test
    public void testReadsThatWaitShareARefresh() throws Exception
    {
        register();
        minBytes = Long.MAX_VALUE;
        maxInterval = TimeUnit.MINUTES.toNanos(10);
        waitDelay = TimeUnit.MILLISECONDS.toNanos(50);
        // nothing is pending: no wait
        assertThat(registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE)).isNull();
        assertThat(wakes).isEmpty();

        changeAll();
        Future<?> first = registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE);
        Future<?> second = registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE);
        assertThat(delays).containsExactly(waitDelay);
        assertThat(first.isDone()).isFalse();
        now = waitDelay;
        runWakes();
        assertThat(first.isSuccess()).isTrue();
        assertThat(second.isSuccess()).isTrue();
        assertThat(refreshes).hasValue(2);
        // the wake after it finds no read, and is the last one
        runWakes();
        assertThat(wakes).isEmpty();
        assertThat(refreshes).hasValue(2);
    }

    /** However often reads wait, a shard is refreshed for them once per delay, by the wakes and the ticks together. */
    @Test
    public void testOneRefreshForWaitsPerDelay() throws Exception
    {
        register();
        minBytes = Long.MAX_VALUE;
        maxInterval = TimeUnit.MINUTES.toNanos(10);
        waitDelay = TimeUnit.MILLISECONDS.toNanos(50);
        change(fixture.shards.get(0));
        registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE);
        assertThat(tick(1)).isEqualTo(1);

        change(fixture.shards.get(0));
        Future<?> wait = registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE);
        now = waitDelay;
        runWakes();
        assertThat(tick(now)).isZero();
        assertThat(wait.isDone()).isFalse();
        now = waitDelay + 1;
        runWakes();
        assertThat(wait.isSuccess()).isTrue();
        assertThat(refreshes).hasValue(2);
    }

    /** A refresh shows nothing of what is queued: the scheduler looks again a little later, also with a delay of 0. */
    @Test
    public void testWaitForAnEntryNotApplied() throws Exception
    {
        register();
        minBytes = Long.MAX_VALUE;
        maxInterval = TimeUnit.MINUTES.toNanos(10);
        QueueFixture.Shard shard = fixture.shards.get(0);
        change(shard);
        fixture.write(shard.key(written), "{\"a\":1}");
        Future<?> wait = registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE);
        assertThat(delays).containsExactly(0L);
        runWakes();
        assertThat(refreshes).hasValue(0);
        assertThat(delays).containsExactly(0L, RefreshScheduler.MIN_RETRY_NANOS);
        applyQueued(shard.queue);
        runWakes();
        assertThat(refreshes).hasValue(1);
        assertThat(wait.isSuccess()).isTrue();
    }

    /** A shard with too many small segments makes no more of them for the reads that wait than one per tick. */
    @Test
    public void testShardOverItsBacklogIsRefreshedByTheTicks() throws Exception
    {
        register();
        minBytes = Long.MAX_VALUE;
        maxInterval = TimeUnit.MINUTES.toNanos(10);
        QueueFixture.Shard shard = fixture.shards.get(0);
        change(shard);
        shard.queue.measure();
        shard.queue.updateBacklog(-1);
        assertThat(shard.queue.isBacklogOverLimit()).isTrue();
        Future<?> wait = registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE);
        runWakes();
        runWakes();
        assertThat(refreshes).hasValue(0);
        assertThat(wakes).hasSize(1);
        assertThat(tick(INTERVAL)).isEqualTo(1);
        assertThat(wait.isSuccess()).isTrue();
    }

    @Test
    public void testOnlyTheShardsBehindAreRefreshedForAWait() throws Exception
    {
        register();
        maxInterval = TimeUnit.MINUTES.toNanos(10);
        minBytes = Long.MAX_VALUE;
        QueueFixture.Shard shard = fixture.shards.get(0);
        QueueFixture.Shard late = fixture.shards.get(1);
        change(shard);
        fixture.write(late.key(written), "{\"a\":1}");
        Future<?> wait = registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE);
        tick(1);
        assertThat(shard.queue.pendingBytes()).isZero();
        change(shard);
        tick(2);
        assertThat(shard.queue.pendingBytes()).isPositive();
        assertThat(wait.isDone()).isFalse();
        applyQueued(late.queue);
        assertThat(tick(3)).isEqualTo(1);
        assertThat(wait.isSuccess()).isTrue();
    }

    /** A refresh that ends before the read is among those that wait wakes nobody. */
    @Test
    public void testRefreshBeforeTheWaitEndsIt() throws Exception
    {
        register();
        change(fixture.shards.get(0));
        beforeWait = () -> fixture.shards.get(0).queue.refresh();
        assertThat(registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE).isSuccess()).isTrue();
        assertThat(scheduler.waits()).isZero();
    }

    @Test
    public void testWaitEndsAtTheDeadlineOfItsRead() throws Exception
    {
        register();
        maxInterval = TimeUnit.MINUTES.toNanos(10);
        fixture.write(fixture.shards.get(0).key(written), "{\"a\":1}");
        Future<?> wait = registered.awaitVisible(any -> true, nanoTime(), nanoTime());
        assertThat(wait.cause()).isInstanceOf(IndexOverloadedException.class).hasMessageContaining("deadline");
        assertThat(scheduler.waits()).isZero();
    }

    @Test
    public void testTruncateEndsTheWait() throws Exception
    {
        register();
        maxInterval = TimeUnit.MINUTES.toNanos(10);
        fixture.write(fixture.shards.get(0).key(written), "{\"a\":1}");
        Future<?> wait = registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE);
        table.truncate(table.truncating(), 1, TimeUnit.MINUTES, 1, 1);
        tick(1);
        assertThat(wait.isSuccess()).isTrue();
        assertThat(scheduler.waits()).isZero();
    }

    /** The start of the node holds the monitor of the service during the whole bootstrap. */
    @Test
    public void testNodeSchedulerOpensDuringTheStart() throws Exception
    {
        Thread opening = new Thread(RefreshScheduler::node, "opening");
        synchronized (StorageService.instance)
        {
            opening.start();
            opening.join(TimeUnit.MINUTES.toMillis(1));
            assertThat(opening.isAlive()).isFalse();
        }
    }

    @Test
    public void testCloseAndShutdownFailTheWaits() throws Exception
    {
        register();
        maxInterval = TimeUnit.MINUTES.toNanos(10);
        change(fixture.shards.get(0));
        Future<?> atShutdown = registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE);
        stopping = true;
        tick(1);
        assertThat(atShutdown.cause()).isInstanceOf(IndexOverloadedException.class);
        change(fixture.shards.get(0));
        assertThatThrownBy(() -> registered.awaitVisible(any -> true, nanoTime(), NO_DEADLINE))
        .isInstanceOf(IndexOverloadedException.class);

        stopping = false;
        RefreshScheduler other = scheduler(pending::add);
        RefreshScheduler.Refreshes closing = other.register(table, () -> bufferShare, failed::add,
                                                            IndexExpressionUnavailableException::new);
        Future<?> atClose = closing.awaitVisible(any -> true, nanoTime(), NO_DEADLINE);
        assertThat(closing.close(0, TimeUnit.MILLISECONDS)).isTrue();
        assertThat(atClose.cause()).isInstanceOf(IndexExpressionUnavailableException.class);
        assertThatThrownBy(() -> closing.awaitVisible(any -> true, nanoTime(), NO_DEADLINE))
        .isInstanceOf(IndexExpressionUnavailableException.class);
        assertThat(scheduler.waits() + other.waits()).isZero();
    }

    /**
     * A shard being built is refreshed only by memory, when its changes in memory pass a quarter of its share of the
     * buffer, read again at every tick: under a steady load, at every tick.
     */
    @Test
    public void testShardBeingBuiltIsRefreshedByMemory() throws Exception
    {
        register(ShardRole.BUILDING, "data1");
        QueueFixture.Shard shard = fixture.shards.get(0);
        change(shard);
        assertThat(tick(100 * INTERVAL)).isZero();
        long buffered = shard.shard.engine().statistics().bufferedBytes();
        assertThat(buffered).isPositive();
        bufferShare = 4 * buffered + 4;
        assertThat(tick(101 * INTERVAL)).isZero();
        // more shards open: a smaller share
        bufferShare = 4 * buffered;
        assertThat(tick(102 * INTERVAL)).isEqualTo(1);
        for (int i = 0; i < 3; i++)
        {
            change(shard);
            change(shard);
            assertThat(tick((103 + i) * INTERVAL)).isEqualTo(1);
        }
        try (ShardReader reader = shard.shard.engine().acquireReader())
        {
            assertThat(reader.lookup(key(written - 1))).isNotNull();
        }
    }

    /**
     * A shard that has applied nothing since its last refresh moves its watermark at a tick, without a refresh, to its
     * oldest entry queued; a refresh moves it to the oldest entry not applied when it started.
     */
    @Test
    public void testWatermark() throws Exception
    {
        register();
        QueueFixture.Shard shard = fixture.shards.get(0);
        ShardQueue queue = shard.queue;
        long start = queue.visibleBefore();
        long before = System.nanoTime();
        assertThat(tick(INTERVAL)).isZero();
        assertThat(queue.visibleBefore()).isGreaterThanOrEqualTo(before);

        // applied, not refreshed: the watermark stays
        change(shard);
        long applied = queue.visibleBefore();
        minBytes = Long.MAX_VALUE;
        assertThat(tick(2 * INTERVAL)).isZero();
        assertThat(queue.visibleBefore()).isEqualTo(applied);

        // a queued entry holds it at its enqueue time
        fixture.write(shard.key(written), "{}");
        long queuedAt = queue.queuedEntries().get(0).enqueuedNanos();
        queue.refresh();
        assertThat(queue.visibleBefore()).isEqualTo(queuedAt);
        assertThat(tick(3 * INTERVAL)).isZero();
        assertThat(queue.visibleBefore()).isEqualTo(queuedAt);
        applyQueued(queue);
        long refreshedAt = System.nanoTime();
        maxInterval = 0;
        assertThat(tick(4 * INTERVAL)).isEqualTo(1);
        assertThat(queue.visibleBefore()).isGreaterThan(refreshedAt).isGreaterThan(start);
    }

    /**
     * The lag of the refreshes grows while a write waits for its refresh, is that of the shard the most behind, and
     * leaves out a failed shard, which is refreshed no more.
     */
    @Test
    public void testRefreshLag() throws Exception
    {
        register();
        QueueFixture.Shard shard = fixture.shards.get(0);
        fixture.write(shard.key(written), "{}");
        long queuedAt = shard.queue.queuedEntries().get(0).enqueuedNanos();
        for (QueueFixture.Shard each : fixture.shards)
            each.queue.refresh();
        long before = System.nanoTime();
        assertThat(fixture.table.refreshLagNanos()).isBetween(before - queuedAt, System.nanoTime() - queuedAt);

        applyQueued(shard.queue);
        long refreshing = System.nanoTime();
        for (QueueFixture.Shard each : fixture.shards)
            each.queue.refresh();
        assertThat(fixture.table.refreshLagNanos()).isBetween(0L, System.nanoTime() - refreshing);

        for (QueueFixture.Shard each : fixture.shards)
            each.queue.fail(new IllegalStateException("test"));
        assertThat(fixture.table.refreshLagNanos()).isZero();
    }

    /**
     * A shard being built is refreshed at a tick when the keys of its version map reach their share of the heap, which
     * shrinks as shards open, after its last batch was applied.
     */
    @Test
    public void testShardBeingBuiltIsRefreshedByItsVersionMap() throws Exception
    {
        register(ShardRole.BUILDING, "data1");
        QueueFixture.Shard shard = fixture.shards.get(0);
        VersionMap versions = shard.queue.versions();
        while (versions.currentBytes() < IndexerPool.VERSION_MAP_FLOOR)
            change(shard);
        assertThat(tick(100 * INTERVAL)).isZero();

        // more shards open: a smaller share, down to its floor
        fixture.versionMapSpace.set(1);
        assertThat(tick(101 * INTERVAL)).isEqualTo(1);
        assertThat(versions.bytes()).isZero();
        change(shard);
        assertThat(tick(102 * INTERVAL)).isZero();
    }

    /**
     * Until the engine has refreshed, the version map keeps the keys applied before and the watermark stays; then the
     * watermark moves to the oldest entry not applied when the refresh started, not when it ended. A refresh that
     * fails changes neither.
     */
    @Test
    public void testNothingIsPublishedBeforeTheReader() throws Exception
    {
        register(ShardRole.SERVING, "data1");
        QueueFixture.Shard shard = fixture.shards.get(0);
        ShardQueue queue = shard.queue;
        change(shard);
        DocumentKey first = key(written - 1);
        long before = queue.visibleBefore();
        fixture.write(shard.key(written), "{}");
        QueueEntry queued = queue.queuedEntries().get(0);
        assertThat(queued.enqueuedNanos()).isGreaterThan(before);

        List<Object> seen = new ArrayList<>();
        hook = () -> {
            seen.add(queue.versions().get(first) != null);
            seen.add(queue.visibleBefore());
            throw new IllegalStateException("refresh failed");
        };
        assertThatThrownBy(queue::refresh).hasMessage("refresh failed");
        assertThat(seen).containsExactly(true, before);
        assertThat(queue.versions().get(first)).isNotNull();
        assertThat(queue.visibleBefore()).isEqualTo(before);

        seen.clear();
        hook = () -> {};
        refreshed = () -> {
            seen.add(queue.versions().get(first) != null);
            seen.add(queue.visibleBefore());
            // applied while the shard is refreshed, whose reader is open already
            applyQueued(queue);
        };
        queue.refresh();
        assertThat(seen).containsExactly(true, before);
        assertThat(queue.pending()).isZero();
        assertThat(queue.versions().get(first)).isNull();
        assertThat(queue.visibleBefore()).isEqualTo(queued.enqueuedNanos());
        // the shard has a change that its reader does not show: it is not idle
        try (ShardReader reader = shard.shard.engine().acquireReader())
        {
            assertThat(reader.lookup(DocumentBuilder.key(queued.key().getKey(),
                                                         queued.key().getToken().getLongValue()))).isNull();
        }
        minBytes = Long.MAX_VALUE;
        assertThat(tick(1)).isZero();
        assertThat(queue.visibleBefore()).isEqualTo(queued.enqueuedNanos());
    }

    /**
     * A batch applied while the watermark of the shard is moved without a refresh does not pass for visible.
     */
    @Test
    public void testBatchAppliedDuringAnIdleTickIsNotVisible() throws Exception
    {
        register(ShardRole.SERVING, "data1");
        QueueFixture.Shard shard = fixture.shards.get(0);
        ShardQueue queue = shard.queue;
        fixture.write(shard.key(0), "{}");
        long queuedAt = queue.queuedEntries().get(0).enqueuedNanos();
        Thread idle = new Thread(queue::advanceIdleWatermark);
        synchronized (queue)
        {
            idle.start();
            await().atMost(1, TimeUnit.MINUTES).until(() -> idle.getState() == Thread.State.BLOCKED);
            applyQueued(queue);
        }
        idle.join();
        assertThat(queue.visibleBefore()).isLessThanOrEqualTo(queuedAt);
        queue.refresh();
        assertThat(queue.visibleBefore()).isGreaterThan(queuedAt);
    }

    /**
     * An entry that is dropped does not hold the watermark: that its shard misses it is told by the gap for its epoch,
     * or by the failure of the shard.
     */
    @Test
    public void testDroppedEntryDoesNotHoldTheWatermark() throws Exception
    {
        register();
        ShardQueue gap = fixture.shards.get(0).queue;
        ShardQueue broken = fixture.shards.get(1).queue;
        long epoch = 5;
        DecoratedKey key = QueueFixture.decorated(fixture.shards.get(0).key(0));
        table.enqueueRefresh(key, epoch);
        fixture.write(fixture.shards.get(1).key(0), "{}");
        long queuedAt = broken.queuedEntries().get(0).enqueuedNanos();
        tick(INTERVAL);
        assertThat(gap.visibleBefore()).isLessThan(queuedAt);
        assertThat(broken.visibleBefore()).isEqualTo(queuedAt);

        gap.gap(epoch);
        broken.fail(new IllegalStateException("broken"));
        tick(2 * INTERVAL);
        assertThat(gap.visibleBefore()).isGreaterThan(queuedAt);
        assertThat(gap.hasGap(epoch)).isTrue();
        assertThat(broken.visibleBefore()).isGreaterThan(queuedAt);
        assertThat(broken.hasFailed()).isTrue();
        assertThat(failed).hasSize(1);
    }

    /**
     * What a tick or a refresh throws, an error of the JVM included, keeps no other shard from its refresh.
     */
    @Test
    public void testShardsBehindOneThatThrowsAreRefreshed() throws Exception
    {
        register(ShardRole.SERVING, "data1", "data1", "data1");
        OutOfMemoryError error = new OutOfMemoryError("test");
        AtomicInteger failing = new AtomicInteger(2);
        hook = () -> {
            if (failing.getAndDecrement() > 0)
                throw error;
        };
        policy = failure -> {
            if (failure instanceof OutOfMemoryError)
                throw (OutOfMemoryError) failure;
        };
        changeAll();
        assertThat(tick(INTERVAL)).isEqualTo(1);
        assertThat(thrown).containsExactly(error);
        thrown.clear();
        assertThat(scheduler.failures()).isEqualTo(2);
        assertThat(registered.isRunning()).isFalse();
        assertThat(tick(2 * INTERVAL)).isEqualTo(2);
        for (QueueFixture.Shard shard : fixture.shards)
            assertThat(shard.queue.pendingBytes()).isZero();
    }

    /**
     * A shard that cannot be looked at, at every tick, keeps neither the other shards of its table nor the other
     * tables from their refreshes, whether they are looked at before it or after it.
     */
    @Test
    public void testShardThatCannotBeLookedAtStopsNoOther() throws Exception
    {
        register(ShardRole.SERVING, "data1", "data1", "data2");
        try (QueueFixture other = otherTable(failed::add))
        {
            IllegalStateException broken = new IllegalStateException("statistics");
            fixture.shards.get(1).statisticsFailure = broken;
            for (int i = 1; i <= 3; i++)
            {
                changeAll();
                change(other, other.shards.get(0));
                assertThat(tick(i * INTERVAL)).isEqualTo(3);
                assertThat(scheduler.failures()).isEqualTo(i);
                assertThat(inspected).hasSize(i).containsOnly(broken);
            }
            fixture.shards.get(1).statisticsFailure = null;
            assertThat(tick(4 * INTERVAL)).isEqualTo(1);
        }
    }

    /**
     * A table that throws when it is told of its failure is told again at the next tick, and refreshed all the same,
     * as the other tables are.
     */
    @Test
    public void testTableThatThrowsWhenToldIsToldAgain() throws Exception
    {
        register();
        AtomicInteger throwing = new AtomicInteger(1);
        List<String> told = new ArrayList<>();
        try (QueueFixture other = otherTable(reason -> {
            if (throwing.getAndDecrement() > 0)
                throw new IllegalStateException("status");
            told.add(reason);
        }, 2))
        {
            changeAll();
            change(other, other.shards.get(0));
            other.shards.get(1).queue.fail(new IllegalStateException("broken"));
            assertThat(tick(INTERVAL)).isEqualTo(3);
            assertThat(told).isEmpty();
            assertThat(scheduler.failures()).isEqualTo(1);
            tick(2 * INTERVAL);
            tick(3 * INTERVAL);
            assertThat(told).hasSize(1);
            assertThat(scheduler.failures()).isEqualTo(1);
        }
    }

    /** @return another table with one shard, registered with the scheduler after the first one */
    private QueueFixture otherTable(Consumer<String> told) throws IOException
    {
        return otherTable(told, 1);
    }

    private QueueFixture otherTable(Consumer<String> told, int shards) throws IOException
    {
        QueueFixture other = new QueueFixture(folder.newFolder().toPath(), 1, 1L << 30, Long.MAX_VALUE, shards,
                                              this::factory);
        for (int i = 0; i < shards; i++)
            other.addShard("data1", ShardRole.SERVING, 10);
        scheduler.register(other.open(), () -> bufferShare, told, IndexExpressionUnavailableException::new);
        return other;
    }

    /**
     * An engine that failed without a write or a refresh, as in a merge, is found by the next tick, also while the
     * work of its directory is held: the shard fails, its table is told, and its watermark stays. The failure goes to
     * the failure policies once, on the executor.
     */
    @Test
    public void testFailedEngineOfAnIdleShardIsFound() throws Exception
    {
        register(ShardRole.SERVING, "data1", "data1");
        QueueFixture.Shard held = fixture.shards.get(0);
        QueueFixture.Shard idle = fixture.shards.get(1);
        tick(1);
        change(held);
        scheduler.tick(INTERVAL);
        assertThat(pending).hasSize(1);

        IOException disk = new IOException("merge failed");
        engineFailures.put(idle.directory,
                           new EngineFailedException("failed", EngineFailedException.Reason.FAILED, disk));
        long watermark = idle.queue.visibleBefore();
        scheduler.tick(INTERVAL + 1);
        assertThat(idle.queue.hasFailed()).isTrue();
        assertThat(failed).hasSize(1);
        assertThat(failed.get(0)).startsWith("The shard " + idle.queue + " failed and takes no entry any more: ")
                                 .contains("merge failed");
        assertThat(inspected).isEmpty();
        assertThat(pending).hasSize(2);
        runPending();
        assertThat(inspected).hasSize(2);
        assertThat(inspected.get(0)).isInstanceOf(FSWriteError.class);
        assertThat(inspected.get(1)).isSameAs(disk);

        change(held);
        assertThat(tick(3 * INTERVAL)).isEqualTo(1);
        assertThat(idle.queue.visibleBefore()).isEqualTo(watermark);
        assertThat(held.queue.visibleBefore()).isGreaterThan(watermark);
        assertThat(scheduler.failures()).isEqualTo(1);
        assertThat(inspected).hasSize(2);
        assertThat(failed).hasSize(1);
    }

    /**
     * A shard without changes whose segments were merged since its last refresh is refreshed after
     * {@code refresh_max_interval_ms}, also when it is being built: its reader gives back the segments merged.
     */
    @Test
    public void testMergesReachTheReaderOfAnIdleShard() throws Exception
    {
        for (ShardRole role : new ShardRole[]{ ShardRole.SERVING, ShardRole.BUILDING })
        {
            if (fixture != null)
                fixture.close();
            folder.delete();
            folder.create();
            now = 0;
            register(role, "data1");
            QueueFixture.Shard shard = fixture.shards.get(0);
            ShardEngine engine = shard.shard.engine();
            mergesStart.set(false);
            for (int i = 0; i < 30; i++)
            {
                change(shard);
                shard.queue.refresh();
            }
            assertThat(tick(5 * INTERVAL)).as("nothing merged").isZero();
            long heap = engine.statistics().readerStateBytes();
            mergesStart.set(true);
            engine.maybeMerge();
            assertThat(engine.statistics().readerStateBytes()).isEqualTo(heap);

            assertThat(tick(5 * INTERVAL - 1)).isZero();
            assertThat(tick(5 * INTERVAL)).isEqualTo(1);
            assertThat(engine.statistics().readerStateBytes()).isLessThan(heap);
            // the refresh finds more merges, if any, until nothing is left
            int refreshed = 1;
            for (int i = 2; tick(5 * i * INTERVAL) > 0; i++)
                assertThat(++refreshed).isLessThan(10);
        }
    }

    /**
     * A refresh that is blocked stalls its data directory, as a commit does, when nothing else progresses there; the
     * stall ends with it. One that fails does not end the stall, and does not count as work any more.
     */
    @Test
    public void testHeldRefreshStallsItsDirectory() throws Exception
    {
        register();
        QueueFixture.Shard stuck = fixture.shards.get(0);
        change(stuck);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean failing = new AtomicBoolean(true);
        hook = () -> {
            entered.countDown();
            release.await();
            if (failing.getAndSet(false))
                throw new IllegalStateException("refresh failed");
        };
        scheduler.tick(INTERVAL);
        assertThat(pending).hasSize(1);
        Thread refresh = new Thread(pending.remove(0));
        refresh.start();
        entered.await();
        fixture.pool.tick(1);
        for (long second = 1; second < 10; second++)
        {
            fixture.pool.tick(1 + TimeUnit.SECONDS.toNanos(second));
            assertThat(fixture.pool.isStalled(stuck.dataDirectory)).isFalse();
        }
        fixture.pool.tick(1 + IndexerPool.STALL_NANOS);
        assertThat(fixture.pool.isStalled(stuck.dataDirectory)).isTrue();
        assertThat(fixture.pool.isStalled(fixture.shards.get(1).dataDirectory)).isFalse();

        release.countDown();
        refresh.join();
        fixture.pool.tick(2 + IndexerPool.STALL_NANOS);
        assertThat(fixture.pool.isStalled(stuck.dataDirectory)).isTrue();
        assertThat(tick(2 * INTERVAL)).isEqualTo(1);
        fixture.pool.tick(3 + IndexerPool.STALL_NANOS);
        assertThat(fixture.pool.isStalled(stuck.dataDirectory)).isFalse();
        for (long second = 1; second <= 10; second++)
            fixture.pool.tick(3 + IndexerPool.STALL_NANOS + TimeUnit.SECONDS.toNanos(second));
        assertThat(fixture.pool.isStalled(stuck.dataDirectory)).isFalse();
    }

    /**
     * A refresh that has run for more than 10 seconds is logged with its shard and its time, once a minute at most for
     * a data directory; the time of a shard does not include that of the shards before it.
     */
    @Test
    public void testSlowRefreshIsLogged() throws Exception
    {
        register(ShardRole.SERVING, "data1", "data1", "data2");
        QueueFixture.Shard first = fixture.shards.get(0);
        QueueFixture.Shard second = fixture.shards.get(1);
        changeAll();
        Logger logger = (Logger) LoggerFactory.getLogger(RefreshScheduler.class);
        ListAppender<ILoggingEvent> log = new ListAppender<>();
        log.start();
        logger.addAppender(log);
        try
        {
            long start = 5 * INTERVAL;
            now = start;
            AtomicInteger entered = new AtomicInteger();
            hook = () -> {
                if (entered.getAndIncrement() == 0)
                {
                    scheduler.tick(start + RefreshScheduler.SLOW_NANOS);
                    now = start + RefreshScheduler.SLOW_NANOS;
                }
                else if (entered.get() == 2)
                {
                    scheduler.tick(now + RefreshScheduler.SLOW_NANOS);
                    assertThat(log.list).isEmpty();
                    scheduler.tick(now + RefreshScheduler.SLOW_NANOS + TimeUnit.SECONDS.toNanos(2));
                    scheduler.tick(now + RefreshScheduler.SLOW_NANOS + TimeUnit.SECONDS.toNanos(3));
                }
            };
            scheduler.tick(start);
            pending.remove(0).run();
            assertThat(log.list).hasSize(1);
            assertThat(log.list.get(0).getFormattedMessage())
                .startsWith("The refresh of the JSON index shard " + second.queue + " has run for 12 seconds")
                .contains(second.dataDirectory.toString());
            assertThat(first.queue.pendingBytes()).isZero();
            scheduler.tick(now + 10 * RefreshScheduler.SLOW_NANOS);
            assertThat(log.list).hasSize(1);
        }
        finally
        {
            logger.detachAppender(log);
        }
    }

    /**
     * A refresh that only opens the segments of a merge ends the stall of its directory too, without a write there.
     */
    @Test
    public void testHeldRefreshAfterAMergeEndsTheStall() throws Exception
    {
        register(ShardRole.SERVING, "data1");
        QueueFixture.Shard shard = fixture.shards.get(0);
        mergesStart.set(false);
        for (int i = 0; i < 30; i++)
        {
            change(shard);
            shard.queue.refresh();
        }
        mergesStart.set(true);
        shard.shard.engine().maybeMerge();
        mergesStart.set(false);
        fixture.pool.tick(1);
        hook = () -> {
            for (long second = 1; second <= 10; second++)
                fixture.pool.tick(1 + TimeUnit.SECONDS.toNanos(second));
            assertThat(fixture.pool.isStalled(shard.dataDirectory)).isTrue();
        };
        assertThat(tick(5 * INTERVAL)).isEqualTo(1);
        assertThat(scheduler.failures()).isZero();
        fixture.pool.tick(2 + IndexerPool.STALL_NANOS);
        assertThat(fixture.pool.isStalled(shard.dataDirectory)).isFalse();
    }

    /**
     * The failure of an engine that a tick finds while the refresh of the shard runs, and that ends this refresh too,
     * is counted and goes to the failure policies once.
     */
    @Test
    public void testEngineThatFailsDuringItsRefreshIsFoundOnce() throws Exception
    {
        register(ShardRole.SERVING, "data1");
        QueueFixture.Shard shard = fixture.shards.get(0);
        EngineFailedException failure = new EngineFailedException("failed", EngineFailedException.Reason.FAILED, null);
        hook = () -> {
            engineFailures.put(shard.directory, failure);
            scheduler.tick(INTERVAL + 1);
            throw failure;
        };
        change(shard);
        scheduler.tick(INTERVAL);
        runPending();
        assertThat(shard.queue.hasFailed()).isTrue();
        assertThat(pending).hasSize(1);
        runPending();
        assertThat(inspected).containsExactly(failure);
        assertThat(scheduler.failures()).isEqualTo(1);
        assertThat(failed).hasSize(1);
    }

    /**
     * The shards of a directory: those over their memory first, then the longest without a refresh. While their work
     * runs, the watermark of an idle shard of the directory still moves.
     */
    @Test
    public void testOrderOfTheShardsOfADirectory() throws Exception
    {
        register(ShardRole.SERVING, "data1", "data1", "data1", "data1");
        QueueFixture.Shard recent = fixture.shards.get(0);
        QueueFixture.Shard old = fixture.shards.get(1);
        QueueFixture.Shard large = fixture.shards.get(2);
        QueueFixture.Shard idle = fixture.shards.get(3);
        change(recent);
        change(large);
        assertThat(tick(INTERVAL)).isEqualTo(2);
        change(recent);
        change(old);
        long buffered = Math.max(recent.shard.engine().statistics().bufferedBytes(),
                                 old.shard.engine().statistics().bufferedBytes());
        while (large.shard.engine().statistics().bufferedBytes() <= buffered)
            change(large);
        bufferShare = 4 * large.shard.engine().statistics().bufferedBytes();

        List<List<Boolean>> left = new ArrayList<>();
        hook = () -> left.add(List.of(large.queue.pendingBytes() > 0, old.queue.pendingBytes() > 0,
                                      recent.queue.pendingBytes() > 0));
        scheduler.tick(2 * INTERVAL);
        assertThat(pending).hasSize(1);
        long before = System.nanoTime();
        scheduler.tick(2 * INTERVAL + 1);
        assertThat(pending).hasSize(1);
        assertThat(idle.queue.visibleBefore()).isGreaterThanOrEqualTo(before);
        assertThat(old.queue.visibleBefore()).isLessThan(before);
        runPending();
        assertThat(left).containsExactly(List.of(true, true, true), List.of(false, true, true),
                                         List.of(false, false, true));
    }

    /**
     * A shard that counts as full is not asked for its merges while one of them is submitted or running.
     */
    @Test
    public void testFullShardWithAMergeIsNotAskedAgain() throws Exception
    {
        register(ShardRole.SERVING, "data1");
        QueueFixture.Shard shard = fixture.shards.get(0);
        mergesStart.set(false);
        for (int i = 0; i < 30; i++)
        {
            change(shard);
            shard.queue.refresh();
        }
        full = queue -> true;
        tick(1);
        assertThat(mergeRequests.get()).isEqualTo(1);

        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        beforeMerge = () -> {
            entered.countDown();
            release.await();
        };
        mergesStart.set(true);
        Future<?> asked = scheduler.tick(2);
        Thread merge = new Thread(pending.remove(0));
        merge.start();
        entered.await();
        assertThat(mergeRequests.get()).isEqualTo(2);
        // the request counts as work in the directory: a commit may wait for it
        for (long second = 0; second <= 10; second++)
            fixture.pool.tick(1 + TimeUnit.SECONDS.toNanos(second));
        assertThat(fixture.pool.isStalled(shard.dataDirectory)).isTrue();
        // from another scheduler, which does not know that the directory has work
        RefreshScheduler second = scheduler(pending::add);
        RefreshScheduler.Refreshes again = second.register(table, () -> bufferShare, failed::add,
                                                           IndexExpressionUnavailableException::new);
        assertThat(second.tick(3).isDone()).isTrue();
        assertThat(pending).isEmpty();
        beforeMerge = () -> {};
        release.countDown();
        merge.join();
        assertThat(asked.isDone()).isTrue();
        second.tick(4);
        runPending();
        assertThat(mergeRequests.get()).isEqualTo(3);
        assertThat(again.close(0, TimeUnit.MILLISECONDS)).isTrue();
    }

    /**
     * One shard at a time per data directory: while the refresh of a shard is held, the other shards of its directory
     * are not started, those due at the tick nor those due later, and the shard of another directory is refreshed at
     * every tick.
     */
    @Test
    public void testOneShardAtATimePerDataDirectory() throws Exception
    {
        register(ShardRole.SERVING, "slow", "slow", "slow", "fast");
        QueueFixture.Shard held = fixture.shards.get(0);
        QueueFixture.Shard waiting = fixture.shards.get(1);
        QueueFixture.Shard later = fixture.shards.get(2);
        QueueFixture.Shard fast = fixture.shards.get(3);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger slowRefreshes = new AtomicInteger();
        hook = () -> {
            if (Thread.currentThread().getName().equals("held") && slowRefreshes.getAndIncrement() == 0)
            {
                entered.countDown();
                release.await();
            }
        };
        change(held);
        change(waiting);
        change(fast);
        Future<?> first = scheduler.tick(INTERVAL);
        assertThat(pending).hasSize(2);
        Thread slow = new Thread(pending.remove(0), "held");
        slow.start();
        entered.await();
        runPending();
        assertThat(fast.queue.pendingBytes()).isZero();
        assertThat(waiting.queue.pendingBytes()).isPositive();

        for (int i = 2; i < 5; i++)
        {
            change(fast);
            change(held);
            change(later);
            assertThat(tick(i * INTERVAL)).isEqualTo(1);
            assertThat(fast.queue.pendingBytes()).isZero();
        }
        assertThat(slowRefreshes.get()).isEqualTo(1);
        assertThat(waiting.queue.pendingBytes()).isPositive();
        assertThat(later.queue.pendingBytes()).isPositive();

        release.countDown();
        slow.join();
        assertThat(first.isDone()).isTrue();
        // the work of the directory went on with its other shard
        assertThat(waiting.queue.pendingBytes()).isZero();
        assertThat(slowRefreshes.get()).isEqualTo(2);
        // the held shard has the changes applied while it refreshed, and the later one is due
        assertThat(tick(5 * INTERVAL)).isEqualTo(2);
        assertThat(held.queue.pendingBytes()).isZero();
        assertThat(later.queue.pendingBytes()).isZero();
    }

    /**
     * A shard that counts as full and has no merge submitted or running is asked for its merges at every tick, and
     * recovers without a write; one that does not count as full is not asked.
     */
    @Test
    public void testFullShardMergesWithoutAWrite() throws Exception
    {
        register(ShardRole.SERVING, "data1");
        QueueFixture.Shard shard = fixture.shards.get(0);
        mergesStart.set(false);
        for (int i = 0; i < 30; i++)
        {
            change(shard);
            shard.queue.refresh();
        }
        long segments = shard.shard.engine().statistics().segments();
        assertThat(segments).isGreaterThan(10);
        mergesStart.set(true);
        assertThat(tick(INTERVAL)).isZero();
        assertThat(mergeRequests.get()).isZero();

        full = queue -> queue.shard().engine().statistics().segments() > 10;
        tick(2 * INTERVAL);
        assertThat(mergeRequests.get()).isEqualTo(1);
        shard.queue.refresh();
        assertThat(shard.shard.engine().statistics().segments()).isLessThan(segments);
        while (full.test(shard.queue))
        {
            tick(3 * INTERVAL);
            shard.queue.refresh();
            assertThat(mergeRequests.get()).isLessThan(30);
        }
        int asked = mergeRequests.get();
        tick(4 * INTERVAL);
        assertThat(mergeRequests.get()).isEqualTo(asked);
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
        changeAll();
        Future<?> first = scheduler.tick(INTERVAL);
        assertThat(pending).hasSize(2);
        // queued, not started
        assertThat(registered.isRunning()).isFalse();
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
        changeAll();
        assertThat(tick(2 * INTERVAL - 1)).isZero();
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
        changeAll();
        assertThat(tick(INTERVAL)).isEqualTo(1);
        assertThat(scheduler.failures()).isEqualTo(1);
        for (QueueFixture.Shard shard : fixture.shards)
            assertThat(shard.queue.hasFailed()).isFalse();

        // the failed one still has its changes
        assertThat(tick(2 * INTERVAL)).isEqualTo(1);
        changeAll();
        assertThat(tick(3 * INTERVAL)).isEqualTo(2);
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
        changeAll();
        assertThat(tick(INTERVAL)).isEqualTo(1);
        assertThat(scheduler.failures()).isEqualTo(1);
        List<Boolean> failed = new ArrayList<>();
        for (QueueFixture.Shard shard : fixture.shards)
            failed.add(shard.queue.hasFailed());
        assertThat(failed).containsExactlyInAnyOrder(true, false);

        // the shard whose engine failed takes no entry and is not refreshed; the other one goes on
        for (QueueFixture.Shard shard : fixture.shards)
        {
            if (!shard.queue.hasFailed())
                change(shard);
        }
        assertThat(tick(2 * INTERVAL)).isEqualTo(1);
        assertThat(tick(3 * INTERVAL)).isZero();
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
        changeAll();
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
        changeAll();
        assertThat(tick(100 * INTERVAL)).isZero();
        assertThat(pending).isEmpty();
        assertThat(registered.close(0, TimeUnit.MILLISECONDS)).isTrue();
    }

    @Test
    public void testFailedShardIsToldOnceBeforeTheRefreshes() throws Exception
    {
        register();
        changeAll();
        assertThat(tick(INTERVAL)).isEqualTo(2);
        assertThat(failed).isEmpty();

        QueueFixture.Shard shard = fixture.shards.get(1);
        shard.queue.fail(new IllegalStateException("broken"));
        Future<?> done = scheduler.tick(2 * INTERVAL);
        // told by the tick, before the refreshes it starts run
        assertThat(failed).containsExactly("The shard " + shard.queue + " failed and takes no entry any more: " +
                                           "java.lang.IllegalStateException: broken");
        runPending();
        assertThat(done.isDone()).isTrue();
        tick(3 * INTERVAL);
        assertThat(failed).hasSize(1);
    }

    /** The rows of a dropped write are built again: the index does not fail for it. */
    @Test
    public void testDroppedWriteIsNotToldAsAFailure() throws Exception
    {
        register();
        table.dropWithGap(QueueEntry.refresh(QueueFixture.decorated(fixture.shards.get(0).key(0)), 0));
        tick(INTERVAL);
        assertThat(failed).isEmpty();
        fixture.shards.get(1).queue.fail(new IllegalStateException("broken"));
        tick(2 * INTERVAL);
        assertThat(failed).hasSize(1);
        assertThat(failed.get(0)).contains("failed and takes no entry any more").endsWith("broken");
        tick(3 * INTERVAL);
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
        scheduler = scheduler(task -> {
            throw new RejectedExecutionException("shut down");
        });
        RefreshScheduler.Refreshes refused = scheduler.register(queues, () -> bufferShare, failed::add,
                                                                IndexExpressionUnavailableException::new);
        change(fixture.shards.get(0));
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
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        hook = () -> {
            entered.countDown();
            release.await();
        };
        changeAll();
        scheduler.tick(INTERVAL);
        assertThat(pending).hasSize(2);
        Thread refresh = new Thread(pending.remove(0));
        refresh.start();
        entered.await();
        assertThat(registered.isRunning()).isTrue();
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
        release.countDown();
        refresh.join();
        // the work that had not started does not run
        hook = () -> {};
        int before = refreshes.get();
        runPending();
        assertThat(refreshes.get()).isEqualTo(before);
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
        }, new RefreshScheduler.Settings()
        {
            @Override
            public long intervalNanos()
            {
                return INTERVAL;
            }

            @Override
            public long maxIntervalNanos()
            {
                return INTERVAL;
            }

            @Override
            public long minBytes()
            {
                return 0;
            }

            @Override
            public long waitDelayNanos()
            {
                return waitDelay;
            }

            @Override
            public int maxWaits()
            {
                return maxWaits;
            }

            @Override
            public boolean isStopping()
            {
                return false;
            }
        }, pending::add, timer);
        failing.scheduleTick();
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

    /** After a change of the interval the tick scheduled before does nothing, and one with the new interval runs. */
    @Test
    public void testTickScheduledAgain() throws Exception
    {
        register();
        interval = 3600 * INTERVAL;
        scheduler.scheduleTick();
        interval = INTERVAL;
        scheduler.scheduleTick();
        assertThat(delays).containsExactly(3600 * INTERVAL, INTERVAL);
        changeAll();
        now = INTERVAL;
        wakes.get(0).run();
        assertThat(wakes).hasSize(2);
        assertThat(pending).isEmpty();
        wakes.get(1).run();
        assertThat(delays).containsExactly(3600 * INTERVAL, INTERVAL, INTERVAL);
        assertThat(pending).isNotEmpty();
        runPending();
        assertThat(refreshes.get()).isEqualTo(2);
    }

    /** @return Lucene shards whose engines call the hook before they refresh, and count the requests for merges */
    private ShardEngine.Factory factory(IoListener listener)
    {
        ShardEngine.Factory real = new LuceneShards(QueueFixture.settings(), listener, new InMemoryMergeExecutor(
        new MergeGuard()
        {
            @Override
            public boolean tryStart(MergeTask task)
            {
                try
                {
                    beforeMerge.run();
                }
                catch (Exception e)
                {
                    throw new AssertionError(e);
                }
                return mergesStart.get();
            }

            @Override
            public void ended(MergeTask task)
            {
            }
        }));
        return new ShardEngine.Factory()
        {
            @Override
            public ShardEngine create(Path directory, CommitData data, ShardRole role) throws IOException
            {
                return hooked(real.create(directory, data, role), directory);
            }

            @Override
            public ShardEngine open(Path directory, ShardRole role) throws IOException
            {
                return hooked(real.open(directory, role), directory);
            }

            @Override
            public CommitData readLastCommit(Path directory) throws IOException
            {
                return real.readLastCommit(directory);
            }
        };
    }

    private ShardEngine hooked(ShardEngine engine, Path directory)
    {
        return (ShardEngine) Proxy.newProxyInstance(ShardEngine.class.getClassLoader(),
                                                    new Class<?>[]{ ShardEngine.class }, (proxy, method, args) -> {
            if (method.getName().equals("refresh"))
            {
                hook.run();
                refreshes.incrementAndGet();
            }
            if (method.getName().equals("maybeMerge"))
                mergeRequests.incrementAndGet();
            if (method.getName().equals("failure") && engineFailures.containsKey(directory))
                return engineFailures.get(directory);
            try
            {
                Object result = method.invoke(engine, args);
                if (method.getName().equals("refresh"))
                    refreshed.run();
                return result;
            }
            catch (InvocationTargetException e)
            {
                throw e.getCause();
            }
        });
    }
}
