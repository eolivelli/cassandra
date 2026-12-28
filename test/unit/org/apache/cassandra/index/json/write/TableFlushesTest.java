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
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

import com.google.common.collect.HashMultimap;
import com.google.common.collect.Multimaps;
import com.google.common.collect.SetMultimap;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.NoSpamLogger;
import org.awaitility.Awaitility;

import static org.apache.cassandra.index.json.write.QueueFixture.update;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

/**
 * The flush task of the shards of a table, with a clock that the test moves and the indexer threads not started: the
 * test applies the entries itself.
 */
public class TableFlushesTest
{
    private static final long TOTAL = TimeUnit.SECONDS.toNanos(30);
    /** The commits that {@link #testCommitRequestedWhileOneEndsIsNotLost} asks for while one ends. */
    private static final int REQUESTS = 2000;

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private final AtomicLong clock = new AtomicLong();
    private final AtomicInteger pauses = new AtomicInteger();
    private final AtomicBoolean blocked = new AtomicBoolean();
    private final AtomicBoolean replay = new AtomicBoolean();
    /** The commits submitted while {@link #holdCommits} is set, which the test runs. */
    private final List<Runnable> held = Collections.synchronizedList(new ArrayList<>());
    private volatile boolean holdCommits;
    private volatile boolean rejectCommits;
    private final ExecutorService commits = Executors.newCachedThreadPool();
    private final ExecutorService flushThreads = Executors.newCachedThreadPool();
    private final AtomicLong timestamps = new AtomicLong();
    /** The memtables of the table, oldest first. */
    private final List<Memtable> memtables = new CopyOnWriteArrayList<>();
    /** Whether listing the memtables of the table fails. */
    private volatile boolean failMemtables;
    /** The epochs whose sstables each shard has recorded to be built. */
    private final SetMultimap<ShardQueue, Long> toBuild = Multimaps.synchronizedSetMultimap(HashMultimap.create());
    private QueueFixture fixture;
    private ShardQueue first;
    private ShardQueue second;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void setUp() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 2, 1L << 30, Long.MAX_VALUE, 2);
        fixture.addShard("data1", ShardRole.SERVING, 10);
        fixture.addShard("data2", ShardRole.SERVING, 10);
        fixture.memtables = this::listMemtables;
        fixture.open();
        first = fixture.shards.get(0).queue;
        second = fixture.shards.get(1).queue;
        fixture.table.listenToGaps(toBuild::put);
    }

    @After
    public void tearDown() throws Exception
    {
        flushThreads.shutdownNow();
        commits.shutdownNow();
        fixture.close();
    }

    private Iterable<Memtable> listMemtables()
    {
        if (failMemtables)
            throw new IllegalStateException("test");
        return memtables;
    }

    private TableFlushes flushes(int longWaits)
    {
        return flushes(longWaits, fixture.pool);
    }

    private TableFlushes flushes(int longWaits, IndexerPool pool)
    {
        NodeFlushes node = new NodeFlushes(pool,
                                           clock::get,
                                           nanos -> {
                                               pauses.incrementAndGet();
                                               LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
                                           },
                                           () -> TOTAL,
                                           blocked::get,
                                           replay::get,
                                           longWaits,
                                           directory -> task -> {
                                               if (rejectCommits)
                                                   throw new RejectedExecutionException("test");
                                               if (holdCommits)
                                                   held.add(task);
                                               else
                                                   commits.execute(task);
                                           });
        return new TableFlushes(fixture.table, node, 1, () -> 0);
    }

    private Memtable memtable()
    {
        Memtable memtable = mock(Memtable.class);
        memtables.add(memtable);
        return memtable;
    }

    private Future<?> flush(TableFlushes flushes, Memtable memtable)
    {
        return flush(flushes, memtable, () -> true);
    }

    private Future<?> flush(TableFlushes flushes, Memtable memtable, BooleanSupplier sstablesWritten)
    {
        Callable<?> task = flushes.task(memtable, sstablesWritten);
        return flushThreads.submit(task);
    }

    /** Queues a write of a key of the shard in the memtable, as the write path does when the put returns. */
    private void write(Memtable memtable, ShardQueue queue)
    {
        int key = keyOf(queue);
        PreparedEntry prepared = fixture.table.prepare(update(key, "{}", timestamps.incrementAndGet()));
        prepared.indexer(memtable);
        prepared.begin();
        prepared.completed(true);
    }

    private int keyOf(ShardQueue queue)
    {
        for (QueueFixture.Shard shard : fixture.shards)
        {
            if (shard.queue == queue)
                return shard.key((int) timestamps.get() * 100);
        }
        throw new AssertionError();
    }

    /** Applies what the queue holds, as an indexer thread does. */
    private static void applyAll(ShardQueue queue) throws IOException
    {
        int part;
        while ((part = queue.claim(1, Long.MAX_VALUE)) >= 0)
        {
            List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
            try
            {
                queue.apply(batch);
            }
            finally
            {
                queue.release(part, batch);
            }
        }
    }

    /** Waits until the waiting flushes have looked at their shards again. */
    private void awaitLooks()
    {
        int before = pauses.get();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> pauses.get() >= before + 3);
    }

    private static void await(Future<?> flush) throws Exception
    {
        flush.get(1, TimeUnit.MINUTES);
    }

    private void runHeld()
    {
        List<Runnable> tasks;
        synchronized (held)
        {
            tasks = new ArrayList<>(held);
            held.clear();
        }
        for (Runnable task : tasks)
            task.run();
    }

    /**
     * The flush waits for the entries of its epoch and of earlier ones, then commits the shard that changed; it does
     * not wait for a later memtable or for refresh entries of epoch 0, and gives no gap.
     */
    @Test
    public void testFlushWaitsForItsEntriesThenCommits() throws Exception
    {
        TableFlushes flushes = flushes(1);
        Memtable older = memtable();
        Memtable flushed = memtable();
        Memtable later = memtable();
        write(older, first);
        write(flushed, first);
        write(later, second);
        fixture.table.enqueueRefresh(QueueFixture.decorated(keyOf(second)), 0);

        Future<?> flush = flush(flushes, flushed);
        awaitLooks();
        assertThat(flush.isDone()).isFalse();
        assertThat(first.committedChanges()).isZero();

        applyAll(first);
        await(flush);
        assertThat(first.committedChanges()).isEqualTo(first.appliedChanges()).isPositive();
        assertThat(second.committedChanges()).isZero();
        assertThat(second.pending()).isEqualTo(2);
        assertThat(flushes.gaps()).isZero();
        assertThat(first.hasGap(fixture.table.epochOf(flushed))).isFalse();
        assertThat(flushes.budgetOf(flushed).isLongWait()).isTrue();
    }

    /**
     * A gap that the queue marks for the epoch while the flush waits, as for a refresh entry that waits for a stalled
     * directory, is counted once the shard is done; the shard still commits what it applied.
     */
    @Test
    public void testGapMarkedByTheQueueIsCounted() throws Exception
    {
        TableFlushes flushes = flushes(1);
        Memtable memtable = memtable();
        long epoch = fixture.table.epochOf(memtable);
        write(memtable, first);
        write(memtable, first);
        int part = first.claim(1, Long.MAX_VALUE);
        List<QueueEntry> batch = first.take(part, 1, Long.MAX_VALUE);
        first.release(part, batch, first.apply(batch));
        Future<?> flush = flush(flushes, memtable);
        awaitLooks();
        assertThat(flush.isDone()).isFalse();

        first.gap(epoch);
        await(flush);
        assertThat(flushes.gaps()).isEqualTo(1);
        assertThat(first.committedChanges()).isEqualTo(first.appliedChanges()).isPositive();
        assertThat(second.hasGap(epoch)).isFalse();
    }

    /**
     * When its time runs out the flush has its sstables built for the shard that is not done, whose entries stay
     * queued, and asks for its commit; the next flush does the same without a wait until that commit has run.
     */
    @Test
    public void testExpiredWaitKeepsTheEntriesQueued() throws Exception
    {
        TableFlushes flushes = flushes(1);
        Memtable memtable = memtable();
        long epoch = fixture.table.epochOf(memtable);
        write(memtable, first);
        Future<?> flush = flush(flushes, memtable);
        awaitLooks();

        holdCommits = true;
        clock.addAndGet(TOTAL - FlushBudget.RECORD_NANOS - 1);
        awaitLooks();
        assertThat(flush.isDone()).isFalse();
        clock.incrementAndGet();
        await(flush);
        assertThat(flushes.gaps()).isEqualTo(1);
        assertThat(toBuild.get(first)).containsExactly(epoch);
        assertThat(toBuild.get(second)).isEmpty();
        assertThat(first.pending()).isEqualTo(1);
        assertThat(held).hasSize(1);

        // not waited for while that commit has not run: the clock does not move
        Memtable next = memtable();
        write(next, first);
        await(flush(flushes, next));
        assertThat(flushes.gaps()).isEqualTo(2);
        assertThat(toBuild.get(first)).containsExactlyInAnyOrder(epoch, fixture.table.epochOf(next));
        assertThat(first.pending()).isEqualTo(2);
        // the end of an epoch leaves its entries too
        flushes.epochEnded(epoch);
        applyAll(first);
        assertThat(first.pending()).isZero();
        holdCommits = false;
        runHeld();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> flushes.committing() == 0);

        // committed since: waited for again
        Memtable third = memtable();
        write(third, first);
        Future<?> waiting = flush(flushes, third);
        awaitLooks();
        assertThat(waiting.isDone()).isFalse();
        applyAll(first);
        await(waiting);
        assertThat(flushes.gaps()).isEqualTo(2);
        // the third flush waited for every shard
        assertThat(flushes.expiredWaits()).isEqualTo(2);
        assertThat(first.committedChanges()).isEqualTo(first.appliedChanges());
        assertThat(toBuild.get(first)).hasSize(2);
        assertThat(first.hasGaps()).isFalse();
        assertThat(fixture.table.droppedEntries()).isZero();
        assertThat(fixture.table.failure()).isNull();
    }

    /**
     * A shard that needs more time than the flush can wait is left out at once, with its entries queued; a flush that
     * can wait longer waits for it.
     */
    @Test
    public void testShardWithMoreWorkThanTheFlushCanWait() throws Exception
    {
        TableFlushes flushes = flushes(1);
        // 1 s for each entry
        first.drainNanos(TimeUnit.SECONDS.toNanos(1));
        first.served(new long[]{ 80, 0, 0 }, TimeUnit.SECONDS.toNanos(80), new long[]{ 0, 0, 0 });
        Memtable longer = memtable();
        for (int i = 0; i < 22; i++)
            write(longer, first);
        assertThat(first.workNanos()).isEqualTo(TimeUnit.SECONDS.toNanos(22));
        Future<?> waitingLong = flush(flushes, longer);
        awaitLooks();

        // it can wait for 20 s
        Memtable shorter = memtable();
        write(shorter, second);
        Future<?> waitingShort = flush(flushes, shorter);
        awaitLooks();
        assertThat(waitingShort.isDone()).isFalse();
        assertThat(toBuild.get(first)).containsExactly(fixture.table.epochOf(shorter));
        applyAll(second);
        await(waitingShort);
        assertThat(waitingLong.isDone()).isFalse();
        assertThat(first.pending()).isEqualTo(22);
        assertThat(first.hasGaps()).isFalse();

        applyAll(first);
        await(waitingLong);
        assertThat(toBuild.get(first)).containsExactly(fixture.table.epochOf(shorter));
        assertThat(toBuild.get(second)).isEmpty();
        assertThat(fixture.table.droppedEntries()).isZero();
    }

    /**
     * After a wait that ended before the shard was done, the next flushes do not wait for it as long as it is full,
     * although it has committed.
     */
    @Test
    public void testShardIsWaitedForAgainOnceItIsNoLongerFull() throws Exception
    {
        TableFlushes flushes = flushes(1);
        Memtable memtable = memtable();
        write(memtable, first);
        Future<?> flush = flush(flushes, memtable);
        awaitLooks();
        clock.addAndGet(TOTAL);
        await(flush);
        applyAll(first);
        first.setPressureFloor(100);

        for (int gaps = 2; gaps < 4; gaps++)
        {
            Memtable next = memtable();
            write(next, first);
            await(flush(flushes, next));
            assertThat(flushes.gaps()).isEqualTo(gaps);
            applyAll(first);
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> flushes.committing() == 0);
            assertThat(first.committedChanges()).isPositive();
        }

        first.setPressureFloor(99);
        Memtable last = memtable();
        write(last, first);
        Future<?> waiting = flush(flushes, last);
        awaitLooks();
        assertThat(waiting.isDone()).isFalse();
        applyAll(first);
        await(waiting);
        assertThat(flushes.gaps()).isEqualTo(3);
        assertThat(fixture.table.droppedEntries()).isZero();
    }

    /**
     * The flush that leaves out a shard at once, for the work it holds, asks for its commit, as nothing else does.
     * Until that has ended the next flush does not wait for the shard, though it needs little time by then.
     */
    @Test
    public void testCommitOfAShardLeftOutAtOnce() throws Exception
    {
        // no flush waits for more than 20 s
        TableFlushes flushes = flushes(0);
        // 1 s for each entry
        first.drainNanos(TimeUnit.SECONDS.toNanos(1));
        first.served(new long[]{ 80, 0, 0 }, TimeUnit.SECONDS.toNanos(80), new long[]{ 0, 0, 0 });
        holdCommits = true;
        Memtable memtable = memtable();
        for (int i = 0; i < 22; i++)
            write(memtable, first);
        await(flush(flushes, memtable));
        assertThat(flushes.gaps()).isEqualTo(1);
        assertThat(held).hasSize(1);
        applyAll(first);

        Memtable next = memtable();
        write(next, first);
        assertThat(first.workNanos()).isLessThanOrEqualTo(TimeUnit.SECONDS.toNanos(1));
        await(flush(flushes, next));
        assertThat(flushes.gaps()).isEqualTo(2);

        holdCommits = false;
        commitHeld(flushes);
        assertThat(first.committedChanges()).isPositive().isEqualTo(first.appliedChanges());
        Memtable last = memtable();
        write(last, first);
        Future<?> waiting = flush(flushes, last);
        awaitLooks();
        assertThat(waiting.isDone()).isFalse();
        applyAll(first);
        await(waiting);
        assertThat(flushes.gaps()).isEqualTo(2);
    }

    /** A second flush stops waiting for a shard that had recovered: the next one waits only after a commit. */
    @Test
    public void testSecondExpiry() throws Exception
    {
        TableFlushes flushes = flushes(1);
        for (int gaps = 1; gaps <= 3; gaps += 2)
        {
            Memtable memtable = memtable();
            write(memtable, first);
            Future<?> flush = flush(flushes, memtable);
            awaitLooks();
            assertThat(flush.isDone()).isFalse();
            holdCommits = true;
            clock.addAndGet(TOTAL);
            await(flush);
            assertThat(flushes.gaps()).isEqualTo(gaps);
            applyAll(first);

            Memtable next = memtable();
            write(next, first);
            await(flush(flushes, next));
            assertThat(flushes.gaps()).isEqualTo(gaps + 1);
            applyAll(first);
            holdCommits = false;
            commitHeld(flushes);
        }
    }

    /**
     * A shard with little to apply, whose commits take longer than a flush waits, holds one flush: the next ones leave
     * it out at once, until it has committed in time again.
     */
    @Test
    public void testSlowCommitsHoldOneFlush() throws Exception
    {
        TableFlushes flushes = flushes(1);
        for (int i = 1; i <= 4; i++)
        {
            Memtable memtable = memtable();
            write(memtable, first);
            holdCommits = true;
            Future<?> flush = flush(flushes, memtable);
            if (i == 1)
            {
                awaitLooks();
                applyAll(first);
                awaitLooks();
                assertThat(flush.isDone()).isFalse();
                clock.addAndGet(TOTAL);
            }
            await(flush);
            assertThat(flushes.gaps()).isEqualTo(i);
            applyAll(first);
            if (i > 1 && i < 4)
                clock.addAndGet(TOTAL);
            holdCommits = false;
            commitHeld(flushes);
        }
        // the last commit took no time
        Memtable last = memtable();
        write(last, first);
        Future<?> waiting = flush(flushes, last);
        awaitLooks();
        assertThat(waiting.isDone()).isFalse();
        applyAll(first);
        await(waiting);
        assertThat(flushes.gaps()).isEqualTo(4);
        assertThat(fixture.table.droppedEntries()).isZero();
    }

    /** Runs the commits held so far, and waits for those that they start. */
    private void commitHeld(TableFlushes flushes)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> {
            runHeld();
            return flushes.committing() == 0;
        });
    }

    /** The warning gives the reason, and is true of a flush that has waited. */
    @Test
    public void testWarningOfAShardLeftOut() throws Exception
    {
        TableFlushes flushes = flushes(1);
        Memtable memtable = memtable();
        write(memtable, first);
        Logger logger = (Logger) LoggerFactory.getLogger(TableFlushes.class);
        ListAppender<ILoggingEvent> log = new ListAppender<>();
        log.start();
        logger.addAppender(log);
        // the warnings of the other tests do not hold back this one
        NoSpamLogger.unsafeSetClock(() -> nanoTime() + TimeUnit.HOURS.toNanos(1));
        try
        {
            Future<?> flush = flush(flushes, memtable);
            awaitLooks();
            clock.addAndGet(TOTAL);
            await(flush);
        }
        finally
        {
            NoSpamLogger.unsafeSetClock(Clock.Global::nanoTime);
            logger.detachAppender(log);
        }
        assertThat(log.list).hasSize(1);
        assertThat(log.list.get(0).getFormattedMessage())
            .isEqualTo("The flush of " + fixture.table + " goes on without the JSON index shard " + first + ": the " +
                       "wait for it ended: its time ran out. Its sstables, of the epoch " +
                       fixture.table.epochOf(memtable) + ", are recorded to be built for the shard");
    }

    /**
     * Beyond the flush threads that may wait for the whole time, a flush waits a third of the total plus ten seconds.
     */
    @Test
    public void testShortWaitBeyondTheLongWaits() throws Exception
    {
        TableFlushes flushes = flushes(1);
        Memtable longer = memtable();
        Memtable shorter = memtable();
        write(longer, first);
        Future<?> waitingLong = flush(flushes, longer);
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> flushes.budgetOf(longer) != null);
        write(shorter, second);
        Future<?> waitingShort = flush(flushes, shorter);
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> flushes.budgetOf(shorter) != null);
        assertThat(flushes.budgetOf(longer).isLongWait()).isTrue();
        assertThat(flushes.budgetOf(shorter).isLongWait()).isFalse();

        clock.addAndGet(TOTAL / 3 + FlushBudget.SHORT_WAIT_EXTRA_NANOS);
        await(waitingShort);
        // the later flush waits for the entries of the earlier memtable too
        assertThat(toBuild.get(second)).containsExactly(fixture.table.epochOf(shorter));
        assertThat(toBuild.get(first)).containsExactly(fixture.table.epochOf(shorter));
        awaitLooks();
        assertThat(waitingLong.isDone()).isFalse();
        clock.addAndGet(TOTAL);
        await(waitingLong);
        assertThat(toBuild.get(first)).contains(fixture.table.epochOf(longer));
        assertThat(flushes.gaps()).isEqualTo(3);

        // the permit is back
        applyAll(first);
        applyAll(second);
        Memtable again = memtable();
        await(flush(flushes, again));
        assertThat(flushes.budgetOf(again).isLongWait()).isTrue();
    }

    /**
     * Writes parked for memtable space for half a second without interruption end the wait, once the sstable writers
     * of the flush have finished.
     */
    @Test
    public void testParkedWritesEndTheWait() throws Exception
    {
        TableFlushes flushes = flushes(1);
        Memtable memtable = memtable();
        write(memtable, first);
        AtomicBoolean written = new AtomicBoolean();
        Future<?> flush = flush(flushes, memtable, written::get);
        awaitLooks();

        blocked.set(true);
        awaitLooks();
        blocked.set(false);
        awaitLooks();
        clock.addAndGet(NodeFlushes.PARKED_NANOS);
        blocked.set(true);
        // parked again just now
        awaitLooks();
        written.set(true);
        awaitLooks();
        assertThat(flush.isDone()).isFalse();

        written.set(false);
        clock.addAndGet(NodeFlushes.PARKED_NANOS);
        awaitLooks();
        assertThat(flush.isDone()).isFalse();
        written.set(true);
        await(flush);
        assertThat(toBuild.get(first)).containsExactly(fixture.table.epochOf(memtable));
    }

    /**
     * During commit log replay parked writes do not end the wait.
     */
    @Test
    public void testParkedWritesDuringReplay() throws Exception
    {
        TableFlushes flushes = flushes(1);
        replay.set(true);
        blocked.set(true);
        Memtable memtable = memtable();
        write(memtable, first);
        Future<?> flush = flush(flushes, memtable);
        awaitLooks();
        clock.addAndGet(TimeUnit.SECONDS.toNanos(1));
        awaitLooks();
        assertThat(flush.isDone()).isFalse();
        clock.addAndGet(TOTAL);
        await(flush);
        assertThat(flushes.gaps()).isEqualTo(1);
    }

    /**
     * A shard whose data directory stalls is not waited for any more, nor by the next flush; its commit goes on.
     */
    @Test
    public void testStalledDirectoryIsNotWaitedFor() throws Exception
    {
        TableFlushes flushes = flushes(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch committing = new CountDownLatch(1);
        fixture.shards.get(0).commitHook = () -> {
            committing.countDown();
            release.await();
        };
        Memtable memtable = memtable();
        write(memtable, first);
        applyAll(first);
        Future<?> flush = flush(flushes, memtable);
        committing.await();
        Path data = fixture.shards.get(0).dataDirectory;
        stall(data);
        await(flush);
        assertThat(first.hasGap(fixture.table.epochOf(memtable))).isTrue();

        Memtable next = memtable();
        write(next, first);
        await(flush(flushes, next));
        assertThat(first.hasGap(fixture.table.epochOf(next))).isTrue();
        assertThat(flushes.gaps()).isEqualTo(2);

        release.countDown();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> first.committedChanges() == 1);
        tickPool(10);
        assertThat(fixture.pool.isStalled(data)).isFalse();
    }

    /**
     * A commit that computes without an I/O call, as when it resolves the documents replaced, does not stall its data
     * directory, however long it takes: the flush waits for it, and the shard has no gap.
     */
    @Test
    public void testFlushWaitsForACommitThatComputes() throws Exception
    {
        TableFlushes flushes = flushes(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch committing = new CountDownLatch(1);
        fixture.shards.get(0).commitHook = () -> {
            committing.countDown();
            release.await();
        };
        AtomicLong used = new AtomicLong();
        fixture.cpuTime = thread -> used.addAndGet(IndexerPool.MIN_CPU_NANOS);
        Memtable memtable = memtable();
        write(memtable, first);
        applyAll(first);
        Future<?> flush = flush(flushes, memtable);
        committing.await();
        tickPool(15);
        assertThat(fixture.pool.isStalled(fixture.shards.get(0).dataDirectory)).isFalse();
        assertThat(flush.isDone()).isFalse();

        release.countDown();
        await(flush);
        assertThat(first.hasGap(fixture.table.epochOf(memtable))).isFalse();
        assertThat(flushes.gaps()).isZero();
    }

    private void stall(Path dataDirectory)
    {
        tickPool(10);
        assertThat(fixture.pool.isStalled(dataDirectory)).isTrue();
    }

    private long poolTime = 1;

    private void tickPool(int ticks)
    {
        for (int i = 0; i < ticks; i++)
        {
            poolTime += IndexerPool.TICK_NANOS * 2;
            fixture.pool.tick(poolTime);
        }
    }

    /**
     * A commit that fails fails its shard; the flush ends and does not throw.
     */
    @Test
    public void testFailedCommitFailsTheShard() throws Exception
    {
        TableFlushes flushes = flushes(1);
        fixture.shards.get(0).commitHook = () -> {
            throw new IOException("test");
        };
        Memtable memtable = memtable();
        write(memtable, first);
        applyAll(first);
        await(flush(flushes, memtable));
        assertThat(first.hasFailed()).isTrue();
        assertThat(flushes.failedCommits()).isEqualTo(1);
        assertThat(flushes.gaps()).isZero();
        assertThat(fixture.table.metrics().shardCommitTime.getCount()).isEqualTo(1);
    }

    /**
     * A commit asked for while one runs runs once more after it; one commit at a time.
     */
    @Test
    public void testCommitsOfAShardRunOneAtATime() throws Exception
    {
        TableFlushes flushes = flushes(2);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch committing = new CountDownLatch(1);
        AtomicInteger commitCalls = new AtomicInteger();
        fixture.shards.get(0).commitHook = () -> {
            if (commitCalls.incrementAndGet() == 1)
            {
                committing.countDown();
                release.await();
            }
        };
        Memtable memtable = memtable();
        write(memtable, first);
        applyAll(first);
        Future<?> flush = flush(flushes, memtable);
        committing.await();

        Memtable next = memtable();
        write(next, first);
        applyAll(first);
        Future<?> nextFlush = flush(flushes, next);
        awaitLooks();
        assertThat(commitCalls.get()).isEqualTo(1);
        release.countDown();
        await(flush);
        await(nextFlush);
        assertThat(first.committedChanges()).isEqualTo(2);
        assertThat(commitCalls.get()).isEqualTo(2);
        assertThat(flushes.close(1, TimeUnit.MINUTES)).isTrue();
    }

    /**
     * A commit executor that takes nothing more leaves the shard not done, and nothing counted as running.
     */
    @Test
    public void testRejectedCommit() throws Exception
    {
        TableFlushes flushes = flushes(1);
        rejectCommits = true;
        Memtable memtable = memtable();
        write(memtable, first);
        applyAll(first);
        Future<?> flush = flush(flushes, memtable);
        awaitLooks();
        clock.addAndGet(TOTAL);
        await(flush);
        assertThat(toBuild.get(first)).containsExactly(fixture.table.epochOf(memtable));
        assertThat(flushes.close(0, TimeUnit.NANOSECONDS)).isTrue();
    }

    /**
     * The close stops a waiting flush without a gap, starts no commit, and waits for the commit that runs.
     */
    @Test
    public void testCloseEndsTheWaitAndWaitsForTheCommits() throws Exception
    {
        TableFlushes flushes = flushes(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch committing = new CountDownLatch(1);
        fixture.shards.get(1).commitHook = () -> {
            committing.countDown();
            release.await();
        };
        Memtable memtable = memtable();
        write(memtable, first);
        write(memtable, second);
        applyAll(second);
        Future<?> flush = flush(flushes, memtable);
        committing.await();

        assertThat(flushes.close(10, TimeUnit.MILLISECONDS)).isFalse();
        await(flush);
        assertThat(flushes.gaps()).isZero();
        applyAll(first);
        assertThat(first.committedChanges()).isZero();

        Future<Boolean> closed = flushThreads.submit(() -> flushes.close(1, TimeUnit.MINUTES));
        release.countDown();
        assertThat(closed.get(1, TimeUnit.MINUTES)).isTrue();
    }

    /**
     * An interrupt ends the wait, and stays set.
     */
    @Test
    public void testInterruptEndsTheWait() throws Exception
    {
        TableFlushes flushes = flushes(1);
        Memtable memtable = memtable();
        write(memtable, first);
        Callable<?> task = flushes.task(memtable, () -> true);
        Future<Boolean> interrupted = flushThreads.submit(() -> {
            Thread.currentThread().interrupt();
            task.call();
            return Thread.interrupted();
        });
        assertThat(interrupted.get(1, TimeUnit.MINUTES)).isTrue();
        assertThat(toBuild.get(first)).containsExactly(fixture.table.epochOf(memtable));
    }

    /**
     * The end of an epoch forgets its budget and its gaps.
     */
    @Test
    public void testEndOfTheEpoch() throws Exception
    {
        TableFlushes flushes = flushes(1);
        Memtable memtable = memtable();
        long epoch = fixture.table.epochOf(memtable);
        write(memtable, first);
        Future<?> flush = flush(flushes, memtable);
        awaitLooks();
        clock.addAndGet(TOTAL);
        await(flush);
        first.gap(epoch);
        assertThat(first.hasGap(epoch)).isTrue();
        assertThat(flushes.keptBudgets()).isEqualTo(1);

        flushes.epochEnded(epoch);
        assertThat(first.hasGap(epoch)).isFalse();
        assertThat(flushes.budgetOf(memtable)).isNull();
        assertThat(flushes.keptBudgets()).isZero();
    }

    /**
     * A commit asked for while the previous commit of the shard ends is not lost: once no commit runs, the shard has
     * committed every change applied before the request. The test holds the lock of the flushes while the commit
     * writes, so that the end of the commit and the request contend for it, many times.
     */
    @Test
    public void testCommitRequestedWhileOneEndsIsNotLost() throws Exception
    {
        TableFlushes flushes = flushes(1);
        Memtable memtable = memtable();
        for (int iteration = 0; iteration < REQUESTS; iteration++)
        {
            CountDownLatch committing = new CountDownLatch(1);
            CountDownLatch applied = new CountDownLatch(1);
            AtomicReference<Thread> commitThread = new AtomicReference<>();
            fixture.shards.get(0).commitHook = () -> {
                commitThread.set(Thread.currentThread());
                committing.countDown();
                applied.await();
            };
            write(memtable, first);
            applyAll(first);
            flushes.requestCommit(first);
            committing.await();
            fixture.shards.get(0).commitHook = () -> {};
            // a change that the running commit does not hold
            write(memtable, first);
            applyAll(first);
            long target = first.appliedChanges();
            long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
            synchronized (flushes)
            {
                applied.countDown();
                // the commit has written and waits for the lock
                while (commitThread.get().getState() != Thread.State.BLOCKED)
                {
                    assertThat(System.nanoTime()).isLessThan(deadline);
                    Thread.onSpinWait();
                }
            }
            flushes.requestCommit(first);

            while (flushes.committing() > 0)
            {
                assertThat(System.nanoTime()).isLessThan(deadline);
                Thread.onSpinWait();
            }
            assertThat(first.committedChanges()).as("iteration %s", iteration).isGreaterThanOrEqualTo(target);
        }
    }

    /**
     * A flush whose wait fails before it looked at every shard gives a gap to each shard that is not done, those it
     * did not look at yet included, and does not throw.
     */
    @Test
    public void testFailedWaitGivesEveryShardNotDoneAGap() throws Exception
    {
        IndexerPool pool = spy(fixture.pool);
        doThrow(new IllegalStateException("test")).when(pool).isStalled(fixture.shards.get(0).dataDirectory);
        TableFlushes flushes = flushes(1, pool);
        Memtable memtable = memtable();
        long epoch = fixture.table.epochOf(memtable);
        write(memtable, first);
        write(memtable, second);

        await(flush(flushes, memtable));
        assertThat(first.hasGap(epoch)).isTrue();
        assertThat(second.hasGap(epoch)).isTrue();
        assertThat(flushes.gaps()).isEqualTo(2);
        assertThat(fixture.table.droppedByGaps()).isEqualTo(2);
        assertThat(first.hasFailed()).isFalse();
        assertThat(second.hasFailed()).isFalse();
    }

    /**
     * A flush that fails before it knows the epoch of its memtable fails every shard: nothing else covers the writes of
     * the memtable they hold. It does not throw.
     */
    @Test
    public void testFlushWithoutAnEpochFailsTheShards() throws Exception
    {
        TableFlushes flushes = flushes(1);
        Memtable memtable = mock(Memtable.class);
        failMemtables = true;

        await(flush(flushes, memtable));
        assertThat(first.hasFailed()).isTrue();
        assertThat(second.hasFailed()).isTrue();
        assertThat(flushes.gaps()).isZero();
    }

    /**
     * A commit that runs when the wait for the shard ends does not end its expiry, even when it commits: the commit
     * that the end of the wait asks for, which runs after it, does. The next flushes then wait for the shard again.
     */
    @Test
    public void testOnlyALaterCommitEndsTheExpiry() throws Exception
    {
        TableFlushes flushes = flushes(1);
        CountDownLatch firstCommitting = new CountDownLatch(1);
        CountDownLatch firstRelease = new CountDownLatch(1);
        CountDownLatch secondCommitting = new CountDownLatch(1);
        CountDownLatch secondRelease = new CountDownLatch(1);
        AtomicInteger commitCalls = new AtomicInteger();
        fixture.shards.get(0).commitHook = () -> {
            int call = commitCalls.incrementAndGet();
            if (call == 1)
            {
                firstCommitting.countDown();
                firstRelease.await();
            }
            else if (call == 2)
            {
                secondCommitting.countDown();
                secondRelease.await();
            }
        };
        Memtable memtable = memtable();
        write(memtable, first);
        applyAll(first);
        Future<?> flush = flush(flushes, memtable);
        firstCommitting.await();
        clock.addAndGet(TOTAL);
        await(flush);
        assertThat(flushes.gaps()).isEqualTo(1);
        // a change that the running commit does not hold
        Memtable next = memtable();
        write(next, first);
        applyAll(first);
        firstRelease.countDown();
        secondCommitting.await();

        // only the commit that ran at the end of the wait has ended: not waited for
        await(flush(flushes, next));
        assertThat(flushes.gaps()).isEqualTo(2);
        assertThat(toBuild.get(first)).contains(fixture.table.epochOf(next));

        secondRelease.countDown();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> flushes.committing() == 0);
        assertThat(first.committedChanges()).isEqualTo(2);
        Memtable third = memtable();
        write(third, first);
        Future<?> waiting = flush(flushes, third);
        awaitLooks();
        assertThat(waiting.isDone()).isFalse();
        applyAll(first);
        await(waiting);
        assertThat(flushes.gaps()).isEqualTo(2);
        assertThat(first.committedChanges()).isEqualTo(3);
    }

    /**
     * A commit slower than the wait for its shard is left out by its flush and by the next one, which cannot expect a
     * faster one: the commit that the next one asks for is in time, and the flush after it waits for the shard.
     */
    @Test
    public void testFlushAfterASlowCommitWaits() throws Exception
    {
        TableFlushes flushes = flushes(1);
        CountDownLatch committing = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger commitCalls = new AtomicInteger();
        fixture.shards.get(0).commitHook = () -> {
            if (commitCalls.incrementAndGet() == 1)
            {
                committing.countDown();
                release.await();
            }
        };
        Memtable memtable = memtable();
        write(memtable, first);
        applyAll(first);
        Future<?> flush = flush(flushes, memtable);
        committing.await();
        clock.addAndGet(TOTAL);
        await(flush);
        assertThat(flushes.gaps()).isEqualTo(1);
        release.countDown();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> flushes.committing() == 0);

        // a shard with nothing left to commit has no commit to wait for
        await(flush(flushes, memtable()));
        assertThat(flushes.gaps()).isEqualTo(1);

        Memtable next = memtable();
        write(next, first);
        applyAll(first);
        await(flush(flushes, next));
        assertThat(flushes.gaps()).isEqualTo(2);
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> flushes.committing() == 0);
        assertThat(first.committedChanges()).isEqualTo(2);

        Memtable last = memtable();
        write(last, first);
        Future<?> waiting = flush(flushes, last);
        awaitLooks();
        assertThat(waiting.isDone()).isFalse();
        applyAll(first);
        await(waiting);
        assertThat(flushes.gaps()).isEqualTo(2);
        assertThat(toBuild.get(first)).containsExactly(fixture.table.epochOf(memtable), fixture.table.epochOf(next));
        assertThat(fixture.table.droppedEntries()).isZero();
    }

    /**
     * A commit that has nothing to write is no progress of its data directory: it does not end a stall that another
     * commit there causes.
     */
    @Test
    public void testCommitWithNothingToWriteDoesNotEndAStall() throws Exception
    {
        fixture.close();
        fixture = new QueueFixture(folder.getRoot().toPath().resolve("one"), 2, 1L << 30, Long.MAX_VALUE, 2);
        fixture.addShard("data1", ShardRole.SERVING, 10);
        fixture.addShard("data1", ShardRole.SERVING, 10);
        fixture.memtables = this::listMemtables;
        fixture.open();
        first = fixture.shards.get(0).queue;
        second = fixture.shards.get(1).queue;
        TableFlushes flushes = flushes(1);
        CountDownLatch committing = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        fixture.shards.get(0).commitHook = () -> {
            committing.countDown();
            release.await();
        };
        AtomicInteger secondCommits = new AtomicInteger();
        fixture.shards.get(1).commitHook = secondCommits::incrementAndGet;
        Memtable memtable = memtable();
        write(memtable, first);
        applyAll(first);
        flushes.requestCommit(first);
        committing.await();
        Path data = fixture.shards.get(0).dataDirectory;
        stall(data);

        flushes.requestCommit(second);
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> flushes.committing() == 1);
        // a tick that saw progress would end the stall
        tickPool(1);
        assertThat(fixture.pool.isStalled(data)).isTrue();
        assertThat(secondCommits.get()).isZero();

        release.countDown();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> flushes.committing() == 0);
        tickPool(10);
        assertThat(fixture.pool.isStalled(data)).isFalse();
    }

    @Test
    public void testWarningOfOneFlushWriter()
    {
        assertThat(NodeFlushes.warnOfFlushWriters(1)).isTrue();
        assertThat(NodeFlushes.warnOfFlushWriters(2)).isFalse();
    }

    /** A record that the test syncs. */
    private static final class TestRecord implements TableFlushes.FlushRecord
    {
        volatile boolean syncedByOne;
        volatile boolean synced;
        volatile boolean expected = true;

        @Override
        public boolean isSynced(boolean byOne)
        {
            return synced || byOne && syncedByOne;
        }

        @Override
        public boolean isExpected()
        {
            return expected;
        }
    }

    private Future<Boolean> awaitRecord(TableFlushes flushes, TestRecord record)
    {
        return flushThreads.submit(() -> flushes.awaitRecord(record));
    }

    /**
     * The flush waits for its record until every copy has synced it, or until the end of the time
     * for records, however much its shards left of its budget.
     */
    @Test
    public void testFlushWaitsForItsRecord() throws Exception
    {
        TableFlushes flushes = flushes(1);
        Memtable memtable = memtable();
        await(flush(flushes, memtable));
        TestRecord record = new TestRecord();
        record.syncedByOne = true;
        Future<Boolean> wait = awaitRecord(flushes, record);
        awaitLooks();
        assertThat(wait.isDone()).isFalse();
        record.synced = true;
        assertThat(wait.get(1, TimeUnit.MINUTES)).isTrue();

        Future<Boolean> expired = awaitRecord(flushes, new TestRecord());
        awaitLooks();
        clock.addAndGet(FlushBudget.RECORD_NANOS - 1);
        awaitLooks();
        assertThat(expired.isDone()).isFalse();
        clock.incrementAndGet();
        assertThat(expired.get(1, TimeUnit.MINUTES)).isFalse();
    }

    /**
     * A flush whose sstables took longer than its budget gives its record the time that is kept for it.
     */
    @Test
    public void testRecordHasItsTimeAfterALongWrite() throws Exception
    {
        TableFlushes flushes = flushes(1);
        Memtable memtable = memtable();
        await(flush(flushes, memtable));
        clock.addAndGet(10 * TOTAL);
        Future<Boolean> wait = awaitRecord(flushes, new TestRecord());
        awaitLooks();
        clock.addAndGet(FlushBudget.RECORD_NANOS - 1);
        awaitLooks();
        assertThat(wait.isDone()).isFalse();
        clock.incrementAndGet();
        assertThat(wait.get(1, TimeUnit.MINUTES)).isFalse();
    }

    /**
     * Once a write is parked, whenever that is, the record has one second more, and none once a copy has synced it.
     */
    @Test
    public void testParkedWriteCutsTheWaitForTheRecord() throws Exception
    {
        TableFlushes flushes = flushes(1);
        Memtable memtable = memtable();
        await(flush(flushes, memtable));
        Future<Boolean> wait = awaitRecord(flushes, new TestRecord());
        awaitLooks();
        clock.addAndGet(TimeUnit.SECONDS.toNanos(3));
        blocked.set(true);
        awaitLooks();
        // the write goes on: the end that it set stays
        blocked.set(false);
        clock.addAndGet(FlushBudget.PARKED_RECORD_NANOS - 1);
        awaitLooks();
        assertThat(wait.isDone()).isFalse();
        clock.incrementAndGet();
        assertThat(wait.get(1, TimeUnit.MINUTES)).isFalse();

        blocked.set(true);
        TestRecord record = new TestRecord();
        Future<Boolean> one = awaitRecord(flushes, record);
        awaitLooks();
        assertThat(one.isDone()).isFalse();
        record.syncedByOne = true;
        assertThat(one.get(1, TimeUnit.MINUTES)).isFalse();

        // no client waits during the replay
        replay.set(true);
        Future<Boolean> replayed = awaitRecord(flushes, record);
        awaitLooks();
        clock.addAndGet(FlushBudget.PARKED_RECORD_NANOS);
        awaitLooks();
        assertThat(replayed.isDone()).isFalse();
        record.synced = true;
        assertThat(replayed.get(1, TimeUnit.MINUTES)).isTrue();
    }

    /**
     * Nobody waits for a record that no disk takes, nor once the shards close.
     */
    @Test
    public void testRecordThatIsNotExpectedIsNotAwaited() throws Exception
    {
        TableFlushes flushes = flushes(1);
        Memtable memtable = memtable();
        await(flush(flushes, memtable));
        TestRecord record = new TestRecord();
        Future<Boolean> wait = awaitRecord(flushes, record);
        awaitLooks();
        record.expected = false;
        assertThat(wait.get(1, TimeUnit.MINUTES)).isFalse();

        Future<Boolean> closed = awaitRecord(flushes, new TestRecord());
        awaitLooks();
        flushes.close(0, TimeUnit.NANOSECONDS);
        assertThat(closed.get(1, TimeUnit.MINUTES)).isFalse();
    }
}
