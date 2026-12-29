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
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ScheduledExecutorPlus;
import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.index.IndexOverloadedException;
import org.apache.cassandra.index.json.engine.EngineFailedException;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.FutureCombiner;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * Refreshes the open shards of the node, so that what the indexer threads applied becomes visible to the readers
 * acquired afterwards, and asks for the merges of the shards that count as full.
 * <p>
 * One scheduler serves the node; its timer ticks every {@code refresh_interval_ms}. At a tick, a shard is due:
 * <ul>
 * <li>when the keys of its version map take their share of {@code version_map_space}, or the changes that its engine
 * keeps in memory a quarter of its share of {@code indexing_buffer_space}, read again at every tick;</li>
 * <li>unless it is being built, when it has changes not refreshed: since the last tick that refreshed it, at least
 * {@code refresh_min_bytes} of them after {@code refresh_interval_ms}, any after {@code refresh_max_interval_ms};</li>
 * <li>{@code refresh_max_interval_ms} after that tick, when a merge has ended since: until the shard is refreshed, its
 * reader holds the files and the heap of the segments that were merged.</li>
 * </ul>
 * The refreshes that an indexer thread makes for the version map, and those that a wake makes for the reads that wait,
 * do not count as the last one here: they would make the next tick skip what was written after them.
 * <p>
 * A shard that has applied nothing since its last refresh moves its visibility watermark without a refresh, at every
 * tick (see {@link ShardQueue#visibleBefore}). A shard that counts as full and has no merge submitted or running is
 * asked for its merges, without a write.
 * <p>
 * The work of a tick runs on the executor of the scheduler, never on an indexer thread, a write thread or the thread of
 * the timer, and <b>one shard at a time per data directory</b>: the shards of a directory that the tick finds due run
 * one after the other, those over their memory first, then those whose last refresh is the oldest; the shards of a
 * directory whose work still runs are skipped until a later tick. A refresh on a stuck disk therefore holds one thread,
 * and the shards of the other directories go on. It is logged at a limited rate once it has run for 10 seconds, and
 * counts as work in its directory for the detector of stalls of the {@link IndexerPool}. A slow refresh is not started
 * again before it ends: ticks do not pile up.
 * <p>
 * A read can wait until the shards that it reads show the writes queued to them before it (see
 * {@link Refreshes#awaitVisible}). It wakes the scheduler for its table {@code refresh_wait_delay_ms} later: the shards
 * waited for whose entries are applied are refreshed then, whatever they have pending, and all the reads that wait share
 * that refresh. A shard is refreshed for the reads that wait at most once per delay. While they are not visible, the
 * table is woken again after the same delay; a shard whose merge backlog is over its limit is left to the ticks, which
 * refresh the shards waited for too. The waits end after a refresh, at a wake or at a tick, and fail once the node
 * stops.
 * <p>
 * A refresh or a merge request that fails is counted and logged at a limited rate, and the shard is due again at a
 * later tick. Nothing that a shard or a table throws stops the others. When the engine has failed, in a refresh or in
 * anything else such as a merge, which every tick checks, the queue of the shard takes no entry any more and the shard
 * is left alone. An error of the disk goes to the disk failure policy, as for a batch of the indexer threads.
 * <p>
 * Before it looks at the shards of a table, a tick checks whether a shard of the table has failed or a write of the
 * table was dropped without being indexed, and tells the table once: what a refresh makes visible afterwards misses
 * documents.
 * <p>
 * Thread-safe; the ticks run one at a time.
 */
public final class RefreshScheduler
{
    private static final Logger logger = LoggerFactory.getLogger(RefreshScheduler.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);
    private static final String SLOW_WARNING =
        "The refresh of the JSON index shard {} has run for {} seconds: nothing else is refreshed in the data " +
        "directory {} meanwhile, and what was written to its shards since is not visible to searches";

    /** The time after which the work of one shard is logged at each tick, at a limited rate. */
    @VisibleForTesting
    static final long SLOW_NANOS = TimeUnit.SECONDS.toNanos(10);

    /**
     * The least time between a wake and the next one for the same reads, when {@code refresh_wait_delay_ms} is lower:
     * what they wait for is not applied yet, or the work of its data directory runs.
     */
    @VisibleForTesting
    static final long MIN_RETRY_NANOS = TimeUnit.MILLISECONDS.toNanos(10);

    private static volatile RefreshScheduler node;
    /** Runs the refreshes of the node. Guarded by the class. */
    @Nullable
    private static ExecutorService nodeExecutor;

    private final LongSupplier clock;
    private final Settings settings;
    private final Executor executor;
    private final Timer timer;
    private final Predicate<ShardQueue> countsAsFull;
    private final List<Refreshes> tables = new CopyOnWriteArrayList<>();
    /** The data directories whose work runs. */
    private final Map<Path, Round> busyDirectories = new ConcurrentHashMap<>();
    private final LongAdder failures = new LongAdder();
    /** The reads that wait, of all the tables. */
    private final AtomicInteger waiting = new AtomicInteger();
    /** The number of the last tick that was scheduled: one scheduled before it does nothing. */
    private final AtomicLong lastTick = new AtomicLong();
    /** After which that tick runs. */
    private volatile long tickDelayNanos;

    /** The settings of the refreshes, asked at every tick. */
    @VisibleForTesting
    public interface Settings
    {
        /** @return {@code refresh_interval_ms}, in nanoseconds */
        long intervalNanos();

        /** @return {@code refresh_max_interval_ms}, in nanoseconds */
        long maxIntervalNanos();

        /** @return {@code refresh_min_bytes} */
        long minBytes();

        /** @return {@code refresh_wait_delay_ms}, in nanoseconds */
        long waitDelayNanos();

        /** @return {@code refresh_wait_max_requests} */
        int maxWaits();

        /** @return whether the node stops: no read waits any more */
        boolean isStopping();
    }

    /**
     * A scheduler for which a shard counts as full when its merge backlog says so.
     */
    @VisibleForTesting
    RefreshScheduler(LongSupplier clock, Settings settings, Executor executor, Timer timer)
    {
        this(clock, settings, executor, timer, ShardQueue::isBacklogFull);
    }

    /**
     * @param clock in nanoseconds, which decides when a shard is due
     * @param settings of the refreshes
     * @param executor where the work of the shards runs
     * @param timer of the ticks and of the wakes
     * @param countsAsFull whether a shard counts as full, asked at every tick
     */
    @VisibleForTesting
    public RefreshScheduler(LongSupplier clock,
                            Settings settings,
                            Executor executor,
                            Timer timer,
                            Predicate<ShardQueue> countsAsFull)
    {
        this.clock = clock;
        this.settings = settings;
        this.executor = executor;
        this.timer = timer;
        this.countsAsFull = countsAsFull;
    }

    /**
     * @return the scheduler of the node, whose timer ticks every {@code refresh_interval_ms} from the first call on,
     * until the timer of the node takes no task any more
     */
    public static RefreshScheduler node()
    {
        if (node == null)
            createNode();
        return node;
    }

    private static synchronized void createNode()
    {
        if (node != null)
            return;
        JsonIndexOptions options = DatabaseDescriptor.getRawConfig().json_index;
        // one shard at a time per data directory, and the failure policies when a refresh is stuck in each of them
        int threads = DatabaseDescriptor.getAllDataFileLocations().length + 1;
        Settings settings = new Settings()
        {
            @Override
            public long intervalNanos()
            {
                return TimeUnit.MILLISECONDS.toNanos(options.refresh_interval_ms);
            }

            @Override
            public long maxIntervalNanos()
            {
                return TimeUnit.MILLISECONDS.toNanos(options.refresh_max_interval_ms);
            }

            @Override
            public long minBytes()
            {
                return options.refresh_min_bytes;
            }

            @Override
            public long waitDelayNanos()
            {
                return TimeUnit.MILLISECONDS.toNanos(options.refresh_wait_delay_ms);
            }

            @Override
            public int maxWaits()
            {
                return options.refresh_wait_max_requests;
            }

            @Override
            public boolean isStopping()
            {
                return StorageService.instance.isShutdown();
            }
        };
        ScheduledExecutorPlus timer = ScheduledExecutors.scheduledTasks;
        nodeExecutor = executorFactory().pooled("JsonIndexRefresh", threads);
        RefreshScheduler scheduler = new RefreshScheduler(() -> nanoTime(), settings, nodeExecutor,
                                                          (task, delay) -> timer.schedule(task, delay, TimeUnit.NANOSECONDS));
        scheduler.scheduleTick();
        node = scheduler;
    }

    /**
     * Stops the threads of the refreshes of the node, once no table is registered: the ticks that follow start nothing.
     * Waits for nothing.
     *
     * @return the executor to wait for
     */
    public static synchronized List<ExecutorService> stopNode()
    {
        if (nodeExecutor == null)
            return List.of();
        nodeExecutor.shutdown();
        return List.of(nodeExecutor);
    }

    /**
     * Makes the timer of the node tick one interval from now, after a change of {@code refresh_interval_ms}: the delay
     * that runs is that of the interval before.
     */
    public static synchronized void intervalChanged()
    {
        if (node != null)
            node.scheduleTick();
    }

    /** Runs a task once after a delay in nanoseconds. */
    @VisibleForTesting
    public interface Timer
    {
        void schedule(Runnable task, long delayNanos);
    }

    /**
     * Schedules the next tick of the timer one interval from now, in place of the one scheduled before, if any. A tick
     * that fails schedules the next one all the same; a timer that takes no task any more, as at the shutdown of the
     * node, ends the ticks.
     */
    @VisibleForTesting
    void scheduleTick()
    {
        long number = lastTick.incrementAndGet();
        long delay = settings.intervalNanos();
        tickDelayNanos = delay;
        try
        {
            timer.schedule(() -> {
                if (number != lastTick.get())
                    return;
                try
                {
                    tick(clock.getAsLong());
                }
                catch (Throwable t)
                {
                    logger.error("A tick of the refreshes of the JSON indexes failed", t);
                    JVMStabilityInspector.inspectThrowable(t);
                }
                finally
                {
                    scheduleTick();
                }
            }, delay);
        }
        catch (RejectedExecutionException e)
        {
            logger.debug("The refreshes of the JSON indexes stop: their timer takes no task", e);
        }
    }

    @VisibleForTesting
    public long tickDelayNanos()
    {
        return tickDelayNanos;
    }

    /**
     * Refreshes the open shards of a table from now on; none is due for its changes before one interval from now.
     *
     * @param table whose queues are open
     * @param bufferShare the share of {@code indexing_buffer_space} of each shard of the table, asked at every tick
     * @param failed told once, with the reason, when a shard of the table has failed or a write of the table was
     * dropped without being indexed; when it throws, it is told again at the next tick
     * @param refusals gives the failure of a read that cannot wait, from the reason
     * @return what stops these refreshes
     */
    public Refreshes register(TableQueues table, LongSupplier bufferShare, Consumer<String> failed,
                              Function<String, RuntimeException> refusals)
    {
        long now = clock.getAsLong();
        List<ShardRefresh> shards = new ArrayList<>();
        for (ShardQueue queue : table.queues())
            shards.add(new ShardRefresh(queue, now));
        Refreshes refreshes = new Refreshes(table, shards, bufferShare, failed, refusals);
        tables.add(refreshes);
        return refreshes;
    }

    /**
     * Starts the work of the shards that are due at this time and are not skipped, one data directory after the other.
     *
     * @param now in the time of the clock of the scheduler
     * @return completed when the work started by this tick has ended, whether it failed or not
     */
    public synchronized Future<?> tick(long now)
    {
        for (Map.Entry<Path, Round> busy : busyDirectories.entrySet())
            busy.getValue().warnWhenSlow(busy.getKey(), now);
        Map<Path, List<Work>> due = new LinkedHashMap<>();
        List<Runnable> inspections = new ArrayList<>();
        for (Refreshes table : tables)
            attempt(table, () -> table.collect(now, due, inspections), inspections);
        return start(due, inspections);
    }

    /**
     * Starts the refreshes of the shards of a table that reads wait for and that are not skipped.
     */
    private synchronized void wake(Refreshes table)
    {
        long now = clock.getAsLong();
        Map<Path, List<Work>> due = new LinkedHashMap<>();
        List<Runnable> inspections = new ArrayList<>();
        attempt(table, () -> table.collectWaitedFor(now, due, inspections), inspections);
        start(due, inspections);
    }

    /** Guarded by this. */
    private Future<?> start(Map<Path, List<Work>> due, List<Runnable> inspections)
    {
        List<Future<?>> started = new ArrayList<>();
        for (Map.Entry<Path, List<Work>> directory : due.entrySet())
        {
            Path path = directory.getKey();
            List<Work> works = directory.getValue();
            Collections.sort(works);
            Round round = new Round(works);
            busyDirectories.put(path, round);
            started.add(start(round.tasks(), () -> busyDirectories.remove(path)));
        }
        // the failure policies may stop the services of the node, which is not for the thread of the timer
        if (!inspections.isEmpty())
            started.add(start(inspections, () -> {}));
        return FutureCombiner.allOf(started);
    }

    /**
     * Looks at a table or a shard: what this throws does not keep the tick from the others.
     */
    private void attempt(Object of, Runnable look, List<Runnable> inspections)
    {
        try
        {
            look.run();
        }
        catch (Throwable t)
        {
            failures.increment();
            noSpamLogger.warn("The refreshes failed for {}; they are tried again at the next tick: {}", of, t);
            inspections.add(() -> JVMStabilityInspector.inspectThrowable(t));
        }
    }

    /**
     * Runs the tasks on the executor, one after the other.
     *
     * @param end called when they have ended, or when the executor refuses them
     */
    private Future<?> start(List<? extends Runnable> tasks, Runnable end)
    {
        AsyncPromise<Void> done = new AsyncPromise<>();
        try
        {
            executor.execute(() -> {
                try
                {
                    runAll(tasks);
                }
                finally
                {
                    end.run();
                    done.trySuccess(null);
                }
            });
        }
        catch (RejectedExecutionException e)
        {
            failures.increment();
            noSpamLogger.warn("The work of the refreshes was refused by its executor: {}", e);
            end.run();
            done.trySuccess(null);
        }
        return done;
    }

    /**
     * Runs every task, also after one that throws, and throws what they threw at the end.
     */
    private static void runAll(List<? extends Runnable> tasks)
    {
        Throwable failure = null;
        for (Runnable task : tasks)
        {
            try
            {
                task.run();
            }
            catch (Throwable t)
            {
                // the JVM may throw the same OutOfMemoryError twice
                if (failure == null)
                    failure = t;
                else if (failure != t)
                    failure.addSuppressed(t);
            }
        }
        Throwables.maybeFail(failure);
    }

    /**
     * @return the refreshes and merge requests that failed since the start, and the ticks that failed for a table or a
     * shard
     */
    public long failures()
    {
        return failures.sum();
    }

    /**
     * @return the reads that wait for a refresh now
     */
    @VisibleForTesting
    public int waits()
    {
        return waiting.get();
    }

    private static IndexOverloadedException refusedAtShutdown()
    {
        return new IndexOverloadedException("The node stops: no read waits for a refresh of a JSON index");
    }

    /**
     * @return the names of the tables whose shards are refreshed
     */
    @VisibleForTesting
    public List<String> tables()
    {
        List<String> names = new ArrayList<>();
        for (Refreshes table : tables)
            names.add(table.table);
        return names;
    }

    /**
     * The only place where the scheduler refreshes a shard: through its queue, the only way a shard behind a queue is
     * refreshed, so that its version map forgets what the reader shows.
     */
    private static void refresh(ShardQueue queue) throws IOException
    {
        queue.refresh();
    }

    private void failed(ShardRefresh shard, String what, Throwable failure)
    {
        if (failure instanceof EngineFailedException)
        {
            if (!engineFailed(shard, failure))
                return;
        }
        else
        {
            failures.increment();
            noSpamLogger.warn("{} of the shard {} failed; it is tried again at a later tick: {}",
                              what, shard.queue, failure);
        }
        inspect(shard.queue, failure);
    }

    /**
     * The queue of a shard whose engine has failed takes no entry any more, and the shard is left alone.
     *
     * @return false when this was done before
     */
    private boolean engineFailed(ShardRefresh shard, Throwable failure)
    {
        if (!shard.engineFailed.compareAndSet(false, true))
            return false;
        failures.increment();
        shard.queue.fail(failure);
        return true;
    }

    private static void inspect(ShardQueue queue, Throwable failure)
    {
        IOException disk = IndexerPool.diskError(failure);
        JVMStabilityInspector.inspectThrowable(disk == null ? failure : new FSWriteError(disk, queue.shardDirectory()));
    }

    /**
     * A shard and when its last refresh by a tick started.
     */
    private static final class ShardRefresh
    {
        final ShardQueue queue;
        /** Guarded by the scheduler. */
        long lastRefreshNanos;
        /** Whether it was refreshed for the reads that wait, at {@link #lastWaitRefreshNanos}. Guarded by the scheduler. */
        boolean refreshedForWaits;
        long lastWaitRefreshNanos;
        final AtomicBoolean engineFailed = new AtomicBoolean();

        ShardRefresh(ShardQueue queue, long lastRefreshNanos)
        {
            this.queue = queue;
            this.lastRefreshNanos = lastRefreshNanos;
        }

        void refreshesForWaitsAt(long now)
        {
            refreshedForWaits = true;
            lastWaitRefreshNanos = now;
        }
    }

    /**
     * A read that waits until its shards show the writes queued to them before it.
     */
    private static final class VisibilityWait
    {
        final List<ShardQueue> shards;
        final long startNanos = nanoTime();
        /** The writes queued before it are waited for. In the time of the watermarks. */
        final long sinceNanos;
        /** The deadline of the read. */
        final long deadlineNanos;
        final AsyncPromise<Void> visible = new AsyncPromise<>();

        VisibilityWait(List<ShardQueue> shards, long sinceNanos, long deadlineNanos)
        {
            this.shards = shards;
            this.sinceNanos = sinceNanos;
            this.deadlineNanos = deadlineNanos;
        }

        boolean isOver()
        {
            for (ShardQueue shard : shards)
            {
                if (!isVisible(shard, sinceNanos))
                    return false;
            }
            return true;
        }

        /**
         * A write queued at the time of the watermark may not be visible yet. True also when the shard dropped a
         * write queued before: the caller looks for the failure of the table afterwards.
         */
        static boolean isVisible(ShardQueue shard, long sinceNanos)
        {
            if (shard.visibleBefore() - sinceNanos > 0)
                return true;
            shard.advanceIdleWatermark();
            return shard.visibleBefore() - sinceNanos > 0;
        }
    }

    /**
     * The works of a data directory that a tick started, one after the other.
     */
    private final class Round
    {
        private final List<Work> works;
        /** The shard whose work runs, null when none does. */
        @Nullable
        private volatile ShardQueue running;
        /** When this work started. Written before {@link #running}. */
        private volatile long startedNanos;

        Round(List<Work> works)
        {
            this.works = works;
        }

        List<Runnable> tasks()
        {
            List<Runnable> tasks = new ArrayList<>(works.size());
            for (Work work : works)
                tasks.add(() -> run(work));
            return tasks;
        }

        private void run(Work work)
        {
            startedNanos = clock.getAsLong();
            running = work.shard.queue;
            try
            {
                work.run();
            }
            finally
            {
                running = null;
            }
        }

        void warnWhenSlow(Path directory, long now)
        {
            ShardQueue queue = running;
            long elapsed = now - startedNanos;
            if (queue != null && elapsed > SLOW_NANOS)
                noSpamLogger.getStatement("slow " + directory, SLOW_WARNING)
                            .warn(queue, TimeUnit.NANOSECONDS.toSeconds(elapsed), directory);
        }
    }

    /**
     * What a tick found due for a shard. The first in the order are the refreshes for memory, then the other ones by
     * the time since the last refresh of the shard, the longest first, then the requests for merges alone.
     */
    private final class Work implements Runnable, Comparable<Work>
    {
        final Refreshes table;
        final ShardRefresh shard;
        final boolean refresh;
        final boolean merge;
        private final long urgency;

        /**
         * @param overMemory whether the refresh is for the memory of the shard
         * @param sinceNanos the time since the last refresh of the shard
         */
        Work(Refreshes table, ShardRefresh shard, boolean refresh, boolean merge, boolean overMemory, long sinceNanos)
        {
            this.urgency = overMemory ? Long.MAX_VALUE : refresh ? sinceNanos : -1;
            this.table = table;
            this.shard = shard;
            this.refresh = refresh;
            this.merge = merge;
        }

        @Override
        public int compareTo(Work other)
        {
            return Long.compare(other.urgency, urgency);
        }

        @Override
        public void run()
        {
            // a table closed since the tick waits for no work that has not started
            if (shard.engineFailed.get() || !table.begin())
                return;
            try
            {
                if (refresh)
                {
                    try
                    {
                        refresh(shard.queue);
                    }
                    catch (Throwable t)
                    {
                        failed(shard, "A refresh", t);
                    }
                    table.endWaits();
                }
                if (merge && !shard.engineFailed.get())
                {
                    try
                    {
                        shard.queue.maybeMerge();
                    }
                    catch (Throwable t)
                    {
                        failed(shard, "A request for the merges", t);
                    }
                }
            }
            finally
            {
                table.ended();
            }
        }
    }

    /**
     * The refreshes of the shards of one table.
     */
    public final class Refreshes
    {
        private final TableQueues queues;
        private final String table;
        private final List<ShardRefresh> shards;
        private final LongSupplier bufferShare;
        private final Consumer<String> failed;
        private final Function<String, RuntimeException> refusals;
        /** Guarded by this. */
        private boolean closed;
        /** The works of shards of the table that have started and not ended. Guarded by this. */
        private int running;
        /** The {@link TableQueues#truncates} for which {@link #failed} was told. Used by the ticks only. */
        private long toldFailed = -1;
        /** Whether {@link #failed} was told of the failure of a shard, which nothing ends. Used by the ticks only. */
        private boolean toldFailedShard;
        /** Added to under this, before the close. */
        private final Set<VisibilityWait> waits = ConcurrentHashMap.newKeySet();
        /** Whether the timer has a wake of the table to run: one serves all the reads that wait. */
        private final AtomicBoolean wakeScheduled = new AtomicBoolean();

        private Refreshes(TableQueues queues, List<ShardRefresh> shards, LongSupplier bufferShare,
                          Consumer<String> failed, Function<String, RuntimeException> refusals)
        {
            this.queues = queues;
            this.table = queues.toString();
            this.shards = shards;
            this.bufferShare = bufferShare;
            this.failed = failed;
            this.refusals = refusals;
        }

        /**
         * Adds the work of the shards of the table that are due and not skipped, by data directory, and moves the
         * watermark of the idle ones.
         *
         * @param inspections where the failures found go, for the failure policies of the node
         */
        private void collect(long now, Map<Path, List<Work>> due, List<Runnable> inspections)
        {
            for (ShardRefresh shard : shards)
                attempt(shard.queue, () -> checkEngine(shard, inspections), inspections);
            attempt(this, this::tellFailure, inspections);
            long share = bufferShare.getAsLong();
            Map<ShardQueue, Long> waitedFor = waitedFor();
            for (ShardRefresh shard : shards)
                attempt(shard.queue, () -> collect(shard, now, share, waitedFor.get(shard.queue), due), inspections);
            attempt(this, this::endWaits, inspections);
        }

        /**
         * Adds the refreshes of the shards of the table that reads wait for, by data directory.
         */
        private void collectWaitedFor(long now, Map<Path, List<Work>> due, List<Runnable> inspections)
        {
            // an entry applied before the last refresh ended may have left its queue since
            endWaits();
            Map<ShardQueue, Long> waitedFor = waitedFor();
            for (ShardRefresh shard : shards)
                attempt(shard.queue, () -> collectWaitedFor(shard, now, waitedFor.get(shard.queue), due), inspections);
        }

        private void collectWaitedFor(ShardRefresh shard, long now, @Nullable Long waitedSince,
                                      Map<Path, List<Work>> due)
        {
            ShardQueue queue = shard.queue;
            if (isClosed() || shard.engineFailed.get() || busyDirectories.containsKey(queue.dataDirectory())
                || queue.isBacklogOverLimit() || !isDueForWaits(shard, now, waitedSince))
                return;
            long since = now - shard.lastRefreshNanos;
            shard.refreshesForWaitsAt(now);
            due.computeIfAbsent(queue.dataDirectory(), directory -> new ArrayList<>())
               .add(new Work(this, shard, true, false, false, since));
        }

        private void scheduleWake(long delayNanos)
        {
            if (!wakeScheduled.compareAndSet(false, true))
                return;
            try
            {
                timer.schedule(this::wake, delayNanos);
            }
            catch (RejectedExecutionException e)
            {
                wakeScheduled.set(false);
                logger.debug("No refresh for the reads of {} that wait: the timer takes no task", table, e);
            }
        }

        private void wake()
        {
            // first: a read that starts to wait from now on has a wake of its own, one delay later
            wakeScheduled.set(false);
            try
            {
                RefreshScheduler.this.wake(this);
            }
            finally
            {
                if (!waits.isEmpty())
                    scheduleWake(Math.max(settings.waitDelayNanos(), MIN_RETRY_NANOS));
            }
        }

        /**
         * Lets a read wait, without a thread, until the readers of these shards show every write queued to them before
         * a time; what a build queues does not hold it.
         *
         * @param read tells the shards that the read uses
         * @param sinceNanos that time, not after now, in the time of {@code Clock.Global.nanoTime()}
         * @param deadlineNanos of the read, in the time of {@code Clock.Global.nanoTime()}
         * @return {@code null} when they show it now. Otherwise a future that succeeds once they do, and fails with an
         * {@link IndexOverloadedException} after {@code refresh_max_interval_ms}, at the deadline or when the node
         * stops, or as the table refuses it when it misses documents or closes its shards
         * @throws IndexOverloadedException when {@code refresh_wait_max_requests} reads wait already
         * @throws RuntimeException the refusal of the table when it misses documents or has closed its shards
         */
        @Nullable
        public Future<?> awaitVisible(Predicate<IndexShard> read, long sinceNanos, long deadlineNanos)
        {
            List<ShardQueue> behind = new ArrayList<>();
            for (ShardRefresh shard : shards)
            {
                if (read.test(shard.queue.shard()) && !VisibilityWait.isVisible(shard.queue, sinceNanos))
                    behind.add(shard.queue);
            }
            RuntimeException refusal = refusal();
            if (refusal != null)
                throw refusal;
            if (behind.isEmpty())
                return null;
            if (settings.isStopping())
                throw refusedAtShutdown();

            VisibilityWait wait = new VisibilityWait(behind, sinceNanos, deadlineNanos);
            int maxWaits = settings.maxWaits();
            if (waiting.incrementAndGet() > maxWaits)
            {
                waiting.decrementAndGet();
                throw new IndexOverloadedException(maxWaits + " reads wait for a refresh of the JSON indexes already " +
                                                   "(refresh_wait_max_requests)");
            }
            synchronized (this)
            {
                if (closed)
                {
                    waiting.decrementAndGet();
                    throw unavailable("its shards are closed");
                }
                waits.add(wait);
            }
            wait.visible.addListener(() -> {
                // cancelled: any other end has removed it
                if (waits.remove(wait))
                    waiting.decrementAndGet();
            });
            scheduleWake(settings.waitDelayNanos());
            // a refresh that ended meanwhile did not find it
            endWaits(Collections.singleton(wait));
            return wait.visible;
        }

        /**
         * Asked after the watermarks, as a dropped entry does not hold them.
         *
         * @return why the watermarks of the shards prove nothing, null when they do
         */
        @Nullable
        private RuntimeException refusal()
        {
            if (isClosed())
                return unavailable("its shards are closed");
            String failure = queues.failure();
            return failure == null ? null : unavailable(failure);
        }

        private RuntimeException unavailable(String reason)
        {
            return refusals.apply("it cannot wait for a refresh of its JSON index: " + reason);
        }

        /**
         * @return the shards that do not show yet what a read waits for, with the earliest time that these waits are for
         */
        private Map<ShardQueue, Long> waitedFor()
        {
            Map<ShardQueue, Long> behind = new HashMap<>();
            for (VisibilityWait wait : waits)
            {
                for (ShardQueue shard : wait.shards)
                {
                    if (!VisibilityWait.isVisible(shard, wait.sinceNanos))
                        behind.merge(shard, wait.sinceNanos, Math::min);
                }
            }
            return behind;
        }

        /**
         * Ends the waits whose shards show what they wait for, and fails those that lasted too long, or all of them
         * when the table misses documents or the node stops.
         */
        private void endWaits()
        {
            endWaits(waits);
        }

        private void endWaits(Set<VisibilityWait> looked)
        {
            if (looked.isEmpty())
                return;
            List<VisibilityWait> over = new ArrayList<>();
            List<VisibilityWait> behind = new ArrayList<>();
            for (VisibilityWait wait : looked)
                (wait.isOver() ? over : behind).add(wait);
            RuntimeException failure = refusal();
            for (VisibilityWait wait : over)
                end(wait, failure);
            if (failure == null && settings.isStopping())
                failure = refusedAtShutdown();
            for (VisibilityWait wait : behind)
            {
                RuntimeException reason = failure == null ? tooLong(wait) : failure;
                if (reason != null)
                    end(wait, reason);
            }
        }

        /**
         * @return why the wait lasted too long, null when it did not
         */
        @Nullable
        private RuntimeException tooLong(VisibilityWait wait)
        {
            long now = nanoTime();
            long maxNanos = settings.maxIntervalNanos();
            if (now - wait.startNanos >= maxNanos)
                return notVisible("after " + TimeUnit.NANOSECONDS.toMillis(maxNanos) + " ms (refresh_max_interval_ms)");
            return now - wait.deadlineNanos >= 0 ? notVisible("at the deadline of the read") : null;
        }

        private IndexOverloadedException notVisible(String when)
        {
            return new IndexOverloadedException("The writes before a read of " + table + " are not visible in its " +
                                                "JSON index " + when);
        }

        private void failWaits(RuntimeException failure)
        {
            List<VisibilityWait> failed;
            synchronized (this)
            {
                failed = new ArrayList<>(waits);
            }
            for (VisibilityWait wait : failed)
                end(wait, failure);
        }

        private void end(VisibilityWait wait, @Nullable RuntimeException failure)
        {
            // a tick and a refresh may both find it over
            if (!waits.remove(wait))
                return;
            waiting.decrementAndGet();
            if (failure == null)
                wait.visible.trySuccess(null);
            else
                wait.visible.tryFailure(failure);
        }

        /**
         * An engine also fails outside a refresh and a batch, in a merge or a search: no work of the shard would tell.
         */
        private void checkEngine(ShardRefresh shard, List<Runnable> inspections)
        {
            if (isClosed() || shard.engineFailed.get())
                return;
            EngineFailedException failure = shard.queue.shard().engine().failure();
            if (failure != null && engineFailed(shard, failure))
                inspections.add(() -> inspect(shard.queue, failure));
        }

        private void tellFailure()
        {
            long truncates = queues.truncates();
            // before the reason, which may then be told once too often, never too few
            boolean hasFailedShard = queues.hasFailedShard();
            if (isClosed() || (toldFailed == truncates && (toldFailedShard || !hasFailedShard)))
                return;
            String failure = queues.failure();
            if (failure == null)
                return;
            failed.accept(failure);
            toldFailed = truncates;
            toldFailedShard = hasFailedShard;
        }

        /**
         * @param waitedSince the earliest time that the waits for the shard are for, null when no read waits for it
         */
        private void collect(ShardRefresh shard, long now, long share, @Nullable Long waitedSince,
                             Map<Path, List<Work>> due)
        {
            if (isClosed() || shard.engineFailed.get())
                return;
            ShardQueue queue = shard.queue;
            // also while the work of its directory runs: what an idle shard holds is visible already
            queue.advanceIdleWatermark();
            if (busyDirectories.containsKey(queue.dataDirectory()))
                return;
            long since = now - shard.lastRefreshNanos;
            boolean overMemory = queue.isOverMemoryShare(share);
            boolean forWaits = isDueForWaits(shard, now, waitedSince);
            boolean refresh = overMemory || forWaits || isDue(queue, since);
            boolean merge = countsAsFull.test(queue) && !queue.shard().engine().hasPendingMerges();
            if (!refresh && !merge)
                return;
            if (refresh)
                shard.lastRefreshNanos = now;
            if (forWaits)
                shard.refreshesForWaitsAt(now);
            due.computeIfAbsent(queue.dataDirectory(), directory -> new ArrayList<>())
               .add(new Work(this, shard, refresh, merge, overMemory, since));
        }

        /**
         * @return whether a refresh shows what a read waits for, one delay at least after the last refresh for a wait
         */
        private boolean isDueForWaits(ShardRefresh shard, long now, @Nullable Long waitedSince)
        {
            return waitedSince != null
                   && (!shard.refreshedForWaits || now - shard.lastWaitRefreshNanos >= settings.waitDelayNanos())
                   && shard.queue.hasAppliedUntil(waitedSince);
        }

        private boolean isDue(ShardQueue queue, long since)
        {
            boolean late = since >= settings.maxIntervalNanos();
            if (late && queue.shard().engine().mergedSinceRefresh())
                return true;
            if (queue.shard().engine().role() == ShardRole.BUILDING)
                return false;
            long pending = queue.pendingBytes();
            return pending > 0 && (late || (since >= settings.intervalNanos() && pending >= settings.minBytes()));
        }

        private synchronized boolean isClosed()
        {
            return closed;
        }

        /**
         * @return whether a work of the table starts: false when the table is closed
         */
        private synchronized boolean begin()
        {
            if (closed)
                return false;
            running++;
            return true;
        }

        private synchronized void ended()
        {
            if (--running == 0)
                notifyAll();
        }

        /**
         * No work of the shards of the table starts from now on, and the reads that wait fail; waits for the work that
         * runs. Idempotent. An interrupt ends the wait and stays set.
         *
         * @return true when none runs any more, false when one still ran at the end of the time or at the interrupt
         */
        public boolean close(long timeout, TimeUnit unit)
        {
            tables.remove(this);
            long deadline = nanoTime() + unit.toNanos(timeout);
            synchronized (this)
            {
                closed = true;
            }
            failWaits(unavailable("its shards are closed"));
            synchronized (this)
            {
                while (running > 0)
                {
                    long left = deadline - nanoTime();
                    if (left <= 0)
                        return false;
                    try
                    {
                        TimeUnit.NANOSECONDS.timedWait(this, left);
                    }
                    catch (InterruptedException e)
                    {
                        Thread.currentThread().interrupt();
                        return false;
                    }
                }
            }
            return true;
        }

        /**
         * @return whether the work of a shard of the table is running
         */
        @VisibleForTesting
        public synchronized boolean isRunning()
        {
            return running > 0;
        }

        @Override
        public String toString()
        {
            return table;
        }
    }
}
