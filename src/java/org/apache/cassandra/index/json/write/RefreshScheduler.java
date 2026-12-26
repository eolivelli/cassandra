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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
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
import org.apache.cassandra.index.json.engine.EngineFailedException;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.io.FSWriteError;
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
 * <li>unless it is being built, when it has changes not refreshed: since the tick that started its last refresh, at
 * least {@code refresh_min_bytes} of them after {@code refresh_interval_ms}, any after
 * {@code refresh_max_interval_ms};</li>
 * <li>{@code refresh_max_interval_ms} after that tick, when a merge has ended since: until the shard is refreshed, its
 * reader holds the files and the heap of the segments that were merged.</li>
 * </ul>
 * The refreshes that an indexer thread makes for the version map do not count as the last one here.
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

    /**
     * Whether a shard counts as full, until the pressure of the shards tells it: none does, so no merge is asked for
     * by the scheduler.
     */
    public static final Predicate<ShardQueue> FULL_UNKNOWN = queue -> false;

    /** The time after which the work of one shard is logged at each tick, at a limited rate. */
    @VisibleForTesting
    static final long SLOW_NANOS = TimeUnit.SECONDS.toNanos(10);

    private static volatile RefreshScheduler node;

    private final LongSupplier clock;
    private final Settings settings;
    private final Executor executor;
    private final Predicate<ShardQueue> countsAsFull;
    private final List<Refreshes> tables = new CopyOnWriteArrayList<>();
    /** The data directories whose work runs. */
    private final Map<Path, Round> busyDirectories = new ConcurrentHashMap<>();
    private final LongAdder failures = new LongAdder();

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
    }

    /**
     * @param clock in nanoseconds, which decides when a shard is due
     * @param settings of the refreshes
     * @param executor where the work of the shards runs
     * @param countsAsFull whether a shard counts as full, asked at every tick
     */
    @VisibleForTesting
    public RefreshScheduler(LongSupplier clock,
                            Settings settings,
                            Executor executor,
                            Predicate<ShardQueue> countsAsFull)
    {
        this.clock = clock;
        this.settings = settings;
        this.executor = executor;
        this.countsAsFull = countsAsFull;
    }

    /**
     * @return the scheduler of the node, whose timer ticks every {@code refresh_interval_ms} from the first call on,
     * until the timer of the node takes no task any more. Nothing stops it before.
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
        };
        RefreshScheduler scheduler = new RefreshScheduler(() -> nanoTime(), settings,
                                                          executorFactory().pooled("JsonIndexRefresh", threads),
                                                          FULL_UNKNOWN);
        ScheduledExecutorPlus timer = ScheduledExecutors.scheduledTasks;
        scheduler.scheduleTick((tick, delay) -> timer.schedule(tick, delay, TimeUnit.NANOSECONDS));
        node = scheduler;
    }

    /** Runs a task once after a delay in nanoseconds. */
    @VisibleForTesting
    interface Timer
    {
        void schedule(Runnable task, long delayNanos);
    }

    /**
     * Schedules the next tick of the timer one interval from now: a change of the interval is followed once the delay
     * that runs has passed. A tick that fails schedules the next one all the same; a timer that takes no task any more,
     * as at the shutdown of the node, ends the ticks.
     */
    @VisibleForTesting
    void scheduleTick(Timer timer)
    {
        try
        {
            timer.schedule(() -> {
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
                    scheduleTick(timer);
                }
            }, settings.intervalNanos());
        }
        catch (RejectedExecutionException e)
        {
            logger.debug("The refreshes of the JSON indexes stop: their timer takes no task", e);
        }
    }

    /**
     * Refreshes the open shards of a table from now on; none is due for its changes before one interval from now.
     *
     * @param table whose queues are open
     * @param bufferShare the share of {@code indexing_buffer_space} of each shard of the table, asked at every tick
     * @param failed told once, with the reason, when a shard of the table has failed or a write of the table was
     * dropped without being indexed; when it throws, it is told again at the next tick
     * @return what stops these refreshes
     */
    public Refreshes register(TableQueues table, LongSupplier bufferShare, Consumer<String> failed)
    {
        long now = clock.getAsLong();
        List<ShardRefresh> shards = new ArrayList<>();
        for (ShardQueue queue : table.queues())
            shards.add(new ShardRefresh(queue, now));
        Refreshes refreshes = new Refreshes(table, shards, bufferShare, failed);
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
            noSpamLogger.warn("A tick of the refreshes failed for {}; it is tried again at the next one: {}", of, t);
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
     * A shard and when its last refresh started.
     */
    private static final class ShardRefresh
    {
        final ShardQueue queue;
        /** Used by the ticks only. */
        long lastRefreshNanos;
        final AtomicBoolean engineFailed = new AtomicBoolean();

        ShardRefresh(ShardQueue queue, long lastRefreshNanos)
        {
            this.queue = queue;
            this.lastRefreshNanos = lastRefreshNanos;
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
        /** Guarded by this. */
        private boolean closed;
        /** The works of shards of the table that have started and not ended. Guarded by this. */
        private int running;
        /** Whether {@link #failed} was told. Used by the ticks only. */
        private boolean toldFailed;

        private Refreshes(TableQueues queues, List<ShardRefresh> shards, LongSupplier bufferShare,
                          Consumer<String> failed)
        {
            this.queues = queues;
            this.table = queues.toString();
            this.shards = shards;
            this.bufferShare = bufferShare;
            this.failed = failed;
        }

        /**
         * @return why the shards of the table miss documents, null when they miss none
         */
        @Nullable
        private String failure()
        {
            for (ShardRefresh shard : shards)
            {
                if (shard.queue.hasFailed())
                    return "The shard " + shard.queue + " failed and takes no entry any more";
            }
            long dropped = queues.droppedEntries();
            long byGaps = queues.droppedByGaps();
            if (dropped > 0 && byGaps > 0)
                return dropped + " writes of the table were dropped without being indexed, " + byGaps + " of them " +
                       "because a flush of the table could not wait for the index";
            if (dropped > 0)
                return dropped + " writes of the table were dropped without being indexed";
            return null;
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
            for (ShardRefresh shard : shards)
                attempt(shard.queue, () -> collect(shard, now, share, due), inspections);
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
            if (toldFailed || isClosed())
                return;
            String failure = failure();
            if (failure == null)
                return;
            failed.accept(failure);
            toldFailed = true;
        }

        private void collect(ShardRefresh shard, long now, long share, Map<Path, List<Work>> due)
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
            boolean refresh = overMemory || isDue(queue, since);
            boolean merge = countsAsFull.test(queue) && !queue.shard().engine().hasPendingMerges();
            if (!refresh && !merge)
                return;
            if (refresh)
                shard.lastRefreshNanos = now;
            due.computeIfAbsent(queue.dataDirectory(), directory -> new ArrayList<>())
               .add(new Work(this, shard, refresh, merge, overMemory, since));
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
         * No work of the shards of the table starts from now on; waits for that which runs. Idempotent. An interrupt
         * ends the wait and stays set.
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
