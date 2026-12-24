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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ScheduledExecutorPlus;
import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.index.json.engine.EngineFailedException;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.FutureCombiner;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * Refreshes the open shards of the node every {@code refresh_interval_ms}, so that what the indexer threads applied
 * becomes visible to the readers acquired afterwards.
 * <p>
 * One scheduler serves the node. At each tick, a shard whose refresh is due and not running is handed to the executor
 * of the scheduler, so a refresh never runs on an indexer thread, a write thread or the thread of the timer, and a slow
 * refresh is not started again before it ends: ticks do not pile up. A shard is due one interval after its last
 * refresh started, or after it was registered.
 * <p>
 * A refresh that fails is counted and logged at a limited rate, and the shard is refreshed again when it is due next.
 * When the engine has failed, the queue of the shard takes no entry any more and the shard is not refreshed again. An
 * error of the disk goes to the disk failure policy, as for a batch of the indexer threads.
 * <p>
 * Before it starts the refreshes of a table, a tick checks whether a shard of the table has failed or a write of the
 * table was dropped without being indexed, and tells the table once: what a refresh makes visible afterwards misses
 * documents.
 * <p>
 * Thread-safe.
 */
public final class RefreshScheduler
{
    private static final Logger logger = LoggerFactory.getLogger(RefreshScheduler.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    private static volatile RefreshScheduler node;

    private final LongSupplier clock;
    private final LongSupplier intervalNanos;
    private final Executor executor;
    private final List<Refreshes> tables = new CopyOnWriteArrayList<>();
    private final LongAdder failures = new LongAdder();

    /**
     * @param clock in nanoseconds, which decides when a shard is due
     * @param intervalNanos the time between two refreshes of a shard, asked at every tick
     * @param executor where the refreshes run
     */
    @VisibleForTesting
    public RefreshScheduler(LongSupplier clock, LongSupplier intervalNanos, Executor executor)
    {
        this.clock = clock;
        this.intervalNanos = intervalNanos;
        this.executor = executor;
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
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        // a refresh of a shard on a stuck disk holds a thread: one per data directory, at least two
        int threads = Math.max(2, DatabaseDescriptor.getAllDataFileLocations().length);
        LongSupplier interval = () -> TimeUnit.MILLISECONDS.toNanos(settings.refresh_interval_ms);
        RefreshScheduler scheduler = new RefreshScheduler(() -> nanoTime(), interval,
                                                          executorFactory().pooled("JsonIndexRefresh", threads));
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
     * Schedules the next tick of the timer one interval from now, so that a change of the interval is followed. A
     * tick that fails schedules the next one all the same; a timer that takes no task any more, as at the shutdown of
     * the node, ends the ticks.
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
            }, intervalNanos.getAsLong());
        }
        catch (RejectedExecutionException e)
        {
            logger.debug("The refreshes of the JSON indexes stop: their timer takes no task", e);
        }
    }

    /**
     * Refreshes the open shards of a table from now on, the first time one interval from now.
     *
     * @param table whose queues are open
     * @param failed told once, with the reason, when a shard of the table has failed or a write of the table was
     * dropped without being indexed
     * @return what stops these refreshes
     */
    public Refreshes register(TableQueues table, Consumer<String> failed)
    {
        long due = clock.getAsLong() + intervalNanos.getAsLong();
        List<ShardRefresh> shards = new ArrayList<>();
        for (ShardQueue queue : table.queues())
            shards.add(new ShardRefresh(queue, due));
        Refreshes refreshes = new Refreshes(table, shards, failed);
        tables.add(refreshes);
        return refreshes;
    }

    /**
     * Starts the refreshes that are due at this time and are not running.
     *
     * @param now in the time of the clock of the scheduler
     * @return completed when the refreshes started by this tick have ended, whether they failed or not
     */
    public Future<?> tick(long now)
    {
        long interval = intervalNanos.getAsLong();
        List<Future<?>> started = new ArrayList<>();
        for (Refreshes table : tables)
            table.start(now, interval, started);
        return FutureCombiner.allOf(started);
    }

    /**
     * @return the refreshes that failed since the start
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

    private void refresh(ShardRefresh shard)
    {
        try
        {
            refresh(shard.queue);
        }
        catch (Throwable t)
        {
            failed(shard, t);
        }
    }

    /**
     * The only place where the scheduler refreshes a shard: through its queue, the only way a shard behind a queue is
     * refreshed, so that its version map forgets what the reader shows.
     */
    private static void refresh(ShardQueue queue) throws IOException
    {
        queue.refresh();
    }

    private void failed(ShardRefresh shard, Throwable failure)
    {
        failures.increment();
        if (failure instanceof EngineFailedException)
        {
            shard.engineFailed = true;
            shard.queue.fail(failure);
        }
        else
        {
            noSpamLogger.warn("A refresh of the shard {} failed; it is tried again at its next turn: {}",
                              shard.queue, failure);
        }
        IOException disk = IndexerPool.diskError(failure);
        Throwable inspected = disk == null ? failure : new FSWriteError(disk, shard.queue.shardDirectory());
        JVMStabilityInspector.inspectThrowable(inspected);
    }

    /**
     * A shard and when it is due. Guarded by the {@link Refreshes} of its table.
     */
    private static final class ShardRefresh
    {
        final ShardQueue queue;
        long dueNanos;
        boolean running;
        /** Set by a failed refresh without the lock of the table. */
        volatile boolean engineFailed;

        ShardRefresh(ShardQueue queue, long dueNanos)
        {
            this.queue = queue;
            this.dueNanos = dueNanos;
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
        private final Consumer<String> failed;
        /** Guarded by this. */
        private boolean closed;
        /** Guarded by this. */
        private int running;
        /** Whether {@link #failed} was told. Guarded by this. */
        private boolean toldFailed;

        private Refreshes(TableQueues queues, List<ShardRefresh> shards, Consumer<String> failed)
        {
            this.queues = queues;
            this.table = queues.toString();
            this.shards = shards;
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

        private void start(long now, long interval, List<Future<?>> started)
        {
            String failure = failure();
            synchronized (this)
            {
                if (closed || toldFailed)
                    failure = null;
                else if (failure != null)
                    toldFailed = true;
            }
            if (failure != null)
                failed.accept(failure);

            List<ShardRefresh> due = new ArrayList<>();
            synchronized (this)
            {
                if (closed)
                    return;
                for (ShardRefresh shard : shards)
                {
                    if (shard.running || shard.engineFailed || now - shard.dueNanos < 0)
                        continue;
                    shard.running = true;
                    shard.dueNanos = now + interval;
                    running++;
                    due.add(shard);
                }
            }
            for (ShardRefresh shard : due)
            {
                AsyncPromise<Void> done = new AsyncPromise<>();
                started.add(done);
                try
                {
                    executor.execute(() -> {
                        try
                        {
                            refresh(shard);
                        }
                        finally
                        {
                            ended(shard);
                            done.trySuccess(null);
                        }
                    });
                }
                catch (RejectedExecutionException e)
                {
                    failures.increment();
                    noSpamLogger.warn("A refresh of the shard {} was refused by its executor: {}", shard.queue, e);
                    ended(shard);
                    done.trySuccess(null);
                }
            }
        }

        private synchronized void ended(ShardRefresh shard)
        {
            shard.running = false;
            if (--running == 0)
                notifyAll();
        }

        /**
         * No refresh of the table starts from now on; waits for those that run. Idempotent. An interrupt ends the wait
         * and stays set.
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
         * @return whether the refresh of a shard of the table is running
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
