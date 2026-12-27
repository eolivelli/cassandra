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
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.index.json.document.Fields;
import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.engine.SearchCursor;
import org.apache.cassandra.index.json.engine.SearchRequest;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.NoSpamLogger;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * Replaces the placeholders of the open shards of a table: it has the row of each one read again, and the document is
 * made from it, or removed when the table has none. The entries go through the build lane, beside the live writes, and
 * wait while the shard has too much to do.
 * <p>
 * Each shard has its rounds, one at a time: a look at its placeholders, the reads, and a look at what is left. The next
 * one comes {@link #FIRST_WAIT_MILLIS} later, also when there is none, as a write can leave a placeholder too. The wait
 * doubles, up to {@link #MAX_WAIT_MILLIS}, for each round that has read every row and leaves more than half of the
 * placeholders: their reads fail, or find a deletion that the table may purge, whose placeholder has to stay until a
 * compaction does.
 * <p>
 * Thread-safe.
 */
public final class PlaceholderRefresh implements AutoCloseable
{
    private static final Logger logger = LoggerFactory.getLogger(PlaceholderRefresh.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    static final long FIRST_WAIT_MILLIS = TimeUnit.MINUTES.toMillis(1);
    static final long MAX_WAIT_MILLIS = TimeUnit.HOURS.toMillis(1);
    /** A round that can queue nothing for this long ends, so that a busy shard holds no thread. */
    private static final long IDLE_NANOS = TimeUnit.SECONDS.toNanos(10);
    private static final long STOP_POLL_MILLIS = 100;
    /** The placeholders that a round holds at once, about. */
    private static final int WINDOW_MATCHES = 1000;

    /** The equal slices of the ring whose placeholders are counted apart. */
    static final int SLICES = 256;
    private static final int SLICE_SHIFT = Long.SIZE - 8;
    private static final QueryDescription PLACEHOLDERS = QueryDescription.marked(Fields.REINDEX);

    private final TableQueues queues;
    private final IPartitioner partitioner;
    private final long idleNanos;
    private final Executor executor;
    private final Timer timer;
    private final List<ShardRounds> shards = new ArrayList<>();
    /** Guarded by this. */
    private boolean started;
    /** Written under this. */
    private volatile boolean closed;

    /** Runs a task once after a delay in milliseconds. */
    @VisibleForTesting
    interface Timer
    {
        Future<?> schedule(Runnable task, long delayMillis);
    }

    /**
     * @param queues of the open shards
     */
    public PlaceholderRefresh(TableQueues queues, IPartitioner partitioner)
    {
        this(queues, partitioner, IDLE_NANOS, task -> Threads.EXECUTOR.execute(task),
             (task, delay) -> ScheduledExecutors.optionalTasks.schedule(task, delay, TimeUnit.MILLISECONDS));
    }

    /**
     * @param idleNanos how long a round waits for room for one entry
     * @param executor of the rounds
     * @param timer of the waits between them
     */
    @VisibleForTesting
    PlaceholderRefresh(TableQueues queues, IPartitioner partitioner, long idleNanos, Executor executor,
                       Timer timer)
    {
        this.queues = queues;
        this.partitioner = partitioner;
        this.idleNanos = idleNanos;
        this.executor = executor;
        this.timer = timer;
        for (ShardQueue queue : queues.queues())
            shards.add(new ShardRounds(queue));
    }

    /**
     * Starts the first round of each shard, once: not before the node has replayed its commit log, which writes most
     * of the documents again.
     */
    public synchronized void start()
    {
        if (started || closed)
            return;
        started = true;
        for (ShardRounds shard : shards)
            submit(shard);
    }

    /**
     * Starts no round from now on, and ends those that run. Waits for nothing.
     */
    @Override
    public synchronized void close()
    {
        closed = true;
        for (ShardRounds shard : shards)
        {
            if (shard.next != null)
                shard.next.cancel(false);
        }
    }

    /**
     * @return at most how many placeholders the shards had for these tokens at the last look of their rounds: all those
     * of the slices of the ring that the tokens meet. A look is as old as the wait of its shard
     */
    public long placeholders(TokenIntervals tokens)
    {
        long placeholders = 0;
        for (int slice = 0; slice < SLICES; slice++)
        {
            long inSlice = 0;
            for (ShardRounds shard : shards)
                inSlice += shard.counts[slice];
            if (inSlice > 0 && meets(tokens, slice))
                placeholders += inSlice;
        }
        return placeholders;
    }

    @VisibleForTesting
    static int sliceOf(long token)
    {
        return (int) ((token ^ Long.MIN_VALUE) >>> SLICE_SHIFT);
    }

    private static boolean meets(TokenIntervals tokens, int slice)
    {
        for (TokenIntervals.Interval interval : tokens.intervals())
        {
            if (sliceOf(interval.first()) <= slice && slice <= sliceOf(interval.last()))
                return true;
        }
        return false;
    }

    /**
     * Stops the threads of the rounds of the node, once those of every table are closed. Waits for nothing.
     *
     * @return the executor to wait for
     */
    public static List<ExecutorPlus> stopNode()
    {
        Threads.EXECUTOR.shutdown();
        return List.of(Threads.EXECUTOR);
    }

    /** The threads of the rounds of the node, created with the first one. */
    private static final class Threads
    {
        // a stuck disk holds a thread for each of its shards: when it has them all, only placeholders wait for it
        static final ExecutorPlus EXECUTOR =
            executorFactory().pooled("JsonIndexPlaceholders", DatabaseDescriptor.getAllDataFileLocations().length + 1);
    }

    private void submit(ShardRounds shard)
    {
        try
        {
            executor.execute(shard);
        }
        catch (RejectedExecutionException e)
        {
            logger.debug("The placeholders of {} are not read again, the node stops", shard.queue, e);
        }
    }

    /** The rounds of one shard. */
    private final class ShardRounds implements Runnable
    {
        private final ShardQueue queue;
        /** The placeholders found by the last look, by slice. Never changed once here. */
        private volatile long[] counts = new long[SLICES];
        /** Before the next round. Read and written by the rounds. */
        private long waitMillis = FIRST_WAIT_MILLIS;
        /** Guarded by {@link PlaceholderRefresh}. */
        @Nullable
        private Future<?> next;

        private ShardRounds(ShardQueue queue)
        {
            this.queue = queue;
        }

        private boolean ends()
        {
            return closed || queue.hasFailed() || queue.isClosed();
        }

        @Override
        public void run()
        {
            try
            {
                if (!ends())
                    round();
            }
            catch (OperationStoppedException e)
            {
                logger.trace("The placeholders of {} are not read again any more", queue, e);
            }
            catch (InterruptedException e)
            {
                Thread.currentThread().interrupt();
            }
            catch (Throwable t)
            {
                if (!ends())
                {
                    waitLonger();
                    noSpamLogger.warn("The placeholders of {} could not be read again", queue, t);
                }
                JVMStabilityInspector.inspectThrowable(t);
            }
            synchronized (PlaceholderRefresh.this)
            {
                // a failed shard stays so until it is opened again, by others
                if (!ends())
                    next = timer.schedule(() -> submit(this), waitMillis);
            }
        }

        private void waitLonger()
        {
            waitMillis = Math.min(2 * waitMillis, MAX_WAIT_MILLIS);
        }

        private void round() throws IOException, InterruptedException
        {
            long found = look();
            boolean readAll = found == 0 || readRows();
            long remain = found == 0 ? 0 : look();
            if (found > 0)
                logger.debug("{} had {} placeholders, and has {} now", queue, found, remain);
            if (readAll && remain > found / 2)
                waitLonger();
            else
                waitMillis = FIRST_WAIT_MILLIS;
        }

        /** @return the placeholders that the readers of the shard see, counted by slice */
        private long look() throws IOException
        {
            long[] found = new long[SLICES];
            long total = 0;
            try (ShardReader reader = queue.shard().engine().acquireReader();
                 SearchCursor placeholders = search(reader))
            {
                while (placeholders.next())
                {
                    found[sliceOf(placeholders.token())]++;
                    total++;
                }
            }
            counts = found;
            return total;
        }

        private SearchCursor search(ShardReader reader) throws IOException
        {
            return reader.search(SearchRequest.builder(PLACEHOLDERS, TokenIntervals.ALL, WINDOW_MATCHES)
                                              .stopped(this::ends)
                                              .build());
        }

        /**
         * Has the row of each placeholder read again, and makes the documents visible.
         *
         * @return whether every row was read, or could not be; false when the shard has too much to do
         */
        private boolean readRows() throws IOException, InterruptedException
        {
            // before the documents are read: a truncate that starts later removes them
            long truncates = queue.startedTruncates();
            boolean queued = true;
            try (ShardReader reader = queue.shard().engine().acquireReader();
                 SearchCursor placeholders = search(reader))
            {
                while (queued && placeholders.next())
                {
                    DecoratedKey key = partitioner.decorateKey(ByteBuffer.wrap(placeholders.key().array()));
                    long since = nanoTime();
                    queued = queues.enqueueBuild(queue, QueueEntry.refresh(key, 0), truncates,
                                                 () -> ends() || nanoTime() - since > idleNanos);
                }
            }
            ShardQueue.Barrier barrier = queue.barrier();
            while (!barrier.await(STOP_POLL_MILLIS, TimeUnit.MILLISECONDS))
            {
                if (ends())
                    return false;
            }
            queue.refresh();
            return queued;
        }
    }
}
