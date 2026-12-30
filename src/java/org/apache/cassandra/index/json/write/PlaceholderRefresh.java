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
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.FutureCombiner;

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
 * compaction does. It doubles also for a round whose reads do not end, as those of a stuck disk.
 * <p>
 * The threads of the rounds are those of every table, so a round that waits for its shard ends after a time, and the
 * next one goes on from there. One that somebody asked for waits longer, and then fails.
 * <p>
 * Thread-safe.
 */
public final class PlaceholderRefresh implements AutoCloseable
{
    private static final Logger logger = LoggerFactory.getLogger(PlaceholderRefresh.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    static final long FIRST_WAIT_MILLIS = TimeUnit.MINUTES.toMillis(1);
    static final long MAX_WAIT_MILLIS = TimeUnit.HOURS.toMillis(1);
    /** A round that can queue nothing for this long, or whose shard applies nothing, ends and frees its thread. */
    private static final long IDLE_NANOS = TimeUnit.SECONDS.toNanos(10);
    /** By this, a round is longer than what it can wait at once, and one that was asked for waits longer. */
    private static final int LONGER = 30;
    private static final long STOP_POLL_MILLIS = 100;
    /** The placeholders, and the bytes of their keys, that a round reads at once, about. */
    private static final int PAGE_KEYS = 1000;
    private static final int PAGE_BYTES = 1 << 20;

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
        java.util.concurrent.Future<?> schedule(Runnable task, long delayMillis);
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
     * @param idleNanos how long a round that nobody asked for waits for room for one entry, or for one to be applied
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
     * Has the rows of the placeholders read again now, or once {@link #start} is called, also when a shard has much to
     * do.
     *
     * @return completed when a round of each shard that starts from now on has read every row, or with its failure:
     * also when a shard takes or applies nothing for minutes, whose placeholders are left to the next rounds
     */
    public synchronized Future<?> refresh()
    {
        List<AsyncPromise<Void>> rounds = new ArrayList<>();
        for (ShardRounds shard : shards)
        {
            AsyncPromise<Void> round = new AsyncPromise<>();
            rounds.add(round);
            if (closed)
            {
                round.trySuccess(null);
                continue;
            }
            shard.asked.add(round);
            if (started)
                submit(shard);
        }
        return FutureCombiner.allOf(rounds);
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
            // the one that runs has taken its own
            end(shard.takeAsked(), null);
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

    /**
     * @return how many documents the shards had, at the last look of their rounds, whose text was cut for a path index
     */
    public long analysisCuts()
    {
        long documents = 0;
        for (ShardRounds shard : shards)
            documents += shard.analysisCuts;
        return documents;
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
        // a round gives its thread back when its shard is stuck; not so when its own reads of the index are
        static final ExecutorPlus EXECUTOR =
            executorFactory().pooled("JsonIndexPlaceholders", DatabaseDescriptor.getAllDataFileLocations().length + 1);
    }

    private static void end(List<AsyncPromise<Void>> asked, @Nullable Throwable failure)
    {
        for (AsyncPromise<Void> round : asked)
        {
            if (failure == null)
                round.trySuccess(null);
            else
                round.tryFailure(failure);
        }
    }

    /** Starts a round now, unless one runs, which starts the next one. */
    private synchronized void submit(ShardRounds shard)
    {
        if (closed || shard.isRunning)
            return;
        if (shard.next != null)
            shard.next.cancel(false);
        shard.isRunning = true;
        try
        {
            executor.execute(shard);
        }
        catch (RejectedExecutionException e)
        {
            shard.isRunning = false;
            end(shard.takeAsked(), null);
            logger.debug("The placeholders of {} are not read again, the node stops", shard.queue, e);
        }
    }

    /** How a round has ended. */
    private enum Outcome
    {
        /** Every row was read, or could not be; or a truncate removes the placeholders. */
        DONE,
        /** The shard had too much to do: the next round goes on from there. */
        BUSY,
        /** The shard has not applied what is queued. */
        STUCK
    }

    /** The rounds of one shard. */
    private final class ShardRounds implements Runnable
    {
        private final ShardQueue queue;
        /** The placeholders found by the last look, by slice. Never changed once here. */
        private volatile long[] counts = new long[SLICES];
        /** The documents with a cut text found by the last look. */
        private volatile long analysisCuts;
        /** Before the next round. Read and written by the rounds. */
        private long waitMillis = FIRST_WAIT_MILLIS;
        /** The first token of the next round that nobody asks for. Read and written by the rounds. */
        private long firstToken = Long.MIN_VALUE;
        /** What a round has queued and left, null when it is applied. Read and written by the rounds. */
        @Nullable
        private ShardQueue.Barrier left;
        /** Guarded by {@link PlaceholderRefresh}. */
        @Nullable
        private java.util.concurrent.Future<?> next;
        /** Whether a round runs, or is given to the executor. Guarded by {@link PlaceholderRefresh}. */
        private boolean isRunning;
        /** Completed by the next round that starts. Guarded by {@link PlaceholderRefresh}. */
        private List<AsyncPromise<Void>> asked = new ArrayList<>();

        private ShardRounds(ShardQueue queue)
        {
            this.queue = queue;
        }

        private boolean ends()
        {
            return closed || queue.hasFailed() || queue.isClosed();
        }

        private List<AsyncPromise<Void>> takeAsked()
        {
            synchronized (PlaceholderRefresh.this)
            {
                List<AsyncPromise<Void>> taken = asked;
                asked = new ArrayList<>();
                return taken;
            }
        }

        @Override
        public void run()
        {
            List<AsyncPromise<Void>> asked = takeAsked();
            Throwable failure = null;
            try
            {
                if (!ends())
                    round(!asked.isEmpty());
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
                    failure = t;
                    waitLonger();
                    noSpamLogger.warn("The placeholders of {} could not be read again", queue, t);
                }
                JVMStabilityInspector.inspectThrowable(t);
            }
            synchronized (PlaceholderRefresh.this)
            {
                isRunning = false;
                if (!this.asked.isEmpty())
                    submit(this);
                // a failed shard stays so until it is opened again, by others
                else if (!ends())
                    next = timer.schedule(() -> submit(this), waitMillis);
            }
            end(asked, failure);
        }

        private void waitLonger()
        {
            waitMillis = Math.min(2 * waitMillis, MAX_WAIT_MILLIS);
        }

        /** @param isAsked whether somebody waits for the round: it reads every row, or fails */
        private void round(boolean isAsked) throws IOException, InterruptedException
        {
            long found = look();
            if (isAsked)
                firstToken = Long.MIN_VALUE;
            boolean isWhole = firstToken == Long.MIN_VALUE;
            Outcome outcome = found == 0 ? Outcome.DONE : readRows(isAsked);
            long remain = found == 0 ? 0 : look();
            if (found > 0)
                logger.debug("{} had {} placeholders, and has {} now", queue, found, remain);
            if (isAsked && outcome != Outcome.DONE && !ends())
                throw new IllegalStateException("The rows of the placeholders of " + queue +
                                                " are not all read again: " +
                                                (outcome == Outcome.BUSY ? "the shard has too much to do"
                                                                         : "their reads do not end"));
            if (outcome == Outcome.STUCK || outcome == Outcome.DONE && isWhole && remain > found / 2)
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
                 SearchCursor placeholders = search(reader, TokenIntervals.ALL))
            {
                while (placeholders.next())
                {
                    found[sliceOf(placeholders.token())]++;
                    total++;
                }
                QueryDescription cuts = queue.settings().documentsWithAnalysisCuts();
                analysisCuts = cuts == null ? 0 : reader.count(cuts, TokenIntervals.ALL, this::ends);
            }
            counts = found;
            return total;
        }

        private SearchCursor search(ShardReader reader, TokenIntervals tokens) throws IOException
        {
            return reader.search(SearchRequest.builder(PLACEHOLDERS, tokens, PAGE_KEYS)
                                              .stopped(this::ends)
                                              .build());
        }

        /**
         * Has the row of each placeholder from {@link #firstToken} on read again, and makes the documents visible.
         */
        private Outcome readRows(boolean isAsked) throws IOException, InterruptedException
        {
            long started = nanoTime();
            // before the documents are read: a truncate that starts later removes them
            long truncates = queue.startedTruncates();
            // else each round would queue the same keys again
            if (left != null && !awaitPassed(left, isAsked, started))
                return Outcome.STUCK;
            Outcome outcome = queueKeys(isAsked, started, truncates);
            left = queue.barrier();
            if (!awaitPassed(left, isAsked, started))
                return Outcome.STUCK;
            left = null;
            queue.refresh();
            return outcome;
        }

        private Outcome queueKeys(boolean isAsked, long started, long truncates)
        throws IOException, InterruptedException
        {
            List<DecoratedKey> page = new ArrayList<>();
            boolean isLast = false;
            while (!isLast)
            {
                page.clear();
                isLast = readPage(page);
                for (DecoratedKey key : page)
                {
                    long since = nanoTime();
                    if (!queues.enqueueBuild(queue, QueueEntry.refresh(key, 0), () -> false, truncates,
                                             () -> ends() || isOver(isAsked, since, started)))
                    {
                        if (!isOver(isAsked, since, started))
                            return Outcome.DONE;
                        firstToken = key.getToken().getLongValue();
                        return Outcome.BUSY;
                    }
                }
                if (!isLast)
                    firstToken = page.get(page.size() - 1).getToken().getLongValue() + 1;
            }
            firstToken = Long.MIN_VALUE;
            return Outcome.DONE;
        }

        /**
         * Reads keys of placeholders from {@link #firstToken} on, all those of a token or none. The reader is not held
         * while they are queued, which can take long: it keeps the files of the segments merged away.
         *
         * @return whether there is none after them
         */
        private boolean readPage(List<DecoratedKey> page) throws IOException
        {
            long bytes = 0;
            long last = 0;
            try (ShardReader reader = queue.shard().engine().acquireReader();
                 SearchCursor placeholders = search(reader, TokenIntervals.of(firstToken, Long.MAX_VALUE)))
            {
                while (placeholders.next())
                {
                    long token = placeholders.token();
                    if ((page.size() >= PAGE_KEYS || bytes >= PAGE_BYTES) && token != last)
                        return false;
                    byte[] key = placeholders.key().array();
                    page.add(partitioner.decorateKey(ByteBuffer.wrap(key)));
                    bytes += key.length;
                    last = token;
                }
            }
            return true;
        }

        /** @return whether the round has waited enough since then; one that was asked for has no limit but that one */
        private boolean isOver(boolean isAsked, long since, long started)
        {
            long now = nanoTime();
            return isAsked ? now - since > LONGER * idleNanos
                           : now - since > idleNanos || now - started > LONGER * idleNanos;
        }

        /** @return false when the shard applies nothing for too long, or the rounds end */
        private boolean awaitPassed(ShardQueue.Barrier barrier, boolean isAsked, long started)
        throws InterruptedException
        {
            int remaining = queue.remaining(barrier);
            long since = nanoTime();
            while (!barrier.await(STOP_POLL_MILLIS, TimeUnit.MILLISECONDS))
            {
                int now = queue.remaining(barrier);
                if (now < remaining)
                    since = nanoTime();
                remaining = now;
                if (ends() || isOver(isAsked, since, started))
                    return false;
            }
            return true;
        }
    }
}
