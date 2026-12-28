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

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.NoSpamLogger;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * The flush task of the JSON index of a table: when a memtable of epoch E is flushed, it waits until the queues of
 * the shards hold no entry of an epoch up to E, refresh entries of a write included, then commits each shard that
 * changed since its last commit on the commit executor of its data directory, and waits for those commits. The entries
 * of E are served first meanwhile.
 * <p>
 * It runs on a flush thread that every table shares, after the write barrier of the memtable and before the memtable's
 * memory and its commit log segments are released. So it is bounded, never waits for a flush or for memtable space,
 * and never throws, but an {@link OutOfMemoryError}: a failure is logged, and fails at most the shard concerned. Its
 * wait ends:
 * <ul>
 * <li>when every shard is done, failed or closed;</li>
 * <li>at the end of the time of the shards in its {@link FlushBudget};</li>
 * <li>when writes of any table have been parked for memtable space for {@link NodeFlushes#PARKED_NANOS} without
 * interruption and the sstable writers of this flush have finished, but during commit log replay;</li>
 * <li>when its thread is interrupted, which stays set, or when the shards close.</li>
 * </ul>
 * For a shard that is not done when the wait ends, but for the close of the shards, the record of the flush says that
 * its sstables are to be built (see {@link ShardQueue#notCommitted}): what the shard holds of E stays queued, and its
 * commit, if running, goes on. The next flushes do the same, without a wait, until a commit that started after the wait
 * ended leaves nothing it applied uncommitted and the shard is no longer full by the time that it needs. A flush does
 * the same at once with a shard that needs more time to apply what it holds than the flush can wait.
 * <p>
 * A shard of a stalled data directory gets a gap at once (see {@link ShardQueue#gap}), which drops what it holds of E;
 * a flush that waits stops waiting for the shards of a directory when it stalls. When the task fails, every shard that
 * is not done gets a gap, or fails when the epoch is not known.
 * <p>
 * An entry never reads the memtable: a write entry holds its own copy of the value, and a refresh entry reads the
 * table, so an expired wait, after which the memtable is released, leaves nothing that reads it.
 * <p>
 * The budget of a flush is kept until its epoch ends, for the commit hook of the flush, which waits for the record of
 * the flush with what the budget has left (see {@link #awaitRecord}). The epoch of a failed flush does not end before
 * the node restarts. Thread-safe.
 */
public final class TableFlushes
{
    private static final Logger logger = LoggerFactory.getLogger(TableFlushes.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    /** How often a wait for a commit looks whether it is stopped. */
    private static final long COMMIT_POLL_MILLIS = 100;

    private final String table;
    private final TableQueues queues;
    private final NodeFlushes node;
    private final long bootCounter;
    private final LongSupplier journalSequence;
    private final List<ShardFlush> shards;
    /** The budgets of the flushes whose epoch has not ended, by epoch. */
    private final Map<Long, FlushBudget> budgets = new ConcurrentHashMap<>();
    private final LongAdder gaps = new LongAdder();
    private final LongAdder failedCommits = new LongAdder();
    /** The epochs of the flushes that run and left out a shard. */
    private final Set<Long> notWaitedFor = ConcurrentHashMap.newKeySet();
    private final LongAdder expiredWaits = new LongAdder();
    /** Guarded by this. */
    private boolean closed;
    /** The shards whose commit is submitted or running. Guarded by this. */
    private int committing;

    /**
     * @param queues of the open shards of the table
     * @param bootCounter written in the commits
     * @param journalSequence gives the last durable sequence of the journal, which a commit takes when it begins
     */
    public TableFlushes(TableQueues queues, NodeFlushes node, long bootCounter, LongSupplier journalSequence)
    {
        this.table = queues.toString();
        this.queues = queues;
        this.node = node;
        this.bootCounter = bootCounter;
        this.journalSequence = journalSequence;
        List<ShardFlush> list = new ArrayList<>();
        for (ShardQueue queue : queues.queues())
            list.add(new ShardFlush(queue));
        this.shards = List.copyOf(list);
    }

    /**
     * @param sstablesWritten whether the sstable writers of the flush have finished
     * @return the flush task of the memtable, which never throws
     */
    public Callable<?> task(Memtable memtable, BooleanSupplier sstablesWritten)
    {
        return () -> {
            flush(memtable, sstablesWritten);
            return null;
        };
    }

    private void flush(Memtable memtable, BooleanSupplier sstablesWritten)
    {
        boolean longWait = false;
        long epoch = 0;
        boolean awaiting = false;
        try
        {
            epoch = queues.epochOf(memtable);
            longWait = node.tryLongWait();
            FlushBudget budget = new FlushBudget(node.now(), node.flushWaitNanos(), longWait);
            budgets.put(epoch, budget);
            awaiting = true;
            await(epoch, budget, sstablesWritten);
        }
        catch (Throwable t)
        {
            logger.error("The flush task of the JSON index of {} failed", table, t);
            // a failed wait gives its own gaps
            if (!awaiting)
                notWaited(epoch, Collections.emptySet(), t);
            JVMStabilityInspector.inspectThrowable(t);
        }
        finally
        {
            if (longWait)
                node.endLongWait();
            if (notWaitedFor.remove(epoch))
                expiredWaits.increment();
        }
    }

    private void await(long epoch, FlushBudget budget, BooleanSupplier sstablesWritten)
    {
        List<Waiting> waiting = new ArrayList<>(shards.size());
        // the shards that are done or have their gap
        Set<ShardFlush> settled = Collections.newSetFromMap(new IdentityHashMap<>());
        try
        {
            long deadline = budget.shardsDeadline();
            for (ShardFlush shard : shards)
            {
                shard.queue.flushing(epoch);
                if (shard.queue.hasFailed())
                    continue;
                if (shard.isLeftOut())
                {
                    notCommitted(shard, epoch, "an earlier flush stopped waiting for it, and since then it did not " +
                                               "commit or is still full");
                    settled.add(shard);
                    shard.requestCommit();
                }
                else if (node.isStalled(shard.queue.dataDirectory()))
                {
                    gap(shard, epoch, "its data directory is stalled");
                    settled.add(shard);
                }
                else if (shard.neededNanos() > deadline - node.now())
                {
                    leaveOut(shard, epoch, "it needs " + TimeUnit.NANOSECONDS.toSeconds(shard.neededNanos()) +
                                           " s to apply and commit what it holds, more than the flush can wait");
                    settled.add(shard);
                }
                else
                {
                    waiting.add(new Waiting(shard, shard.queue.drained(epoch)));
                }
            }

            boolean replay = node.isCommitLogReplay();
            long parkedSince = Long.MAX_VALUE;
            while (true)
            {
                // the shards close: what they miss no longer matters
                if (isClosed())
                    return;
                Iterator<Waiting> iterator = waiting.iterator();
                while (iterator.hasNext())
                {
                    Waiting shard = iterator.next();
                    if (shard.isDone())
                    {
                        iterator.remove();
                        settled.add(shard.shard);
                        ShardQueue queue = shard.shard.queue;
                        // marked by the queue: the flush has nothing to wait for
                        if (!queue.hasFailed() && queue.hasGap(epoch))
                            countGap(shard.shard, epoch, "it has dropped writes of the epoch, or a refresh entry of " +
                                                         "the epoch waits for a stalled data directory");
                    }
                    else if (node.isStalled(shard.shard.queue.dataDirectory()))
                    {
                        iterator.remove();
                        gap(shard.shard, epoch, "its data directory stalled");
                        settled.add(shard.shard);
                    }
                }
                if (waiting.isEmpty())
                    return;

                long now = node.now();
                if (now - deadline >= 0)
                {
                    end(waiting, settled, epoch, "its time ran out");
                    return;
                }
                if (!replay && node.hasBlockedWrites())
                {
                    if (parkedSince == Long.MAX_VALUE)
                        parkedSince = now;
                    else if (now - parkedSince >= NodeFlushes.PARKED_NANOS && sstablesWritten.getAsBoolean())
                    {
                        end(waiting, settled, epoch, "writes are parked for memtable space");
                        return;
                    }
                }
                else
                {
                    parkedSince = Long.MAX_VALUE;
                }
                if (Thread.currentThread().isInterrupted())
                {
                    end(waiting, settled, epoch, "its thread was interrupted");
                    return;
                }
                node.pause(Math.min(NodeFlushes.POLL_NANOS, deadline - now));
            }
        }
        catch (Throwable t)
        {
            notWaited(epoch, settled, t);
            throw t;
        }
        finally
        {
            for (ShardFlush shard : shards)
                shard.queue.flushed(epoch);
        }
    }

    /**
     * The wait ends with these shards not done: none is waited for until it commits.
     */
    private void end(List<Waiting> waiting, Set<ShardFlush> settled, long epoch, String reason)
    {
        for (Waiting shard : waiting)
        {
            leaveOut(shard.shard, epoch, "the wait for it ended: " + reason);
            settled.add(shard.shard);
        }
        waiting.clear();
    }

    /** The flush does not wait for the shard, nor do the next ones until it has recovered. */
    private void leaveOut(ShardFlush shard, long epoch, String reason)
    {
        shard.expire();
        notCommitted(shard, epoch, reason);
        // a commit that runs now started before the expiry: the next one ends it
        shard.requestCommit();
    }

    /**
     * The flush task failed: every shard that is not settled nor failed gets a gap for the epoch, or fails when the
     * epoch is not known or its gap fails, as nothing else covers the writes of the memtable it holds.
     *
     * @param epoch 0 when not known
     */
    private void notWaited(long epoch, Set<ShardFlush> settled, Throwable failure)
    {
        for (ShardFlush shard : shards)
        {
            if (settled.contains(shard) || shard.queue.hasFailed())
                continue;
            if (epoch == 0)
            {
                shard.queue.fail(new IllegalStateException("The flush task of the JSON index of " + table + " failed " +
                                                           "before it knew the epoch of the memtable", failure));
                continue;
            }
            try
            {
                gap(shard, epoch, "the flush task failed: " + failure);
            }
            catch (RuntimeException e)
            {
                shard.queue.fail(e);
            }
        }
    }

    private void gap(ShardFlush shard, long epoch, String reason)
    {
        shard.queue.gap(epoch);
        countGap(shard, epoch, reason);
    }

    private void notCommitted(ShardFlush shard, long epoch, String reason)
    {
        shard.queue.notCommitted(epoch);
        countGap(shard, epoch, reason);
    }

    private void countGap(ShardFlush shard, long epoch, String reason)
    {
        gaps.increment();
        notWaitedFor.add(epoch);
        noSpamLogger.warn("The flush of {} goes on without the JSON index shard {}: {}. Its sstables, of the epoch " +
                          "{}, are recorded to be built for the shard", table, shard.queue, reason, epoch);
    }

    private synchronized boolean isClosed()
    {
        return closed;
    }

    /**
     * The epoch has ended: the versions of its memtable are in live sstables and the shards hold them or have their gap
     * recorded, or they are gone with the memtable. Its budget and its gaps are forgotten.
     */
    public void epochEnded(long epoch)
    {
        budgets.remove(epoch);
        queues.endEpoch(epoch);
    }

    /** The record of a flush, on its way to the disks. */
    public interface FlushRecord
    {
        /**
         * @param byOne whether one copy that has synced it is enough
         */
        boolean isSynced(boolean byOne);

        /** @return whether it can still be synced soon: false when no disk takes it, which nobody waits for */
        boolean isExpected();
    }

    /**
     * For the commit hook of a flush, on its flush thread: waits until the record of the flush is durable, or for
     * {@link FlushBudget#RECORD_NANOS}. Once a write is parked for memtable space the record has
     * {@link FlushBudget#PARKED_RECORD_NANOS} more at most, and none once a copy has synced it, but during commit log
     * replay, in which no client waits. The record stays on its way when the wait ends.
     *
     * @return whether the record is durable
     */
    public boolean awaitRecord(FlushRecord record)
    {
        boolean replay = node.isCommitLogReplay();
        long start = node.now();
        long parkedAt = Long.MAX_VALUE;
        while (!record.isSynced(parkedAt != Long.MAX_VALUE))
        {
            long now = node.now();
            if (parkedAt == Long.MAX_VALUE && !replay && node.hasBlockedWrites())
            {
                parkedAt = now;
                continue;
            }
            long left = FlushBudget.recordDeadline(start, parkedAt) - now;
            if (left <= 0 || !record.isExpected() || isClosed() || Thread.currentThread().isInterrupted())
                return false;
            node.pause(Math.min(NodeFlushes.POLL_NANOS, left));
        }
        return record.isSynced(false);
    }

    /**
     * For the commit hook of a flush, which runs after the flush task of its memtable.
     *
     * @return the budget of the flush of the memtable, null when its flush task did not run or its epoch has ended
     */
    @Nullable
    public FlushBudget budgetOf(Memtable memtable)
    {
        return budgets.get(queues.epochs().knownEpochOf(memtable));
    }

    /**
     * No commit starts from now on, and a waiting flush stops waiting without a gap. Waits for the commits that run.
     *
     * @return false when a commit still runs after the timeout, or the thread is interrupted, which stays set
     */
    public boolean close(long timeout, TimeUnit unit)
    {
        long deadline = nanoTime() + unit.toNanos(timeout);
        synchronized (this)
        {
            closed = true;
            while (committing > 0)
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
     * Commits the changes that the shard has now, as a flush does, and waits for it, however long it takes: not for a
     * flush thread.
     *
     * @param isStopped looked at now and then, ends the wait
     * @return whether they are committed; false when the shard fails or closes, or when stopped
     */
    public boolean commit(ShardQueue queue, BooleanSupplier isStopped) throws InterruptedException
    {
        long target = queue.appliedChanges();
        if (queue.committedChanges() < target)
            requestCommit(queue);
        synchronized (this)
        {
            while (queue.committedChanges() < target)
            {
                if (closed || queue.hasFailed() || queue.isClosed() || isStopped.getAsBoolean())
                    return false;
                // a commit that ends notifies
                wait(COMMIT_POLL_MILLIS);
            }
        }
        return true;
    }

    /** @return how many times a flush left out a shard so far, whose sstables are then to be built for it */
    public long gaps()
    {
        return gaps.sum();
    }

    /** @return the flushes that did not wait for every shard so far, each of which left out at least one */
    public long expiredWaits()
    {
        return expiredWaits.sum();
    }

    /** @return the commits that failed so far */
    public long failedCommits()
    {
        return failedCommits.sum();
    }

    /** Asks for a commit of every shard that changed since its last one. Waits for nothing. */
    public void requestCommits()
    {
        for (ShardFlush shard : shards)
            shard.requestCommit();
    }

    /** Asks for a commit of the shard of the queue, as a flush whose entries are drained does. Waits for nothing. */
    public void requestCommit(ShardQueue queue)
    {
        for (ShardFlush shard : shards)
        {
            if (shard.queue == queue)
                shard.requestCommit();
        }
    }

    /** @return the shards whose commit is submitted or running */
    @VisibleForTesting
    synchronized int committing()
    {
        return committing;
    }

    /** @return the flushes whose epoch has not ended */
    @VisibleForTesting
    public int keptBudgets()
    {
        return budgets.size();
    }

    @Override
    public String toString()
    {
        return table;
    }

    /**
     * A shard that a flush waits for: first for its entries, then for a commit that holds them.
     */
    private static final class Waiting
    {
        final ShardFlush shard;
        final ShardQueue.Barrier drained;
        /** The changes that the commit must hold, -1 until the entries are drained. */
        long target = -1;

        Waiting(ShardFlush shard, ShardQueue.Barrier drained)
        {
            this.shard = shard;
            this.drained = drained;
        }

        /**
         * @return whether the flush waits for it no more, as it is done or failed; asks for its commit once its entries
         * are drained
         */
        boolean isDone()
        {
            ShardQueue queue = shard.queue;
            if (queue.hasFailed())
                return true;
            if (target < 0)
            {
                if (!drained.isPassed())
                    return false;
                target = queue.appliedChanges();
                if (queue.committedChanges() >= target)
                    return true;
                shard.requestCommit();
                return false;
            }
            return queue.committedChanges() >= target;
        }
    }

    /**
     * The commits of one shard: one at a time, and one more when another is asked for while one runs.
     */
    private final class ShardFlush
    {
        final ShardQueue queue;
        /** Whether a flush stopped waiting for the shard, and it has not recovered since. Guarded by the flushes. */
        boolean expired;
        /**
         * Whether a commit that started after it last expired left nothing applied before it uncommitted. Guarded by
         * the flushes.
         */
        boolean committedSince;
        /** Guarded by the flushes. */
        boolean commitRunning;
        /** Guarded by the flushes. */
        boolean commitAgain;
        /** The commits started so far. Guarded by the flushes. */
        long commitsStarted;
        /** {@link #commitsStarted} when it last expired. Guarded by the flushes. */
        long expiredAfter;
        /** When the commit that runs was submitted. Written by the thread that submits it, before. */
        private volatile long submittedNanos;
        /** What the last commit that wrote took, with its wait for a thread. */
        private volatile long commitNanos;

        ShardFlush(ShardQueue queue)
        {
            this.queue = queue;
        }

        void expire()
        {
            synchronized (TableFlushes.this)
            {
                expired = true;
                committedSince = false;
                expiredAfter = commitsStarted;
            }
        }

        /**
         * @return whether the shard is not waited for: since a flush stopped waiting for it, it has not committed, or
         * it is full by the time that it needs
         */
        boolean isLeftOut()
        {
            synchronized (TableFlushes.this)
            {
                if (expired && committedSince && !queue.isFullByTime())
                    expired = false;
                return expired;
            }
        }

        /** @return the time until the shard has applied and committed what it holds, as last estimated */
        long neededNanos()
        {
            if (queue.pending() == 0 && queue.committedChanges() == queue.appliedChanges())
                return 0;
            return queue.workNanos() + commitNanos;
        }

        void requestCommit()
        {
            synchronized (TableFlushes.this)
            {
                if (closed)
                    return;
                if (commitRunning)
                {
                    commitAgain = true;
                    return;
                }
                commitRunning = true;
                committing++;
            }
            submit();
        }

        private void submit()
        {
            submittedNanos = node.now();
            try
            {
                node.commitExecutor(queue.dataDirectory()).execute(this::commit);
            }
            catch (RejectedExecutionException e)
            {
                logger.warn("The commit of the JSON index shard {} of {} was not started, nor any asked for " +
                            "meanwhile: {}", queue, table, e.getMessage());
                commitEnded();
            }
        }

        private void commit()
        {
            IndexerPool.DirectoryWork work = null;
            boolean committed = false;
            // whether every change applied before the commit started is committed
            boolean caughtUp = false;
            long started = 0;
            Throwable failure = null;
            try
            {
                synchronized (TableFlushes.this)
                {
                    commitAgain = false;
                    started = ++commitsStarted;
                    if (closed)
                        return;
                }
                if (!queue.hasFailed())
                {
                    // a commit that has nothing to write is no work in the directory, which a stall would not end
                    if (queue.appliedChanges() != queue.committedChanges())
                    {
                        work = node.pool().workStarted(queue.dataDirectory());
                        committed = queue.commit(bootCounter, journalSequence.getAsLong());
                    }
                    caughtUp = true;
                    if (committed)
                        commitNanos = node.now() - submittedNanos;
                }
            }
            catch (Throwable t)
            {
                failure = t;
            }
            finally
            {
                try
                {
                    if (work != null)
                        work.ended(committed);
                    if (failure != null)
                        markFailed(failure);
                }
                finally
                {
                    ended(started, caughtUp, failure);
                }
            }
        }

        /**
         * The commit that started as {@code started} has ended.
         *
         * @param caughtUp whether every change applied before it started is committed
         */
        private void ended(long started, boolean caughtUp, @Nullable Throwable failure)
        {
            boolean again;
            // decided and cleared at once: a request that comes in meanwhile sees either the commit running and
            // asks for one more, which this one starts, or no commit running, and starts one itself
            synchronized (TableFlushes.this)
            {
                if (caughtUp && started > expiredAfter)
                    committedSince = true;
                again = commitAgain && !closed && failure == null;
                if (!again)
                {
                    commitRunning = false;
                    committing--;
                    TableFlushes.this.notifyAll();
                }
            }
            if (failure != null)
                JVMStabilityInspector.inspectThrowable(failure);
            if (again)
                submit();
        }

        private void markFailed(Throwable failure)
        {
            failedCommits.increment();
            boolean closing = isClosed();
            // a shard that closes meanwhile fails its commit as expected
            if (!closing)
                queue.fail(failure);
        }

        private void commitEnded()
        {
            synchronized (TableFlushes.this)
            {
                commitAgain = false;
                commitRunning = false;
                committing--;
                TableFlushes.this.notifyAll();
            }
        }
    }
}
