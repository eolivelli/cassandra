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
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.NamedThreadFactory;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.NoSpamLogger;

/**
 * The {@link MergeExecutor} of the node: a fixed number of threads of its own, which run the merges of every shard.
 * <ul>
 * <li>The tables take turns: the next merge is one of the table whose turn is the oldest. Within a table, the live
 * merges of shards whose backlog is above the effective limit go first; then a merge that the threads have passed over
 * {@link #MAX_PASSES} times for another merge of the table, the oldest first; then the smallest. While both a merge
 * above the limit and a merge passed over that often wait, the two groups take every other turn of the table, and
 * within each group too a merge passed over that often goes first. A merge therefore starts after at most
 * {@link #MAX_PASSES} merges of its table that a thread able to run it started instead, then at most two for itself
 * and for each merge of the table passed over that often before it.</li>
 * <li>One thread runs only merges of at most {@link #SMALL_MERGE_BYTES}, so that large merges never hold up the small
 * ones that keep the number of segments down.</li>
 * <li>The merges of a data directory share its rate, {@link MergeSettings#throughput}. The live merges are guaranteed
 * {@link MergeSettings#liveSharePercent} of it, from {@link #MIN_LIVE_SHARE_PERCENT} to
 * {@link #MAX_LIVE_SHARE_PERCENT}%, and the others the rest; a kind that has no merge running lends its share. While a
 * live merge of a shard whose backlog is above the effective limit waits or runs in a data directory, no merge that is
 * not live starts there, except those of shards above the limit, so that the live merges get the whole rate once the
 * others have ended.</li>
 * <li>A merge pauses only when it is at least {@link #MIN_PAUSE_MILLIS} ahead of its rate, as a pause shorter than
 * that would cost more than it waits; it may then be up to twice that ahead of its rate. When the rate changes, a
 * merge that waits for it writes again, and the bytes owed take their time at the new rate. A merge that waits for its
 * rate looks at {@link MergeTask#isStopped} at least every {@link #STOP_CHECK_MILLIS} milliseconds. A thread is never
 * interrupted.</li>
 * </ul>
 */
public final class NodeMergeExecutor implements MergeExecutor
{
    private static final Logger logger = LoggerFactory.getLogger(NodeMergeExecutor.class);

    static final long STOP_CHECK_MILLIS = 50;
    static final long MIN_PAUSE_MILLIS = 5;
    /** The largest merge, in {@link MergeTask#estimatedBytes}, that the thread kept for small merges runs. */
    static final long SMALL_MERGE_BYTES = 256L << 20;
    /** The times a merge is passed over for another merge of its table before it goes first. */
    static final int MAX_PASSES = 8;
    static final int MIN_LIVE_SHARE_PERCENT = 10;
    /** The other merges always keep a share, so that they end and free their thread. */
    static final int MAX_LIVE_SHARE_PERCENT = 90;
    private static final long NO_LIMIT = Long.MAX_VALUE;
    private static final double MAX_DEBT_NANOS = Long.MAX_VALUE / 4;

    /**
     * Time for the throttle, which the tests replace.
     */
    @VisibleForTesting
    interface Time
    {
        Time SYSTEM = new Time()
        {
            @Override
            public long nanoTime()
            {
                return Clock.Global.nanoTime();
            }

            @Override
            public void sleep(long nanos) throws InterruptedException
            {
                TimeUnit.NANOSECONDS.sleep(nanos);
            }
        };

        long nanoTime();

        void sleep(long nanos) throws InterruptedException;
    }

    private static final class Waiting
    {
        final MergeTask task;
        final long order;
        /** The merges of its table that a thread able to run it started instead. */
        int passes;

        Waiting(MergeTask task, long order)
        {
            this.task = task;
            this.order = order;
        }
    }

    private static final class Turn
    {
        /** The order of the last merge of the table that a thread took. */
        long last;
        /** Whether an aged merge goes next rather than a merge of a shard above the limit, when both wait. */
        boolean agedNext = true;
    }

    private final MergeSettings settings;
    private final MergeGuard guard;
    private final Time clock;

    private final Object lock = new Object();
    private final List<Waiting> waiting = new ArrayList<>();
    /** The merges taken by a thread, until {@link MergeGuard#ended} has returned. */
    private final Set<MergeTask> running = new LinkedHashSet<>();
    /** The turns of the tables that had a merge, kept while one of their merges may wait behind another table. */
    private final Map<String, Turn> turns = new HashMap<>();
    private final List<Thread> threads = new ArrayList<>();
    private long order;
    private boolean shutdown;

    private volatile long backlogLimit = NO_LIMIT;
    private final Map<Path, DirectoryRate> rates = new ConcurrentHashMap<>();

    /**
     * @param count the number of merges that run at once; with two or more, one of them runs only small merges
     */
    public NodeMergeExecutor(int count, MergeSettings settings, MergeGuard guard)
    {
        this(count, settings, guard, Time.SYSTEM);
    }

    @VisibleForTesting
    NodeMergeExecutor(int count, MergeSettings settings, MergeGuard guard, Time clock)
    {
        if (count < 1)
            throw new IllegalArgumentException("At least one merge thread, not " + count);
        this.settings = settings;
        this.guard = guard;
        this.clock = clock;
        for (int i = 0; i < count; i++)
        {
            boolean small = i == 0 && count > 1;
            threads.add(NamedThreadFactory.createThread(null, () -> work(small), "JsonIndexMerge:" + i, true));
        }
        for (Thread thread : threads)
            thread.start();
    }

    @Override
    public void submit(MergeTask task)
    {
        synchronized (lock)
        {
            if (!shutdown)
            {
                waiting.add(new Waiting(task, order++));
                lock.notifyAll();
                return;
            }
        }
        task.stop();
    }

    @Override
    public Collection<MergeTask> merges()
    {
        synchronized (lock)
        {
            List<MergeTask> merges = new ArrayList<>(waiting.size() + running.size());
            for (Iterator<Waiting> iterator = waiting.iterator(); iterator.hasNext(); )
            {
                MergeTask task = iterator.next().task;
                if (task.isStopped())
                    iterator.remove();
                else
                    merges.add(task);
            }
            merges.addAll(running);
            return merges;
        }
    }

    @Override
    public void setEffectiveBacklogLimit(int segments)
    {
        synchronized (lock)
        {
            backlogLimit = segments;
            // merges held back by the old limit may start
            lock.notifyAll();
        }
    }

    /**
     * @return the bytes that the merges of the kind have written in the data directory since the executor started
     */
    public long writtenBytes(Path dataDirectory, MergeTask.Kind kind)
    {
        DirectoryRate rate = rates.get(dataDirectory);
        return rate == null ? 0 : (kind == MergeTask.Kind.LIVE ? rate.liveWritten : rate.othersWritten).sum();
    }

    @Override
    public boolean shutdown(long timeout, TimeUnit unit) throws InterruptedException
    {
        List<MergeTask> stopped = new ArrayList<>();
        synchronized (lock)
        {
            shutdown = true;
            for (Waiting next : waiting)
                stopped.add(next.task);
            waiting.clear();
            stopped.addAll(running);
            lock.notifyAll();
        }
        for (MergeTask task : stopped)
            task.stop();
        long deadline = Clock.Global.nanoTime() + unit.toNanos(timeout);
        synchronized (lock)
        {
            while (!running.isEmpty())
            {
                long left = deadline - Clock.Global.nanoTime();
                if (left <= 0)
                    return false;
                TimeUnit.NANOSECONDS.timedWait(lock, left);
            }
        }
        for (Thread thread : threads)
        {
            // they have nothing left to do; zero would wait for ever
            thread.join(Math.max(1, TimeUnit.NANOSECONDS.toMillis(deadline - Clock.Global.nanoTime())));
            if (thread.isAlive())
                return false;
        }
        return true;
    }

    private void work(boolean small)
    {
        while (true)
        {
            MergeTask task;
            synchronized (lock)
            {
                while ((task = next(small)) == null)
                {
                    if (shutdown)
                        return;
                    try
                    {
                        // a merge that holds the others back may be stopped, or its backlog fall, without notice
                        lock.wait(TimeUnit.SECONDS.toMillis(1));
                    }
                    catch (InterruptedException e)
                    {
                        // nobody interrupts these threads, and the merges that wait need them
                    }
                }
                running.add(task);
            }
            try
            {
                run(task);
            }
            catch (Throwable t)
            {
                JVMStabilityInspector.inspectThrowable(t);
                logger.error("Unexpected error of the merge of {}", task.shardDirectory(), t);
            }
            finally
            {
                // an interrupt, as from a guard, would give up every later merge of the thread
                Thread.interrupted();
                synchronized (lock)
                {
                    running.remove(task);
                    lock.notifyAll();
                }
            }
        }
    }

    private boolean isLive(MergeTask task)
    {
        return task.kind() == MergeTask.Kind.LIVE;
    }

    private boolean isAboveLimit(MergeTask task)
    {
        return isLive(task) && task.backlogSegments() > backlogLimit;
    }

    /**
     * @return the data directories where a live merge of a shard above the effective backlog limit waits or runs
     */
    private Set<Path> heldDirectories()
    {
        Set<Path> held = new HashSet<>();
        for (Waiting next : waiting)
        {
            if (!next.task.isStopped() && isAboveLimit(next.task))
                held.add(settings.dataDirectory(next.task.shardDirectory()));
        }
        for (MergeTask task : running)
        {
            if (isAboveLimit(task))
                held.add(settings.dataDirectory(task.shardDirectory()));
        }
        return held;
    }

    /**
     * The merges of a table that a thread may take, by group.
     */
    private final class TableCandidates
    {
        /** The best live merge of a shard above the effective limit. */
        Waiting above;
        /** The oldest of the other merges that were passed over {@link #MAX_PASSES} times. */
        Waiting aged;
        /** The smallest of the others. */
        Waiting smallest;

        void add(Waiting next)
        {
            if (isAboveLimit(next.task))
            {
                if (above == null || isBefore(next, above))
                    above = next;
            }
            else if (isAged(next))
            {
                if (aged == null || next.order < aged.order)
                    aged = next;
            }
            else if (smallest == null || isBefore(next, smallest))
            {
                smallest = next;
            }
        }

        Waiting choose(Turn turn)
        {
            if (above != null && aged != null)
                return turn == null || turn.agedNext ? aged : above;
            return above != null ? above : aged != null ? aged : smallest;
        }
    }

    /**
     * @return the next merge to run, removed from those that wait; null when there is none for this thread
     */
    private MergeTask next(boolean small)
    {
        Set<Path> held = heldDirectories();
        Map<String, TableCandidates> tables = new HashMap<>();
        List<Waiting> candidates = new ArrayList<>();
        long oldestWaitingTurn = Long.MAX_VALUE;
        for (Iterator<Waiting> iterator = waiting.iterator(); iterator.hasNext(); )
        {
            Waiting next = iterator.next();
            // given up while it waited: dropped without asking the guard
            if (next.task.isStopped())
            {
                iterator.remove();
                continue;
            }
            Turn turn = turns.get(next.task.tableName());
            oldestWaitingTurn = Math.min(oldestWaitingTurn, turn == null ? -1 : turn.last);
            if (small && next.task.estimatedBytes() > SMALL_MERGE_BYTES)
                continue;
            // the background merges of a shard above the limit are among those that bring its backlog down
            if (!isLive(next.task) && next.task.backlogSegments() <= backlogLimit
                && held.contains(settings.dataDirectory(next.task.shardDirectory())))
                continue;
            candidates.add(next);
            tables.computeIfAbsent(next.task.tableName(), table -> new TableCandidates()).add(next);
        }
        // a turn older than those of all the tables that wait orders as no turn at all
        long oldest = oldestWaitingTurn;
        turns.values().removeIf(turn -> turn.last < oldest);

        Waiting chosen = null;
        long chosenTurn = 0;
        for (Map.Entry<String, TableCandidates> entry : tables.entrySet())
        {
            Turn turn = turns.get(entry.getKey());
            long last = turn == null ? -1 : turn.last;
            Waiting next = entry.getValue().choose(turn);
            if (chosen == null || last < chosenTurn || (last == chosenTurn && isBefore(next, chosen)))
            {
                chosen = next;
                chosenTurn = last;
            }
        }
        if (chosen == null)
            return null;
        waiting.remove(chosen);
        String table = chosen.task.tableName();
        TableCandidates choices = tables.get(table);
        Turn turn = turns.computeIfAbsent(table, name -> new Turn());
        turn.last = order++;
        if (choices.above != null && choices.aged != null)
            turn.agedNext = chosen == choices.above;
        for (Waiting passed : candidates)
        {
            if (passed != chosen && passed.task.tableName().equals(table))
                passed.passes++;
        }
        return chosen.task;
    }

    private static boolean isAged(Waiting waiting)
    {
        return waiting.passes >= MAX_PASSES;
    }

    /**
     * The order of the merges: those of shards above the limit first, then the aged ones, the oldest first, then the
     * smallest.
     */
    private boolean isBefore(Waiting first, Waiting second)
    {
        boolean firstAbove = isAboveLimit(first.task);
        if (firstAbove != isAboveLimit(second.task))
            return firstAbove;
        boolean firstAged = isAged(first);
        if (firstAged != isAged(second))
            return firstAged;
        if (firstAged)
            return first.order < second.order;
        long firstBytes = first.task.estimatedBytes();
        long secondBytes = second.task.estimatedBytes();
        return firstBytes < secondBytes || (firstBytes == secondBytes && first.order < second.order);
    }

    private void run(MergeTask task)
    {
        if (task.isStopped())
            return;
        DirectoryRate rate = null;
        boolean started = false;
        try
        {
            rate = rates.computeIfAbsent(settings.dataDirectory(task.shardDirectory()), DirectoryRate::new);
            started = guard.tryStart(task);
        }
        finally
        {
            // a merge that is neither run nor stopped would keep its segments from any other merge
            if (!started)
                task.stop();
        }
        if (!started)
            return;
        DirectoryRate throttle = rate;
        throttle.started(task);
        try
        {
            task.run(bytes -> throttle.beforeWrite(task, bytes));
        }
        finally
        {
            throttle.ended(task);
            guard.ended(task);
        }
    }

    /**
     * @return the rate that the merge has now, in bytes per second
     */
    @VisibleForTesting
    double bytesPerSecond(MergeTask task)
    {
        DirectoryRate rate = rates.get(settings.dataDirectory(task.shardDirectory()));
        return rate == null ? 0 : rate.bytesPerSecond(isLive(task));
    }

    /**
     * The rate of the merges of a data directory: one schedule for the live merges and one for the others, each with
     * its share of the rate.
     */
    private final class DirectoryRate
    {
        private final Path directory;
        private final Set<MergeTask> live = ConcurrentHashMap.newKeySet();
        private final Set<MergeTask> others = ConcurrentHashMap.newKeySet();
        private final LongAdder liveWritten = new LongAdder();
        private final LongAdder othersWritten = new LongAdder();
        /** When each kind may write again. */
        private long liveFree;
        private long othersFree;
        /** The rate of the last reservation of each kind. */
        private double liveRate;
        private double othersRate;

        private DirectoryRate(Path directory)
        {
            this.directory = directory;
        }

        private void started(MergeTask task)
        {
            (isLive(task) ? live : others).add(task);
        }

        private void ended(MergeTask task)
        {
            live.remove(task);
            others.remove(task);
        }

        /**
         * @return the rate of the kind, infinite for no limit
         */
        private double bytesPerSecond(boolean isLive)
        {
            long throughput = settings.throughput(directory);
            if (throughput <= 0)
            {
                NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 1, TimeUnit.MINUTES,
                                 "The merge throughput of {} is {}, not more than 0: its merges are not limited",
                                 directory, throughput);
                return Double.POSITIVE_INFINITY;
            }
            int percent = settings.liveSharePercent();
            if (percent < MIN_LIVE_SHARE_PERCENT || percent > MAX_LIVE_SHARE_PERCENT)
            {
                NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 1, TimeUnit.MINUTES,
                                 "The live share of the merges is {}%, out of {} to {}: the nearest is used",
                                 percent, MIN_LIVE_SHARE_PERCENT, MAX_LIVE_SHARE_PERCENT);
                percent = Math.max(MIN_LIVE_SHARE_PERCENT, Math.min(MAX_LIVE_SHARE_PERCENT, percent));
            }
            double liveShare = percent / 100.0;
            if (isLive)
                return others.isEmpty() ? throughput : throughput * liveShare;
            return live.isEmpty() ? throughput : throughput * (1 - liveShare);
        }

        /**
         * Waits until the merge may write so many bytes, until it is stopped or until the rate of its kind changes.
         */
        private void beforeWrite(MergeTask task, long bytes)
        {
            if (task.isStopped())
                return;
            boolean isLive = isLive(task);
            (isLive ? liveWritten : othersWritten).add(bytes);
            double rate = bytesPerSecond(isLive);
            if (rate == Double.POSITIVE_INFINITY)
                return;
            long wait = reserve(isLive, bytes, rate);
            if (wait >= TimeUnit.MILLISECONDS.toNanos(MIN_PAUSE_MILLIS))
                sleep(task, wait, isLive, rate);
        }

        /**
         * Takes the time that the bytes need from the schedule of the kind, from the end of the bytes before them. Up
         * to {@link #MIN_PAUSE_MILLIS} not used is kept, so that a pause longer than asked for is made up. When the
         * rate has changed, the bytes still owed take their time at the new rate.
         *
         * @return how long the merge is ahead of the schedule
         */
        private synchronized long reserve(boolean isLive, long bytes, double rate)
        {
            long now = clock.nanoTime();
            long pause = TimeUnit.MILLISECONDS.toNanos(MIN_PAUSE_MILLIS);
            long free = isLive ? liveFree : othersFree;
            double last = isLive ? liveRate : othersRate;
            // capped so that an extreme change of the rate cannot overflow into a debt forgiven
            if (rate != last && free > now)
                free = now + (long) Math.min((free - now) * last / rate, MAX_DEBT_NANOS);
            if (isLive)
                liveRate = rate;
            else
                othersRate = rate;
            long start = Math.max(free, now - pause);
            long end = start + (long) (bytes * 1e9 / rate);
            if (isLive)
                liveFree = end;
            else
                othersFree = end;
            return start - now;
        }

        /**
         * Sleeps until the time is over, the merge is stopped or the rate of its kind has changed.
         */
        private void sleep(MergeTask task, long nanos, boolean isLive, double rate)
        {
            long step = TimeUnit.MILLISECONDS.toNanos(STOP_CHECK_MILLIS);
            for (long left = nanos; left > 0; left -= step)
            {
                if (task.isStopped() || bytesPerSecond(isLive) != rate)
                    return;
                try
                {
                    clock.sleep(Math.min(step, left));
                }
                catch (InterruptedException e)
                {
                    // nobody interrupts the thread of a merge; give the merge up as the engine would
                    Thread.currentThread().interrupt();
                    task.stop();
                    return;
                }
            }
        }
    }
}
