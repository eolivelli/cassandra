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

package org.apache.cassandra.index.json.lifecycle;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.db.memtable.AbstractAllocatorMemtable;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.builds.TableBuilds;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.index.json.write.TableQueues;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.FutureCombiner;
import org.apache.cassandra.utils.concurrent.Refs;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * Builds, while the node runs, the rows of the writes that the shards of a table dropped. The reads refuse the slice of
 * such a shard from the first dropped write on. The rows are in the sstables of the flushes of their memtables, which
 * the journal has as pending for the slice: once the shard {@linkplain ShardQueue#takesBuild takes} what a build reads,
 * as until then the build would hold the only one that the table runs, those are built for it alone, and the slice is
 * served again when nothing of it is pending and the shard has no gap for a memtable that is not flushed. A write
 * dropped meanwhile keeps the slice refused, and its sstable is built next.
 * <p>
 * The rows of the memtable that takes the writes are in no sstable yet: a flush of it is asked for when a shard that
 * is under {@code admission_high_mark} lacks some, once per {@code gap_flush_min_interval} at most.
 * <p>
 * The sstables of a flush that did not wait for a healthy shard are for its own commit (see {@link FlushRecords}), and
 * are built here only when that commit can no longer come.
 * <p>
 * This looks once a second, as long as something is left. It ends nothing for a failed shard, an sstable that left the
 * table before its build, a flush that failed, nor after a build that the user stopped.
 * <p>
 * Thread-safe. The lock of this object is taken before that of the builds, and after that of a queue by {@link #look}
 * alone.
 */
final class GapBuilds
{
    private static final Logger logger = LoggerFactory.getLogger(GapBuilds.class);

    private static final long CHECK_MILLIS = 1000;

    private final ColumnFamilyStore table;
    private final TableQueues queues;
    private final FlushRecords flushRecords;
    private final SSTableRecords sstables;
    private final TableBuilds builds;
    /** The shards that missed writes at the last check. Used by the checks, one at a time. */
    private final Map<ShardQueue, Refused> refused = new HashMap<>();
    /** When a flush was last asked for, null before the first. Used by the checks only. */
    @Nullable
    private Long flushedNanos;
    private volatile long flushes;
    /** Guarded by this. */
    private final List<Rebuild> rebuilds = new ArrayList<>();
    /** Whether a check is scheduled or runs. Guarded by this. */
    private boolean isChecking;
    /** Whether there is something to look at since the last check started. Guarded by this. */
    private boolean isAsked;
    /** The truncates that have not ended. Guarded by this. */
    private int truncates;
    /** The truncates that have started. Guarded by this. */
    private long startedTruncates;
    /** Guarded by this. */
    private boolean isClosed;

    GapBuilds(ColumnFamilyStore table, TableQueues queues, FlushRecords flushRecords, SSTableRecords sstables,
              TableBuilds builds)
    {
        this.table = table;
        this.queues = queues;
        this.flushRecords = flushRecords;
        this.sstables = sstables;
        this.builds = builds;
    }

    /** When the first check found that a shard missed writes. */
    private static final class Refused
    {
        final long sinceNanos = nanoTime();
        /** The {@link ShardQueue#builtEntries} then. */
        final long builtEntries;
        /** The {@link ShardQueue#startedTruncates} then: others empty the shard, for a truncate or a rebuild. */
        final long truncates;

        Refused(ShardQueue queue)
        {
            this.builtEntries = queue.builtEntries();
            this.truncates = queue.startedTruncates();
        }
    }

    /** A rebuild that the user waits for. */
    private static final class Rebuild
    {
        final Future<?> build;
        /**
         * That of the memtable when the build started, which flushes it and those before; {@link Long#MAX_VALUE} until
         * then.
         */
        final AtomicLong epoch;
        final AsyncPromise<Void> served = new AsyncPromise<>();

        Rebuild(Future<?> build, AtomicLong epoch)
        {
            this.build = build;
            this.epoch = epoch;
        }
    }

    /** A shard misses writes, or the sstable of a flush has to be built for one. Waits for nothing. */
    synchronized void look()
    {
        isAsked = true;
        schedule();
    }

    /** Guarded by this. */
    private void schedule()
    {
        if (isChecking || isClosed)
            return;
        try
        {
            ScheduledExecutors.optionalTasks.schedule(this::check, CHECK_MILLIS, TimeUnit.MILLISECONDS);
            isChecking = true;
        }
        catch (RejectedExecutionException e)
        {
            logger.debug("The dropped writes of {} are not looked at, the node stops", table.metadata(), e);
        }
    }

    private void check()
    {
        synchronized (this)
        {
            if (isClosed)
                return;
            isAsked = false;
        }
        boolean isAnyLeft = true;
        try
        {
            isAnyLeft = buildAndServe();
        }
        catch (Throwable t)
        {
            // looked at again
            String message = "The writes that the JSON index of {} dropped are not built now";
            NoSpamLogger.log(logger, NoSpamLogger.Level.ERROR, message + table.metadata().id, 1, TimeUnit.MINUTES,
                             message, table.metadata(), t);
        }
        finally
        {
            synchronized (this)
            {
                isChecking = false;
                if (isAnyLeft || isAsked || !rebuilds.isEmpty())
                    schedule();
            }
        }
    }

    /** @return whether something is left to build or to serve again */
    private boolean buildAndServe()
    {
        boolean isAnyLeft = build();
        flush();
        for (ShardQueue queue : queues.queues())
        {
            Refused known = refused.get(queue);
            if (queue.missesWrites() && (known == null || known.truncates != queue.startedTruncates()))
            {
                refused.put(queue, new Refused(queue));
                logger.warn("The JSON index of {} refuses the queries of the slice {} until its rows are built again: " +
                            "{}", table.metadata(), queue.slice(), queues.losses(List.of(queue)));
            }
            Range<Token> slice = queue.slice();
            // the first look spares the writes that of the second one, under the lock of the queue
            boolean isServed = !queue.missesWrites()
                               || sstables.hasNoGap(slice) && queue.endMisses(() -> sstables.hasNoGap(slice));
            isAnyLeft |= !isServed && !queue.hasFailed();
            Refused since = isServed ? refused.remove(queue) : null;
            if (since != null && since.truncates == queue.startedTruncates())
                logger.info("The JSON index of {} serves the queries of the slice {} again, after {} ms: {} rows " +
                            "were built", table.metadata(), slice,
                            TimeUnit.NANOSECONDS.toMillis(nanoTime() - since.sinceNanos),
                            queue.builtEntries() - since.builtEntries);
        }
        if (queues.losses() == null)
            queues.forgetDrops();
        endRebuilds();
        return isAnyLeft;
    }

    /**
     * Asks for the builds of the sstables that shards lack and take now, one at a time for a shard.
     *
     * @return whether some are left
     */
    private boolean build()
    {
        long started;
        synchronized (this)
        {
            if (truncates > 0)
                return true;
            started = startedTruncates;
        }
        boolean isAnyLeft = false;
        Set<SSTableId> held = builds.held();
        for (Map.Entry<SSTableReader, List<Range<Token>>> gap : sstables.gaps().entrySet())
        {
            SSTableId sstable = gap.getKey().descriptor.id;
            Set<ShardQueue> shards = new HashSet<>();
            for (ShardQueue queue : queues.queues())
            {
                // nothing builds a failed shard, and its scan would stop the others
                if (queue.slice().intersects(gap.getValue()) && !queue.hasFailed() && !queue.isClosed()
                    && !flushRecords.mayCommit(queue, sstable))
                    shards.add(queue);
            }
            if (shards.isEmpty())
                continue;
            isAnyLeft = true;
            shards.removeIf(queue -> !queue.takesBuild());
            if (!shards.isEmpty() && !held.contains(sstable))
                build(gap.getKey(), shards, started);
        }
        return isAnyLeft;
    }

    /** Asks for the flush of the memtable whose writes a shard dropped. Waits for nothing. */
    private void flush()
    {
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        View view = table.getTracker().getView();
        Memtable memtable = view.getCurrentMemtable();
        if (!hasGapUnderTheMark(queues.epochOf(memtable), settings.admission_high_mark))
            return;
        // no build would read the sstable now, or the flushes of the node are late already
        if (builds.isHeld() || builds.progress().isStopped() || !view.flushingMemtables.isEmpty()
            || AbstractAllocatorMemtable.MEMORY_POOL.hasBlockedWrites())
            return;
        long now = nanoTime();
        long interval = TimeUnit.MILLISECONDS.toNanos(settings.gap_flush_min_interval.toMilliseconds());
        if (flushedNanos != null && now - flushedNanos < interval)
            return;
        synchronized (this)
        {
            if (isClosed || truncates > 0)
                return;
        }
        flushedNanos = now;
        flushes++;
        table.switchMemtableIfCurrent(memtable, ColumnFamilyStore.FlushReason.INDEX_BUILD_STARTED);
    }

    private boolean hasGapUnderTheMark(long epoch, int highMark)
    {
        for (ShardQueue queue : queues.queues())
        {
            if (queue.hasGap(epoch) && queue.reportedPressure() < highMark && !queue.hasFailed() && !queue.isClosed())
                return true;
        }
        return false;
    }

    /** @return the flushes asked for */
    long flushes()
    {
        return flushes;
    }

    /**
     * @param truncatesBefore the truncates that had started before the sstable was found: its rows may be truncated
     * since
     */
    private synchronized void build(SSTableReader sstable, Set<ShardQueue> shards, long truncatesBefore)
    {
        // the build of the whole table reads it too
        if (isClosed || truncates > 0 || startedTruncates != truncatesBefore || builds.isWholeAsked())
            return;
        Refs<SSTableReader> reference = Refs.tryRef(List.of(sstable));
        if (reference != null)
            builds.buildSSTables(reference, shards);
    }

    /**
     * Before the builds forget what they were asked for, for a truncate: nothing is built until {@link #truncated}, as
     * an sstable that is still referenced can have truncated rows.
     */
    synchronized void truncating()
    {
        truncates++;
        startedTruncates++;
    }

    /** A truncate has ended. One that fails to empty the shards, which then fail, need not tell. */
    synchronized void truncated()
    {
        truncates--;
    }

    /**
     * Builds the whole table, as asked by the user.
     *
     * @param awaited see {@link TableBuilds#rebuild}
     * @return completed once the build has ended and the shards miss no write, or failed when the build fails, when
     * they drop writes of memtables that it does not flush, which are built later, or when they miss some that no build
     * finds
     */
    Future<?> rebuild(boolean awaited)
    {
        AtomicLong epoch = new AtomicLong(Long.MAX_VALUE);
        Future<?> build = builds.rebuild(awaited, () -> epoch.set(currentEpoch()));
        Rebuild rebuild = new Rebuild(build, epoch);
        synchronized (this)
        {
            rebuilds.add(rebuild);
            look();
        }
        return FutureCombiner.allOf(List.of(build, rebuild.served));
    }

    /** @return the epoch of the memtable that takes the writes now */
    long currentEpoch()
    {
        return queues.epochOf(table.getTracker().getView().getCurrentMemtable());
    }

    private void endRebuilds()
    {
        List<Rebuild> asked;
        synchronized (this)
        {
            asked = new ArrayList<>(rebuilds);
        }
        Map<Rebuild, String> ended = new HashMap<>();
        for (Rebuild rebuild : asked)
        {
            // before the look at the shards
            boolean isBuilt = rebuild.build.isDone();
            String losses = queues.losses();
            boolean isStuck = isBuilt && (queues.hasFailedShard() || builds.progress().isStopped() || needsRebuild());
            for (ShardQueue queue : queues.queues())
                isStuck |= queue.hasGapAbove(rebuild.epoch.get());
            if (losses != null && isStuck && !(isBuilt && !rebuild.build.isSuccess()))
                ended.put(rebuild, losses);
            else if (isBuilt && (losses == null || !rebuild.build.isSuccess()))
                ended.put(rebuild, null);
        }
        synchronized (this)
        {
            rebuilds.removeAll(ended.keySet());
        }
        for (Map.Entry<Rebuild, String> rebuild : ended.entrySet())
        {
            // the failure of a build is told by the build
            if (rebuild.getValue() == null)
                rebuild.getKey().served.trySuccess(null);
            else
                rebuild.getKey().served.tryFailure(new IllegalStateException(
                    "The JSON index of " + table.metadata() + " dropped writes again while it was rebuilt: " +
                    rebuild.getValue()));
        }
    }

    /** @return the shards that miss writes, and whose slices the reads refuse */
    int slices()
    {
        int slices = 0;
        for (ShardQueue queue : queues.queues())
        {
            if (queue.missesWrites())
                slices++;
        }
        return slices;
    }

    /** @return why the queries of some slices are refused and what ends it, null when no shard misses a write */
    @Nullable
    String reason()
    {
        String losses = queues.losses();
        if (losses == null)
            return null;
        return losses + ". The queries of " + slices() + " token slices are refused until " +
               (needsRebuild() ? "nodetool rebuild_index: the rows of some can only be built from the whole table"
                               : "their rows are built again, which starts by itself once their memtable is " +
                                 "flushed and the pressure of their shard is under " +
                                 ShardQueue.maxBuildPressure() + '%');
    }

    /** @return whether a shard misses writes that only a build into empty shards ends */
    private boolean needsRebuild()
    {
        for (ShardQueue queue : queues.queues())
        {
            if (queue.missesWrites() && sstables.hasGapToCheck(queue.slice()))
                return true;
        }
        return false;
    }

    /** Nothing is built from now on. Waits for nothing. */
    void close()
    {
        List<Rebuild> left;
        synchronized (this)
        {
            isClosed = true;
            left = new ArrayList<>(rebuilds);
            rebuilds.clear();
        }
        for (Rebuild rebuild : left)
            rebuild.served.tryFailure(new IllegalStateException("The index of " + table.metadata() + " is closed"));
    }
}
