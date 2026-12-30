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

package org.apache.cassandra.index.json.builds;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.math.LongMath;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.document.DocumentSettings;
import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.engine.SearchCursor;
import org.apache.cassandra.index.json.engine.SearchRequest;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.shard.ShardPaths;
import org.apache.cassandra.index.json.write.QueueEntry;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.index.json.write.TableFlushes;
import org.apache.cassandra.index.json.write.TableQueues;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.ScannerList;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.NonThrowingCloseable;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;
import org.apache.cassandra.utils.concurrent.Refs;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * The builds of the open shards of a table: they read rows from its sstables and queue them in the build lane of the
 * shards, beside the live writes. The version rules of the queues keep the winner of each key, so a row may be read
 * twice, or before or after a live write of its key.
 * <p>
 * A build is of the whole table, or of sstables added to it, and one runs at a time: what is asked for meanwhile is
 * built by the next one. It has one scan for each shard, on the threads for builds of the node. The build of the whole
 * table flushes it first, so that the rows of its memtables are in sstables. An sstable added is referenced until it is
 * read, so that a deletion that a compaction purges meanwhile is seen; when the references take too much disk, the
 * whole table is built instead. The scans share the throughput of the compactions of the node. The row of a key that
 * such an sstable has once it left the table is read from the table instead, see {@link ScannedSSTables}.
 * <p>
 * A scan whose shard is under pressure takes no row for as long as that lasts. When others wait meanwhile it ends, and
 * the next build goes on from the row that the shard did not take.
 * <p>
 * A build ends when its rows, and the base rows read again for them, are visible to the readers of the shards and, when
 * it is recorded for the next start of the node, in a durable commit of each shard. One that fails is tried again
 * after {@code shard_rebuild_backoff}, doubled at each failure in a row up to an hour. One stopped by the user, or by
 * the shutdown of the node, is not: the shards miss rows until {@link #rebuild}, a truncate or the next start. A
 * truncate ends the build and forgets what was asked for.
 * <p>
 * An instance that rewrites builds the whole table only, for path indexes added to the shards: a document of the same
 * version as its row is made again, with the path indexes that the queues have when the row is applied. It has threads
 * of its own, as many as the other builds of the node, so that rows received meanwhile do not wait for its end. At the
 * end of a scan it has the rows of the documents that still lack the fields of one read again: the scan has not met
 * those whose row the table no longer has, as after a compaction that purged a deletion before the index read it. They
 * are removed.
 * <p>
 * Thread-safe. The listener is called without the lock.
 */
public final class TableBuilds implements AutoCloseable
{
    /** What refuses the reads that need the rows of an sstable added until they are built. */
    public enum Coverage
    {
        /** The index of this node, which refuses every query: {@link #isDone} waits for the rows. */
        AWAITED,
        /** Its tokens alone, which the reads report as not indexed or as incomplete (see {@link UnbuiltRanges}). */
        BY_RANGE
    }

    /** Sstables whose rows are to be built. */
    private static final class Added
    {
        final Refs<SSTableReader> references;
        /** The shards that lack the rows, null for all. */
        @Nullable
        final Set<ShardQueue> shards;
        final Part part;

        Added(Refs<SSTableReader> references, @Nullable Set<ShardQueue> shards, Part part)
        {
            this.references = references;
            this.shards = shards;
            this.part = part;
        }
    }

    /** What is left to read of the sstables. */
    private static final class Part
    {
        /** The first key to read, null for all. */
        @Nullable
        final DecoratedKey from;
        /** The beginning of the build that read the rows before that key, null when there is none. */
        @Nullable
        final BuildRecords.Begin begun;
        /** Whether the sstables count for the bytes that are referenced at most, whichever shards still lack them. */
        final boolean isLimited;

        Part(@Nullable DecoratedKey from, @Nullable BuildRecords.Begin begun, boolean isLimited)
        {
            this.from = from;
            this.begun = begun;
            this.isLimited = isLimited;
        }

        static Part all(boolean isLimited)
        {
            return new Part(null, null, isLimited);
        }

        /** @return what holds this and the other, for one sstable asked for twice */
        Part and(Part other)
        {
            boolean isAnyLimited = isLimited || other.isLimited;
            if (from == null || other.from == null)
                return all(isAnyLimited);
            return new Part(from.compareTo(other.from) <= 0 ? from : other.from,
                            begun.sequence <= other.begun.sequence ? begun : other.begun,
                            isAnyLimited);
        }

        /** @return what is left once the rows before the key are read by a build that began then */
        Part after(DecoratedKey key, BuildRecords.Begin begin)
        {
            return new Part(from == null || from.compareTo(key) < 0 ? key : from, from == null ? begin : begun,
                            isLimited);
        }

        /** @return the scanner of the rows of the sstable that are left in the slice */
        ISSTableScanner scanner(SSTableReader sstable, Range<Token> slice)
        {
            if (from == null)
                return sstable.getScanner(slice);
            List<AbstractBounds<PartitionPosition>> left = new ArrayList<>();
            for (Range<Token> range : Range.normalize(List.of(slice)))
            {
                Range<PartitionPosition> rows = Range.makeRowRange(range);
                if (!rows.right.isMinimum() && rows.right.compareTo(from) < 0)
                    continue;
                left.add(rows.left.compareTo(from) < 0 ? new Bounds<>(from, rows.right) : rows);
            }
            return sstable.getScanner(left.iterator());
        }
    }

    /** A request of the user, completed when its build ends. */
    private static final class Rebuild extends AsyncPromise<Void>
    {
        /** Told when that build starts, before it flushes the table. */
        final Runnable started;

        Rebuild(Runnable started)
        {
            this.started = started;
        }
    }

    private static final Logger logger = LoggerFactory.getLogger(TableBuilds.class);

    /** How often a scan that waits looks whether it is stopped. */
    private static final long STOP_POLL_MILLIS = 100;

    /**
     * How long a scan of some sstables waits for its shard to take one row while others wait for it: it ends then, and
     * the next build of the table goes on from that row.
     */
    private static final long MAX_WAIT_NANOS = TimeUnit.SECONDS.toNanos(30);

    private static final long MAX_BACKOFF_MILLIS = TimeUnit.HOURS.toMillis(1);

    /** How much a scan reads between two requests to the rate limiter of the compactions. */
    private static final long THROTTLE_BYTES = 128 * 1024;
    /** The documents without the fields of a path index that a scan holds at once, about. */
    private static final int MAX_WINDOW_MATCHES = 1000;

    private final ColumnFamilyStore table;
    private final TableQueues queues;
    private final ColumnMetadata column;
    private final ColumnFilter filter;
    private final Runnable listener;
    private final BuildRecords records;
    private final TableFlushes flushes;
    private final boolean rewrites;
    private volatile long maxWaitNanos = MAX_WAIT_NANOS;
    /** The rows that the builds have queued. */
    private final LongAdder rowsRead = new LongAdder();
    /** Whether the builds wait for {@link #start}. Guarded by this. */
    private boolean isHeld;
    /** Whether the whole table is to be built. Guarded by this. */
    private boolean whole;
    /** The shards whose slice is to be built whole, when the table is not. Guarded by this. */
    private Set<ShardQueue> slices = new HashSet<>();
    /** How many times the build of the whole table was asked for. Guarded by this. */
    private long asked;
    /** {@link #asked} when the last build of the whole table that did not fail started. Guarded by this. */
    private long built;
    /** Whether the next build reads rows that the index refuses its queries without. Guarded by this. */
    private boolean awaited;
    /** The sstables whose rows are to be built that no build has taken. Guarded by this. */
    private List<Added> added = new ArrayList<>();
    /** Whether the next build is one that the user asked for, or its retry. Guarded by this. */
    private boolean forUser;
    /** The requests of a rebuild that no build has taken. Guarded by this. */
    private List<Rebuild> rebuilds = new ArrayList<>();
    /** The last build started, until it ends. Guarded by this. */
    @Nullable
    private Build running;
    /** Whether a failed build waits for its next try. Guarded by this. */
    private boolean waitsToRetry;
    /** The failure of the last build that failed. Guarded by this. */
    @Nullable
    private Throwable lastFailure;
    /** The waits of failed builds so far, which tell the last one from those that were cancelled. Guarded by this. */
    private long waits;
    /** Guarded by this. */
    @Nullable
    private ScheduledFuture<?> retry;
    /** The builds that failed since the last one that did not. Guarded by this. */
    private int failuresInARow;
    /** Written with this held. */
    private volatile long failures;
    /** Whether no build starts before a rebuild or a truncate. Guarded by this. */
    private boolean stopped;
    /** Guarded by this. */
    private boolean closed;

    /**
     * @param queues of the open shards
     * @param column of the documents
     * @param listener told when a build ends, after which {@link #isDone} may have changed
     * @param records told what is built, once {@code flushes} has committed it
     * @param rewrites whether the builds replace the documents that are of the version of their row
     */
    public TableBuilds(ColumnFamilyStore table,
                       TableQueues queues,
                       ColumnMetadata column,
                       Runnable listener,
                       TableFlushes flushes,
                       BuildRecords records,
                       boolean rewrites)
    {
        this.table = table;
        this.queues = queues;
        this.column = column;
        this.filter = ColumnFilter.selection(RegularAndStaticColumns.of(column));
        this.listener = listener;
        this.rewrites = rewrites;
        this.flushes = flushes;
        this.records = records;
    }

    /**
     * @return whether the shards hold every row that a build was asked for, but for those of sstables that are not
     * awaited, whose tokens the reads report
     */
    public synchronized boolean isDone()
    {
        return !closed && !awaited && (running == null || running.cancelled || !running.awaited);
    }

    /**
     * Builds every row that the table holds now.
     *
     * @return what {@link #isBuilt} needs
     */
    public synchronized long buildTable()
    {
        whole = true;
        awaited = true;
        long request = ++asked;
        startNext();
        return request;
    }

    /**
     * @param request of {@link #buildTable}
     * @return whether a build of the whole table that started after it has ended, and did not fail
     */
    public synchronized boolean isBuilt(long request)
    {
        return built >= request;
    }

    /**
     * Starts no build until {@link #start}, as while the commit log is replayed; what is asked for meanwhile counts for
     * {@link #isDone} at once.
     */
    public synchronized void hold()
    {
        isHeld = true;
    }

    public synchronized boolean isHeld()
    {
        return isHeld;
    }

    /** Ends {@link #hold}. */
    public synchronized void start()
    {
        isHeld = false;
        startNext();
    }

    /**
     * Builds every row that the table holds in the slices of these shards when the build starts.
     */
    public synchronized void buildSlices(Collection<ShardQueue> shards)
    {
        if (closed)
            return;
        slices.addAll(shards);
        awaited = true;
        startNext();
    }

    public synchronized BuildProgress progress()
    {
        return new BuildProgress(running == null ? null : running.percent(), stopped,
                                 waitsToRetry ? String.valueOf(lastFailure) : null);
    }

    /** @return whether no build runs, is asked for or waits to be tried again, and none was stopped */
    public synchronized boolean isIdle()
    {
        return running == null && !stopped && !waitsToRetry && !whole && slices.isEmpty() && added.isEmpty();
    }

    /** @return the rows that the builds have read so far */
    public long rowsRead()
    {
        return rowsRead.sum();
    }

    /**
     * Builds every row that the table holds now, as asked by the user, also when a build was stopped or waits to be
     * tried again. {@link #isDone} waits for it only if the shards miss rows that it waits for already, also when it
     * fails or is stopped: it only adds rows to the shards.
     *
     * @param awaited whether the shards miss rows that this does not know of
     * @param started told when that build starts, before it flushes the table; not when it ends without a start
     * @return completed when that build ends, or with the failure or the stop of a build that ends first; one that
     * failed is tried again
     */
    public synchronized Future<?> rebuild(boolean awaited, Runnable started)
    {
        if (closed)
            return ImmediateFuture.failure(new IllegalStateException("The index of " + table.metadata() +
                                                                     " is closed"));
        Rebuild rebuild = new Rebuild(started);
        rebuilds.add(rebuild);
        forUser = true;
        this.awaited |= awaited;
        stopped = false;
        cancelRetry();
        whole = true;
        startNext();
        return rebuild;
    }

    /**
     * Goes on with the build of the whole table after one that was stopped or that waits to be tried again, if any.
     */
    public synchronized void resume()
    {
        if (closed || !stopped && !waitsToRetry)
            return;
        if (stopped)
        {
            whole = true;
            awaited = true;
            stopped = false;
        }
        cancelRetry();
        startNext();
    }

    /**
     * @return the builds that failed
     */
    public long failures()
    {
        return failures;
    }

    /**
     * Builds the rows of sstables that the table has just got.
     *
     * @param coverage what refuses the reads that need them until then
     */
    public synchronized void buildSSTables(Collection<SSTableReader> sstables, Coverage coverage)
    {
        buildSSTables(sstables, coverage, maxReferencedBytes());
    }

    /**
     * As {@link #buildSSTables}, for those that the last start of the node left to build: however large they are, the
     * whole table is not read for them.
     */
    public synchronized void buildSSTablesLeft(Collection<SSTableReader> sstables, Coverage coverage)
    {
        buildSSTables(sstables, coverage, Long.MAX_VALUE);
    }

    /** Guarded by this. */
    private void buildSSTables(Collection<SSTableReader> sstables, Coverage coverage, long maxReferencedBytes)
    {
        if (closed)
            return;
        awaited |= coverage == Coverage.AWAITED;
        if (stopped)
            return;
        Refs<SSTableReader> references = Refs.tryRef(sstables);
        if (references != null)
            added.add(new Added(references, null, Part.all(maxReferencedBytes != Long.MAX_VALUE)));
        if (references == null || referencedBytes() > maxReferencedBytes)
        {
            releaseAdded();
            whole = true;
        }
        startNext();
    }

    /**
     * Builds the rows that sstables have for these shards alone, however large they are. The reads find the slices of
     * the shards in the reports until then. Nothing after a build that was stopped, nor once closed.
     *
     * @param references to the sstables, which this gives back
     */
    public synchronized void buildSSTables(Refs<SSTableReader> references, Set<ShardQueue> shards)
    {
        if (closed || stopped)
        {
            references.close();
            return;
        }
        added.add(new Added(references, shards, Part.all(false)));
        startNext();
    }

    @VisibleForTesting
    public void setMaxWait(long time, TimeUnit unit)
    {
        maxWaitNanos = unit.toNanos(time);
    }

    /**
     * @return whether another build, or a scan of this one whose shard would take its rows, waits for the end of a scan
     */
    private boolean doOthersWait(Build build)
    {
        synchronized (this)
        {
            if (whole || !slices.isEmpty())
                return true;
            for (Added sstables : added)
            {
                if (sstables.shards == null || takeBuilds(sstables.shards))
                    return true;
            }
        }
        // before the tasks of the pool: a scan that starts in between makes them fewer, never more
        Set<ShardQueue> own = build.notStarted();
        return takeBuilds(own) || executor().getPendingTaskCount() > own.size();
    }

    private static boolean takeBuilds(Set<ShardQueue> shards)
    {
        for (ShardQueue shard : shards)
        {
            if (shard.takesBuild())
                return true;
        }
        return false;
    }

    /**
     * The next build goes on with the sstables for the shard, unless this one was ended meanwhile. When too much is
     * referenced then, the whole table is built instead, as for the sstables that have just come.
     */
    private synchronized void giveBack(Build build, ShardQueue shard, Map<SSTableReader, Part> left)
    {
        if (build.cancelled || build.stopped)
            return;
        awaited |= build.awaited;
        for (Map.Entry<SSTableReader, Part> sstable : left.entrySet())
            added.add(new Added(Refs.ref(List.of(sstable.getKey())), Set.of(shard), sstable.getValue()));
        if (referencedBytes() > maxReferencedBytes())
        {
            releaseAdded();
            whole = true;
        }
    }

    /** @return whether a build of the whole table runs, is asked for or waits to be tried again */
    public synchronized boolean isWholeAsked()
    {
        return whole || running != null && running.whole && !running.cancelled;
    }

    /**
     * @return the sstables whose rows a build reads or is to read from their files, also when the table no longer has
     * them; not those of a build that a truncate or the close ended, which holds them until its scans stop
     */
    public synchronized Set<SSTableId> held()
    {
        Set<SSTableId> held = new HashSet<>();
        addIds(added, held);
        if (running != null && !running.cancelled)
            addIds(running.added, held);
        return held;
    }

    private static void addIds(List<Added> added, Set<SSTableId> ids)
    {
        for (Added sstables : added)
        {
            for (SSTableReader sstable : sstables.references)
                ids.add(sstable.descriptor.id);
        }
    }

    @VisibleForTesting
    static long maxReferencedBytes()
    {
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        return LongMath.saturatedMultiply((long) settings.build_threads, settings.build_window_bytes);
    }

    /**
     * Guarded by this.
     *
     * @return the bytes of the sstables received that wait to be built: the others are kept however large they are
     */
    private long referencedBytes()
    {
        long bytes = 0;
        Set<SSTableReader> counted = new HashSet<>();
        for (Added sstables : added)
        {
            if (sstables.shards != null && !sstables.part.isLimited)
                continue;
            for (SSTableReader sstable : sstables.references)
            {
                if (counted.add(sstable))
                    bytes += sstable.onDiskLength();
            }
        }
        return bytes;
    }

    /** Guarded by this. */
    private void releaseAdded()
    {
        for (Added sstables : added)
            sstables.references.close();
        added = new ArrayList<>();
    }

    /** Guarded by this. */
    private void startNext()
    {
        if (closed || isHeld || stopped || waitsToRetry || running != null
            || (!whole && slices.isEmpty() && added.isEmpty()))
            return;
        running = new Build(whole, asked, slices, awaited, added, forUser, rebuilds);
        whole = false;
        slices = new HashSet<>();
        forUser = false;
        awaited = false;
        added = new ArrayList<>();
        rebuilds = new ArrayList<>();
        executor().execute(running::start);
    }

    /**
     * For a truncate, once the truncated sstables have left the table and before its shards are emptied, and when no
     * index needs the builds any more: ends the build that runs and forgets what was asked for, by the user too. Waits
     * for nothing: the shards refuse what a scan still reads after a truncate.
     */
    public synchronized void truncate()
    {
        forget();
        stopped = false;
    }

    /** Starts nothing more, and ends the build that runs. Waits for nothing. */
    @Override
    public synchronized void close()
    {
        closed = true;
        forget();
    }

    /**
     * Forgets the requests of {@link #buildTable} before one, with the stop or the failure of their build, and ends the
     * build that runs for no other. A {@link #rebuild} asked by the user goes on, and is tried again if it failed.
     * Waits for nothing.
     *
     * @param oldest the first request that is needed, {@link Long#MAX_VALUE} for none
     */
    public synchronized void forgetBefore(long oldest)
    {
        if (running != null && running.asked < oldest && !running.forUser)
            running.cancelled = true;
        if (asked >= oldest || forUser)
            return;
        whole = false;
        stopped = false;
        cancelRetry();
        failuresInARow = 0;
    }

    /** Guarded by this. */
    private void forget()
    {
        whole = false;
        slices.clear();
        forUser = false;
        awaited = false;
        releaseAdded();
        end(rebuilds, new IllegalStateException("A truncate, a drop or the close of the index ended the rebuild"));
        rebuilds = new ArrayList<>();
        cancelRetry();
        failuresInARow = 0;
        if (running != null)
            running.cancelled = true;
    }

    private static void end(List<Rebuild> rebuilds, @Nullable Throwable failure)
    {
        for (Rebuild rebuild : rebuilds)
        {
            if (failure == null)
                rebuild.trySuccess(null);
            else
                rebuild.tryFailure(failure);
        }
    }

    private void ended(Build build)
    {
        Throwable outcome = null;
        List<Rebuild> asked = build.rebuilds;
        synchronized (this)
        {
            running = null;
            Throwable failure = build.failure();
            if (build.cancelled)
            {
                build.release();
                outcome = new IllegalStateException("A truncate, a drop or the close of the index ended the rebuild");
            }
            else if (build.stopped)
            {
                logger.warn("The build of the JSON index of {} from {} stopped after {} rows: the index {} until " +
                            "nodetool rebuild_index, a truncate or a restart", table.metadata(), build.source,
                            build.rows, rewrites ? "refuses the sorts on its new paths"
                                                 : "refuses the queries that need the rows it lacks, or warns that " +
                                                   "it can miss those of a small import or repair", failure);
                build.release();
                releaseAdded();
                stopped = true;
                forUser = false;
                awaited |= build.awaited;
                asked = withThoseThatWait(asked);
                outcome = new IllegalStateException("The build was stopped", failure);
            }
            else if (failure != null)
            {
                // what it did not build is asked for again, and awaited unless its tokens are refused: it may never be
                // built
                whole |= build.whole;
                slices.addAll(build.slices);
                forUser |= build.forUser;
                awaited |= build.awaited;
                added.addAll(build.added);
                retryLater(failure);
                asked = withThoseThatWait(asked);
                outcome = failure;
            }
            else
            {
                build.release();
                if (build.whole)
                    built = build.asked;
                failuresInARow = 0;
                if (!build.gaveWay)
                    logger.info("Built the JSON index of {}: {} rows of {} in {} ms", table.metadata(), build.rows,
                                build.source, TimeUnit.NANOSECONDS.toMillis(nanoTime() - build.started));
            }
            startNext();
        }
        listener.run();
        // whoever asked for it finds the status that the listener reported
        end(asked, outcome);
    }

    /**
     * Guarded by this.
     *
     * @return the requests of a rebuild, with those that no build has taken, which none will take soon
     */
    private List<Rebuild> withThoseThatWait(List<Rebuild> asked)
    {
        List<Rebuild> all = new ArrayList<>(asked);
        all.addAll(rebuilds);
        rebuilds = new ArrayList<>();
        return all;
    }

    /** Guarded by this. */
    private void retryLater(Throwable failure)
    {
        failures++;
        lastFailure = failure;
        long backoff = DatabaseDescriptor.getRawConfig().json_index.shard_rebuild_backoff.toMilliseconds();
        long millis = backoff;
        for (int i = 0; i < failuresInARow && millis < MAX_BACKOFF_MILLIS; i++)
            millis = Math.min(2 * millis, MAX_BACKOFF_MILLIS);
        failuresInARow++;
        logger.error("The build of the JSON index of {} failed, and is tried again in {} ms", table.metadata(), millis,
                     failure);
        waitsToRetry = true;
        long wait = ++waits;
        retry = ScheduledExecutors.optionalTasks.schedule(() -> retry(wait), millis, TimeUnit.MILLISECONDS);
    }

    private synchronized void retry(long wait)
    {
        // one that was cancelled too late to not run
        if (!waitsToRetry || wait != waits)
            return;
        waitsToRetry = false;
        startNext();
    }

    @VisibleForTesting
    public synchronized boolean waitsToRetry()
    {
        return waitsToRetry;
    }

    /** Guarded by this. */
    private void cancelRetry()
    {
        if (!waitsToRetry)
            return;
        waitsToRetry = false;
        retry.cancel(false);
    }

    /**
     * Stops the threads of the builds of the node, once the builds of every table are closed. Waits for nothing.
     *
     * @return the executor to wait for
     */
    public static List<ExecutorPlus> stopNode()
    {
        Threads.EXECUTOR.shutdown();
        RewriteThreads.EXECUTOR.shutdown();
        return List.of(Threads.EXECUTOR, RewriteThreads.EXECUTOR);
    }

    private ExecutorPlus executor()
    {
        return rewrites ? RewriteThreads.EXECUTOR : Threads.EXECUTOR;
    }

    /** The threads that read the tables for the builds of the node, created with the first one. */
    private static final class Threads
    {
        static final ExecutorPlus EXECUTOR =
            executorFactory().pooled("JsonIndexBuild", DatabaseDescriptor.getRawConfig().json_index.build_threads);
    }

    /** The same for the builds that rewrite. */
    private static final class RewriteThreads
    {
        static final ExecutorPlus EXECUTOR =
            executorFactory().pooled("JsonIndexRewrite", DatabaseDescriptor.getRawConfig().json_index.build_threads);
    }

    /**
     * One build: a flush when it is of the whole table, then one scan for each shard.
     */
    private final class Build
    {
        private final boolean whole;
        /** {@link TableBuilds#asked} when it started. */
        private final long asked;
        /** The shards whose slice is built whole, when the table is not. */
        private final Set<ShardQueue> slices;
        /** Whether the shards lack rows without this build that the reads do not report. */
        private final boolean awaited;
        private final List<Added> added;
        /** Whether the user asked for it, or for the one that failed before it. */
        private final boolean forUser;
        private final List<Rebuild> rebuilds;
        private final long started = nanoTime();
        /** The rows queued by the scans. */
        private final LongAdder rows = new LongAdder();
        private volatile boolean cancelled;
        /** What the build reads, for the log. */
        private final String source;
        /** Whether a scan was stopped, or its shard takes no entry any more. */
        private volatile boolean stopped;
        /** Whether a scan ended for others before its last row. */
        private volatile boolean gaveWay;
        /** Those whose scan waits for a thread. Guarded by this. */
        private final Set<ShardQueue> notStarted = new HashSet<>();
        /** Guarded by this. */
        @Nullable
        private Throwable failure;
        /** The scans that have not ended. Guarded by this. */
        private int scans;
        /** All the scans of the build, 0 until they are known. Guarded by this. */
        private int allScans;
        /** Those that read rows, by shard. Guarded by this. */
        private final Map<ShardQueue, Scan> reading = new HashMap<>();
        /** Given by the records before the build looks at the sstables. Written before the scans start. */
        private BuildRecords.Begin begun;

        Build(boolean whole,
              long asked,
              Set<ShardQueue> slices,
              boolean awaited,
              List<Added> added,
              boolean forUser,
              List<Rebuild> rebuilds)
        {
            this.whole = whole;
            this.asked = asked;
            this.slices = slices;
            this.awaited = awaited;
            this.added = added;
            this.forUser = forUser;
            this.rebuilds = rebuilds;
            source = rewrites ? "the whole table for its new path indexes" : source(whole, slices, added);
        }

        private static String source(boolean whole, Set<ShardQueue> slices, List<Added> added)
        {
            if (whole)
                return "the whole table";
            int all = 0;
            int ofSomeShards = 0;
            for (Added sstables : added)
            {
                all += sstables.references.size();
                if (sstables.shards != null)
                    ofSomeShards += sstables.references.size();
            }
            String read = all + " sstables";
            if (ofSomeShards > 0)
                read += ", " + ofSomeShards + " of them for shards that dropped writes";
            return slices.isEmpty() ? read : "the slices of " + slices.size() + " shards and " + read;
        }

        void release()
        {
            for (Added sstables : added)
                sstables.references.close();
        }

        void start()
        {
            List<ShardQueue> shards = queues.queues();
            // before the flush: what is written afterwards has the path indexes of these, unless they are dropped
            List<DocumentSettings> settings = new ArrayList<>(shards.size());
            for (ShardQueue shard : shards)
                settings.add(shard.settings());
            logger.info("Building the JSON index of {}, {} shards, from {}", table.metadata(), shards.size(), source);
            try
            {
                for (Rebuild rebuild : rebuilds)
                    rebuild.started.run();
                if ((whole || !slices.isEmpty()) && !cancelled)
                    flush();
                begun = records.begin();
                if ((whole || !slices.isEmpty()) && !cancelled)
                    addPending();
            }
            catch (Throwable t)
            {
                failed(t);
                ended(this);
                return;
            }
            synchronized (this)
            {
                for (ShardQueue shard : shards)
                {
                    if (reads(shard))
                        notStarted.add(shard);
                }
                scans = notStarted.size();
                allScans = scans;
            }
            if (cancelled || allScans == 0)
            {
                // the threads may take no task any more
                ended(this);
                return;
            }
            for (int i = 0; i < shards.size(); i++)
            {
                ShardQueue shard = shards.get(i);
                if (!reads(shard))
                    continue;
                DocumentSettings atStart = settings.get(i);
                executor().execute(() -> scan(shard, atStart));
            }
        }

        private synchronized Set<ShardQueue> notStarted()
        {
            return new HashSet<>(notStarted);
        }

        private synchronized int percent()
        {
            if (allScans == 0)
                return 0;
            double done = allScans - scans;
            for (Scan scan : reading.values())
                done += scan.fractionDone();
            return (int) (100 * done / allScans);
        }

        @Nullable
        private synchronized Throwable failure()
        {
            return failure;
        }

        private void failed(Throwable t)
        {
            JVMStabilityInspector.inspectThrowable(t);
            if (cancelled)
                return;
            synchronized (this)
            {
                failure = Throwables.merge(failure, t);
            }
        }

        private void scan(ShardQueue shard, DocumentSettings settings)
        {
            synchronized (this)
            {
                notStarted.remove(shard);
            }
            try
            {
                if (!cancelled && !stopped)
                    scanShard(shard, settings);
            }
            catch (Throwable t)
            {
                failed(t);
            }
            boolean last;
            synchronized (this)
            {
                reading.remove(shard);
                last = --scans == 0;
            }
            if (last)
                ended(this);
        }

        private void scanShard(ShardQueue shard, DocumentSettings settings) throws IOException, InterruptedException
        {
            // before the sstables are chosen: a truncate that starts later refuses the rows read from them
            long truncates = shard.startedTruncates();
            // before them too: a compaction that ends later is seen as one that ran
            Set<SSTableReader> compacting = table.getTracker().getCompacting();
            Map<SSTableReader, Part> sstables = new HashMap<>();
            for (Added some : added)
            {
                if (some.shards != null && !some.shards.contains(shard))
                    continue;
                for (SSTableReader sstable : some.references)
                    sstables.merge(sstable, some.part, Part::and);
            }
            if (!isWhole(shard))
            {
                scanShard(shard, settings, sstables, Set.of(), compacting, truncates);
                return;
            }
            // an sstable that is compacted meanwhile stays on disk until the end of the scan
            Range<Token> slice = shard.slice();
            try (ColumnFamilyStore.RefViewFragment live =
                     table.selectAndReference(View.select(SSTableSet.CANONICAL,
                                                          sstable -> slice.intersects(sstable.getBounds()))))
            {
                // and after them: one that started in between may not have seen what a flush brought since
                Set<SSTableReader> compactingSince = new HashSet<>(compacting);
                compactingSince.addAll(table.getTracker().getCompacting());
                for (SSTableReader sstable : live.sstables)
                    sstables.put(sstable, Part.all(false));
                // the shard may have been emptied since a scan of some of the others gave way
                sstables.replaceAll((sstable, part) -> Part.all(false));
                scanShard(shard, settings, sstables, new HashSet<>(live.sstables), compactingSince, truncates);
            }
        }

        /** @return whether the build reads something for the shard */
        private boolean reads(ShardQueue shard)
        {
            if (isWhole(shard))
                return true;
            for (Added sstables : added)
            {
                if (sstables.shards == null || sstables.shards.contains(shard))
                    return true;
            }
            return false;
        }

        /** @return whether every row of the slice of the shard is read */
        private boolean isWhole(ShardQueue shard)
        {
            return whole || slices.contains(shard);
        }

        /**
         * The rows of memtables that are not in sstables afterwards would be missed: the build fails then.
         */
        private void flush()
        {
            List<Memtable> before = memtablesWithRows();
            table.forceBlockingFlush(ColumnFamilyStore.FlushReason.INDEX_BUILD_STARTED);
            before.retainAll(memtablesWithRows());
            if (!before.isEmpty())
                throw new IllegalStateException("The flush of " + table.metadata() + " left rows in its memtables");
        }

        /**
         * A build of the whole table may start after the references to the sstables added were given back.
         */
        private void addPending()
        {
            Refs<SSTableReader> pending = records.referencePending();
            if (pending.isEmpty())
                return;
            synchronized (TableBuilds.this)
            {
                // the end of a failed build gives them to the next one
                for (Added sstables : added)
                {
                    if (sstables.shards != null)
                        continue;
                    for (SSTableReader sstable : sstables.references)
                        pending.releaseIfHolds(sstable);
                }
                added.add(new Added(pending, null, Part.all(false)));
            }
        }

        private List<Memtable> memtablesWithRows()
        {
            List<Memtable> memtables = new ArrayList<>();
            for (Memtable memtable : table.getTracker().getView().getAllMemtables())
            {
                if (!memtable.isClean())
                    memtables.add(memtable);
            }
            return memtables;
        }

        private void scanShard(ShardQueue shard,
                               DocumentSettings settings,
                               Map<SSTableReader, Part> sstables,
                               Set<SSTableReader> settled,
                               Set<SSTableReader> compacting,
                               long truncates)
        throws IOException, InterruptedException
        {
            List<ISSTableScanner> scanners = new ArrayList<>(sstables.size());
            try (ScannerList opened = new ScannerList(scanners))
            {
                long bytes = 0;
                for (Map.Entry<SSTableReader, Part> sstable : sstables.entrySet())
                {
                    ISSTableScanner scanner = sstable.getValue().scanner(sstable.getKey(), shard.slice());
                    scanners.add(scanner);
                    bytes += scanner.getLengthInBytes();
                }
                ScannedSSTables scanned = new ScannedSSTables(table, queues, new ArrayList<>(sstables.keySet()),
                                                              settled, compacting);
                Scan scan = new Scan(shard, settings, sstables, scanned, scanners, bytes, truncates);
                synchronized (this)
                {
                    reading.put(shard, scan);
                }
                try (NonThrowingCloseable tracked = CompactionManager.instance.active.onOperationStart(scan))
                {
                    if (!scan.run() && !cancelled)
                    {
                        if (scan.refused != null)
                        {
                            logger.info("The build of {} ends for now, as the shard is under pressure and others wait",
                                        shard);
                            gaveWay = true;
                            sstables.replaceAll((sstable, part) -> part.after(scan.refused, begun));
                            giveBack(this, shard, sstables);
                            return;
                        }
                        if (!scan.isStopRequested() && !shard.hasFailed() && !shard.isClosed())
                            throw new IllegalStateException("A truncate of " + shard + " started during its build");
                        stopped = true;
                    }
                }
            }
        }

        /** The scan of one shard. */
        private final class Scan extends IndexOperation
        {
            private final ShardQueue shard;
            /** Those of the documents of the shard before the build started. */
            private final DocumentSettings settings;
            private final Map<SSTableReader, Part> sstables;
            private final ScannedSSTables scanned;
            /** Of the sstables, in their order. */
            private final List<ISSTableScanner> scanners;
            private final long totalBytes;
            private final long truncates;
            /** The bytes on disk of a byte read. */
            private final double compressionRatio;
            /** The key of the row that the shard did not take for so long that the scan ended for others, or null. */
            @Nullable
            private DecoratedKey refused;
            /** The bytes read that the rate limiter has counted. */
            private long throttledBytes;

            Scan(ShardQueue shard,
                 DocumentSettings settings,
                 Map<SSTableReader, Part> sstables,
                 ScannedSSTables scanned,
                 List<ISSTableScanner> scanners,
                 long totalBytes,
                 long truncates)
            {
                super(table.metadata, tableDirectory(shard), new File(shard.shardDirectory()), totalBytes);
                this.shard = shard;
                this.settings = settings;
                this.sstables = sstables;
                this.scanned = scanned;
                this.scanners = scanners;
                this.totalBytes = totalBytes;
                this.truncates = truncates;
                long compressedBytes = 0;
                for (ISSTableScanner scanner : scanners)
                    compressedBytes += scanner.getCompressedLengthInBytes();
                this.compressionRatio = totalBytes == 0 ? 1 : (double) compressedBytes / totalBytes;
            }

            private boolean ends()
            {
                return cancelled || stopped || isStopRequested();
            }

            /**
             * @param sinceNanos when the scan began to wait for its shard
             * @return whether to stop waiting. A build of all the rows of the slice does not give up: it would start
             * from nothing again
             */
            private boolean stopsWaiting(long sinceNanos)
            {
                return ends() || !isWhole(shard) && nanoTime() - sinceNanos > maxWaitNanos
                       && doOthersWait(Build.this);
            }

            /**
             * @return whether every row read was applied, is visible to the readers of the shard and is committed
             */
            private boolean run() throws IOException, InterruptedException
            {
                if (!scanners.isEmpty() && !queueRows())
                    return false;
                return showApplied() && (!rewrites || queueDocumentsWithoutPathFields() && showApplied()) && commit();
            }

            /**
             * Commits all that the scan has applied, and records it. Nothing waits for a commit that is not recorded.
             */
            private boolean commit() throws InterruptedException
            {
                if (records == BuildRecords.NONE)
                    return true;
                if (!flushes.commit(shard, this::ends) || shard.startedTruncates() != truncates)
                    return false;
                // what the shard lost of an sstable once its first part was read stays recorded
                Map<BuildRecords.Begin, Set<SSTableId>> read = new HashMap<>();
                if (isWhole(shard))
                    read.put(begun, new HashSet<>());
                for (Map.Entry<SSTableReader, Part> sstable : sstables.entrySet())
                {
                    BuildRecords.Begin first = sstable.getValue().begun;
                    read.computeIfAbsent(first == null ? begun : first, b -> new HashSet<>())
                        .add(sstable.getKey().descriptor.id);
                }
                // after the commit: a crash in between only costs building the rows again
                for (Map.Entry<BuildRecords.Begin, Set<SSTableId>> ids : read.entrySet())
                    records.built(shard.slice(), isWhole(shard), ids.getValue(), ids.getKey());
                return true;
            }

            /**
             * @return whether what was queued before this is applied and visible to the readers of the shard
             */
            private boolean showApplied() throws IOException, InterruptedException
            {
                // the first one waits for the entries, the second one for the base rows that they asked to read again
                if (!awaitApplied() || !awaitApplied() || shard.hasFailed() || shard.startedTruncates() != truncates)
                    return false;
                shard.refresh();
                return true;
            }

            /**
             * Has the row of each document that may lack the fields of a path index read again: the document is made
             * from it, or removed when there is none. Every other document of the shard has been made by this scan, or
             * since the build started.
             */
            private boolean queueDocumentsWithoutPathFields() throws IOException, InterruptedException
            {
                // without the indexes dropped meanwhile, which the scan has given to no document since
                QueryDescription withoutPathFields = shard.settings().documentsWithoutPathFields(settings);
                if (withoutPathFields == null)
                    return true;
                SearchRequest request = SearchRequest.builder(withoutPathFields, TokenIntervals.ALL, MAX_WINDOW_MATCHES)
                                                     .stopped(this::ends)
                                                     .build();
                long documents = 0;
                try (ShardReader reader = shard.shard().engine().acquireReader();
                     SearchCursor cursor = reader.search(request))
                {
                    while (cursor.next())
                    {
                        DecoratedKey key = table.decorateKey(ByteBuffer.wrap(cursor.key().array()));
                        if (!queues.enqueueBuild(shard, QueueEntry.refresh(key, 0), () -> false, truncates, this::ends))
                            return false;
                        documents++;
                    }
                }
                catch (OperationStoppedException e)
                {
                    return false;
                }
                if (documents > 0)
                    logger.info("The build of {} read again the rows of {} documents that it had not met",
                                shard, documents);
                return true;
            }

            private boolean queueRows() throws InterruptedException
            {
                try (UnfilteredPartitionIterator partitions = UnfilteredPartitionIterators.merge(scanners, scanned))
                {
                    while (partitions.hasNext())
                    {
                        if (ends())
                            return false;
                        QueueEntry entry = nextEntry(partitions);
                        long bytes = scannedBytes();
                        progress(bytes, totalBytes);
                        throttle(bytes);
                        if (entry == null)
                            continue;
                        if (rewrites)
                            entry.setRewrites();
                        long since = nanoTime();
                        if (!queues.enqueueBuild(shard, entry, () -> scanned.mayDiffer(entry), truncates,
                                                 () -> stopsWaiting(since)))
                        {
                            if (!ends() && !shard.hasFailed() && !shard.isClosed()
                                && shard.startedTruncates() == truncates)
                                refused = entry.key();
                            return false;
                        }
                        rows.increment();
                        rowsRead.increment();
                    }
                }
                return true;
            }

            /** @return null when the partition has neither a value of the column nor a deletion */
            @Nullable
            private QueueEntry nextEntry(UnfilteredPartitionIterator partitions)
            {
                try (UnfilteredRowIterator partition = partitions.next())
                {
                    return QueueEntry.of(PartitionUpdate.fromIterator(partition, filter), column);
                }
            }

            /**
             * Takes the bytes read from the limit of the compactions, {@code compaction_throughput}.
             */
            private void throttle(long bytes)
            {
                if (bytes - throttledBytes < THROTTLE_BYTES)
                    return;
                double onDisk = (bytes - throttledBytes) * compressionRatio;
                throttledBytes = bytes;
                CompactionManager.instance.getRateLimiter()
                                          .acquire((int) Math.max(1, Math.min(Integer.MAX_VALUE, onDisk)));
            }

            private long scannedBytes()
            {
                long bytes = 0;
                for (ISSTableScanner scanner : scanners)
                    bytes += scanner.getBytesScanned();
                return bytes;
            }

            private boolean awaitApplied() throws InterruptedException
            {
                ShardQueue.Barrier barrier = shard.barrier();
                while (!barrier.await(STOP_POLL_MILLIS, TimeUnit.MILLISECONDS))
                {
                    if (ends())
                        return false;
                }
                return true;
            }
        }
    }

    private File tableDirectory(ShardQueue shard)
    {
        for (Directories.DataDirectory data : Directories.dataDirectories.getDataDirectoriesFor(table.metadata()))
        {
            if (data.location.toPath().equals(shard.dataDirectory()))
                return new File(ShardPaths.tableDirectory(table.getDirectories(), data));
        }
        throw new IllegalStateException("No data directory of " + table.metadata() + " is " + shard.dataDirectory());
    }
}
