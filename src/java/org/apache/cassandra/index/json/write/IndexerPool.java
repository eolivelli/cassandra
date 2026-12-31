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
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.IntConsumer;
import java.util.function.LongSupplier;
import java.util.function.ToLongFunction;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.NamedThreadFactory;
import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.index.json.engine.EngineFailedException;
import org.apache.cassandra.index.json.engine.IoListener;
import org.apache.cassandra.index.json.metrics.JsonIndexNodeMetrics;
import org.apache.cassandra.index.json.shard.NodeShards;
import org.apache.cassandra.index.json.space.ParseSpace;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.NoSpamLogger;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * The indexer threads of the node. They serve the tables in turn, then the shards of a table in turn, and take a part
 * of a shard at a time (see {@link ShardQueue}).
 * <p>
 * Before a thread parses the entries of a batch it takes one permit from the space of parsing, for the sum of the
 * bounds of the heap of their trees and descriptions, which are described and applied together, and returns it once
 * they are applied. A batch holds one entry whose bound is above the share of a thread, the space over the threads, or
 * several whose bounds fit in it; a batch whose bound is above the whole space takes the whole space, so its document
 * is parsed alone. A thread waits once for its permit, so it keeps its place among the requests, and asks for no other
 * while it holds one.
 * <p>
 * <b>A stuck disk does not take every thread.</b> A data directory is stalled when a thread works in it, in a batch, a
 * base read, a commit or a refresh, and nothing progressed there for {@link #STALL_NANOS}: no batch applied, no I/O
 * call of its shards completed, merges included, and no thread that works or merges there used {@link #MIN_CPU_NANOS}
 * of CPU time between two ticks of the detector. The reads are not reported as I/O calls, and a thread can compute for
 * long without one, as when a commit resolves the documents replaced: the CPU time tells it from a thread blocked in a
 * read or a write, which uses none. The time is the sum of the intervals between the ticks, each counted at most twice
 * its period, so that a pause of the process does not stall a directory. The permits held in a stalled directory are
 * given back to the space, so that the other directories can parse, and a thread that took a part of one of its shards
 * before the stall gives its batch back instead of applying it. A stalled directory takes one thread at a time, a
 * probe, once no thread is in it any more; the stall ends only with a batch applied or an I/O call completed there, so
 * neither a thread that computes before it reaches the disk nor one that leaves after a call that failed ends it. With
 * several data directories, the shards of one never occupy the last thread.
 * <p>
 * The base reads of refresh entries follow the same rules in the directories of the sstables they read: a thread reads
 * before it takes its permit, and counts as a thread of each directory it reads; a stalled directory takes one read at
 * a time, the next one after a read that failed there only from the next tick of the detector, so a disk that fails
 * every read at once takes a probe a second; only a read that succeeds ends its stall. A read that is not started
 * waits out of its lane until {@link #readResumes()} changes. Batches that follow each other in a directory would
 * always be back before such a read: when a thread leaves a directory where a read was refused, one of its places is
 * kept from the batches until a batch with refused reads has been served, a read starts elsewhere, or the next tick.
 * <p>
 * <b>An indexer thread never waits</b>, directly or through a task it waits for, for a flush of any table, the end of
 * an epoch, memtable space, a write barrier or the completion of a write. It waits only for work, for a permit, which
 * the threads that hold one give back after one batch, and for the disk of its shard. It never writes through the write
 * path of Cassandra. So the writes that wait for room in a queue, at commit log replay, inside the write order group,
 * can always be served. A failure of a batch goes to the {@link JVMStabilityInspector}, an error of the disk to the
 * disk failure policy, once the batch has been released.
 * <p>
 * A thread that fails outside the apply of a batch is replaced, so the pool keeps its size.
 */
public final class IndexerPool implements IoListener
{
    private static final Logger logger = LoggerFactory.getLogger(IndexerPool.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    /** The time without progress after which a data directory is stalled. */
    public static final long STALL_NANOS = TimeUnit.SECONDS.toNanos(10);

    /** The period of the detector of stalls. */
    static final long TICK_NANOS = TimeUnit.SECONDS.toNanos(1);

    /**
     * The least CPU time between two ticks that counts as progress of a thread. One that is blocked in a call uses
     * none, and one that only wakes up every second to look again at most a tenth of this. One that wakes up every 50
     * ms can reach it: a thread that is counted never waits for less than a second at a time.
     */
    static final long MIN_CPU_NANOS = TimeUnit.MILLISECONDS.toNanos(1);

    /** The entries of a batch, at most. */
    static final int MAX_BATCH = 64;
    /**
     * The least share of {@code version_map_space} of a shard: the keys of a few batches, so that the shards of a node
     * with thousands of them are not refreshed at every batch. The node can pass the space by that much per shard that
     * takes writes.
     */
    static final long VERSION_MAP_FLOOR = 4 * MAX_BATCH * VersionMap.MIN_ENTRY_BYTES;
    /** The service time of an entry while no shard of the node has measured one. */
    static final long UNMEASURED_SERVICE_NANOS = TimeUnit.MICROSECONDS.toNanos(100);
    /** How often the effective backlog limit is computed again, besides when the number of shards changes. */
    static final long BACKLOG_LIMIT_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(1);
    /** The defaults of {@code refresh_share} and {@code build_share}. */
    private static final JsonIndexOptions DEFAULT_OPTIONS = new JsonIndexOptions();
    private static final int DEFAULT_REFRESH_SHARE = DEFAULT_OPTIONS.refresh_share;
    private static final int DEFAULT_BUILD_SHARE = DEFAULT_OPTIONS.build_share;

    private static volatile IndexerPool node;

    private final int threads;
    private final ParseSpace space;
    private final Settings settings;
    /** The CPU time used by a thread, in nanoseconds, negative when it is not known. */
    private final ToLongFunction<Thread> cpuTime;
    private final ThreadFactory threadFactory;

    /** Guarded by this. */
    private final List<TableQueues> tables = new ArrayList<>();
    /** Guarded by this. */
    private int nextTable;
    /** The shards of the registered tables. Written under this. */
    private volatile int registeredShards;
    /** By data directory. Guarded by this. */
    private final Map<Path, Directory> directories = new HashMap<>();
    /** The data directories that are stalled, read without the lock of the pool. */
    private final Set<Path> stalledDirectories = ConcurrentHashMap.newKeySet();
    /** By shard directory, for the I/O calls. */
    private final Map<Path, Directory> byShardDirectory = new ConcurrentHashMap<>();
    /** The threads that have work. Written under the lock of the pool. */
    private volatile int busy;
    /** The threads that look for work or wait for it, which a new entry must wake. */
    private final AtomicInteger looking = new AtomicInteger();
    /** Guarded by this. */
    private long lastTick;
    /** Of the waits of the entries, see {@link ShardQueue#isOverCeiling}. */
    private final WaitClock waitClock = new WaitClock();
    private volatile boolean stopped;
    /** Guarded by this. */
    private final List<Thread> started = new ArrayList<>();
    private final LongAdder replacedThreads = new LongAdder();
    /** See {@link #readResumes()}. */
    private final AtomicLong readResumes = new AtomicLong();
    /** Whether a directory keeps a place for the base reads refused there. Guarded by this. */
    private boolean keepsPlaces;
    /** What all the queues hold, as measured at the last tick. */
    private volatile Load load = Load.NONE;
    /** The effective backlog limit of the node, in segments; before the first measure, the most it can be. */
    private volatile int backlogLimit;
    /** Whether the shards changed since the effective backlog limit was computed. */
    private volatile boolean backlogLimitStale = true;
    /** When the effective backlog limit was computed last. Guarded by {@link #loadLock}. */
    private long backlogLimitNanos;
    /** Taken by one thread at a time to measure the load, never under the lock of the pool, which it takes inside. */
    private final Object loadLock = new Object();
    /** Told of each effective backlog limit that differs from the one before. Guarded by {@link #loadLock}. */
    private IntConsumer backlogLimitListener = limit -> {};
    /** The {@code vm.max_map_count} of the node. */
    private volatile long maxMapCount;
    /** The heap of the node. */
    private volatile long heapBytes;
    /** Whether the budgets of the backlog limit were logged. Guarded by {@link #loadLock}. */
    private boolean loggedBudgets;
    /** See {@link #isCommitLogReplay}. */
    private volatile boolean commitLogReplay;

    /**
     * What all the queues of the node hold, as one indexer thread needs to apply it, and what their shards have to
     * merge.
     */
    static final class Load
    {
        static final Load NONE = new Load(0, 0, 0);

        /** The indexer time that one thread needs to apply what all the queues hold. */
        final long drainNanos;
        /** The queues. */
        final int queues;
        /** The bytes of the merge backlogs of the shards. */
        final long backlogBytes;

        Load(long drainNanos, int queues, long backlogBytes)
        {
            this.drainNanos = drainNanos;
            this.queues = queues;
            this.backlogBytes = backlogBytes;
        }
    }

    /**
     * What the pool reads of the settings of the node, each time it needs it.
     */
    public interface Settings
    {
        /** @return the target size of a shard, which decides the division of a serving shard */
        long targetShardBytes();

        /** @return the heap of the version maps of all the shards, which the shards share evenly */
        long versionMapSpace();

        /**
         * @return the percentage of the indexer time of a shard that its refresh entries take before the live writes;
         * beyond it, they are served only when no live write waits
         */
        int refreshShare();

        /**
         * @return the percentage of the indexer time of a shard that its build entries take before the live writes;
         * beyond it, they are served only when no live write waits
         */
        int buildShare();

        /** @return {@code flush_wait_timeout}, a third of which bounds the time to apply what a shard holds */
        default long flushWaitNanos()
        {
            return TimeUnit.MILLISECONDS.toNanos(DEFAULT_OPTIONS.flush_wait_timeout.toMilliseconds());
        }

        /** @return {@code max_merge_backlog_segments} */
        default int maxMergeBacklogSegments()
        {
            return DEFAULT_OPTIONS.max_merge_backlog_segments;
        }

        /** @return {@code max_mapped_files_percent}, read again each time the effective backlog limit is computed */
        default int maxMappedFilesPercent()
        {
            return DEFAULT_OPTIONS.max_mapped_files_percent;
        }

        static Settings of(JsonIndexOptions options)
        {
            return new Settings()
            {
                @Override
                public long targetShardBytes()
                {
                    return options.shard_target_size.toBytes();
                }

                @Override
                public long versionMapSpace()
                {
                    return options.version_map_space.toBytes();
                }

                @Override
                public int refreshShare()
                {
                    return options.refresh_share;
                }

                @Override
                public int buildShare()
                {
                    return options.build_share;
                }

                @Override
                public long flushWaitNanos()
                {
                    return TimeUnit.MILLISECONDS.toNanos(options.flush_wait_timeout.toMilliseconds());
                }

                @Override
                public int maxMergeBacklogSegments()
                {
                    return options.max_merge_backlog_segments;
                }

                @Override
                public int maxMappedFilesPercent()
                {
                    return options.max_mapped_files_percent;
                }
            };
        }
    }

    /**
     * @param threads the indexer threads
     * @param space where the threads take their permits
     */
    @VisibleForTesting
    public IndexerPool(int threads, ParseSpace space, Settings settings)
    {
        this(threads, space, settings, cpuTime(ManagementFactory.getThreadMXBean()),
             threadFactory());
    }

    /** @return a factory of the threads {@code JsonIndexer:0}, {@code JsonIndexer:1} and so on */
    @VisibleForTesting
    static ThreadFactory threadFactory()
    {
        AtomicInteger next = new AtomicInteger();
        return task -> NamedThreadFactory.createThread(null, task, "JsonIndexer:" + next.getAndIncrement(), true);
    }

    /**
     * @param cpuTime the CPU time used by a thread, in nanoseconds, negative when it is not known
     * @param threadFactory of the indexer threads
     */
    @VisibleForTesting
    IndexerPool(int threads,
                ParseSpace space,
                Settings settings,
                ToLongFunction<Thread> cpuTime,
                ThreadFactory threadFactory)
    {
        Preconditions.checkArgument(threads > 0, "%s threads", threads);
        this.threads = threads;
        this.space = space;
        this.settings = settings;
        this.cpuTime = cpuTime;
        this.backlogLimit = settings.maxMergeBacklogSegments();
        this.maxMapCount = BacklogLimit.readMaxMapCount();
        this.heapBytes = Runtime.getRuntime().maxMemory();
        this.threadFactory = threadFactory;
    }

    /**
     * @return the CPU time of a thread as the JVM tells it, or a function that knows none, which is logged
     */
    @VisibleForTesting
    static ToLongFunction<Thread> cpuTime(ThreadMXBean threads)
    {
        if (threads.isThreadCpuTimeSupported() && threads.isThreadCpuTimeEnabled())
            return thread -> threads.getThreadCpuTime(thread.getId());
        logger.warn("The JVM does not tell the CPU time of its threads: a data directory of the JSON indexes where a " +
                    "commit or a refresh computes for {} seconds without an I/O call is taken for a stalled one",
                    TimeUnit.NANOSECONDS.toSeconds(STALL_NANOS));
        return thread -> -1;
    }

    /**
     * A pool with the default shares, whose version maps have no bound: a shard is never refreshed for the heap of its
     * map.
     *
     * @param targetShardBytes the target size of a shard, which decides the division of a serving shard
     */
    @VisibleForTesting
    public IndexerPool(int threads, ParseSpace space, LongSupplier targetShardBytes)
    {
        this(threads, space, new Settings()
        {
            @Override
            public long targetShardBytes()
            {
                return targetShardBytes.getAsLong();
            }

            @Override
            public long versionMapSpace()
            {
                return Long.MAX_VALUE;
            }

            @Override
            public int refreshShare()
            {
                return DEFAULT_REFRESH_SHARE;
            }

            @Override
            public int buildShare()
            {
                return DEFAULT_BUILD_SHARE;
            }
        });
    }

    /**
     * @return the pool of the node, with {@code indexer_threads} threads, started with its detector of stalls. It
     * serves the tables registered with it until {@link #stopNode}.
     */
    public static IndexerPool node()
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
        IndexerPool pool = new IndexerPool(settings.indexer_threads, ParseSpace.indexing(), Settings.of(settings));
        pool.onBacklogLimit(NodeShards.node().merges()::setEffectiveBacklogLimit);
        pool.start();
        ScheduledExecutors.scheduledTasks.scheduleWithFixedDelay(() -> pool.tick(nanoTime()), TICK_NANOS, TICK_NANOS,
                                                                 TimeUnit.NANOSECONDS);
        new JsonIndexNodeMetrics(pool.metrics());
        node = pool;
    }

    /**
     * Asks the threads of the pool of the node to stop, once no table is registered with it. Waits for nothing.
     *
     * @return the threads to wait for
     */
    public static List<Thread> stopNode()
    {
        IndexerPool pool = node;
        return pool == null ? List.of() : pool.requestStop();
    }

    /** What the metrics of the node read, without the lock of the pool. */
    @VisibleForTesting
    JsonIndexNodeMetrics.Node metrics()
    {
        return new JsonIndexNodeMetrics.Node()
        {
            @Override
            public int queueUsedPercent()
            {
                return (int) (100 * QueueSpace.writes().used() / QueueSpace.writes().capacity());
            }

            @Override
            public long mergeBacklogBytes()
            {
                return load.backlogBytes;
            }

            @Override
            public int mergeBacklogLimit()
            {
                return backlogLimit;
            }

            @Override
            public int stalledDirectories()
            {
                return stalledDirectories.size();
            }

            @Override
            public int busyPercent()
            {
                return 100 * busyThreads() / threads;
            }

            @Override
            public boolean skipsValidation()
            {
                return DatabaseDescriptor.getRawConfig().json_index.skip_validation;
            }
        };
    }

    public int threads()
    {
        return threads;
    }

    public ParseSpace space()
    {
        return space;
    }

    /**
     * Starts the threads.
     */
    public synchronized void start()
    {
        Preconditions.checkState(started.isEmpty() && !stopped, "Started already");
        for (int i = 0; i < threads; i++)
            startThread();
    }

    /** Guarded by this. */
    private void startThread()
    {
        Thread thread = threadFactory.newThread(this::work);
        thread.start();
        started.add(thread);
    }

    /** @return the threads started and not ended, fewer than {@link #threads} when a replacement could not start */
    public synchronized int runningThreads()
    {
        return started.size();
    }

    /**
     * Stops the threads and waits for them. A thread that applies a batch ends once it is applied; a batch taken and
     * not applied yet, also one whose thread waits for its permit, goes back to the head of its lanes. So every entry
     * is applied, or still queued, and a barrier passes only for entries applied or dropped.
     */
    @VisibleForTesting
    public void stop() throws InterruptedException
    {
        for (Thread thread : requestStop())
            thread.join();
    }

    private List<Thread> requestStop()
    {
        List<Thread> running;
        synchronized (this)
        {
            stopped = true;
            notifyAll();
            running = new ArrayList<>(started);
        }
        space.wakeUp();
        return running;
    }

    void register(TableQueues table)
    {
        registerLocked(table);
        backlogLimitStale = true;
        measure(nanoTime());
    }

    private synchronized void registerLocked(TableQueues table)
    {
        Preconditions.checkState(!tables.contains(table), "%s is registered already", table);
        for (ShardQueue queue : table.queues())
        {
            Directory directory = directories.computeIfAbsent(queue.dataDirectory(), Directory::new);
            directory.shards++;
            byShardDirectory.put(queue.shardDirectory(), directory);
        }
        registeredShards += table.queues().size();
        tables.add(table);
        notifyAll();
    }

    /**
     * No thread takes a part of the shards of the table from now on; those that hold one finish their batch.
     */
    void unregister(TableQueues table)
    {
        if (!unregisterLocked(table))
            return;
        backlogLimitStale = true;
        measure(nanoTime());
    }

    /** @return whether the table was registered */
    private synchronized boolean unregisterLocked(TableQueues table)
    {
        if (!tables.remove(table))
            return false;
        registeredShards -= table.queues().size();
        for (ShardQueue queue : table.queues())
        {
            byShardDirectory.remove(queue.shardDirectory());
            Directory directory = directories.get(queue.dataDirectory());
            directory.shards--;
            removeIfUnused(directory);
        }
        return true;
    }

    /**
     * Before a base read, which a thread does before it takes the permit of its batch: from now on it counts in the
     * data directories that it reads, as a thread of each one besides that of its shard, and as active there. A read
     * is not started in a stalled directory where a thread is, as one thread probes it, nor in a directory that holds
     * all the indexer threads but one when the node has more than one directory.
     *
     * @param ownDirectory the data directory of the shard of the thread, where it counts already
     * @return false, and nothing changes, when the read is not started
     */
    synchronized boolean startRead(Set<Path> dataDirectories, Path ownDirectory)
    {
        int known = directories.size();
        for (Path path : dataDirectories)
        {
            if (!directories.containsKey(path))
                known++;
        }
        for (Path path : dataDirectories)
        {
            Directory directory = directories.get(path);
            if (directory == null)
                continue;
            int others = directory.threads - (path.equals(ownDirectory) ? 1 : 0);
            if (directory.stalled ? others > 0 || directory.probeFailed
                                  : !path.equals(ownDirectory) && known > 1 && threads > 1
                                    && directory.threads >= threads - 1)
            {
                // after a probe that failed the next tick resumes the reads, not the thread that leaves
                directory.hasRefusedRead |= !directory.probeFailed;
                return false;
            }
        }
        // this thread is busy elsewhere for as long as the read takes
        keepNoPlacesBut(dataDirectories);
        for (Path path : dataDirectories)
        {
            Directory directory = directories.computeIfAbsent(path, Directory::new);
            directory.enter(Thread.currentThread());
            if (!path.equals(ownDirectory))
                directory.threads++;
        }
        return true;
    }

    /**
     * After a base read that {@link #startRead} started. Only a read that succeeded ends the stall of its directories:
     * a thread that leaves after a read that failed does not, so a dead disk never holds more than one thread.
     *
     * @param succeeded whether the read completed, which is progress in its directories; a failure is not
     */
    synchronized void endRead(Set<Path> dataDirectories, Path ownDirectory, boolean succeeded)
    {
        boolean resumed = false;
        for (Path path : dataDirectories)
        {
            Directory directory = directories.get(path);
            directory.leave(Thread.currentThread());
            boolean own = path.equals(ownDirectory);
            // a read refused here may start now: a thread under the limit; the next probe of a stalled directory
            // waits for the next tick when this one failed
            if (directory.stalled && !succeeded)
                directory.probeFailed = true;
            else if (!own)
                resumed |= directory.stalled || directory.threads >= threads - 1;
            if (!own)
                directory.threads--;
            if (succeeded)
            {
                directory.progress.incrementAndGet();
                resumed |= unstalled(directory);
            }
            removeIfUnused(directory);
        }
        if (resumed)
        {
            readResumes.incrementAndGet();
            notifyAll();
        }
    }

    /**
     * Forgets a directory without shards once no thread works in it, unless it is stalled: only a read that
     * succeeds there ends its stall. Guarded by this.
     */
    private void removeIfUnused(Directory directory)
    {
        if (directory.shards > 0 || !directory.isUnused() || directory.stalled)
            return;
        directories.remove(directory.path);
    }

    /**
     * Ends the stall of a directory, if any. Guarded by this.
     *
     * @return whether it was stalled
     */
    private boolean unstalled(Directory directory)
    {
        if (!directory.unstall())
            return false;
        stalledDirectories.remove(directory.path);
        readResumes.incrementAndGet();
        return true;
    }

    /**
     * @return a counter that changes when a base read refused before may start: a stall has ended, or a thread has
     * left a stalled directory or one at the limit of its threads, whether it read there or applied a batch, or the
     * tick after a probe that failed has come. It changes too when a directory stalls, as the reads refused for the
     * threads in it do not end the wait of those of other directories any more.
     */
    long readResumes()
    {
        return readResumes.get();
    }

    /** @return whether a data directory is stalled now, without the lock of the pool */
    boolean hasStalled()
    {
        return !stalledDirectories.isEmpty();
    }

    /** @see Settings#refreshShare */
    int refreshShare()
    {
        return settings.refreshShare();
    }

    /** @see Settings#buildShare */
    int buildShare()
    {
        return settings.buildShare();
    }

    /**
     * @return the heap of the version map of a shard above which it is refreshed: its part of
     * {@code version_map_space}, and at least {@link #VERSION_MAP_FLOOR}
     */
    long versionMapShare()
    {
        return Math.max(settings.versionMapSpace() / Math.max(1, registeredShards), VERSION_MAP_FLOOR);
    }

    /**
     * Tells an idle thread that a shard has entries. Without the lock of the pool while every thread has work: a
     * thread that comes to look for work afterwards reads the queues itself.
     */
    void signal()
    {
        if (looking.get() == 0)
            return;
        synchronized (this)
        {
            notify();
        }
    }

    @Override
    public void onCompletedIo(Path shardDirectory)
    {
        Directory directory = byShardDirectory.get(shardDirectory);
        if (directory != null)
            directory.progress.incrementAndGet();
    }

    /**
     * A merge alone does not stall a directory, as it may wait for its turn at the rate of the merges.
     */
    @Override
    public Runnable mergeStarted(Path shardDirectory)
    {
        Directory directory = byShardDirectory.get(shardDirectory);
        if (directory == null)
            return () -> {};
        Thread thread = Thread.currentThread();
        synchronized (this)
        {
            directory.watch(thread);
        }
        return () -> {
            synchronized (this)
            {
                directory.unwatch(thread);
            }
        };
    }

    /**
     * A tick of the detector of stalls.
     *
     * @param now the time of the tick, in nanoseconds
     */
    @VisibleForTesting
    public void tick(long now)
    {
        waitClock.tick(now);
        detectStalls(now);
        measure(now);
    }

    WaitClock waitClock()
    {
        return waitClock;
    }

    private synchronized void detectStalls(long now)
    {
        long counted = lastTick == 0 ? 0 : Math.max(0, Math.min(now - lastTick, 2 * TICK_NANOS));
        lastTick = now;
        // the reads refused may have been dropped, or their queue held by a thread that is stuck
        keepNoPlaces();
        boolean moved = false;
        for (Directory directory : directories.values())
        {
            if (directory.probeFailed)
            {
                directory.probeFailed = false;
                readResumes.incrementAndGet();
                moved = true;
            }
            if (directory.sawProgress())
            {
                moved |= unstalled(directory);
            }
            else if (directory.active > 0)
            {
                directory.idleNanos = directory.sawComputing(cpuTime) ? 0 : directory.idleNanos + counted;
                // also a probe that has not moved since it came in gives its permit back
                if (directory.idleNanos >= STALL_NANOS)
                {
                    if (!directory.stalled)
                    {
                        readResumes.incrementAndGet();
                        moved = true;
                    }
                    directory.stall();
                    stalledDirectories.add(directory.path);
                }
            }
            else
            {
                directory.idleNanos = 0;
                // what the threads that merge use from here on does not count for the next work
                directory.forgetCpuTimes();
            }
        }
        if (moved)
            notifyAll();
    }

    /**
     * Measures what the queues hold and the merge backlog of their shards, computes the effective backlog limit again
     * when the shards changed or once a {@link #BACKLOG_LIMIT_INTERVAL_NANOS}, and tells each queue the backlog limit.
     * Never waits for a shard: their statistics never wait.
     */
    @VisibleForTesting
    void measure(long now)
    {
        List<ShardQueue> queues = new ArrayList<>();
        synchronized (loadLock)
        {
            // before the shards are listed: one that registers from here on makes the limit stale again
            boolean computeLimit = backlogLimitStale || now - backlogLimitNanos >= BACKLOG_LIMIT_INTERVAL_NANOS;
            backlogLimitStale = false;
            synchronized (this)
            {
                for (TableQueues table : tables)
                    queues.addAll(table.queues());
            }
            for (ShardQueue queue : queues)
                queue.measure();
            if (computeLimit)
            {
                backlogLimitNanos = now;
                computeBacklogLimit(queues);
            }
            int limit = backlogLimit;
            double[] served = new double[2];
            for (ShardQueue queue : queues)
            {
                queue.updateBacklog(limit);
                queue.addServed(served);
            }
            double serviceNanos = served[1] > 0 ? served[0] / served[1] : UNMEASURED_SERVICE_NANOS;
            long drainNanos = 0;
            long backlogBytes = 0;
            for (ShardQueue queue : queues)
            {
                drainNanos += queue.drainNanos(serviceNanos);
                backlogBytes += queue.backlogBytes();
            }
            load = new Load(drainNanos, queues.size(), backlogBytes);
        }
    }

    /** Guarded by {@link #loadLock}. */
    private void computeBacklogLimit(List<ShardQueue> queues)
    {
        int percent = settings.maxMappedFilesPercent();
        BacklogLimit computed = new BacklogLimit(settings.maxMergeBacklogSegments(),
                                                 BacklogLimit.mapBudget(maxMapCount, percent),
                                                 BacklogLimit.readerStateBudget(heapBytes));
        for (ShardQueue queue : queues)
            queue.addTo(computed);
        String shortage = computed.shortage(maxMapCount, heapBytes);
        if (shortage != null)
            noSpamLogger.warn("JSON index: {}", shortage);
        int limit = computed.limit();
        if (!queues.isEmpty() && (!loggedBudgets || limit != backlogLimit))
        {
            loggedBudgets = true;
            logger.info("The effective merge backlog limit of the JSON indexes is {} segments, with {} open shards, " +
                        "{}% of vm.max_map_count {} and an eighth of the heap of {}", limit, queues.size(), percent,
                        maxMapCount, FBUtilities.prettyPrintMemory(heapBytes));
        }
        if (limit != backlogLimit)
        {
            backlogLimit = limit;
            backlogLimitListener.accept(limit);
        }
    }

    /** @return what the queues of the node held at the last measure */
    Load load()
    {
        return load;
    }

    /** @return the effective backlog limit of the node, in segments */
    public int backlogLimit()
    {
        return backlogLimit;
    }

    /**
     * @param listener told of the effective backlog limit now, and of each one that differs from the one before, by the
     * thread that measures
     */
    public void onBacklogLimit(IntConsumer listener)
    {
        synchronized (loadLock)
        {
            backlogLimitListener = listener;
            listener.accept(backlogLimit);
        }
    }

    /**
     * Sets what the budgets of the effective backlog limit are computed from, read from the node by default.
     */
    @VisibleForTesting
    void setNodeLimits(long maxMapCount, long heapBytes)
    {
        this.maxMapCount = maxMapCount;
        this.heapBytes = heapBytes;
        backlogLimitStale = true;
    }

    /**
     * A write of a table with an index is prepared.
     *
     * @param replayed whether it comes from the commit log replay
     */
    void writePrepared(boolean replayed)
    {
        if (commitLogReplay != replayed)
            commitLogReplay = replayed;
    }

    /**
     * @return whether the last write of the tables with an index came from the commit log replay. The replay ends
     * before the node takes any other write, so this is false again when the first of those reaches such a table; until
     * then its memtables hold replayed writes only.
     */
    boolean isCommitLogReplay()
    {
        return commitLogReplay;
    }

    /** @return {@code flush_wait_timeout}, in nanoseconds */
    long flushWaitNanos()
    {
        return settings.flushWaitNanos();
    }

    /**
     * @return whether the data directory is stalled now. Without the lock of the pool, so that a flush that waits can
     * ask it often.
     */
    public boolean isStalled(Path dataDirectory)
    {
        return stalledDirectories.contains(dataDirectory);
    }

    /**
     * This thread commits or refreshes a shard of the data directory from now on, until the returned work ends: the
     * directory stalls when nothing progresses there meanwhile. Whatever holds a lock of a shard for long is to be
     * counted so: the threads that wait for it use no CPU time.
     */
    public synchronized DirectoryWork workStarted(Path dataDirectory)
    {
        Directory directory = directories.get(dataDirectory);
        if (directory == null)
            return moved -> {};
        Thread thread = Thread.currentThread();
        directory.enter(thread);
        return moved -> workEnded(directory, thread, moved);
    }

    private synchronized void workEnded(Directory directory, Thread thread, boolean moved)
    {
        directory.leave(thread);
        if (moved)
            directory.progress.incrementAndGet();
    }

    /**
     * Work in a data directory, other than that of the indexer threads.
     */
    public interface DirectoryWork
    {
        /**
         * @param moved whether it wrote to the directory: a work that failed or wrote nothing does not end a stall
         */
        void ended(boolean moved);
    }

    /**
     * @return the threads that hold a part of a shard of the data directory
     */
    @VisibleForTesting
    synchronized int threadsIn(Path dataDirectory)
    {
        Directory directory = directories.get(dataDirectory);
        return directory == null ? 0 : directory.threads;
    }

    /** @return the threads that failed outside the apply of a batch, and were replaced */
    public long replacedThreads()
    {
        return replacedThreads.sum();
    }

    private void work()
    {
        while (true)
        {
            Claim claim = next();
            if (claim == null)
                return;
            Throwable failure;
            try
            {
                failure = serve(claim);
            }
            catch (Throwable t)
            {
                replace(t, false);
                return;
            }
            if (failure != null)
            {
                try
                {
                    inspect(failure, claim.queue.shardDirectory());
                }
                catch (Throwable t)
                {
                    // the inspector lets an OutOfMemoryError through
                    replace(t, true);
                    return;
                }
            }
        }
    }

    /**
     * Takes a batch of the part and applies it, or gives it back. The part is released before it returns, also when
     * it throws.
     *
     * @return what failed the shard while the batch was applied, null when nothing did
     */
    @Nullable
    private Throwable serve(Claim claim)
    {
        ShardQueue queue = claim.queue;
        List<QueueEntry> batch = List.of();
        List<QueueEntry> notStarted = List.of();
        List<QueueEntry> unread = List.of();
        boolean applied = false;
        Throwable failure = null;
        try
        {
            long maxBound = Math.max(1, space.capacity() / threads);
            batch = queue.take(claim.part, MAX_BATCH, maxBound);
            if (!batch.isEmpty())
            {
                ShardQueue.BaseReads reads;
                try
                {
                    reads = queue.readBase(batch, maxBound);
                }
                catch (Throwable t)
                {
                    List<QueueEntry> back = batch;
                    batch = null;
                    queue.giveBack(claim.part, back);
                    throw t;
                }
                notStarted = reads.notStarted;
                unread = reads.unread;
                ParseSpace.Permit permit = acquire(reads.bound);
                if (permit == null || !enter(claim, permit))
                {
                    if (permit != null)
                        permit.close();
                    List<QueueEntry> back = batch;
                    batch = null;
                    queue.giveBack(claim.part, back);
                    return null;
                }
                try
                {
                    queue.apply(batch, reads);
                    // a batch of reads that were not started has done nothing in the directory
                    if (batch.size() > notStarted.size() + unread.size())
                        claim.directory.progress.incrementAndGet();
                    applied = true;
                }
                catch (Throwable t)
                {
                    failure = t;
                    queue.fail(t);
                }
                finally
                {
                    permit.close();
                    leave(claim.directory, permit);
                }
            }
        }
        finally
        {
            try
            {
                if (batch != null)
                    queue.release(claim.part, batch, notStarted, unread);
            }
            finally
            {
                done(claim);
            }
        }
        if (applied)
            queue.measure();
        return failure;
    }

    /**
     * Hands what failed a shard to the {@link JVMStabilityInspector}. An I/O error that is not damage of the files of
     * the shard is an error of the disk, for the disk failure policy.
     */
    private static void inspect(Throwable failure, Path shardDirectory)
    {
        IOException disk = diskError(failure);
        JVMStabilityInspector.inspectThrowable(disk == null ? failure : new FSWriteError(disk, shardDirectory));
    }

    @VisibleForTesting
    @Nullable
    static IOException diskError(Throwable failure)
    {
        if (failure instanceof EngineFailedException
            && ((EngineFailedException) failure).reason() != EngineFailedException.Reason.FAILED)
            return null;
        for (Throwable cause = failure; cause != null; cause = cause.getCause())
        {
            if (cause instanceof IOException && !(cause instanceof EngineFailedException))
                return (IOException) cause;
        }
        return null;
    }

    /**
     * This thread ends for what it threw: another one takes its place, unless the pool stops.
     *
     * @param inspected whether the {@link JVMStabilityInspector} has seen it
     */
    private void replace(Throwable t, boolean inspected)
    {
        replacedThreads.increment();
        noSpamLogger.error("An indexer thread failed; another one takes its place ({} so far)", replacedThreads.sum(),
                           t);
        synchronized (this)
        {
            started.remove(Thread.currentThread());
            if (!stopped)
            {
                try
                {
                    startThread();
                }
                catch (Throwable failure)
                {
                    logger.error("No indexer thread could take the place of a failed one: {} of {} run",
                                 started.size(), threads, failure);
                }
            }
        }
        if (inspected)
            return;
        try
        {
            JVMStabilityInspector.inspectThrowable(t);
        }
        catch (Throwable rethrown)
        {
            // an OutOfMemoryError, which the JVM has handled as it is configured to: this thread ends anyway
        }
    }

    /**
     * @return the permit, or null when the pool stops first
     */
    @Nullable
    private ParseSpace.Permit acquire(long bound)
    {
        try
        {
            return space.acquire(bound, () -> stopped);
        }
        catch (InterruptedException e)
        {
            // nothing interrupts these threads but the end of the process
            Thread.currentThread().interrupt();
            return null;
        }
    }

    /**
     * @return whether the thread may apply its batch in the directory: not once it is stalled, but for its probe
     */
    private synchronized boolean enter(Claim claim, ParseSpace.Permit permit)
    {
        Directory directory = claim.directory;
        if (directory.stalled && !claim.probe)
            return false;
        claim.permit = permit;
        directory.enter(Thread.currentThread());
        directory.permits.add(permit);
        return true;
    }

    private synchronized void leave(Directory directory, ParseSpace.Permit permit)
    {
        directory.leave(Thread.currentThread());
        directory.permits.remove(permit);
    }

    /**
     * @return the next part of a shard to work on, waiting until there is one; null when the pool stops
     */
    @Nullable
    private Claim next()
    {
        // before the queues are read, so that an entry queued meanwhile signals this thread
        looking.incrementAndGet();
        try
        {
            synchronized (this)
            {
                while (!stopped)
                {
                    Claim claim = find();
                    if (claim != null)
                    {
                        busy++;
                        claim.directory.threads++;
                        // the other parts of a shard divided anew can be taken by other threads now
                        if (claim.part > 0 || claim.queue.parts() > 1)
                            notifyAll();
                        return claim;
                    }
                    try
                    {
                        wait();
                    }
                    catch (InterruptedException e)
                    {
                        Thread.currentThread().interrupt();
                        return null;
                    }
                }
                return null;
            }
        }
        finally
        {
            looking.decrementAndGet();
        }
    }

    /** Guarded by this. */
    @Nullable
    private Claim find()
    {
        if (keepsPlaces)
        {
            Claim claim = find(true);
            if (claim == null && busy == 0)
            {
                // the queues with refused reads are in the directories that keep a place: one of them goes
                List<Directory> keeping = new ArrayList<>();
                for (Directory directory : directories.values())
                {
                    if (directory.keepsPlace)
                        keeping.add(directory);
                }
                keeping.forEach(directory -> directory.keepsPlace = false);
                claim = find(true);
                keeping.forEach(directory -> directory.keepsPlace = true);
                if (claim == null)
                    keepNoPlaces();
            }
            if (claim != null)
            {
                claim.takesPlace = true;
                return claim;
            }
        }
        return find(false);
    }

    /** Guarded by this. */
    private void keepNoPlaces()
    {
        keepNoPlacesBut(Set.of());
    }

    /**
     * Gives the places kept in the directories other than these back to the batches. Guarded by this.
     */
    private void keepNoPlacesBut(Set<Path> dataDirectories)
    {
        if (!keepsPlaces)
            return;
        keepsPlaces = false;
        boolean freed = false;
        for (Directory directory : directories.values())
        {
            if (!directory.keepsPlace)
                continue;
            if (dataDirectories.contains(directory.path))
            {
                keepsPlaces = true;
            }
            else
            {
                directory.keepsPlace = false;
                freed = true;
            }
        }
        if (freed)
            notifyAll();
    }

    /**
     * @param refusedReads whether to look only at the queues that have had base reads refused
     */
    @Nullable
    private Claim find(boolean refusedReads)
    {
        int idle = threads - busy;
        int withShards = 0;
        for (Directory directory : directories.values())
        {
            if (directory.shards > 0)
                withShards++;
        }
        // a directory that only base reads use takes no thread of its own
        boolean spare = withShards > 1 && threads > 1;
        long target = settings.targetShardBytes();
        for (int i = 0; i < tables.size(); i++)
        {
            int t = (nextTable + i) % tables.size();
            TableQueues table = tables.get(t);
            List<ShardQueue> queues = table.queues();
            for (int j = 0; j < queues.size(); j++)
            {
                int s = (table.nextShard + j) % queues.size();
                ShardQueue queue = queues.get(s);
                if (refusedReads && !queue.hasRefusedReads())
                    continue;
                Directory directory = directories.get(queue.dataDirectory());
                // a stalled directory takes one thread, a probe, once no thread is in it
                int most = directory.keepsPlace ? threads - 2 : threads - 1;
                if (directory.stalled ? directory.threads > 0 : spare && directory.threads >= most)
                    continue;
                int part = queue.claim(idle, target);
                if (part >= 0)
                {
                    nextTable = (t + 1) % tables.size();
                    table.nextShard = (s + 1) % queues.size();
                    return new Claim(queue, part, directory, directory.stalled);
                }
            }
        }
        return null;
    }

    private synchronized void done(Claim claim)
    {
        busy--;
        Directory directory = claim.directory;
        directory.threads--;
        if (claim.takesPlace)
            keepNoPlaces();
        if (directory.hasRefusedRead)
        {
            directory.hasRefusedRead = false;
            directory.keepsPlace = true;
            keepsPlaces = true;
            readResumes.incrementAndGet();
            notifyAll();
        }
        // a batch applied there ends the stall at once; a call that failed does not
        if (directory.sawProgress() && unstalled(directory))
            notifyAll();
        removeIfUnused(directory);
        // a part, or a place in a directory, is free again: one thread may take it, this one looks again too
        notify();
    }

    @VisibleForTesting
    int busyThreads()
    {
        return busy;
    }

    private static final class Claim
    {
        final ShardQueue queue;
        final int part;
        final Directory directory;
        /** Whether the directory was stalled when the part was taken. */
        final boolean probe;
        /** Whether it is of a queue with refused reads, taken while a directory keeps a place for them. */
        boolean takesPlace;
        /** The permit of the batch that the thread applies. Guarded by the pool. */
        @Nullable
        ParseSpace.Permit permit;

        Claim(ShardQueue queue, int part, Directory directory, boolean probe)
        {
            this.queue = queue;
            this.part = part;
            this.directory = directory;
            this.probe = probe;
        }
    }

    /**
     * A thread that works in a data directory. Guarded by the pool.
     */
    private static final class Worker
    {
        /** What it does there: a refresh or a commit may include a merge that runs on its thread. */
        int works;
        /** Its CPU time at the last tick, negative when something else progressed then, or nothing was measured. */
        long cpuNanos = -1;
    }

    /**
     * A data directory. Guarded by the pool, but for its progress.
     */
    private static final class Directory
    {
        final Path path;
        /** Batches applied and I/O calls completed. */
        final AtomicLong progress = new AtomicLong();
        /** The permits of the threads that work in it. */
        final Set<ParseSpace.Permit> permits = new HashSet<>();
        long seenProgress;
        long idleNanos;
        boolean stalled;
        /** Whether a base read that probed it while it was stalled failed: the next one waits for the next tick. */
        boolean probeFailed;
        /**
         * Whether a base read was refused for the threads in it, and no indexer thread has released a part there
         * since.
         */
        boolean hasRefusedRead;
        /** Whether the batches of its shards leave one more place free, for such a read. */
        boolean keepsPlace;
        /** The open shards in it. */
        int shards;
        /** The threads that took a part of one of its shards. */
        int threads;
        /** The batches, base reads, commits and refreshes that run in it. */
        int active;
        /** The threads of {@link #active} and those that merge in it. */
        final Map<Thread, Worker> workers = new HashMap<>();

        Directory(Path path)
        {
            this.path = path;
        }

        /** @return whether no thread works in it */
        boolean isUnused()
        {
            return threads == 0 && active == 0;
        }

        /**
         * @return whether something moved since it was last asked; the time without progress starts again then
         */
        boolean sawProgress()
        {
            long now = progress.get();
            if (now == seenProgress)
                return false;
            seenProgress = now;
            idleNanos = 0;
            forgetCpuTimes();
            return true;
        }

        void forgetCpuTimes()
        {
            for (Worker worker : workers.values())
                worker.cpuNanos = -1;
        }

        /**
         * @return whether a thread has used {@link #MIN_CPU_NANOS} since this was last asked, without other progress
         * in between
         */
        boolean sawComputing(ToLongFunction<Thread> cpuTime)
        {
            boolean computing = false;
            for (Map.Entry<Thread, Worker> entry : workers.entrySet())
            {
                Worker worker = entry.getValue();
                long now = cpuTime.applyAsLong(entry.getKey());
                computing |= worker.cpuNanos >= 0 && now - worker.cpuNanos >= MIN_CPU_NANOS;
                worker.cpuNanos = now;
            }
            return computing;
        }

        void enter(Thread thread)
        {
            // what was measured before the first one came in does not count against it
            if (active++ == 0)
                idleNanos = 0;
            watch(thread);
        }

        void leave(Thread thread)
        {
            active--;
            unwatch(thread);
        }

        void watch(Thread thread)
        {
            workers.computeIfAbsent(thread, ignored -> new Worker()).works++;
        }

        void unwatch(Thread thread)
        {
            if (--workers.get(thread).works == 0)
                workers.remove(thread);
        }

        /**
         * Stalls it, and gives back the permits held in it. A permit is given back once, also when it is asked again.
         */
        void stall()
        {
            stalled = true;
            for (ParseSpace.Permit permit : permits)
                permit.close();
        }

        /**
         * @return whether it was stalled
         */
        boolean unstall()
        {
            boolean was = stalled;
            stalled = false;
            probeFailed = false;
            return was;
        }
    }
}
