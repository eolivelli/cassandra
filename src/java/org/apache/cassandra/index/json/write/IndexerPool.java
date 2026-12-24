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
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongSupplier;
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
import org.apache.cassandra.index.json.space.ParseSpace;
import org.apache.cassandra.io.FSWriteError;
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
 * <b>A stuck disk does not take every thread.</b> A data directory is stalled when a thread works in it and nothing
 * moved there for {@link #STALL_NANOS}: no batch applied and no I/O call of its shards completed, merges included. The
 * time is the sum of the intervals between the ticks of the detector, each counted at most twice its period, so that a
 * pause of the process does not stall a directory. The permits held in a stalled directory are given back to the space,
 * so that the other directories can parse, and a thread that took a part of one of its shards before the stall gives
 * its batch back instead of applying it. A stalled directory takes one thread at a time, a probe, once no thread is in
 * it any more; the stall ends only when something moves there, so a thread that leaves after a call that failed does
 * not end it. With several data directories, the shards of one never occupy the last thread.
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

    /** The entries of a batch, at most. */
    static final int MAX_BATCH = 64;

    private static volatile IndexerPool node;

    private final int threads;
    private final ParseSpace space;
    private final LongSupplier targetShardBytes;
    private final LongSupplier versionMapSpace;

    /** Guarded by this. */
    private final List<TableQueues> tables = new ArrayList<>();
    /** Guarded by this. */
    private int nextTable;
    /** The shards of the registered tables. Written under this. */
    private volatile int registeredShards;
    /** By data directory. Guarded by this. */
    private final Map<Path, Directory> directories = new HashMap<>();
    /** By shard directory, for the I/O calls. */
    private final Map<Path, Directory> byShardDirectory = new ConcurrentHashMap<>();
    /** The threads that have work. Guarded by this. */
    private int busy;
    /** The threads that look for work or wait for it, which a new entry must wake. */
    private final AtomicInteger looking = new AtomicInteger();
    /** Guarded by this. */
    private long lastTick;
    private volatile boolean stopped;
    /** Guarded by this. */
    private final List<Thread> started = new ArrayList<>();
    /** Guarded by this. */
    private int nextThread;
    private final LongAdder replacedThreads = new LongAdder();

    /**
     * @param threads the indexer threads
     * @param space where the threads take their permits
     * @param targetShardBytes the target size of a shard, which decides the division of a serving shard
     * @param versionMapSpace the heap of the version maps of all the shards, which the shards share evenly
     */
    @VisibleForTesting
    public IndexerPool(int threads, ParseSpace space, LongSupplier targetShardBytes, LongSupplier versionMapSpace)
    {
        Preconditions.checkArgument(threads > 0, "%s threads", threads);
        this.threads = threads;
        this.space = space;
        this.targetShardBytes = targetShardBytes;
        this.versionMapSpace = versionMapSpace;
    }

    /**
     * A pool whose version maps have no bound: a shard is never refreshed for the heap of its map.
     */
    @VisibleForTesting
    public IndexerPool(int threads, ParseSpace space, LongSupplier targetShardBytes)
    {
        this(threads, space, targetShardBytes, () -> Long.MAX_VALUE);
    }

    /**
     * @return the pool of the node, with {@code indexer_threads} threads, started with its detector of stalls. It is
     * never stopped: it serves the tables registered with it until the process ends.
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
        IndexerPool pool = new IndexerPool(settings.indexer_threads, ParseSpace.indexing(),
                                           () -> settings.shard_target_size.toBytes(),
                                           () -> settings.version_map_space.toBytes());
        pool.start();
        ScheduledExecutors.scheduledTasks.scheduleWithFixedDelay(() -> pool.tick(nanoTime()), TICK_NANOS, TICK_NANOS,
                                                                 TimeUnit.NANOSECONDS);
        node = pool;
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
        Thread thread = NamedThreadFactory.createThread(null, this::work, "JsonIndexer:" + nextThread++, true);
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
        List<Thread> running;
        synchronized (this)
        {
            stopped = true;
            notifyAll();
            running = new ArrayList<>(started);
        }
        space.wakeUp();
        for (Thread thread : running)
            thread.join();
    }

    synchronized void register(TableQueues table)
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
    synchronized void unregister(TableQueues table)
    {
        if (!tables.remove(table))
            return;
        registeredShards -= table.queues().size();
        for (ShardQueue queue : table.queues())
        {
            byShardDirectory.remove(queue.shardDirectory());
            Directory directory = directories.get(queue.dataDirectory());
            if (--directory.shards == 0 && directory.threads == 0)
                directories.remove(queue.dataDirectory());
        }
    }

    /**
     * @return the heap of the version map of a shard above which it is refreshed
     */
    long versionMapShare()
    {
        return versionMapSpace.getAsLong() / Math.max(1, registeredShards);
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
     * A tick of the detector of stalls.
     *
     * @param now the time of the tick, in nanoseconds
     */
    @VisibleForTesting
    public synchronized void tick(long now)
    {
        long counted = lastTick == 0 ? 0 : Math.max(0, Math.min(now - lastTick, 2 * TICK_NANOS));
        lastTick = now;
        boolean moved = false;
        for (Directory directory : directories.values())
        {
            if (directory.sawProgress())
            {
                moved |= directory.unstall();
            }
            else if (directory.active > 0)
            {
                directory.idleNanos += counted;
                // also a probe that has not moved since it came in gives its permit back
                if (directory.idleNanos >= STALL_NANOS)
                    directory.stall();
            }
            else
            {
                directory.idleNanos = 0;
            }
        }
        if (moved)
            notifyAll();
    }

    /**
     * @return whether the data directory is stalled now
     */
    public synchronized boolean isStalled(Path dataDirectory)
    {
        Directory directory = directories.get(dataDirectory);
        return directory != null && directory.stalled;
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
        boolean applied = false;
        Throwable failure = null;
        try
        {
            batch = queue.take(claim.part, MAX_BATCH, Math.max(1, space.capacity() / threads));
            if (!batch.isEmpty())
            {
                long bound = 0;
                for (QueueEntry entry : batch)
                    bound += queue.parseBound(entry);
                ParseSpace.Permit permit = acquire(bound);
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
                    queue.apply(batch);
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
                    queue.release(claim.part, batch);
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
        directory.active++;
        directory.permits.add(permit);
        // a stall measured before this thread came in does not count against it
        if (directory.active == 1)
            directory.idleNanos = 0;
        return true;
    }

    private synchronized void leave(Directory directory, ParseSpace.Permit permit)
    {
        directory.active--;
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
        int idle = threads - busy;
        boolean spare = directories.size() > 1 && threads > 1;
        long target = targetShardBytes.getAsLong();
        for (int i = 0; i < tables.size(); i++)
        {
            int t = (nextTable + i) % tables.size();
            TableQueues table = tables.get(t);
            List<ShardQueue> queues = table.queues();
            for (int j = 0; j < queues.size(); j++)
            {
                int s = (table.nextShard + j) % queues.size();
                ShardQueue queue = queues.get(s);
                Directory directory = directories.get(queue.dataDirectory());
                // a stalled directory takes one thread, a probe, once no thread is in it
                if (directory.stalled ? directory.threads > 0 : spare && directory.threads >= threads - 1)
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
        // a batch applied there ends the stall at once; a call that failed does not
        if (directory.sawProgress() && directory.unstall())
            notifyAll();
        if (directory.shards == 0 && directory.threads == 0)
            directories.remove(directory.path);
        // a part, or a place in a directory, is free again: one thread may take it, this one looks again too
        notify();
    }

    @VisibleForTesting
    synchronized int busyThreads()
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

        Claim(ShardQueue queue, int part, Directory directory, boolean probe)
        {
            this.queue = queue;
            this.part = part;
            this.directory = directory;
            this.probe = probe;
        }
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
        /** The open shards in it. */
        int shards;
        /** The threads that took a part of one of its shards. */
        int threads;
        /** The threads that parse or apply in it. */
        int active;

        Directory(Path path)
        {
            this.path = path;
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
            return true;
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
            return was;
        }
    }
}
