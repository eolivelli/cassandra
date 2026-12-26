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

import java.nio.file.Path;
import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.LongSupplier;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.memtable.AbstractAllocatorMemtable;
import org.apache.cassandra.utils.concurrent.Semaphore;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * What the flushes of the tables with a JSON index share on the node: the commit executor of each data directory, the
 * flush threads that may wait for the shards for the whole {@code flush_wait_timeout}, and what ends a wait early.
 * <p>
 * The commits run on an executor of their data directory, never on a flush thread: one stuck disk then holds the
 * commits of its own directory only, and the flushes stop waiting for it once it stalls. At most
 * {@code memtable_flush_writers - 1} flush threads, and at least one, wait for the whole time: with every flush thread
 * waiting for a slow index, the flushes of the tables without one would wait too.
 */
public final class NodeFlushes
{
    private static final Logger logger = LoggerFactory.getLogger(NodeFlushes.class);

    /** How long writes stay parked for memtable space, without interruption, before a flush stops waiting. */
    static final long PARKED_NANOS = TimeUnit.MILLISECONDS.toNanos(500);

    /** How often a waiting flush looks at its shards and at the parked writes. */
    static final long POLL_NANOS = TimeUnit.MILLISECONDS.toNanos(10);

    private static volatile NodeFlushes node;
    /** The threads of the commits of the node, by data directory. */
    private static final Map<Path, ExecutorService> nodeExecutors = new ConcurrentHashMap<>();

    private final IndexerPool pool;
    private final LongSupplier clock;
    private final Pause pause;
    private final LongSupplier flushWaitNanos;
    private final BooleanSupplier blockedWrites;
    private final BooleanSupplier commitLogReplay;
    private final Semaphore longWaits;
    private final Function<Path, Executor> commitExecutors;

    /**
     * @param pool whose stalls of the data directories the commits count in
     * @param clock in nanoseconds
     * @param pause how a waiting flush pauses between two looks at its shards
     * @param flushWaitNanos {@code flush_wait_timeout}
     * @param blockedWrites whether a write waits for memtable space now
     * @param commitLogReplay whether commit log replay runs now
     * @param longWaits the flush threads that may wait for the whole time
     * @param commitExecutors the executor of the commits of a data directory
     */
    @VisibleForTesting
    public NodeFlushes(IndexerPool pool,
                       LongSupplier clock,
                       Pause pause,
                       LongSupplier flushWaitNanos,
                       BooleanSupplier blockedWrites,
                       BooleanSupplier commitLogReplay,
                       int longWaits,
                       Function<Path, Executor> commitExecutors)
    {
        this.pool = pool;
        this.clock = clock;
        this.pause = pause;
        this.flushWaitNanos = flushWaitNanos;
        this.blockedWrites = blockedWrites;
        this.commitLogReplay = commitLogReplay;
        this.longWaits = Semaphore.newSemaphore(longWaits);
        this.commitExecutors = commitExecutors;
    }

    /**
     * @return the flushes of the node, created by the first call, which a JSON index makes when its shards open; it
     * warns when {@code memtable_flush_writers} is 1
     */
    public static NodeFlushes node()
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
        int flushWriters = DatabaseDescriptor.getFlushWriters();
        warnOfFlushWriters(flushWriters);
        int directories = Math.max(1, DatabaseDescriptor.getAllDataFileLocations().length);
        int threads = Math.max(1, (settings.commit_threads + directories - 1) / directories);
        Function<Path, Executor> commitExecutors = directory -> nodeExecutors.computeIfAbsent(
            directory, d -> executorFactory().pooled("JsonIndexCommit_" + directoryName(d), threads));
        IndexerPool pool = IndexerPool.node();
        node = new NodeFlushes(pool,
                               () -> nanoTime(),
                               LockSupport::parkNanos,
                               () -> TimeUnit.MILLISECONDS.toNanos(settings.flush_wait_timeout.toMilliseconds()),
                               AbstractAllocatorMemtable.MEMORY_POOL::hasBlockedWrites,
                               pool::isCommitLogReplay,
                               Math.max(1, flushWriters - 1),
                               commitExecutors);
    }

    /**
     * Stops the threads of the commits of the node, once the flushes of every table are closed. Waits for nothing.
     *
     * @return the executors to wait for
     */
    public static Collection<ExecutorService> stopNode()
    {
        for (ExecutorService executor : nodeExecutors.values())
            executor.shutdown();
        return nodeExecutors.values();
    }

    /**
     * @return the position of the data directory among those of the node, as in the names of the flush writers of a
     * directory, or its path when it is not one of them
     */
    private static String directoryName(Path dataDirectory)
    {
        int position = 0;
        for (Directories.DataDirectory directory : Directories.dataDirectories.getAllDirectories())
        {
            if (directory.location.toPath().equals(dataDirectory))
                return Integer.toString(position);
            position++;
        }
        return dataDirectory.toString();
    }

    /**
     * @return whether it warned: with one flush thread, the flushes of every table wait for the commits of the index
     */
    @VisibleForTesting
    static boolean warnOfFlushWriters(int flushWriters)
    {
        if (flushWriters != 1)
            return false;
        logger.warn("memtable_flush_writers is 1: every flush of a table with a JSON index holds the flushes of all " +
                    "the other tables while its shards commit. Set it to 2 at least");
        return true;
    }

    /** Pauses the thread of a waiting flush. */
    @VisibleForTesting
    public interface Pause
    {
        /** Returns after about that time, or earlier, also when the thread is interrupted. */
        void pause(long nanos);
    }

    IndexerPool pool()
    {
        return pool;
    }

    boolean isStalled(Path dataDirectory)
    {
        return pool.isStalled(dataDirectory);
    }

    long now()
    {
        return clock.getAsLong();
    }

    void pause(long nanos)
    {
        pause.pause(nanos);
    }

    long flushWaitNanos()
    {
        return flushWaitNanos.getAsLong();
    }

    boolean hasBlockedWrites()
    {
        return blockedWrites.getAsBoolean();
    }

    boolean isCommitLogReplay()
    {
        return commitLogReplay.getAsBoolean();
    }

    /**
     * @return whether the calling flush thread may wait for the whole time; it then gives the permit back with
     * {@link #endLongWait}
     */
    boolean tryLongWait()
    {
        return longWaits.tryAcquire(1);
    }

    void endLongWait()
    {
        longWaits.release(1);
    }

    Executor commitExecutor(Path dataDirectory)
    {
        return commitExecutors.apply(dataDirectory);
    }
}
