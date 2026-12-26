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
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.json.builds.TableBuilds;
import org.apache.cassandra.index.json.journal.NodeJournals;
import org.apache.cassandra.index.json.read.NodeSearches;
import org.apache.cassandra.index.json.shard.NodeShards;
import org.apache.cassandra.index.json.write.IndexerPool;
import org.apache.cassandra.index.json.write.NodeFlushes;
import org.apache.cassandra.index.json.write.RefreshScheduler;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.ExecutorUtils;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.concurrent.Future;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * Stops the JSON indexes of the node and their threads, when it drains or shuts down.
 * <p>
 * It takes two steps, the hooks of {@link StorageService}. Before the tables are flushed, no shard opens any more, and
 * the builds and the merges stop; the shards still take writes and commit with the flushes. After the flushes the
 * shards close, then the threads stop. A node of the in-JVM tests does not drain: it runs both steps, one after the
 * other, as a shutdown task of {@link SecondaryIndexManager}.
 * <p>
 * The first index that opens shards registers the hooks and the task, which stay until the process ends, as the
 * threads do; they hold no index that is closed. Every wait has a limit: what a stuck disk holds is logged and left
 * behind. The indexes stay as after their unload: they index no write and refuse the reads.
 */
final class NodeShutdown
{
    private static final Logger logger = LoggerFactory.getLogger(NodeShutdown.class);

    // together less than the minute that a node of the in-JVM tests gives to its shutdown tasks
    private static final long MERGES_TIMEOUT_SECONDS = 10;
    private static final long CLOSE_TIMEOUT_SECONDS = 30;
    private static final long THREADS_TIMEOUT_SECONDS = 10;
    private static final long JOURNALS_TIMEOUT_SECONDS = 5;
    /** What a close waits for the work of its shards, which it then fails: it ends within its own timeout. */
    private static final long SHARD_WORK_TIMEOUT_SECONDS = 20;

    /** The indexes that have shards open, or open them. */
    private static final Set<IndexLifecycle> INDEXES = ConcurrentHashMap.newKeySet();

    /** Never taken by the hooks, which run with the lock that their registration needs. */
    private static final Object REGISTRATION = new Object();
    /** Guarded by {@link #REGISTRATION}. */
    private static boolean registered;

    private static volatile boolean stopping;
    /** Guarded by the class. */
    private static boolean stopped;

    private NodeShutdown()
    {
    }

    /**
     * Called by an index before it opens its shards.
     *
     * @return false when the node stops: the index must open nothing
     */
    static boolean opening(IndexLifecycle index)
    {
        if (StorageService.instance.isShutdown() || !register())
            return false;
        INDEXES.add(index);
        return !stopping;
    }

    /**
     * Called by an index that has no shard open any more.
     */
    static void closed(IndexLifecycle index)
    {
        INDEXES.remove(index);
    }

    /** @return whether the first step has started: the shards that an index opens must be closed again */
    static boolean isStopping()
    {
        return stopping;
    }

    private static boolean register()
    {
        synchronized (REGISTRATION)
        {
            if (registered)
                return true;
            if (!StorageService.instance.addPreShutdownHook(NodeShutdown::beforeFlush)
                || !StorageService.instance.addPostShutdownHook(NodeShutdown::afterFlush))
                return false;
            SecondaryIndexManager.registerShutdownTask(() -> {
                beforeFlush();
                afterFlush();
            });
            registered = true;
            return true;
        }
    }

    private static void beforeFlush()
    {
        stopping = true;
        for (IndexLifecycle index : INDEXES)
            index.stopBuilds();
        try
        {
            if (!NodeShards.stopMerges(MERGES_TIMEOUT_SECONDS, TimeUnit.SECONDS))
                logger.warn("Merges of the JSON indexes still run after {} seconds", MERGES_TIMEOUT_SECONDS);
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
        }
    }

    private static synchronized void afterFlush()
    {
        if (stopped)
            return;
        stopped = true;
        try
        {
            closeShards();
            stopThreads();
            // after every close, which syncs and closes the journal of its index
            if (!NodeJournals.stopNode(JOURNALS_TIMEOUT_SECONDS, TimeUnit.SECONDS))
                logger.warn("Threads of the journals of the JSON indexes still run after {} seconds",
                            JOURNALS_TIMEOUT_SECONDS);
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
        }
    }

    private static void closeShards() throws InterruptedException
    {
        long deadline = nanoTime() + TimeUnit.SECONDS.toNanos(CLOSE_TIMEOUT_SECONDS);
        List<Future<?>> closes = new ArrayList<>();
        for (IndexLifecycle index : INDEXES)
            closes.add(LiveShards.submitClose(() -> index.unload(SHARD_WORK_TIMEOUT_SECONDS, TimeUnit.SECONDS)));
        int running = 0;
        for (Future<?> close : closes)
        {
            if (!close.awaitUntil(deadline))
                running++;
            else if (close.cause() != null)
                logger.error("The shards of a JSON index were not closed", close.cause());
        }
        if (running > 0)
            logger.warn("The shards of {} JSON indexes are still being closed after {} seconds", running,
                        CLOSE_TIMEOUT_SECONDS);
    }

    /**
     * No thread is interrupted: that would close the files that it uses. What the pools have queued finds the shards
     * closed.
     */
    private static void stopThreads() throws InterruptedException
    {
        List<Object> threads = new ArrayList<>();
        List<Stop> stops = List.of(IndexerPool::stopNode,
                                   RefreshScheduler::stopNode,
                                   NodeFlushes::stopNode,
                                   NodeSearches::stopNode,
                                   TableBuilds::stopNode,
                                   LiveShards::stopNode);
        for (Stop stop : stops)
        {
            try
            {
                threads.addAll(stop.run());
            }
            catch (Throwable t)
            {
                JVMStabilityInspector.inspectThrowable(t);
                logger.error("Threads of the JSON indexes were not stopped", t);
            }
        }
        try
        {
            ExecutorUtils.awaitTermination(THREADS_TIMEOUT_SECONDS, TimeUnit.SECONDS, threads);
        }
        catch (TimeoutException e)
        {
            logger.warn("Threads of the JSON indexes still run after {} seconds: {}", THREADS_TIMEOUT_SECONDS,
                        e.getMessage());
        }
    }

    /** Asks threads to stop. */
    private interface Stop
    {
        /** @return the threads and the executors to wait for */
        Collection<?> run();
    }
}
