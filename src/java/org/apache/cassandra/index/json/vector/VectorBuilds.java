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
package org.apache.cassandra.index.json.vector;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.NoSpamLogger;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * The work on the recent graphs of a node: the insertion of the queued vectors, and the freezes. Each of a fixed number
 * of threads takes one piece of work after the other, in this order:
 * <ol>
 *     <li>the end of the recent graphs of a store that has failed;
 *     <li>a vector of a graph that is being frozen, as its heap comes back after the freeze;
 *     <li>a step of a freeze, while another thread is left for the insertions;
 *     <li>a vector of a graph that takes writes, while the {@link RecentSpace} is not full. When it is, the queues fill
 *     and the shards wait.
 * </ol>
 * A graph is frozen when it reaches a limit of its store, and the largest one when all those that take writes have half of
 * the space. A store has one freeze at a time.
 */
public final class VectorBuilds
{
    private static final Logger logger = LoggerFactory.getLogger(VectorBuilds.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);
    private static final long RETRY_MILLIS = 1000;

    /** Runs a task later. */
    public interface Delay
    {
        void schedule(Runnable task, long millis);
    }

    /** What a thread does next. */
    private final class Work
    {
        final Kind kind;
        final VectorStore store;
        /** Of an insertion only. */
        @Nullable
        final VectorStore.Insertion insertion;

        Work(Kind kind, VectorStore store, @Nullable VectorStore.Insertion insertion)
        {
            this.kind = kind;
            this.store = store;
            this.insertion = insertion;
        }

        void run() throws Exception
        {
            switch (kind)
            {
                case INSERTION:
                    store.insert(insertion);
                    break;
                case FREEZE_START:
                    store.startFreeze();
                    break;
                case FREEZE_END:
                    store.finishFreeze();
                    break;
                case GIVING_UP:
                    store.giveRecentsUp();
                    break;
                default:
                    throw new AssertionError(kind);
            }
        }

        boolean isFreeze()
        {
            return kind == Kind.FREEZE_START || kind == Kind.FREEZE_END;
        }
    }

    private enum Kind
    {
        INSERTION("An insertion"),
        FREEZE_START("A freeze"),
        FREEZE_END("A freeze"),
        /** Of the recent graphs of a store that has failed. */
        GIVING_UP("The end of the recent graphs");

        private final String description;

        Kind(String description)
        {
            this.description = description;
        }
    }

    /** What the builds do at one moment, for the store that asks. */
    static final class Look
    {
        /** Whether something runs, for any store. */
        final boolean isWorking;
        /** What has ended well so far, for any store. */
        final long done;
        /** Whether work of the store has failed, and waits to be tried again. */
        final boolean isFailing;
        final boolean isSpaceFull;

        private Look(boolean isWorking, long done, boolean isFailing, boolean isSpaceFull)
        {
            this.isWorking = isWorking;
            this.done = done;
            this.isFailing = isFailing;
            this.isSpaceFull = isSpaceFull;
        }
    }

    private final RecentSpace space;
    private final int threads;
    private final ForkJoinPool pool;
    private final Executor executor;
    private final Delay delay;

    // guarded by this
    private final List<VectorStore> stores = new ArrayList<>();
    private int nextStore;
    private int workers;
    /** What runs now. */
    private final List<Work> running = new ArrayList<>();
    private final Set<VectorStore> waitingToInsert = new HashSet<>();
    private final Set<VectorStore> waitingToFreeze = new HashSet<>();
    private long done;
    private long lastDoneNanos = nanoTime();

    private volatile Runnable keptViews = () -> {};

    /**
     * @param threads how many pieces of work run at once, at most
     * @param pool for what jvector does in parallel at the end of a graph
     * @param executor runs the work, for a long time, in threads that are not interrupted
     */
    public VectorBuilds(RecentSpace space, int threads, ForkJoinPool pool, Executor executor, Delay delay)
    {
        this.space = space;
        this.threads = threads;
        this.pool = pool;
        this.executor = executor;
        this.delay = delay;
        space.setListener(this::signal);
    }

    /**
     * @param release gives back the views that no search reads and that are only kept for a later one, as their graphs can
     * have all the space. Runs in a thread of the builds, and again as long as the space is full
     */
    public void setKeptViews(Runnable release)
    {
        keptViews = release;
    }

    void releaseKeptViews()
    {
        try
        {
            executor.execute(keptViews);
        }
        catch (RejectedExecutionException e)
        {
            logger.debug("The process ends, and its views with it", e);
        }
    }

    synchronized Look lookAt(VectorStore store)
    {
        return new Look(!running.isEmpty(), done, waitingToInsert.contains(store) || waitingToFreeze.contains(store),
                        space.isFull());
    }

    synchronized boolean isWorkDone(long now, long nanos)
    {
        return !running.isEmpty() || now - lastDoneNanos < nanos;
    }

    RecentSpace space()
    {
        return space;
    }

    ForkJoinPool pool()
    {
        return pool;
    }

    void add(VectorStore store)
    {
        synchronized (this)
        {
            stores.add(store);
        }
        signal();
    }

    /** No thread works for the store after this call. */
    synchronized void remove(VectorStore store)
    {
        stores.remove(store);
        waitingToInsert.remove(store);
        waitingToFreeze.remove(store);
        boolean isInterrupted = false;
        while (isRunning(store))
        {
            try
            {
                wait();
            }
            catch (InterruptedException e)
            {
                isInterrupted = true;
            }
        }
        if (isInterrupted)
            Thread.currentThread().interrupt();
    }

    private synchronized boolean isRunning(VectorStore store)
    {
        for (Work work : running)
        {
            if (work.store == store)
                return true;
        }
        return false;
    }

    /** There can be something to do. */
    void signal()
    {
        synchronized (this)
        {
            if (workers == threads || stores.isEmpty())
                return;
            workers++;
        }
        try
        {
            executor.execute(this::work);
        }
        catch (RejectedExecutionException e)
        {
            // the process ends
            synchronized (this)
            {
                workers--;
            }
        }
    }

    private void work()
    {
        for (Work work = take(true); work != null; work = take(true))
        {
            // one more thread, until there are enough of them or nothing is left for it
            signal();
            run(work);
        }
    }

    /**
     * Runs one piece of work on this thread, for a test whose executor runs nothing.
     *
     * @return whether there was one
     */
    @VisibleForTesting
    boolean runOne()
    {
        Work work = take(false);
        if (work != null)
            run(work);
        return work != null;
    }

    /** @param isWorker whether the caller is a worker that ends when there is nothing to do */
    @Nullable
    private synchronized Work take(boolean isWorker)
    {
        Work work = null;
        try
        {
            work = next();
            return work;
        }
        finally
        {
            if (work != null)
                running.add(work);
            else if (isWorker)
                workers--;
        }
    }

    private void run(Work work)
    {
        Throwable failure = null;
        try
        {
            work.run();
        }
        catch (Throwable t)
        {
            failure = t;
        }
        // the store closes: it does not want it
        boolean isFailed = failure != null && !(failure instanceof OperationStoppedException);
        synchronized (this)
        {
            running.remove(work);
            if (isFailed)
            {
                retryLater(work);
            }
            else
            {
                done++;
                lastDoneNanos = nanoTime();
            }
            notifyAll();
        }
        if (isFailed)
            report(work, failure);
    }

    private static void report(Work work, Throwable failure)
    {
        noSpamLogger.error("{} of {} failed, and will be tried again", work.kind.description, work.store, failure);
        JVMStabilityInspector.inspectThrowable(failure);
    }

    /** Guarded by this. */
    private void retryLater(Work work)
    {
        if (!stores.contains(work.store))
            return;
        Set<VectorStore> waiting = work.kind == Kind.INSERTION ? waitingToInsert : waitingToFreeze;
        if (!waiting.add(work.store))
            return;
        delay.schedule(() -> {
            synchronized (this)
            {
                waiting.remove(work.store);
            }
            signal();
        }, RETRY_MILLIS);
    }

    /** Guarded by this. */
    @Nullable
    private Work next()
    {
        Work work = nextGivingUp();
        if (work == null)
            work = nextInsertion(true);
        if (work == null)
            work = nextFreezeStep();
        if (work == null && !space.isFull())
            work = nextInsertion(false);
        return work;
    }

    /** Guarded by this. */
    @Nullable
    private Work nextGivingUp()
    {
        for (VectorStore store : stores)
        {
            if (store.hasRecentsToGiveUp() && !isRunning(store) && !waitingToFreeze.contains(store))
                return new Work(Kind.GIVING_UP, store, null);
        }
        return null;
    }

    /** Guarded by this. */
    @Nullable
    private Work nextInsertion(boolean onlyFrozen)
    {
        for (int i = 0; i < stores.size(); i++)
        {
            VectorStore store = stores.get((nextStore + i) % stores.size());
            if (waitingToInsert.contains(store) || store.hasFailed())
                continue;
            VectorStore.Insertion insertion = store.nextInsertion(onlyFrozen);
            if (insertion == null)
                continue;
            nextStore = (nextStore + i + 1) % stores.size();
            return new Work(Kind.INSERTION, store, insertion);
        }
        return null;
    }

    /** Guarded by this. */
    @Nullable
    private Work nextFreezeStep()
    {
        int freezes = 0;
        for (Work work : running)
        {
            if (work.isFreeze())
                freezes++;
        }
        if (freezes >= Math.max(1, threads - 1))
            return null;
        VectorStore largest = null;
        long activeBytes = 0;
        for (VectorStore store : stores)
        {
            if (store.hasFailed())
                continue;
            activeBytes += store.activeBytes();
            if (isFreezing(store) || waitingToFreeze.contains(store))
                continue;
            if (store.canEndFreeze())
                return new Work(Kind.FREEZE_END, store, null);
            if (store.hasFrozen())
                continue;
            if (store.isActiveAtLimit())
                return new Work(Kind.FREEZE_START, store, null);
            if (store.activeBytes() > 0 && (largest == null || store.activeBytes() > largest.activeBytes()))
                largest = store;
        }
        return largest != null && activeBytes > space.capacity() / 2 ? new Work(Kind.FREEZE_START, largest, null) : null;
    }

    /** Guarded by this. */
    private boolean isFreezing(VectorStore store)
    {
        for (Work work : running)
        {
            if (work.store == store && work.isFreeze())
                return true;
        }
        return false;
    }
}
