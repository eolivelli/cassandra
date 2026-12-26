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

package org.apache.cassandra.index.json.journal;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.NamedThreadFactory;

/**
 * The thread that writes and syncs the journal copies of one data directory, for every table. The copies that have
 * work when it wakes up are written one after the other, then each is synced once: records that arrive together share
 * one sync.
 * <p>
 * Callers never touch the disk: they hand their records to a copy, which schedules itself here. A directory whose
 * thread has not progressed for longer than the wait of the journal is {@linkplain #isStuck stuck}: the journals stop
 * using it until the thread returns.
 * <p>
 * What a copy throws fails that copy alone, whatever it is, and the thread goes on. No failure is given to the
 * stability inspector, which could stop the node, or this thread, for a journal that its callers can do without.
 */
public final class JournalDisk
{
    private static final Logger logger = LoggerFactory.getLogger(JournalDisk.class);

    private final Path directory;
    private final LongSupplier nanoTime;
    /** {@code null} for a test that runs the batches itself. */
    @Nullable
    private final Thread thread;
    /** The copies that have work, in the order they asked. Guarded by this. */
    private final Set<JournalCopy> ready = new LinkedHashSet<>();
    private boolean isShutdown;
    private volatile boolean isBusy;
    /** When the thread last progressed in the current batch. */
    private volatile long busySince;

    /**
     * @param directory the data directory, which names the thread
     * @param hasThread false for a test that calls {@link #runBatch} itself
     */
    JournalDisk(Path directory, LongSupplier nanoTime, boolean hasThread)
    {
        this.directory = directory;
        this.nanoTime = nanoTime;
        if (!hasThread)
        {
            this.thread = null;
            return;
        }
        this.thread = NamedThreadFactory.createThread(null, this::run, "JsonIndexJournal:" + directory, true);
        thread.start();
    }

    public Path directory()
    {
        return directory;
    }

    synchronized void schedule(JournalCopy copy)
    {
        ready.add(copy);
        notifyAll();
    }

    /**
     * @return whether the thread has not progressed in its batch for longer than the timeout
     */
    boolean isStuck(long timeoutNanos)
    {
        return isBusy && nanoTime.getAsLong() - busySince > timeoutNanos;
    }

    long now()
    {
        return nanoTime.getAsLong();
    }

    /** Called by the thread when an operation on the disk has ended. */
    void progressed()
    {
        busySince = nanoTime.getAsLong();
    }

    /**
     * Asks the thread to end once it has done the work scheduled: the files of the journals closed before are closed.
     */
    synchronized void shutdown()
    {
        isShutdown = true;
        notifyAll();
    }

    /**
     * @return whether the thread has ended within the time, after {@link #shutdown}
     */
    boolean awaitShutdown(long timeoutNanos) throws InterruptedException
    {
        if (thread == null)
            return true;
        TimeUnit.NANOSECONDS.timedJoin(thread, timeoutNanos);
        return !thread.isAlive();
    }

    /** @return whether there is work; false once the thread is to end */
    private synchronized boolean awaitWork()
    {
        while (ready.isEmpty() && !isShutdown)
        {
            try
            {
                wait();
            }
            catch (InterruptedException e)
            {
                logger.warn("The journal thread of {} is interrupted, it goes on", directory);
            }
        }
        return !ready.isEmpty();
    }

    private void run()
    {
        while (awaitWork())
        {
            try
            {
                runBatch();
            }
            catch (Throwable t)
            {
                log(t);
            }
        }
    }

    private void log(Throwable t)
    {
        try
        {
            logger.error("The journal thread of {} failed, it goes on", directory, t);
        }
        catch (Throwable ignored)
        {
            // as without memory: the copies have failed already
        }
    }

    /**
     * Writes and syncs the copies that have work.
     *
     * @return whether there was one
     */
    boolean runBatch()
    {
        List<JournalCopy> batch;
        synchronized (this)
        {
            batch = new ArrayList<>(ready);
            ready.clear();
        }
        if (batch.isEmpty())
            return false;
        progressed();
        isBusy = true;
        try
        {
            each(batch, JournalCopy::write);
            each(batch, JournalCopy::sync);
            each(batch, JournalCopy::afterBatch);
        }
        finally
        {
            isBusy = false;
        }
        return true;
    }

    /**
     * Runs a step for each copy. A copy handles its own I/O errors: anything else is a bug or a node without memory,
     * and fails that copy only.
     */
    private void each(List<JournalCopy> batch, Consumer<JournalCopy> step)
    {
        for (JournalCopy copy : batch)
        {
            progressed();
            try
            {
                step.accept(copy);
            }
            catch (Throwable t)
            {
                // first of all: the log may fail too
                try
                {
                    copy.failed(t);
                }
                catch (Throwable suppressed)
                {
                    // as without memory: the copy has no file, and writes a new one when it next runs
                    if (suppressed != t)
                        t.addSuppressed(suppressed);
                }
                log(t);
            }
        }
    }

    @Override
    public String toString()
    {
        return "JournalDisk{" + directory + '}';
    }
}
