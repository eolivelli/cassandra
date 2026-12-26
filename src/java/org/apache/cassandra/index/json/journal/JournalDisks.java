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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.utils.Clock;

/**
 * The journal threads of the node, one per data directory, and the journals that use them. A periodic check drops the
 * copies that have not synced a record in time and tries again the copies that could not be written.
 */
public final class JournalDisks
{
    private static final Logger logger = LoggerFactory.getLogger(JournalDisks.class);

    /** How often the journals are checked. */
    static final long CHECK_PERIOD_MILLIS = 100;

    private final Clock clock;
    private final boolean areThreaded;
    private final Map<Path, JournalDisk> disks = new ConcurrentHashMap<>();
    private final Set<Journal> journals = ConcurrentHashMap.newKeySet();
    @Nullable
    private final ScheduledFuture<?> checks;
    /** Guarded by this. */
    private boolean isShutdown;

    /**
     * @param executor for the periodic checks, which start here
     */
    public JournalDisks(Clock clock, ScheduledExecutorService executor)
    {
        this.clock = clock;
        this.areThreaded = true;
        this.checks = executor.scheduleWithFixedDelay(this::check, CHECK_PERIOD_MILLIS, CHECK_PERIOD_MILLIS,
                                                      TimeUnit.MILLISECONDS);
    }

    /**
     * For a test, which calls {@link #check} itself.
     *
     * @param areThreaded false for a test that runs the batches of the disks itself
     */
    @VisibleForTesting
    JournalDisks(Clock clock, boolean areThreaded)
    {
        this.clock = clock;
        this.areThreaded = areThreaded;
        this.checks = null;
    }

    Clock clock()
    {
        return clock;
    }

    /**
     * @return the thread of a data directory, started on first use
     */
    synchronized JournalDisk disk(Path dataDirectory)
    {
        JournalDisk disk = disks.get(dataDirectory);
        if (disk != null)
            return disk;
        if (isShutdown)
            throw new IllegalStateException("The journal threads are shut down");
        disk = new JournalDisk(dataDirectory, clock::nanoTime, areThreaded);
        disks.put(dataDirectory, disk);
        return disk;
    }

    synchronized void register(Journal journal)
    {
        if (isShutdown)
            throw new IllegalStateException("The journal threads are shut down");
        journals.add(journal);
    }

    void unregister(Journal journal)
    {
        journals.remove(journal);
    }

    /**
     * @return the journals that are open
     */
    @VisibleForTesting
    public Set<Journal> journals()
    {
        return Set.copyOf(journals);
    }

    /**
     * Drops the copies that have not synced a record in time, and adds copies where the journals lack some.
     */
    public void check()
    {
        for (Journal journal : journals)
        {
            try
            {
                journal.check();
            }
            catch (Throwable t)
            {
                logger.error("Checking the journal of {} failed", journal, t);
            }
        }
    }

    /**
     * Closes the journals still open and stops the threads, once they have closed the files. What the journals have
     * not synced is lost: {@link Journal#sync} comes first.
     *
     * @return whether every thread has ended within the time; one held by its disk is left behind
     */
    public boolean shutdown(long timeoutNanos) throws InterruptedException
    {
        synchronized (this)
        {
            isShutdown = true;
        }
        if (checks != null)
            checks.cancel(false);
        for (Journal journal : new ArrayList<>(journals))
            journal.close();
        List<JournalDisk> all = new ArrayList<>(disks.values());
        for (JournalDisk disk : all)
            disk.shutdown();
        long start = clock.nanoTime();
        boolean isEnded = true;
        for (JournalDisk disk : all)
        {
            if (!disk.awaitShutdown(Math.max(1, timeoutNanos - (clock.nanoTime() - start))))
            {
                isEnded = false;
                logger.warn("The journal thread of {} is still held by its disk, it is left behind", disk.directory());
            }
        }
        return isEnded;
    }
}
