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

import java.util.concurrent.TimeUnit;

import javax.annotation.Nullable;

import org.apache.cassandra.concurrent.ScheduledExecutorPlus;
import org.apache.cassandra.utils.Clock;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;

/**
 * The journal threads of the node, started with its first JSON index.
 */
public final class NodeJournals
{
    /** Guarded by the class. */
    @Nullable
    private static JournalDisks disks;
    /** Checks the journals. Guarded by the class. */
    @Nullable
    private static ScheduledExecutorPlus checks;

    private NodeJournals()
    {
    }

    /**
     * @return the threads that write the journals of every table, one per data directory
     */
    public static synchronized JournalDisks disks()
    {
        if (disks == null)
        {
            checks = executorFactory().scheduled(false, "JsonIndexJournalCheck");
            disks = new JournalDisks(Clock.Global.clock(), checks);
        }
        return disks;
    }

    /**
     * Stops the threads of the journals of the node, once the journals are closed, see {@link JournalDisks#shutdown}.
     *
     * @return whether they ended within the time
     */
    public static boolean stopNode(long timeout, TimeUnit unit) throws InterruptedException
    {
        JournalDisks stopped;
        ScheduledExecutorPlus executor;
        synchronized (NodeJournals.class)
        {
            stopped = disks;
            executor = checks;
        }
        if (stopped == null)
            return true;
        long deadline = Clock.Global.nanoTime() + unit.toNanos(timeout);
        boolean ended = stopped.shutdown(unit.toNanos(timeout));
        executor.shutdown();
        return executor.awaitTermination(deadline - Clock.Global.nanoTime(), TimeUnit.NANOSECONDS) && ended;
    }
}
