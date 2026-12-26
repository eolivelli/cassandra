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

package org.apache.cassandra.service.reads;

import javax.annotation.Nullable;

import org.apache.cassandra.concurrent.ExecutorLocals;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.Closeable;
import org.apache.cassandra.utils.concurrent.Future;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * A read that a replica holds back until its index is ready for it (see {@link Index.QueryPlan#readiness}), without a
 * thread. A read that another node sent has given its bytes back to the limits of the internode messages when its
 * handler returned: what the reads held back take is bounded by the index, which bounds how many wait.
 */
public final class ReadReadiness
{
    private final Future<?> readiness;
    private final long heldSinceNanos = nanoTime();
    /** Written before the read is submitted again. */
    private long heldNanos;

    private ReadReadiness(Future<?> readiness)
    {
        this.readiness = readiness;
    }

    /**
     * @param command about to be executed, whose monitoring time is set
     * @return what the read waits for, or {@code null} when it can be executed now
     */
    @Nullable
    public static ReadReadiness of(ReadCommand command)
    {
        Index.QueryPlan plan = command.indexQueryPlan();
        Future<?> readiness = plan == null ? null : plan.readiness(command);
        return readiness == null || readiness.isSuccess() ? null : new ReadReadiness(readiness);
    }

    /**
     * @return whether a replica may hold the read back: the time of its answer then says nothing of the health of the
     * replica
     */
    public static boolean mayHold(ReadCommand command)
    {
        Index.QueryPlan plan = command.indexQueryPlan();
        return plan != null && plan.maxReadinessWaitNanos() > 0;
    }

    /**
     * Submits the read to the read stage once the index is ready or has refused, with the tracing session, the client
     * warnings and the sensors of this thread. The read calls {@link #resume} first.
     */
    public void resumeWhenDone(Runnable read)
    {
        ExecutorLocals locals = ExecutorLocals.current();
        Tracing.trace("Holding the read back until its index is ready");
        readiness.addListener(() -> {
            heldNanos = nanoTime() - heldSinceNanos;
            try (Closeable ignored = locals.get())
            {
                Stage.READ.execute(read);
            }
        });
    }

    /**
     * Fails with the cause of the index when it has refused the read. Otherwise leaves the time that the read was held
     * back out of what makes it a slow query; its deadline stays.
     *
     * @param command about to be executed, whose monitoring time is set
     */
    public void resume(ReadCommand command)
    {
        readiness.rethrowIfFailed();
        long slowTimeoutNanos = command.slowTimeoutNanos();
        if (slowTimeoutNanos > 0)
            command.setMonitoringTime(command.creationTimeNanos(), command.isCrossNode(), command.timeoutNanos(),
                                      slowTimeoutNanos + heldNanos);
    }
}
