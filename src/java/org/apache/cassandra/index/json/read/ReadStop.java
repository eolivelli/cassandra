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

package org.apache.cassandra.index.json.read;

import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

import com.google.common.math.LongMath;

import org.apache.cassandra.db.monitoring.Monitorable;

/**
 * The stop signal of the searches of one read: true once the read command is aborted, its timeout has passed or the
 * query was ended, and from then on. The engine asks it at every window, segment and query on a field, and every 64
 * candidates, so it reads only volatile state and an approximate clock. A command without a time of creation is not
 * monitored and has no timeout. Used by the thread of the read only.
 */
final class ReadStop implements BooleanSupplier
{
    private final Monitorable command;
    private final LongSupplier clock;
    private final BooleanSupplier ended;
    private final long deadline;
    private boolean stopped;

    /**
     * @param clock in nanoseconds, the approximate clock against which the command measures its timeout
     */
    ReadStop(Monitorable command, LongSupplier clock)
    {
        this(command, clock, () -> false);
    }

    /**
     * @param clock in nanoseconds, the approximate clock against which the command measures its timeout
     * @param ended whether the query was ended, from volatile state
     */
    ReadStop(Monitorable command, LongSupplier clock, BooleanSupplier ended)
    {
        this.command = command;
        this.clock = clock;
        this.ended = ended;
        long created = command.creationTimeNanos();
        this.deadline = created < 0 ? Long.MAX_VALUE : LongMath.saturatedAdd(created, command.timeoutNanos());
    }

    @Override
    public boolean getAsBoolean()
    {
        if (!stopped && (clock.getAsLong() >= deadline || command.isAborted() || ended.getAsBoolean()))
            stopped = true;
        return stopped;
    }
}
