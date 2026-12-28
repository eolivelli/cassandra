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

import java.util.concurrent.TimeUnit;

/**
 * The time that the flush of one memtable may wait for the JSON index on its flush thread, {@code flush_wait_timeout}
 * in total: the wait for the shards in the flush task, and then the wait for the record of the flush in the commit
 * hook, which runs later on the same thread. The record keeps {@link #RECORD_NANOS} for itself, and gets whatever the
 * shards left. A flush thread beyond those that may wait for the whole time waits for the shards at most a third of
 * the total plus {@link #SHORT_WAIT_EXTRA_NANOS}, within the same limit.
 * <p>
 * Times are in nanoseconds, of the clock of the flushes.
 */
public final class FlushBudget
{
    /** How long the flush waits for its record: the part of the total kept for it, also when the shards left more. */
    public static final long RECORD_NANOS = TimeUnit.SECONDS.toNanos(5);

    /** The time beyond a third of the total that a short wait gives the commits of the shards. */
    public static final long SHORT_WAIT_EXTRA_NANOS = TimeUnit.SECONDS.toNanos(10);

    /** Once a write is parked for memtable space, the time left to the record, at most. */
    public static final long PARKED_RECORD_NANOS = TimeUnit.SECONDS.toNanos(1);

    private final long start;
    private final long totalNanos;
    private final boolean longWait;

    /**
     * @param start when the flush task started
     * @param totalNanos {@code flush_wait_timeout}
     * @param longWait whether the flush thread may wait for the shards for the whole time
     */
    FlushBudget(long start, long totalNanos, boolean longWait)
    {
        this.start = start;
        this.totalNanos = totalNanos;
        this.longWait = longWait;
    }

    /**
     * @return when the wait for the shards ends at the latest
     */
    public long shardsDeadline()
    {
        long shards = longestShardsNanos(totalNanos);
        if (!longWait)
            shards = Math.min(shards, totalNanos / 3 + SHORT_WAIT_EXTRA_NANOS);
        return start + shards;
    }

    /**
     * @param totalNanos {@code flush_wait_timeout}
     * @return the longest that a flush waits for the shards
     */
    static long longestShardsNanos(long totalNanos)
    {
        return Math.max(0, totalNanos - RECORD_NANOS);
    }

    /**
     * The record does not get what the shards left of the total: when the journal is stuck, every flush of the tables
     * with an index waits for it, and together they would hold all the flush threads of the node.
     *
     * @param recordStart when the wait for the record started
     * @param parkedAt when the wait for the record first saw a write parked for memtable space, {@link Long#MAX_VALUE}
     * while it saw none
     * @return when the wait for the record ends at the latest: {@link #RECORD_NANOS} after its start, and no later
     * than {@link #PARKED_RECORD_NANOS} after it saw a parked write
     */
    static long recordDeadline(long recordStart, long parkedAt)
    {
        long end = recordStart + RECORD_NANOS;
        if (parkedAt == Long.MAX_VALUE)
            return end;
        long parked = parkedAt + PARKED_RECORD_NANOS;
        return parked - end < 0 ? parked : end;
    }

    public boolean isLongWait()
    {
        return longWait;
    }

    @Override
    public String toString()
    {
        return "FlushBudget{total=" + TimeUnit.NANOSECONDS.toMillis(totalNanos) + "ms, long=" + longWait + '}';
    }
}
