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


package org.apache.cassandra.index.json.space;

import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.index.Index;

/**
 * Bytes of heap for the rows that the node holds as the coordinator of queries of JSON indexes, {@code search_space}
 * for all the statements and {@code search_merge_space} for one. A statement waits for its first bytes, at most
 * {@code search_queue_timeout}, and is refused when they are not free by then.
 */
public final class SearchSpace implements Index.RowSpace
{
    private final long capacity;
    private final long maxPerStatement;
    private final LongSupplier maxWaitNanos;
    /** Can pass the capacity. Guarded by this. */
    private long reserved;

    @VisibleForTesting
    SearchSpace(long capacity, long maxPerStatement, LongSupplier maxWaitNanos)
    {
        Preconditions.checkArgument(capacity > 0 && maxPerStatement > 0, "A space of %s bytes, %s for a statement",
                                    capacity, maxPerStatement);
        this.capacity = capacity;
        this.maxPerStatement = maxPerStatement;
        this.maxWaitNanos = maxWaitNanos;
    }

    /**
     * @return the space of the node
     */
    public static SearchSpace node()
    {
        return Node.SPACE;
    }

    private static final class Node
    {
        private static final SearchSpace SPACE = create(DatabaseDescriptor.getRawConfig().json_index);

        private static SearchSpace create(JsonIndexOptions settings)
        {
            return new SearchSpace(settings.search_space.toBytes(), settings.search_merge_space.toBytes(),
                                   () -> settings.search_queue_timeout.to(TimeUnit.NANOSECONDS));
        }
    }

    @Override
    public synchronized long reserveUpTo(long min, long wanted)
    {
        Preconditions.checkArgument(min > 0 && wanted >= min, "Between %s and %s bytes", min, wanted);
        long free = capacity - reserved;
        if (free < min)
            return 0;
        long amount = Math.min(free, wanted);
        reserved += amount;
        return amount;
    }

    @Override
    public synchronized void reserveAnyway(long bytes)
    {
        Preconditions.checkArgument(bytes >= 0, "%s bytes", bytes);
        reserved += bytes;
    }

    @Override
    public synchronized void release(long bytes)
    {
        Preconditions.checkArgument(bytes >= 0 && bytes <= reserved, "%s bytes of %s", bytes, reserved);
        reserved -= bytes;
    }

    public synchronized long reserved()
    {
        return reserved;
    }

    @Override
    public long maxPerStatement()
    {
        return maxPerStatement;
    }

    @Override
    public long maxWaitNanos()
    {
        return maxWaitNanos.getAsLong();
    }

    @Override
    public String name()
    {
        return "search_space";
    }
}
