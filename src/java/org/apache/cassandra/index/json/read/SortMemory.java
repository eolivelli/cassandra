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

import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexOverloadedException;
import org.apache.cassandra.index.IndexResultTooLargeException;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * The bytes that a page of a sorted query holds on its coordinator, reserved from the space that all the statements
 * share. Used by one thread.
 */
final class SortMemory implements AutoCloseable
{
    /** The least amount reserved at once. */
    private static final long STEP = 256 << 10;

    private final Index.RowSpace space;
    private long used;
    private long reserved;

    /**
     * Waits for its first bytes at most {@link Index.RowSpace#maxWaitNanos()}.
     *
     * @throws OverloadedException if they are not free by then
     */
    SortMemory(Index.RowSpace space)
    {
        this.space = space;
        long start = nanoTime();
        while (!grow(Math.min(STEP, space.maxPerStatement())))
        {
            if (nanoTime() - start >= space.maxWaitNanos())
                throw new OverloadedException("The coordinator has no room in json_index." + space.name() +
                                              " for the rows of another sorted query");
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
        }
    }

    private boolean grow(long bytes)
    {
        long got = space.reserveUpTo(bytes, Math.max(bytes, STEP));
        reserved += got;
        return got > 0;
    }

    /**
     * @throws IndexResultTooLargeException if the page would hold more than a statement may
     * @throws IndexOverloadedException if the statements together would hold more than the node may
     */
    void add(long bytes)
    {
        if (bytes > free())
            throw tooLarge();
        if (used + bytes > reserved && !grow(used + bytes - reserved))
            throw new IndexOverloadedException("No room in json_index." + space.name());
        used += bytes;
    }

    IndexResultTooLargeException tooLarge()
    {
        return new IndexResultTooLargeException("a page of its sort needs more than json_index.search_merge_space (" +
                                                space.maxPerStatement() + " bytes on the coordinator): use a lower " +
                                                "LIMIT or skip, or a smaller page");
    }

    void remove(long bytes)
    {
        used -= bytes;
    }

    /**
     * @return what the page may still hold, if the node has it
     */
    long free()
    {
        return space.maxPerStatement() - used;
    }

    @Override
    public void close()
    {
        space.release(reserved);
        reserved = 0;
    }
}
