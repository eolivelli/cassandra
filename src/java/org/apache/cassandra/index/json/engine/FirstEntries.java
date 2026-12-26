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

package org.apache.cassandra.index.json.engine;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;
import java.util.function.ToLongFunction;
import javax.annotation.Nullable;

/**
 * The first entries of an order, up to a number of entries and of bytes, but always one. Every entry given that comes
 * before {@link #bound} is kept. Not thread-safe.
 */
final class FirstEntries<T>
{
    private final Comparator<? super T> order;
    private final ToLongFunction<? super T> sizeOf;
    private final int maxEntries;
    private final long maxBytes;
    /** The last entry in the order is its head. */
    private final PriorityQueue<T> entries;
    private long bytes;
    @Nullable
    private T firstEvicted;

    FirstEntries(Comparator<? super T> order, ToLongFunction<? super T> sizeOf, int maxEntries, long maxBytes)
    {
        this.order = order;
        this.sizeOf = sizeOf;
        this.maxEntries = maxEntries;
        this.maxBytes = maxBytes;
        this.entries = new PriorityQueue<>(order.reversed());
    }

    /**
     * @return the entry before which another one must be to be kept: the last one kept when there are enough,
     * otherwise the first one evicted, null when none was. It only moves towards the start.
     */
    @Nullable
    T bound()
    {
        return entries.size() == maxEntries ? entries.peek() : firstEvicted;
    }

    /**
     * Adds an entry that is before the bound, and evicts the last ones while there are too many entries or bytes. It
     * can be evicted itself.
     */
    void add(T entry)
    {
        entries.add(entry);
        bytes += sizeOf.applyAsLong(entry);
        while (entries.size() > maxEntries || bytes > maxBytes && entries.size() > 1)
            evictLast();
    }

    /**
     * Evicts the entries at or after a position, before which another one must be from now on.
     */
    void cutAt(T position)
    {
        if (firstEvicted != null && order.compare(position, firstEvicted) >= 0)
            return;
        while (!entries.isEmpty() && order.compare(entries.peek(), position) >= 0)
            evictLast();
        firstEvicted = position;
    }

    private void evictLast()
    {
        // each one evicted is before those evicted earlier
        firstEvicted = entries.poll();
        bytes -= sizeOf.applyAsLong(firstEvicted);
    }

    int size()
    {
        return entries.size();
    }

    /**
     * @return the first entry evicted, null when all those given were kept
     */
    @Nullable
    T firstEvicted()
    {
        return firstEvicted;
    }

    /**
     * @return the entries kept, in the order
     */
    List<T> sorted()
    {
        List<T> sorted = new ArrayList<>(entries);
        sorted.sort(order);
        return sorted;
    }
}
