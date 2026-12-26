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

import java.util.List;
import javax.annotation.Nullable;

import com.google.common.base.Preconditions;

/**
 * The first entries of a {@link SortOrder} after a position, of those found by {@link ShardReader#findBest}, up to a
 * number of entries and of bytes. One instance collects those of all the shards that a query reads, one after the
 * other or by several threads at once, so that the query is not verified on the documents of a shard that come after
 * enough entries found in the others.
 * <p>
 * The token intervals read with one instance must be disjoint between the shards: a document found twice is there
 * twice, and takes the place of another one.
 * <p>
 * The search of the next entries starts after the last one kept. The entries are complete only when every shard was
 * read: after an exception of one of them they are of no use, and so is {@link #isExhausted}.
 */
public final class BestEntries
{
    private final SortOrder order;
    private final int maxEntries;
    private final long maxBytes;
    @Nullable
    private final SortPosition after;
    private final FirstEntries<SortPosition> entries;
    @Nullable
    private volatile SortPosition bound;

    /**
     * @param maxBytes the most bytes of the entries kept, as {@link SortPosition#bytes}. The first entry is kept
     * whatever its size, so that a search always goes on
     * @param after the entries kept are strictly after it, null for those from the start
     */
    public BestEntries(SortOrder order, int maxEntries, long maxBytes, @Nullable SortPosition after)
    {
        Preconditions.checkArgument(maxEntries > 0, "The best %s entries", maxEntries);
        Preconditions.checkArgument(maxBytes > 0, "The best entries in %s bytes", maxBytes);
        this.order = Preconditions.checkNotNull(order);
        this.maxEntries = maxEntries;
        this.maxBytes = maxBytes;
        this.after = after;
        if (after != null)
            order.check(after);
        this.entries = new FirstEntries<>(order, SortPosition::bytes, maxEntries, maxBytes);
    }

    public SortOrder order()
    {
        return order;
    }

    public int maxEntries()
    {
        return maxEntries;
    }

    public long maxBytes()
    {
        return maxBytes;
    }

    @Nullable
    public SortPosition after()
    {
        return after;
    }

    /**
     * @return the position before which another entry must be to be kept: the last entry when there are
     * {@link #maxEntries}, otherwise the first one that did not fit in {@link #maxBytes}; null while everything found
     * was kept. It only moves towards the start.
     */
    @Nullable
    public SortPosition bound()
    {
        return bound;
    }

    /**
     * Keeps an entry if it is one of the best, in place of the last ones when there are enough.
     *
     * @return false when no entry after it can be kept
     */
    synchronized boolean add(SortPosition entry)
    {
        if (bound != null && order.compare(entry, bound) >= 0)
            return false;
        entries.add(entry);
        bound = entries.bound();
        return bound == null || order.compare(entry, bound) < 0;
    }

    /**
     * Keeps no entry at or after a position, where there is a document that is not added.
     */
    synchronized void cutAt(SortPosition position)
    {
        entries.cutAt(position);
        bound = entries.bound();
    }

    /**
     * @return the entries kept, in the order
     */
    public synchronized List<SortPosition> entries()
    {
        return entries.sorted();
    }

    /**
     * @return true when the entries are all those of the shards that were read; false when there may be more after the
     * last one
     */
    public boolean isExhausted()
    {
        return bound == null;
    }
}
