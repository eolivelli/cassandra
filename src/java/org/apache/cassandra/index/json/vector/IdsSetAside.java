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
package org.apache.cassandra.index.json.vector;

import java.util.ArrayList;
import java.util.List;

import org.agrona.collections.LongHashSet;

import org.apache.cassandra.index.json.vector.LiveChange.DeletedRange;

/**
 * The ids that are not live any more, of vectors that have no bit yet: those of the bulk logs of a store, which get
 * their bits with their segment. Empty while the store has no bulk log. Thread-safe.
 */
final class IdsSetAside
{
    private final int capacity;
    private final LongHashSet ids = new LongHashSet();
    private final List<DeletedRange> ranges = new ArrayList<>();
    private boolean isIncomplete;

    IdsSetAside(int capacity)
    {
        this.capacity = capacity;
    }

    /** Beyond the capacity all the ids are forgotten, and {@link #isIncomplete} says so until {@link #clear}. */
    synchronized void add(long id)
    {
        if (isIncomplete)
            return;
        ids.add(id);
        if (ids.size() > capacity)
        {
            ids.clear();
            ids.compact();
            isIncomplete = true;
        }
    }

    synchronized void add(DeletedRange range)
    {
        ranges.add(range);
    }

    synchronized void remove(long id)
    {
        ids.remove(id);
    }

    synchronized boolean contains(long id)
    {
        return ids.contains(id);
    }

    /** @return whether ids were forgotten: only a liveness pass finds them then */
    synchronized boolean isIncomplete()
    {
        return isIncomplete;
    }

    synchronized void clear()
    {
        ids.clear();
        ids.compact();
        ranges.clear();
        isIncomplete = false;
    }

    /** @return the bits of a new segment: set, but for what was set aside */
    synchronized LiveBits bitsOf(VectorSegment segment)
    {
        LiveBits.Change bits = LiveBits.all(segment.size()).change();
        for (LongHashSet.LongIterator i = ids.iterator(); i.hasNext();)
        {
            int ordinal = segment.ids().find(i.nextValue());
            if (ordinal >= 0)
                bits.clear(ordinal);
        }
        if (!ranges.isEmpty())
        {
            for (int i = 0; i < segment.size(); i++)
            {
                for (DeletedRange range : ranges)
                {
                    if (range.covers(segment.ids().get(i), segment.tokens().get(i)))
                        bits.clear(i);
                }
            }
        }
        return bits.done();
    }
}
