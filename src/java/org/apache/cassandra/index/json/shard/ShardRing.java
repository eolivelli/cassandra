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

package org.apache.cassandra.index.json.shard;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.function.Function;

import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;

/**
 * The shards of a generation by their slices, which partition the ring as {@link ShardSlices} describes. It finds the
 * shard of a token when an entry is taken from a queue, not when it is queued: a split or a merge in between changes
 * the shards, and an entry routed earlier could name one that no longer exists.
 * <p>
 * Immutable: a change of shards makes a new one.
 *
 * @param <S> what stands for a shard
 */
public final class ShardRing<S>
{
    private final List<S> shards;
    private final List<Range<Token>> slices;

    /**
     * @param shards in any order
     * @param sliceOf the slice of a shard
     * @throws IllegalArgumentException when the slices do not partition the ring
     */
    public ShardRing(Collection<S> shards, Function<S, Range<Token>> sliceOf, IPartitioner partitioner)
    {
        List<S> sorted = new ArrayList<>(shards);
        // the slice that starts at the minimum token is the first, and no other slice wraps
        sorted.sort((a, b) -> sliceOf.apply(a).left.compareTo(sliceOf.apply(b).left));
        List<Range<Token>> sortedSlices = new ArrayList<>(sorted.size());
        for (S shard : sorted)
            sortedSlices.add(sliceOf.apply(shard));
        ShardSlices.checkCoversRing(sortedSlices, partitioner);
        this.shards = List.copyOf(sorted);
        this.slices = List.copyOf(sortedSlices);
    }

    /**
     * @return the shard whose slice holds the token, as {@link Range#contains} says: the last one for the minimum
     * token, which no key has
     */
    public S route(Token token)
    {
        if (token.isMinimum())
            return shards.get(shards.size() - 1);
        int low = 0;
        int high = shards.size() - 1;
        // the first slice whose end is not below the token; the last one ends at the end of the ring
        while (low < high)
        {
            int middle = (low + high) >>> 1;
            if (token.compareTo(slices.get(middle).right) <= 0)
                high = middle;
            else
                low = middle + 1;
        }
        return shards.get(low);
    }

    /**
     * @return in the order of the ring
     */
    public List<S> shards()
    {
        return shards;
    }

    @Override
    public String toString()
    {
        return slices.toString();
    }
}
