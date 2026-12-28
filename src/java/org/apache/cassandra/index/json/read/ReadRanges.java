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

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.MultiRangeReadCommand;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.engine.TokenIntervals;

/**
 * The key ranges of a range read, as the token intervals that the shards are searched in and as the exact bounds that
 * each key found must be in. The tokens of an interval are those that a key in the bounds can have: a bound that
 * excludes all the keys of its token leaves it out, so a read continued after a token does not search it again, and
 * one at a key has the token of the key: the bounds then drop the keys that are outside. A token is the long value of
 * a Murmur3 token, which the index requires.
 * <p>
 * The keys must be given in ascending order, as the searches find them.
 */
public final class ReadRanges
{
    private final List<AbstractBounds<PartitionPosition>> bounds;
    private final TokenIntervals intervals;
    /** In {@link #bounds}: none before it holds a key at or after the last key given. */
    private int position;

    /**
     * @param ranges disjoint; they may wrap around the ring
     */
    ReadRanges(Collection<AbstractBounds<PartitionPosition>> ranges)
    {
        List<AbstractBounds<PartitionPosition>> unwrapped = new ArrayList<>();
        for (AbstractBounds<PartitionPosition> range : ranges)
            unwrapped.addAll(range.unwrap());
        unwrapped.sort((a, b) -> a.left.compareTo(b.left));
        List<TokenIntervals.Interval> tokens = new ArrayList<>(unwrapped.size());
        for (AbstractBounds<PartitionPosition> range : unwrapped)
        {
            long first = range.left.isMinimum() ? Long.MIN_VALUE : tokenOf(range.left.getToken());
            long last = range.right.isMinimum() ? Long.MAX_VALUE : tokenOf(range.right.getToken());
            if (!range.left.isMinimum() && isBound(range.left, false))
            {
                if (first == Long.MAX_VALUE)
                    continue;
                first++;
            }
            // no key has the minimum token
            if (!range.right.isMinimum() && isBound(range.right, true))
                last--;
            if (first <= last)
                tokens.add(new TokenIntervals.Interval(first, last));
        }
        this.bounds = unwrapped;
        this.intervals = tokens.isEmpty() ? TokenIntervals.NONE : TokenIntervals.of(tokens);
    }

    /**
     * @return whether the position is before all the keys of its token, or after them
     */
    private static boolean isBound(PartitionPosition position, boolean before)
    {
        return position instanceof Token.KeyBound && ((Token.KeyBound) position).isMinimumBound == before;
    }

    /**
     * @return the ranges of a range read
     */
    static ReadRanges of(ReadCommand command)
    {
        List<AbstractBounds<PartitionPosition>> ranges = new ArrayList<>();
        if (command instanceof MultiRangeReadCommand)
        {
            for (DataRange range : ((MultiRangeReadCommand) command).ranges())
                ranges.add(range.keyRange());
        }
        else
        {
            ranges.add(((PartitionRangeReadCommand) command).dataRange().keyRange());
        }
        return new ReadRanges(ranges);
    }

    private static long tokenOf(Token token)
    {
        return token.getLongValue();
    }

    /**
     * @return the tokens that the keys of the ranges can have
     */
    TokenIntervals intervals()
    {
        return intervals;
    }

    /**
     * @param key at or after the key of the previous call
     * @return whether the key is in one of the ranges
     */
    boolean contains(DecoratedKey key)
    {
        while (position < bounds.size() && isBefore(bounds.get(position), key))
            position++;
        return position < bounds.size() && bounds.get(position).contains(key);
    }

    private static boolean isBefore(AbstractBounds<PartitionPosition> range, DecoratedKey key)
    {
        if (range.right.isMinimum())
            return false;
        int comparison = range.right.compareTo(key);
        return comparison < 0 || (comparison == 0 && !range.inclusiveRight());
    }

    /**
     * @param slice the tokens of a shard
     * @return the parts of the slice in ascending order, which are two when it wraps around the ring
     */
    static List<TokenIntervals> sliceParts(Range<Token> slice)
    {
        List<TokenIntervals> parts = new ArrayList<>(2);
        for (Range<Token> range : slice.unwrap())
        {
            // the slice excludes its left token
            long first = range.left.isMinimum() ? Long.MIN_VALUE : tokenOf(range.left);
            if (!range.left.isMinimum() && first == Long.MAX_VALUE)
                continue;
            if (!range.left.isMinimum())
                first++;
            long last = range.right.isMinimum() ? Long.MAX_VALUE : tokenOf(range.right);
            if (first <= last)
                parts.add(TokenIntervals.of(first, last));
        }
        parts.sort((a, b) -> Long.compare(a.intervals().get(0).first(), b.intervals().get(0).first()));
        return parts;
    }

    /**
     * @param slice the tokens of a shard
     * @return whether a key of the ranges can be in the shard
     */
    boolean intersect(Range<Token> slice)
    {
        return intersect(slice, intervals);
    }

    /**
     * @return whether the tokens of a shard have one of the intervals
     */
    static boolean intersect(Range<Token> slice, TokenIntervals intervals)
    {
        for (TokenIntervals part : sliceParts(slice))
        {
            if (!intersection(part, intervals).intervals().isEmpty())
                return true;
        }
        return false;
    }

    /**
     * @return the tokens in both
     */
    public static TokenIntervals intersection(TokenIntervals a, TokenIntervals b)
    {
        List<TokenIntervals.Interval> result = new ArrayList<>();
        List<TokenIntervals.Interval> left = a.intervals();
        List<TokenIntervals.Interval> right = b.intervals();
        int i = 0;
        int j = 0;
        while (i < left.size() && j < right.size())
        {
            TokenIntervals.Interval x = left.get(i);
            TokenIntervals.Interval y = right.get(j);
            long first = Math.max(x.first(), y.first());
            long last = Math.min(x.last(), y.last());
            if (first <= last)
                result.add(new TokenIntervals.Interval(first, last));
            if (x.last() < y.last())
                i++;
            else
                j++;
        }
        return result.isEmpty() ? TokenIntervals.NONE : TokenIntervals.of(result);
    }

    /**
     * @return the tokens of {@code a} that are not in {@code b}
     */
    public static TokenIntervals difference(TokenIntervals a, TokenIntervals b)
    {
        List<TokenIntervals.Interval> result = new ArrayList<>();
        List<TokenIntervals.Interval> removed = b.intervals();
        int j = 0;
        for (TokenIntervals.Interval x : a.intervals())
        {
            long first = x.first();
            boolean left = true;
            // the intervals of b are sorted and disjoint: skip those before x
            while (j < removed.size() && removed.get(j).last() < first)
                j++;
            int k = j;
            while (left && k < removed.size() && removed.get(k).first() <= x.last())
            {
                TokenIntervals.Interval y = removed.get(k);
                if (y.first() > first)
                    result.add(new TokenIntervals.Interval(first, y.first() - 1));
                if (y.last() >= x.last())
                    left = false;
                else
                    first = y.last() + 1;
                k++;
            }
            if (left)
                result.add(new TokenIntervals.Interval(first, x.last()));
        }
        return result.isEmpty() ? TokenIntervals.NONE : TokenIntervals.of(result);
    }
}
