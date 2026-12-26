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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Random;

import org.junit.Test;

import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.ExcludingBounds;
import org.apache.cassandra.dht.IncludingExcludingBounds;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;

public class ReadRangesTest
{
    private static final LongToken MIN = new LongToken(Long.MIN_VALUE);

    private static DecoratedKey key(long token, int value)
    {
        return new BufferDecoratedKey(new LongToken(token), ByteBufferUtil.bytes(value));
    }

    /** The keys of a token range, as a data range of a read has them. */
    private static AbstractBounds<PartitionPosition> tokens(long left, long right)
    {
        return new Range<>(token(left).maxKeyBound(), token(right).maxKeyBound());
    }

    private static LongToken token(long value)
    {
        return value == Long.MIN_VALUE ? MIN : new LongToken(value);
    }

    private static ReadRanges ranges(List<AbstractBounds<PartitionPosition>> ranges)
    {
        return new ReadRanges(ranges);
    }

    private static TokenIntervals intervals(long... bounds)
    {
        List<TokenIntervals.Interval> intervals = new ArrayList<>();
        for (int i = 0; i < bounds.length; i += 2)
            intervals.add(new TokenIntervals.Interval(bounds[i], bounds[i + 1]));
        return TokenIntervals.of(intervals);
    }

    /**
     * @return which of the keys, given in ascending order, the ranges contain
     */
    private static List<DecoratedKey> contained(ReadRanges ranges, DecoratedKey... keys)
    {
        List<DecoratedKey> contained = new ArrayList<>();
        for (DecoratedKey key : keys)
        {
            if (ranges.contains(key))
                contained.add(key);
        }
        return contained;
    }

    @Test
    public void testWholeRing()
    {
        ReadRanges ranges = ranges(List.of(tokens(Long.MIN_VALUE, Long.MIN_VALUE)));
        assertThat(ranges.intervals()).isEqualTo(TokenIntervals.ALL);
        DecoratedKey first = key(Long.MIN_VALUE + 1, 0);
        DecoratedKey last = key(Long.MAX_VALUE, 2);
        DecoratedKey middle = key(0, 1);
        assertThat(contained(ranges, first, middle, last)).containsExactly(first, middle, last);
    }

    @Test
    public void testTokenRangeExcludesItsLeftToken()
    {
        ReadRanges ranges = ranges(List.of(tokens(10, 20)));
        assertThat(ranges.intervals()).isEqualTo(intervals(11, 20));
        assertThat(contained(ranges, key(10, 1), key(11, 2), key(20, 3), key(21, 4)))
        .containsExactly(key(11, 2), key(20, 3));
    }

    @Test
    public void testPageStartsAfterItsLastKey()
    {
        DecoratedKey last = key(15, 5);
        ReadRanges ranges = ranges(List.of(new Range<>(last, token(20).maxKeyBound())));
        assertThat(ranges.intervals()).isEqualTo(intervals(15, 20));
        assertThat(contained(ranges, key(15, 4), last, key(15, 6), key(20, 0)))
        .containsExactly(key(15, 6), key(20, 0));
    }

    @Test
    public void testBoundsOfKeys()
    {
        // the keys of these tests do not have the tokens of their bytes: two keys with the same bytes are equal
        DecoratedKey left = key(5, 5);
        DecoratedKey right = key(8, 8);
        DecoratedKey[] keys = { key(5, 4), left, key(5, 6), key(7, 0), key(8, 7), right, key(8, 9) };

        assertThat(contained(ranges(List.of(new Bounds<>(left, right))), keys))
        .containsExactly(left, key(5, 6), key(7, 0), key(8, 7), right);
        assertThat(contained(ranges(List.of(new ExcludingBounds<>(left, right))), keys))
        .containsExactly(key(5, 6), key(7, 0), key(8, 7));
        assertThat(contained(ranges(List.of(new IncludingExcludingBounds<>(left, right))), keys))
        .containsExactly(left, key(5, 6), key(7, 0), key(8, 7));
        assertThat(ranges(List.of(new ExcludingBounds<>(left, right))).intervals()).isEqualTo(intervals(5, 8));
    }

    @Test
    public void testRangeWithoutKeys()
    {
        // no key is between the two
        DecoratedKey left = key(5, 5);
        DecoratedKey right = key(5, 6);
        ReadRanges ranges = ranges(List.of(new ExcludingBounds<>(left, right)));
        assertThat(ranges.intervals()).isEqualTo(intervals(5, 5));
        assertThat(contained(ranges, key(5, 4), left, right, key(5, 7))).isEmpty();
    }

    @Test
    public void testBoundsOfTokens()
    {
        PartitionPosition before = token(10).minKeyBound();
        PartitionPosition after = token(20).minKeyBound();
        ReadRanges ranges = ranges(List.of(new Range<>(before, after)));
        assertThat(ranges.intervals()).isEqualTo(intervals(10, 19));
        assertThat(contained(ranges, key(9, 0), key(10, 1), key(19, 2), key(20, 3)))
        .containsExactly(key(10, 1), key(19, 2));

        // what is left after the last token of the ring
        PartitionPosition end = tokens(Long.MIN_VALUE, Long.MIN_VALUE).right;
        ranges = ranges(List.of(new Range<>(token(Long.MAX_VALUE).maxKeyBound(), end)));
        assertThat(ranges.intervals()).isEqualTo(TokenIntervals.NONE);
        assertThat(contained(ranges, key(Long.MAX_VALUE, 1), key(Long.MIN_VALUE + 1, 2))).isEmpty();
    }

    @Test
    public void testWrappingRange()
    {
        ReadRanges ranges = ranges(List.of(tokens(100, -100)));
        assertThat(ranges.intervals()).isEqualTo(intervals(Long.MIN_VALUE, -100, 101, Long.MAX_VALUE));
        assertThat(contained(ranges, key(-200, 1), key(-100, 2), key(0, 3), key(100, 4), key(150, 5)))
        .containsExactly(key(-200, 1), key(-100, 2), key(150, 5));
    }

    @Test
    public void testSeveralRangesInAnyOrder()
    {
        ReadRanges ranges = ranges(List.of(tokens(50, 60), tokens(-10, 0), tokens(0, 10)));
        // the ranges that touch are merged
        assertThat(ranges.intervals()).isEqualTo(intervals(-9, 10, 51, 60));
        assertThat(contained(ranges, key(-10, 1), key(-5, 2), key(0, 3), key(10, 4), key(30, 5), key(50, 6),
                             key(55, 7), key(60, 8), key(61, 9)))
        .containsExactly(key(-5, 2), key(0, 3), key(10, 4), key(55, 7), key(60, 8));
    }

    @Test
    public void testSliceParts()
    {
        assertThat(ReadRanges.sliceParts(new Range<>(MIN, MIN))).containsExactly(TokenIntervals.ALL);
        assertThat(ReadRanges.sliceParts(new Range<>(MIN, token(0)))).containsExactly(intervals(Long.MIN_VALUE, 0));
        assertThat(ReadRanges.sliceParts(new Range<>(token(0), MIN))).containsExactly(intervals(1, Long.MAX_VALUE));
        assertThat(ReadRanges.sliceParts(new Range<>(token(-5), token(5)))).containsExactly(intervals(-4, 5));
        // a slice that wraps around the ring has two parts, in ascending order
        assertThat(ReadRanges.sliceParts(new Range<Token>(token(100), token(-100))))
        .containsExactly(intervals(Long.MIN_VALUE, -100), intervals(101, Long.MAX_VALUE));
        // after the largest token there is none
        assertThat(ReadRanges.sliceParts(new Range<>(token(Long.MAX_VALUE), MIN))).isEmpty();
    }

    @Test
    public void testSlicesThatARangeReads()
    {
        ReadRanges ranges = ranges(List.of(tokens(10, 20), tokens(20, 30), tokens(50, 60)));
        assertThat(ranges.intersect(new Range<>(MIN, MIN))).isTrue();
        assertThat(ranges.intersect(new Range<>(token(30), token(40)))).isFalse();
        assertThat(ranges.intersect(new Range<>(token(20), token(21)))).isTrue();
        // the last range of several
        assertThat(ranges.intersect(new Range<>(token(40), token(51)))).isTrue();
        assertThat(ranges.intersect(new Range<>(token(60), MIN))).isFalse();
        // each part of a slice that wraps around the ring
        assertThat(ranges.intersect(new Range<Token>(token(55), token(-100)))).isTrue();
        assertThat(ranges.intersect(new Range<Token>(token(100), token(11)))).isTrue();
        assertThat(ranges.intersect(new Range<Token>(token(100), token(0)))).isFalse();
        // a range that wraps around the ring
        ReadRanges wrapping = ranges(List.of(tokens(100, -100)));
        assertThat(wrapping.intersect(new Range<>(token(150), token(160)))).isTrue();
        assertThat(wrapping.intersect(new Range<>(token(-200), token(-150)))).isTrue();
        assertThat(wrapping.intersect(new Range<>(token(-100), token(99)))).isFalse();
    }

    @Test
    public void testIntersection()
    {
        TokenIntervals tokens = intervals(-10, 10, 50, 60, 100, 200);
        assertThat(ReadRanges.intersection(tokens, TokenIntervals.ALL)).isEqualTo(tokens);
        assertThat(ReadRanges.intersection(TokenIntervals.ALL, tokens)).isEqualTo(tokens);
        assertThat(ReadRanges.intersection(tokens, intervals(0, 55))).isEqualTo(intervals(0, 10, 50, 55));
        assertThat(ReadRanges.intersection(tokens, intervals(5, 150, 180, 190)))
        .isEqualTo(intervals(5, 10, 50, 60, 100, 150, 180, 190));
        assertThat(ReadRanges.intersection(tokens, intervals(11, 49))).isEqualTo(TokenIntervals.NONE);
        assertThat(ReadRanges.intersection(tokens, TokenIntervals.NONE)).isEqualTo(TokenIntervals.NONE);
        assertThat(ReadRanges.intersection(tokens, intervals(10, 10))).isEqualTo(intervals(10, 10));
    }

    @Test
    public void testDifference()
    {
        TokenIntervals tokens = intervals(-10, 10, 50, 60, 100, 200);
        assertThat(ReadRanges.difference(tokens, TokenIntervals.NONE)).isEqualTo(tokens);
        assertThat(ReadRanges.difference(tokens, TokenIntervals.ALL)).isEqualTo(TokenIntervals.NONE);
        assertThat(ReadRanges.difference(tokens, tokens)).isEqualTo(TokenIntervals.NONE);
        assertThat(ReadRanges.difference(tokens, intervals(0, 55))).isEqualTo(intervals(-10, -1, 56, 60, 100, 200));
        // one removed interval inside another, at its ends, and across two
        assertThat(ReadRanges.difference(tokens, intervals(-5, 5, 100, 100, 150, 200)))
        .isEqualTo(intervals(-10, -6, 6, 10, 50, 60, 101, 149));
        assertThat(ReadRanges.difference(tokens, intervals(5, 120))).isEqualTo(intervals(-10, 4, 121, 200));
        assertThat(ReadRanges.difference(tokens, intervals(11, 49, 201, 300))).isEqualTo(tokens);
        assertThat(ReadRanges.difference(TokenIntervals.ALL, intervals(Long.MIN_VALUE, 0)))
        .isEqualTo(intervals(1, Long.MAX_VALUE));
        assertThat(ReadRanges.difference(TokenIntervals.ALL, intervals(0, Long.MAX_VALUE)))
        .isEqualTo(intervals(Long.MIN_VALUE, -1));
        // against a walk over every token of a small universe
        Random random = new Random(1);
        for (int i = 0; i < 2_000; i++)
        {
            TokenIntervals a = randomIntervals(random);
            TokenIntervals b = randomIntervals(random);
            TokenIntervals difference = ReadRanges.difference(a, b);
            for (long t = -1; t <= 41; t++)
                assertThat(difference.contains(t)).as("%s - %s at %d", a, b, t)
                                                  .isEqualTo(a.contains(t) && !b.contains(t));
        }
    }

    private static TokenIntervals randomIntervals(Random random)
    {
        List<TokenIntervals.Interval> intervals = new ArrayList<>();
        int count = random.nextInt(4);
        for (int i = 0; i < count; i++)
        {
            long first = random.nextInt(40);
            intervals.add(new TokenIntervals.Interval(first, first + random.nextInt(10)));
        }
        return intervals.isEmpty() ? TokenIntervals.NONE : TokenIntervals.of(intervals);
    }

    // random ranges against the containment of Cassandra's own bounds

    private static final long[] PROPERTY_TOKENS = { Long.MIN_VALUE, Long.MIN_VALUE + 1, -3, -2, -1, 0, 1, 2, 3,
                                                    Long.MAX_VALUE - 1, Long.MAX_VALUE };
    private static final int RANGE_SETS = 20_000;
    private static final int SLICES = 2_000;

    /**
     * Over the ranges of every kind, wrapping ones included, with keys whose bytes differ in the unsigned order on the
     * same token: the intervals hold every key that a range contains, {@link ReadRanges#contains} in ascending key
     * order is the containment of the ranges, and the parts of a slice hold the tokens that the slice contains.
     */
    @Test
    public void testRandomRanges()
    {
        List<DecoratedKey> keys = propertyKeys();
        for (long seed = 1; seed <= 5; seed++)
        {
            Random random = new Random(seed);
            for (int i = 0; i < RANGE_SETS; i++)
            {
                List<AbstractBounds<PartitionPosition>> ranges = disjointRanges(random, keys);
                ReadRanges intervals = new ReadRanges(ranges);
                ReadRanges ordered = new ReadRanges(ranges);
                for (DecoratedKey key : keys)
                {
                    boolean expected = false;
                    for (AbstractBounds<PartitionPosition> range : ranges)
                        expected |= range.contains(key);
                    boolean inIntervals = intervals.intervals().contains(key.getToken().getLongValue());
                    if (expected)
                        assertThat(inIntervals).as("seed %d: %s in %s", seed, key, ranges).isTrue();
                    // the search asks only about the keys in the intervals
                    if (inIntervals)
                        assertThat(ordered.contains(key)).as("seed %d: %s in %s", seed, key, ranges)
                                                          .isEqualTo(expected);
                }
            }
            for (int i = 0; i < SLICES; i++)
            {
                Range<Token> slice = new Range<>(token(randomToken(random)), token(randomToken(random)));
                List<TokenIntervals> parts = ReadRanges.sliceParts(slice);
                for (long t : PROPERTY_TOKENS)
                {
                    if (t == Long.MIN_VALUE)
                        continue;
                    boolean contained = false;
                    for (TokenIntervals part : parts)
                        contained |= part.contains(t);
                    assertThat(contained).as("seed %d: %d in %s", seed, t, slice).isEqualTo(slice.contains(token(t)));
                }
            }
        }
    }

    /**
     * @return three keys for each token but the minimum, in ascending order; {@link DecoratedKey#equals} compares
     * only the bytes, so each key has bytes of its own
     */
    private static List<DecoratedKey> propertyKeys()
    {
        List<DecoratedKey> keys = new ArrayList<>();
        for (int i = 1; i < PROPERTY_TOKENS.length; i++)
        {
            for (int b = 0; b < 3; b++)
            {
                byte first = (byte) (b == 2 ? 0x80 : b);
                keys.add(new BufferDecoratedKey(token(PROPERTY_TOKENS[i]),
                                                ByteBuffer.wrap(new byte[]{ first, (byte) i })));
            }
        }
        keys.sort(Comparator.naturalOrder());
        return keys;
    }

    private static long randomToken(Random random)
    {
        return PROPERTY_TOKENS[random.nextInt(PROPERTY_TOKENS.length)];
    }

    private static PartitionPosition randomPosition(Random random, List<DecoratedKey> keys)
    {
        int kind = random.nextInt(3);
        long t = randomToken(random);
        if (kind == 0 && t != Long.MIN_VALUE)
            return keys.get(random.nextInt(keys.size()));
        return kind == 1 ? token(t).minKeyBound() : token(t).maxKeyBound();
    }

    /**
     * @return a range of a random kind, possibly wrapping when it is a {@link Range}
     */
    private static AbstractBounds<PartitionPosition> randomBounds(Random random, List<DecoratedKey> keys)
    {
        while (true)
        {
            PartitionPosition a = randomPosition(random, keys);
            PartitionPosition b = randomPosition(random, keys);
            int kind = random.nextInt(4);
            if (kind == 0)
            {
                if (!a.equals(b) || a.isMinimum())
                    return new Range<>(a, b);
                continue;
            }
            if (a.compareTo(b) > 0 && !b.isMinimum())
            {
                PartitionPosition swapped = a;
                a = b;
                b = swapped;
            }
            if (kind == 1)
                return new Bounds<>(a, b);
            if (a.equals(b) || b.isMinimum())
                continue;
            return kind == 2 ? new ExcludingBounds<>(a, b) : new IncludingExcludingBounds<>(a, b);
        }
    }

    /**
     * @return one to three ranges that share no key and no key bound of a token
     */
    private static List<AbstractBounds<PartitionPosition>> disjointRanges(Random random, List<DecoratedKey> keys)
    {
        int count = 1 + random.nextInt(3);
        List<AbstractBounds<PartitionPosition>> ranges = new ArrayList<>();
        for (int i = 0; i < count * 5 && ranges.size() < count; i++)
        {
            AbstractBounds<PartitionPosition> range = randomBounds(random, keys);
            if (isDisjoint(range, ranges, keys))
                ranges.add(range);
        }
        return ranges;
    }

    private static boolean isDisjoint(AbstractBounds<PartitionPosition> range,
                                      List<AbstractBounds<PartitionPosition>> others,
                                      List<DecoratedKey> keys)
    {
        for (AbstractBounds<PartitionPosition> other : others)
        {
            if (other.left.compareTo(range.left) == 0 || other.contains(range.left) || range.contains(other.left))
                return false;
            for (DecoratedKey key : keys)
            {
                if (other.contains(key) && range.contains(key))
                    return false;
            }
            for (long t : PROPERTY_TOKENS)
            {
                PartitionPosition[] bounds = { token(t).minKeyBound(), token(t).maxKeyBound() };
                for (PartitionPosition bound : bounds)
                {
                    if (!bound.isMinimum() && other.contains(bound) && range.contains(bound))
                        return false;
                }
            }
        }
        return true;
    }
}
