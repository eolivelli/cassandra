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

package org.apache.cassandra.index.json.journal;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.junit.Test;

import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class TokenRangesTest
{
    private static final Token MIN = Murmur3Partitioner.MINIMUM;

    private static Token t(long value)
    {
        return new Murmur3Partitioner.LongToken(value);
    }

    private static Range<Token> r(long left, long right)
    {
        return new Range<>(t(left), t(right));
    }

    @Test
    public void testSequenceAboveZero()
    {
        assertThrows(IllegalArgumentException.class, () -> TokenRanges.of(List.of(r(0, 10)), 0));
        assertThrows(IllegalArgumentException.class, () -> TokenRanges.of(List.of(r(0, 10)), 1).withSequence(0));
        assertThrows(IllegalArgumentException.class, () -> TokenRanges.of(List.of(r(0, 10)), List.of(1L, 2L)));
    }

    @Test
    public void testOverlapsJoinWithTheHigherSequence()
    {
        TokenRanges a = TokenRanges.of(List.of(r(0, 10), r(20, 30)), 5);
        TokenRanges b = TokenRanges.of(List.of(r(5, 25)), 7);
        TokenRanges union = a.union(b);
        assertEquals(List.of(r(0, 5), r(5, 25), r(25, 30)), union.ranges());
        assertEquals(List.of(5L, 7L, 5L), union.sequences());
        // the same sequence: one piece
        assertEquals(List.of(r(0, 30)), a.union(TokenRanges.of(List.of(r(5, 25)), 5)).ranges());
        // adjacent pieces of one sequence join, of two sequences stay apart
        assertEquals(List.of(r(0, 20)), TokenRanges.of(List.of(r(0, 10), r(10, 20)), 3).ranges());
        assertEquals(List.of(r(0, 10), r(10, 20)),
                     TokenRanges.of(List.of(r(0, 10), r(10, 20)), List.of(3L, 4L)).ranges());
        assertSame(a, a.union(TokenRanges.EMPTY));
        assertSame(a, TokenRanges.EMPTY.union(a));
    }

    @Test
    public void testWrappingRangeAndWholeRing()
    {
        TokenRanges wrapping = TokenRanges.of(List.of(r(100, -100)), 1);
        assertEquals(List.of(new Range<>(MIN, t(-100)), new Range<>(t(100), MIN)), wrapping.ranges());
        TokenRanges ring = TokenRanges.of(List.of(new Range<>(MIN, MIN)), 1);
        assertEquals(List.of(new Range<>(MIN, MIN)), ring.ranges());
        // the ring without the wrapping range is what lies between its bounds
        assertEquals(List.of(r(-100, 100)), ring.minus(wrapping).ranges());
        // a range from a token to itself is the whole ring
        assertEquals(ring, TokenRanges.of(List.of(r(7, 7)), 1));
        // up to the end of the ring
        assertEquals(List.of(new Range<>(t(5), MIN)), TokenRanges.of(List.of(new Range<>(t(5), MIN)), 1).ranges());
    }

    @Test
    public void testCuts()
    {
        TokenRanges entry = TokenRanges.of(List.of(r(0, 100)), List.of(4L)).union(TokenRanges.of(List.of(r(50, 100)),
                                                                                                    9));
        TokenRanges slice = TokenRanges.of(List.of(r(25, 75)), 1);
        assertEquals(List.of(r(0, 25), r(75, 100)), entry.minus(slice).ranges());
        assertEquals(List.of(4L, 9L), entry.minus(slice).sequences());
        assertEquals(List.of(r(25, 50), r(50, 75)), entry.intersection(slice).ranges());
        // a built of start sequence 9 clears only the parts below it
        TokenRanges left = entry.minusBelow(slice, 9);
        assertEquals(List.of(r(0, 25), r(50, 100)), left.ranges());
        assertEquals(List.of(4L, 9L), left.sequences());
        assertEquals(List.of(r(0, 100)), entry.withSequence(12).ranges());
        assertTrue(entry.minus(TokenRanges.of(List.of(r(-10, 200)), 1)).isEmpty());
        assertTrue(entry.intersection(TokenRanges.EMPTY).isEmpty());
    }

    /**
     * The pieces against points: each operation gives at each point what the definition says.
     */
    @Test
    public void testRandomAgainstPoints()
    {
        Random random = new Random(42);
        int points = 40;
        for (int run = 0; run < 2_000; run++)
        {
            long[] a = new long[points];
            long[] b = new long[points];
            TokenRanges ra = randomRanges(random, points, a);
            TokenRanges rb = randomRanges(random, points, b);
            long start = 1 + random.nextInt(5);
            check(ra.union(rb), points, a, b, (x, y) -> Math.max(x, y));
            check(ra.minus(rb), points, a, b, (x, y) -> y == 0 ? x : 0);
            check(ra.intersection(rb), points, a, b, (x, y) -> y == 0 ? 0 : x);
            check(ra.minusBelow(rb, start), points, a, b, (x, y) -> y != 0 && x < start ? 0 : x);
        }
    }

    private interface Operator
    {
        long apply(long a, long b);
    }

    /** Point {@code p} is the token {@code 10 * p}, covered by the range from {@code 10 * p - 10}. */
    private static TokenRanges randomRanges(Random random, int points, long[] sequences)
    {
        List<Range<Token>> ranges = new ArrayList<>();
        List<Long> rangeSequences = new ArrayList<>();
        for (int i = random.nextInt(4); i > 0; i--)
        {
            int from = random.nextInt(points);
            int to = from + random.nextInt(points - from);
            long sequence = 1 + random.nextInt(5);
            ranges.add(r(10L * from - 10, 10L * to));
            rangeSequences.add(sequence);
            for (int p = from; p <= to; p++)
                sequences[p] = Math.max(sequences[p], sequence);
        }
        return TokenRanges.of(ranges, rangeSequences);
    }

    private static void check(TokenRanges result, int points, long[] a, long[] b, Operator operator)
    {
        for (int p = 0; p < points; p++)
        {
            long expected = operator.apply(a[p], b[p]);
            long actual = 0;
            for (int i = 0; i < result.size(); i++)
            {
                if (result.range(i).contains(t(10L * p)))
                    actual = result.sequence(i);
            }
            assertEquals("point " + p + " of " + result, expected, actual);
        }
        // joined: no two adjacent pieces of the same sequence
        for (int i = 1; i < result.size(); i++)
            assertTrue(result.toString(), !result.range(i - 1).right.equals(result.range(i).left)
                                          || result.sequence(i - 1) != result.sequence(i));
    }

    /**
     * Many ranges are joined two by two, in n log n steps.
     */
    @Test
    public void testManyRanges()
    {
        List<Range<Token>> ranges = new ArrayList<>();
        List<Long> sequences = new ArrayList<>();
        for (int i = 0; i < 65_536; i++)
        {
            ranges.add(r(3L * i, 3L * i + 1));
            sequences.add((long) (1 + i % 2));
        }
        TokenRanges all = TokenRanges.of(ranges, sequences);
        assertEquals(65_536, all.size());
        assertEquals(ranges.get(65_535), all.range(65_535));
    }
}
