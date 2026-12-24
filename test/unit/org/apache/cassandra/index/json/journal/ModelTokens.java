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
import java.util.BitSet;
import java.util.List;

import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;

/**
 * The ring of the model: a few tokens, the points, in increasing order. A set of points is a {@link BitSet}; a token
 * range covers the points it contains, and the ranges of a set are its runs of consecutive points.
 */
final class ModelTokens
{
    static final int POINTS = 16;
    private static final long STEP = 1L << 58;
    private static final long FIRST = -(1L << 62);

    private ModelTokens()
    {
    }

    static Token token(int point)
    {
        return new Murmur3Partitioner.LongToken(FIRST + point * STEP);
    }

    /**
     * @return the range of the points from {@code from} to {@code to}, both included, from the token of the point
     * before, from the start of the ring for the first point and to its end for the last one: the ranges of the points
     * tile the ring, so that what a range leaves of another holds a point or is empty
     */
    static Range<Token> range(int from, int to)
    {
        Token left = from == 0 ? Murmur3Partitioner.MINIMUM
                               : new Murmur3Partitioner.LongToken(FIRST + (from - 1) * STEP);
        Token right = to == POINTS - 1 ? Murmur3Partitioner.MINIMUM : token(to);
        return new Range<>(left, right);
    }

    static int point(Token token)
    {
        for (int p = 0; p < POINTS; p++)
        {
            if (token(p).equals(token))
                return p;
        }
        throw new IllegalArgumentException("Not a point: " + token);
    }

    static BitSet points(Range<Token> range)
    {
        BitSet points = new BitSet(POINTS);
        for (int i = 0; i < POINTS; i++)
        {
            if (range.contains(token(i)))
                points.set(i);
        }
        return points;
    }

    static BitSet points(List<Range<Token>> ranges)
    {
        BitSet points = new BitSet(POINTS);
        for (Range<Token> range : ranges)
            points.or(points(range));
        return points;
    }

    static List<Range<Token>> ranges(BitSet points)
    {
        List<Range<Token>> ranges = new ArrayList<>();
        int from = points.nextSetBit(0);
        while (from >= 0)
        {
            int to = points.nextClearBit(from) - 1;
            ranges.add(range(from, to));
            from = points.nextSetBit(to + 1);
        }
        return ranges;
    }

    static BitSet slice(int from, int to)
    {
        BitSet points = new BitSet(POINTS);
        points.set(from, to + 1);
        return points;
    }

    static BitSet and(BitSet a, BitSet b)
    {
        BitSet and = (BitSet) a.clone();
        and.and(b);
        return and;
    }

    static BitSet andNot(BitSet a, BitSet b)
    {
        BitSet andNot = (BitSet) a.clone();
        andNot.andNot(b);
        return andNot;
    }
}
