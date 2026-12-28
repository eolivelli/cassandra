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
import java.util.List;
import java.util.Random;

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class TokenIntervalsTest
{
    private static TokenIntervals intervals(long... bounds)
    {
        List<TokenIntervals.Interval> intervals = new ArrayList<>();
        for (int i = 0; i < bounds.length; i += 2)
            intervals.add(new TokenIntervals.Interval(bounds[i], bounds[i + 1]));
        return TokenIntervals.of(intervals);
    }

    @Test
    public void testIntersection()
    {
        TokenIntervals tokens = intervals(-10, 10, 50, 60, 100, 200);
        assertThat(TokenIntervals.intersection(tokens, TokenIntervals.ALL)).isEqualTo(tokens);
        assertThat(TokenIntervals.intersection(TokenIntervals.ALL, tokens)).isEqualTo(tokens);
        assertThat(TokenIntervals.intersection(tokens, intervals(0, 55))).isEqualTo(intervals(0, 10, 50, 55));
        assertThat(TokenIntervals.intersection(tokens, intervals(5, 150, 180, 190)))
        .isEqualTo(intervals(5, 10, 50, 60, 100, 150, 180, 190));
        assertThat(TokenIntervals.intersection(tokens, intervals(11, 49))).isEqualTo(TokenIntervals.NONE);
        assertThat(TokenIntervals.intersection(tokens, TokenIntervals.NONE)).isEqualTo(TokenIntervals.NONE);
        assertThat(TokenIntervals.intersection(tokens, intervals(10, 10))).isEqualTo(intervals(10, 10));
    }

    @Test
    public void testDifference()
    {
        TokenIntervals tokens = intervals(-10, 10, 50, 60, 100, 200);
        assertThat(TokenIntervals.difference(tokens, TokenIntervals.NONE)).isEqualTo(tokens);
        assertThat(TokenIntervals.difference(tokens, TokenIntervals.ALL)).isEqualTo(TokenIntervals.NONE);
        assertThat(TokenIntervals.difference(tokens, tokens)).isEqualTo(TokenIntervals.NONE);
        assertThat(TokenIntervals.difference(tokens, intervals(0, 55))).isEqualTo(intervals(-10, -1, 56, 60, 100, 200));
        // one removed interval inside another, at its ends, and across two
        assertThat(TokenIntervals.difference(tokens, intervals(-5, 5, 100, 100, 150, 200)))
        .isEqualTo(intervals(-10, -6, 6, 10, 50, 60, 101, 149));
        assertThat(TokenIntervals.difference(tokens, intervals(5, 120))).isEqualTo(intervals(-10, 4, 121, 200));
        assertThat(TokenIntervals.difference(tokens, intervals(11, 49, 201, 300))).isEqualTo(tokens);
        assertThat(TokenIntervals.difference(TokenIntervals.ALL, intervals(Long.MIN_VALUE, 0)))
        .isEqualTo(intervals(1, Long.MAX_VALUE));
        assertThat(TokenIntervals.difference(TokenIntervals.ALL, intervals(0, Long.MAX_VALUE)))
        .isEqualTo(intervals(Long.MIN_VALUE, -1));
        // against a walk over every token of a small universe
        Random random = new Random(1);
        for (int i = 0; i < 2_000; i++)
        {
            TokenIntervals a = randomIntervals(random);
            TokenIntervals b = randomIntervals(random);
            TokenIntervals difference = TokenIntervals.difference(a, b);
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

    @Test
    public void testUnion()
    {
        assertThat(TokenIntervals.union(TokenIntervals.NONE, TokenIntervals.NONE)).isEqualTo(TokenIntervals.NONE);
        assertThat(TokenIntervals.union(intervals(0, 10), TokenIntervals.NONE)).isEqualTo(intervals(0, 10));
        // those that touch or overlap are merged
        assertThat(TokenIntervals.union(intervals(0, 10, 50, 60), intervals(11, 20, 30, 55)))
        .isEqualTo(intervals(0, 20, 30, 60));
    }
}
