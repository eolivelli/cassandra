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
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;

import com.google.common.base.Preconditions;

/**
 * A set of tokens: disjoint intervals in ascending order that do not touch each other. Both ends are inclusive.
 */
public final class TokenIntervals
{
    public static final TokenIntervals NONE = new TokenIntervals(Collections.emptyList());
    public static final TokenIntervals ALL = of(Long.MIN_VALUE, Long.MAX_VALUE);

    public static final class Interval
    {
        private final long first;
        private final long last;

        public Interval(long first, long last)
        {
            Preconditions.checkArgument(first <= last, "The interval [%s, %s] is empty", first, last);
            this.first = first;
            this.last = last;
        }

        public long first()
        {
            return first;
        }

        public long last()
        {
            return last;
        }

        public boolean contains(long token)
        {
            return first <= token && token <= last;
        }

        @Override
        public boolean equals(Object other)
        {
            return other instanceof Interval && first == ((Interval) other).first && last == ((Interval) other).last;
        }

        @Override
        public int hashCode()
        {
            return Arrays.hashCode(new long[]{ first, last });
        }

        @Override
        public String toString()
        {
            return "[" + first + ", " + last + ']';
        }
    }

    private final List<Interval> intervals;

    private TokenIntervals(List<Interval> intervals)
    {
        this.intervals = Collections.unmodifiableList(intervals);
    }

    public static TokenIntervals of(long first, long last)
    {
        return new TokenIntervals(Collections.singletonList(new Interval(first, last)));
    }

    /**
     * @param intervals in any order. Those that overlap or touch each other are merged.
     */
    public static TokenIntervals of(List<Interval> intervals)
    {
        List<Interval> sorted = new ArrayList<>(intervals);
        sorted.sort(Comparator.comparingLong(Interval::first));
        List<Interval> merged = new ArrayList<>(sorted.size());
        for (Interval next : sorted)
        {
            Interval previous = merged.isEmpty() ? null : merged.get(merged.size() - 1);
            // the first test keeps the addition from overflowing
            if (previous != null && (next.first <= previous.last || next.first == previous.last + 1))
                merged.set(merged.size() - 1, new Interval(previous.first, Math.max(previous.last, next.last)));
            else
                merged.add(next);
        }
        return new TokenIntervals(merged);
    }

    public List<Interval> intervals()
    {
        return intervals;
    }

    public boolean contains(long token)
    {
        int low = 0;
        int high = intervals.size() - 1;
        while (low <= high)
        {
            int middle = (low + high) >>> 1;
            Interval interval = intervals.get(middle);
            if (token < interval.first)
                high = middle - 1;
            else if (token > interval.last)
                low = middle + 1;
            else
                return true;
        }
        return false;
    }

    @Override
    public boolean equals(Object other)
    {
        return other instanceof TokenIntervals && intervals.equals(((TokenIntervals) other).intervals);
    }

    @Override
    public int hashCode()
    {
        return intervals.hashCode();
    }

    @Override
    public String toString()
    {
        return intervals.toString();
    }
}
