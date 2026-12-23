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

package org.apache.cassandra.index.json.model;

import java.util.ArrayList;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.index.json.model.NumberLiteral.Equality;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class NumberLiteralTest
{
    private static final double TWO_TO_63 = 0x1p63;
    private static final long TWO_TO_53 = 1L << 53;

    private enum Range
    {
        GT, GTE, LT, LTE;

        boolean isInclusive()
        {
            return this == GTE || this == LTE;
        }

        boolean accepts(int order, boolean inclusive)
        {
            return order == 0 ? inclusive : (order > 0) == (this == GT || this == GTE);
        }
    }

    @Test
    public void testExactLiterals()
    {
        for (Number number : new Number[]{ 0L, 5L, TWO_TO_53 - 1, 1 - TWO_TO_53, 0.1, -1e19, 1e300,
                                          Math.nextUp(TWO_TO_63) })
        {
            NumberLiteral literal = new NumberLiteral(number);
            assertThat(literal.equality()).isEqualTo(Equality.DOUBLE);
            assertThat(literal.nearestDouble()).isEqualTo(number.doubleValue());
            assertThat(literal.isRangeExact()).isTrue();
            assertThat(literal.isBoundInclusive(true)).isTrue();
            assertThat(literal.isBoundInclusive(false)).isFalse();
            assertThat(literal.isLiteralSubtracted(true)).isFalse();
            assertThat(literal.isLiteralSubtracted(false)).isFalse();
        }
    }

    @Test
    public void testLargeLong()
    {
        for (long number : new long[]{ TWO_TO_53, TWO_TO_53 + 1, -TWO_TO_53, -TWO_TO_53 - 1, Long.MAX_VALUE,
                                       Long.MIN_VALUE })
        {
            NumberLiteral literal = new NumberLiteral(number);
            assertThat(literal.equality()).isEqualTo(Equality.LARGE_LONG);
            assertThat(literal.nearestDouble()).isEqualTo((double) number);
            assertThat(literal.isRangeExact()).isFalse();
            assertThat(literal.isBoundInclusive(true)).isTrue();
            assertThat(literal.isBoundInclusive(false)).isTrue();
            assertThat(literal.isLiteralSubtracted(true)).isFalse();
            assertThat(literal.isLiteralSubtracted(false)).isTrue();
        }
    }

    @Test
    public void testTwoTo63()
    {
        NumberLiteral literal = new NumberLiteral(TWO_TO_63);
        assertThat(literal.equality()).isEqualTo(Equality.DOUBLE_WITHOUT_LARGE_LONG);
        assertThat(literal.nearestDouble()).isEqualTo(TWO_TO_63);
        assertThat(literal.isRangeExact()).isFalse();
        assertThat(literal.isBoundInclusive(true)).isTrue();
        assertThat(literal.isBoundInclusive(false)).isTrue();
        assertThat(literal.isLiteralSubtracted(true)).isFalse();
        assertThat(literal.isLiteralSubtracted(false)).isFalse();
    }

    @Test
    public void testUnrepresentableLiteral()
    {
        assertThatThrownBy(() -> new NumberLiteral(null)).isInstanceOf(NullPointerException.class)
                                                         .hasMessage("unrepresentable number");
    }

    /**
     * Every condition on what the index holds, against the order of the numbers.
     */
    @Test
    public void testConditionsFindTheNumbers()
    {
        List<Number> numbers = new ArrayList<>(NumbersTest.numbers(1_000));
        for (long i = 0; i < 4; i++)
        {
            numbers.add(TWO_TO_53 + i);
            numbers.add(-TWO_TO_53 - i);
            numbers.add(Long.MIN_VALUE + i);
            numbers.add(Long.MAX_VALUE - i);
            // the smallest integers that are rounded to 2^63
            numbers.add(Long.MAX_VALUE - 513 + i);
        }
        numbers.add(TWO_TO_63);
        numbers.add(Math.nextUp(TWO_TO_63));

        for (Number operand : numbers)
        {
            NumberLiteral literal = new NumberLiteral(operand);
            for (Number stored : numbers)
            {
                int order = Numbers.compare(stored, operand);
                if (findsEqual(literal, operand, stored) != (order == 0))
                    throw new AssertionError(stored + " = " + operand);

                for (Range range : Range.values())
                {
                    boolean isAsked = range.accepts(order, range.isInclusive());
                    boolean isFound = finds(literal, operand, range, stored);
                    // what is found and not asked for is on the bound
                    boolean isAllowed = !literal.isRangeExact() && stored.doubleValue() == literal.nearestDouble();
                    if (isFound != isAsked && !(isFound && isAllowed))
                        throw new AssertionError(stored + " " + range + ' ' + operand);
                }
            }
        }
    }

    private static boolean findsEqual(NumberLiteral literal, Number operand, Number stored)
    {
        switch (literal.equality())
        {
            case DOUBLE:
                return stored.doubleValue() == literal.nearestDouble();
            case LARGE_LONG:
                return Numbers.isLargeLong(stored) && (long) stored == (long) operand;
            default:
                return stored.doubleValue() == literal.nearestDouble()
                       && !(Numbers.isLargeLong(stored) && (long) stored > 0);
        }
    }

    private static boolean finds(NumberLiteral literal, Number operand, Range range, Number stored)
    {
        if (literal.isLiteralSubtracted(range.isInclusive()) && Numbers.isLargeLong(stored)
            && (long) stored == (long) operand)
            return false;
        return range.accepts(Double.compare(stored.doubleValue(), literal.nearestDouble()),
                             literal.isBoundInclusive(range.isInclusive()));
    }
}
