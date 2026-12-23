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

import static com.google.common.base.Preconditions.checkNotNull;

/**
 * A number in a query, against an index that holds for each number the nearest {@code double}, and for a large
 * {@code long} ({@link Numbers#isLargeLong}) also its exact value.
 * <p>
 * Rounding to the nearest {@code double} keeps the order, but numbers that are different can become equal. This class
 * tells which condition on the indexed values finds every number that a query asks for, and if it can find others.
 */
public final class NumberLiteral
{
    /**
     * The condition that finds exactly the numbers equal to the literal.
     */
    public enum Equality
    {
        /** The {@code double} is {@link NumberLiteral#nearestDouble}. */
        DOUBLE,
        /** The exact value of the large {@code long} is the literal. */
        LARGE_LONG,
        /** The {@code double} is {@link NumberLiteral#nearestDouble}, and there is no positive large {@code long}. */
        DOUBLE_WITHOUT_LARGE_LONG
    }

    private final Equality equality;
    private final double nearestDouble;

    /**
     * @param canonical a canonical value of {@link Numbers}. An unrepresentable literal is an error of the query, which
     * the caller reports
     */
    public NumberLiteral(Number canonical)
    {
        nearestDouble = checkNotNull(canonical, "unrepresentable number").doubleValue();
        if (Numbers.isLargeLong(canonical))
            equality = Equality.LARGE_LONG;
        else
            equality = nearestDouble == Numbers.TWO_TO_63 ? Equality.DOUBLE_WITHOUT_LARGE_LONG : Equality.DOUBLE;
    }

    public Equality equality()
    {
        return equality;
    }

    /**
     * @return the {@code double} to look for, and the bound of a range
     */
    public double nearestDouble()
    {
        return nearestDouble;
    }

    /**
     * @return whether a range on the {@code double} finds exactly the numbers asked for. Otherwise it can also find
     * others that have the same nearest {@code double} as the literal
     */
    public boolean isRangeExact()
    {
        return equality == Equality.DOUBLE;
    }

    /**
     * @param inclusive whether the range that the query asks for includes the literal
     * @return whether the range on the {@code double} must include {@link #nearestDouble}
     */
    public boolean isBoundInclusive(boolean inclusive)
    {
        return inclusive || !isRangeExact();
    }

    /**
     * @param inclusive whether the range that the query asks for includes the literal
     * @return whether the numbers equal to the literal have to be subtracted from the range on the {@code double}. Not
     * done for 2^63, which has no exact value in the index
     */
    public boolean isLiteralSubtracted(boolean inclusive)
    {
        return !inclusive && equality == Equality.LARGE_LONG;
    }
}
