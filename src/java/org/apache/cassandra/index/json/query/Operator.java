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

package org.apache.cassandra.index.json.query;

/**
 * The operators of a {@link Filter.Condition}. A negation accepts every valid document that the operator does not, with
 * two exceptions. The opposite of a range is another range, which does not accept a missing path either. {@link #NE}
 * and {@link #NOT_IN} compare a number that is the {@code _id} of a Data API document by its value, {@link #EQ} and
 * {@link #IN} by its key.
 */
public enum Operator
{
    EQ, NE,
    GT, GTE, LT, LTE,
    IN, NOT_IN,
    /** Every value of the list. */
    ALL,
    /** At least one value of the list is missing. */
    NOT_ALL,
    EXISTS, NOT_EXISTS,
    SIZE, NOT_SIZE,
    /** A string, or an element of the array that is a string, matches {@link Filter.Condition#pattern}. */
    WILDCARD, NOT_WILDCARD,
    /** The value is an object, and one of its members, whatever its name, is equal to the literal as a whole. */
    HAS_VALUE, NOT_HAS_VALUE,
    /** The text of the paths has every word of {@link Filter.Condition#text}. */
    MATCH, NOT_MATCH;

    /**
     * @return the operator that takes the place of this one under a {@code $not}
     */
    public Operator negation()
    {
        switch (this)
        {
            case EQ:
                return NE;
            case NE:
                return EQ;
            case GT:
                return LTE;
            case GTE:
                return LT;
            case LT:
                return GTE;
            case LTE:
                return GT;
            case IN:
                return NOT_IN;
            case NOT_IN:
                return IN;
            case ALL:
                return NOT_ALL;
            case NOT_ALL:
                return ALL;
            case EXISTS:
                return NOT_EXISTS;
            case NOT_EXISTS:
                return EXISTS;
            case SIZE:
                return NOT_SIZE;
            case NOT_SIZE:
                return SIZE;
            case WILDCARD:
                return NOT_WILDCARD;
            case NOT_WILDCARD:
                return WILDCARD;
            case HAS_VALUE:
                return NOT_HAS_VALUE;
            case NOT_HAS_VALUE:
                return HAS_VALUE;
            case MATCH:
                return NOT_MATCH;
            case NOT_MATCH:
                return MATCH;
            default:
                throw new IllegalStateException("No negation of " + this);
        }
    }

    /**
     * @return whether the condition has a {@link Filter.Condition#pattern}
     */
    public boolean isPattern()
    {
        return this == WILDCARD || this == NOT_WILDCARD;
    }

    /**
     * @return whether the condition has a {@link Filter.Condition#text}
     */
    public boolean isText()
    {
        return this == MATCH || this == NOT_MATCH;
    }

    public boolean isHasValue()
    {
        return this == HAS_VALUE || this == NOT_HAS_VALUE;
    }

    public boolean isRange()
    {
        return this == GT || this == GTE || this == LT || this == LTE;
    }
}
