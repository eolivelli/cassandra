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

package org.apache.cassandra.index.json.matcher;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.index.json.engine.WildcardPattern;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.query.Operator;

/**
 * An operator on the value at a path of a document, {@code _id} excepted.
 */
final class PathCondition
{
    /** The elements of an array that are compared between two questions to the caller whether to stop, minus one. */
    private static final int ELEMENTS_BETWEEN_CHECKS_MASK = 1023;

    private final String[] segments;
    /** The array position that each segment addresses, or -1. */
    private final int[] positions;
    private final Operator operator;
    /** Sorted, each once. */
    private final JsonValue[] literals;
    private final boolean hasScalar;
    private final long size;
    /** {@code null} for an operator without a pattern. */
    @Nullable
    private final WildcardPattern pattern;

    PathCondition(Filter.Condition condition)
    {
        segments = condition.segments().toArray(new String[0]);
        positions = new int[segments.length];
        for (int i = 0; i < segments.length; i++)
            positions[i] = EscapedPaths.arrayPosition(segments[i]);
        operator = condition.operator();
        literals = sortedOnce(condition.literals());
        boolean hasScalar = false;
        for (JsonValue literal : literals)
            hasScalar |= !literal.isContainer();
        this.hasScalar = hasScalar;
        size = operator == Operator.SIZE || operator == Operator.NOT_SIZE ? condition.size() : -1;
        pattern = operator.isPattern() ? condition.pattern() : null;
    }

    private static JsonValue[] sortedOnce(List<JsonValue> literals)
    {
        List<JsonValue> sorted = new ArrayList<>(literals);
        sorted.sort(ValueOrder::compare);
        List<JsonValue> once = new ArrayList<>(sorted.size());
        for (JsonValue literal : sorted)
        {
            if (once.isEmpty() || ValueOrder.compare(once.get(once.size() - 1), literal) != 0)
                once.add(literal);
        }
        return once.toArray(new JsonValue[0]);
    }

    /**
     * @param stopped asked every {@link #ELEMENTS_BETWEEN_CHECKS_MASK} + 1 elements of an array that is searched, and
     * during the comparison of long strings with a pattern
     * @throws OperationStoppedException if it said so
     */
    boolean matches(ObjectValue document, BooleanSupplier stopped)
    {
        JsonValue value = resolve(document);
        switch (operator)
        {
            case EQ:
                return isEqual(value, stopped);
            case NE:
                return !isEqual(value, stopped);
            case GT:
            case GTE:
            case LT:
            case LTE:
                return isInRange(value);
            case IN:
                return isIn(value, stopped);
            case NOT_IN:
                return !isIn(value, stopped);
            case ALL:
                return hasAll(value, stopped);
            case NOT_ALL:
                return !hasAll(value, stopped);
            case EXISTS:
                return value != null;
            case NOT_EXISTS:
                return value == null;
            case SIZE:
                return hasSize(value);
            case NOT_SIZE:
                return !hasSize(value);
            case WILDCARD:
                return hasMatch(value, stopped);
            case NOT_WILDCARD:
                return !hasMatch(value, stopped);
            case HAS_VALUE:
                return hasValue(value, stopped);
            case NOT_HAS_VALUE:
                return !hasValue(value, stopped);
            default:
                throw new IllegalStateException("Unknown operator " + operator);
        }
    }

    /**
     * @return the value at the path, or {@code null} when it is missing
     */
    @Nullable
    private JsonValue resolve(ObjectValue document)
    {
        JsonValue value = document;
        for (int i = 0; i < segments.length && value != null; i++)
        {
            if (value.kind() == JsonValue.Kind.OBJECT)
                value = ((ObjectValue) value).get(segments[i]);
            else if (value.kind() == JsonValue.Kind.ARRAY && positions[i] >= 0 && positions[i] < value.size())
                value = ((ArrayValue) value).element(positions[i]);
            else
                value = null;
        }
        return value;
    }

    /**
     * A null, an array or an object is compared with the whole value only.
     */
    private boolean isEqual(@Nullable JsonValue value, BooleanSupplier stopped)
    {
        if (value == null)
            return false;
        JsonValue literal = literals[0];
        if (ValueOrder.compare(value, literal) == 0)
            return true;
        return literal.kind() != JsonValue.Kind.NULL && hasScalarElement(value, stopped);
    }

    private boolean isIn(@Nullable JsonValue value, BooleanSupplier stopped)
    {
        return value != null && (find(value) >= 0 || hasScalarElement(value, stopped));
    }

    /**
     * @return whether the value is an array and one of its elements is equal to a scalar literal, null included
     */
    private boolean hasScalarElement(JsonValue value, BooleanSupplier stopped)
    {
        if (!hasScalar || value.kind() != JsonValue.Kind.ARRAY)
            return false;
        ArrayValue array = (ArrayValue) value;
        for (int i = 0; i < array.size(); i++)
        {
            checkStopped(i, stopped);
            JsonValue element = array.element(i);
            if (!element.isContainer() && find(element) >= 0)
                return true;
        }
        return false;
    }

    private boolean hasAll(@Nullable JsonValue value, BooleanSupplier stopped)
    {
        if (value == null)
            return false;
        if (value.kind() != JsonValue.Kind.ARRAY)
            return literals.length == 1 && !value.isContainer() && find(value) >= 0;

        ArrayValue array = (ArrayValue) value;
        if (array.size() < literals.length)
            return false;
        boolean[] found = new boolean[literals.length];
        int missing = literals.length;
        for (int i = 0; i < array.size() && missing > 0; i++)
        {
            checkStopped(i, stopped);
            int position = find(array.element(i));
            if (position >= 0 && !found[position])
            {
                found[position] = true;
                missing--;
            }
        }
        return missing == 0;
    }

    private boolean hasValue(@Nullable JsonValue value, BooleanSupplier stopped)
    {
        if (value == null || value.kind() != JsonValue.Kind.OBJECT)
            return false;
        ObjectValue object = (ObjectValue) value;
        for (int i = 0; i < object.size(); i++)
        {
            checkStopped(i, stopped);
            if (find(object.value(i)) >= 0)
                return true;
        }
        return false;
    }

    /**
     * @return whether the value is a string that the pattern matches, or an array with such a string
     */
    private boolean hasMatch(@Nullable JsonValue value, BooleanSupplier stopped)
    {
        if (value == null)
            return false;
        WildcardPattern.Steps steps = new WildcardPattern.Steps(stopped);
        if (value.kind() != JsonValue.Kind.ARRAY)
            return isMatch(value, steps);
        ArrayValue array = (ArrayValue) value;
        for (int i = 0; i < array.size(); i++)
        {
            checkStopped(i, stopped);
            if (isMatch(array.element(i), steps))
                return true;
        }
        return false;
    }

    private boolean isMatch(JsonValue value, WildcardPattern.Steps steps)
    {
        switch (value.kind())
        {
            case STRING:
            case UUID:
            case OBJECT_ID:
                byte[] string = ((TextValue) value).text().getBytes(StandardCharsets.UTF_8);
                return pattern.matches(string, 0, string.length, steps);
            default:
                return false;
        }
    }

    private static void checkStopped(int element, BooleanSupplier stopped)
    {
        if ((element & ELEMENTS_BETWEEN_CHECKS_MASK) == ELEMENTS_BETWEEN_CHECKS_MASK && stopped.getAsBoolean())
            throw new OperationStoppedException();
    }

    /**
     * @return the position of the literal that is equal to the value, or -1
     */
    private int find(JsonValue value)
    {
        int low = 0;
        int high = literals.length - 1;
        while (low <= high)
        {
            int middle = (low + high) >>> 1;
            int order = ValueOrder.compare(literals[middle], value);
            if (order == 0)
                return middle;
            if (order < 0)
                low = middle + 1;
            else
                high = middle - 1;
        }
        return -1;
    }

    private boolean isInRange(@Nullable JsonValue value)
    {
        JsonValue bound = literals[0];
        if (value == null || !ValueOrder.haveSameType(value, bound))
            return false;
        if (value.kind() == JsonValue.Kind.NUMBER && ((NumberValue) value).canonical() == null)
            return false;
        return accepts(operator, ValueOrder.compare(value, bound));
    }

    /**
     * @param order the result of the comparison of a value with the bound of the range
     */
    static boolean accepts(Operator range, int order)
    {
        switch (range)
        {
            case GT:
                return order > 0;
            case GTE:
                return order >= 0;
            case LT:
                return order < 0;
            case LTE:
                return order <= 0;
            default:
                throw new IllegalArgumentException("Not a range: " + range);
        }
    }

    private boolean hasSize(@Nullable JsonValue value)
    {
        return value != null && value.kind() == JsonValue.Kind.ARRAY && value.size() == size;
    }
}
