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

package org.apache.cassandra.index.json.document;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.DateValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.Numbers;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.query.IdConditions;
import org.apache.cassandra.index.json.query.IdValue;

/**
 * Which rows a filter accepts, written from the tables of the operators of the design, without the index and without
 * the matcher of the index. Recursive: the documents and the literals of the tests are small.
 */
final class FilterSemantics
{
    private FilterSemantics()
    {
    }

    /**
     * @param ids the conditions on {@code _id} of the filter: they give its keys and its bounds in the type of the key
     * @param root of the JSON of the row, {@code null} when it is not valid
     * @param key the serialized partition key
     */
    static boolean accepts(Filter filter, IdConditions ids, @Nullable ObjectValue root, ByteBuffer key)
    {
        if (root == null)
            return false;
        switch (filter.kind())
        {
            case EVERY_DOCUMENT:
                return true;
            case NOTHING:
                return false;
            case AND:
                for (Filter member : ((Filter.Group) filter).members())
                {
                    if (!accepts(member, ids, root, key))
                        return false;
                }
                return true;
            case OR:
                for (Filter member : ((Filter.Group) filter).members())
                {
                    if (accepts(member, ids, root, key))
                        return true;
                }
                return false;
            default:
                Filter.Condition condition = (Filter.Condition) filter;
                List<String> segments = condition.segments();
                if (segments.size() == 1 && segments.get(0).equals("_id"))
                    return acceptsKey(condition, ids, key);
                return accepts(condition, resolve(root, segments));
        }
    }

    /**
     * @return whether a string that a condition looks at has the first bytes of one of the condition, both of them as
     * long as a term or longer, or is as long and the pattern of the condition needs more than its first bytes, or
     * whether it looks for a value in an object that is not at one of the value paths
     */
    static boolean hasLongString(Filter filter, IdConditions ids, ObjectValue root, ByteBuffer key, int maxExactBytes,
                                 Collection<String> valuePaths)
    {
        if (filter instanceof Filter.Group)
        {
            for (Filter member : ((Filter.Group) filter).members())
            {
                if (hasLongString(member, ids, root, key, maxExactBytes, valuePaths))
                    return true;
            }
            return false;
        }
        if (!(filter instanceof Filter.Condition))
            return false;
        Filter.Condition condition = (Filter.Condition) filter;
        List<String> segments = condition.segments();
        if (segments.size() == 1 && segments.get(0).equals("_id"))
        {
            // an equality compares whole keys
            if (!isRange(condition) || ids.bound(condition).kind() != Kind.STRING)
                return false;
            IdValue value = ids.type().value(key);
            return value.kind() == Kind.STRING
                   && haveOneTerm(value.utf8(), ids.bound(condition).utf8(), maxExactBytes);
        }
        JsonValue value = resolve(root, segments);
        if (value == null)
            return false;
        if (condition.operator().isHasValue())
            return !valuePaths.contains(condition.path());
        if (condition.operator().isPattern())
        {
            boolean hasLong = false;
            for (JsonValue string : stringsAt(value))
            {
                byte[] utf8 = utf8(string);
                boolean isLong = utf8.length >= maxExactBytes;
                hasLong |= isLong;
                String start = new String(utf8, 0, Math.min(utf8.length, maxExactBytes), StandardCharsets.UTF_8);
                Pattern pattern = regex(condition.literals().get(0));
                // no pattern has the last character, so whatever comes in its place matches too
                if (pattern.matcher(start).matches() && (!isLong || pattern.matcher(start + '\uffff').matches()))
                    return false;
            }
            return hasLong;
        }
        for (JsonValue literal : condition.literals())
        {
            if (kind(literal) != Kind.STRING)
                continue;
            if (kind(value) == Kind.STRING && haveOneTerm(utf8(value), utf8(literal), maxExactBytes))
                return true;
            for (int i = 0; !isRange(condition) && value.kind() == Kind.ARRAY && i < value.size(); i++)
            {
                JsonValue element = ((ArrayValue) value).element(i);
                if (kind(element) == Kind.STRING && haveOneTerm(utf8(element), utf8(literal), maxExactBytes))
                    return true;
            }
        }
        return false;
    }

    /**
     * @return the value when it is a string, or the elements that are strings when it is an array
     */
    private static List<JsonValue> stringsAt(@Nullable JsonValue value)
    {
        List<JsonValue> strings = new ArrayList<>();
        if (value != null && kind(value) == Kind.STRING)
            strings.add(value);
        for (int i = 0; value != null && value.kind() == Kind.ARRAY && i < value.size(); i++)
        {
            JsonValue element = ((ArrayValue) value).element(i);
            if (kind(element) == Kind.STRING)
                strings.add(element);
        }
        return strings;
    }

    private static Pattern regex(JsonValue wildcard)
    {
        String text = ((TextValue) wildcard).text();
        StringBuilder regex = new StringBuilder();
        for (int i = 0; i < text.length(); i++)
        {
            char character = text.charAt(i);
            if (character == '*')
                regex.append(".*");
            else if (character == '?')
                regex.append('.');
            else
                regex.append(Pattern.quote(String.valueOf(character == '\\' ? text.charAt(++i) : character)));
        }
        return Pattern.compile(regex.toString(), Pattern.DOTALL);
    }

    private static boolean hasMatch(@Nullable JsonValue value, JsonValue wildcard)
    {
        Pattern pattern = regex(wildcard);
        for (JsonValue string : stringsAt(value))
        {
            if (pattern.matcher(((TextValue) string).text()).matches())
                return true;
        }
        return false;
    }

    private static boolean hasValue(@Nullable JsonValue value, JsonValue literal)
    {
        if (value == null || value.kind() != Kind.OBJECT)
            return false;
        for (int i = 0; i < value.size(); i++)
        {
            if (same(((ObjectValue) value).value(i), literal))
                return true;
        }
        return false;
    }

    private static boolean isRange(Filter.Condition condition)
    {
        switch (condition.operator())
        {
            case GT:
            case GTE:
            case LT:
            case LTE:
                return true;
            default:
                return false;
        }
    }

    private static boolean haveOneTerm(byte[] left, byte[] right, int maxExactBytes)
    {
        return left.length >= maxExactBytes && right.length >= maxExactBytes
               && Arrays.equals(left, 0, maxExactBytes, right, 0, maxExactBytes);
    }

    private static boolean acceptsKey(Filter.Condition condition, IdConditions ids, ByteBuffer key)
    {
        switch (condition.operator())
        {
            case EQ:
            case IN:
                return ids.keys(condition).contains(key);
            case NE:
            case NOT_IN:
                IdValue id = ids.type().value(key);
                for (Number excluded : ids.excludedNumbers(condition))
                {
                    if (id.kind() == Kind.NUMBER && id.number() != null && Numbers.compare(id.number(), excluded) == 0)
                        return false;
                }
                return !ids.keys(condition).contains(key);
            default:
                IdValue value = ids.type().value(key);
                IdValue bound = ids.bound(condition);
                if (value.kind() != bound.kind())
                    return false;
                switch (bound.kind())
                {
                    case STRING:
                        return compares(condition, Arrays.compareUnsigned(value.utf8(), bound.utf8()));
                    case NUMBER:
                        return value.number() != null
                               && compares(condition, Numbers.compare(value.number(), bound.number()));
                    case BOOLEAN:
                        return compares(condition, Boolean.compare(value.bool(), bound.bool()));
                    default:
                        return compares(condition, Long.compare(value.millis(), bound.millis()));
                }
        }
    }

    private static boolean accepts(Filter.Condition condition, @Nullable JsonValue value)
    {
        List<JsonValue> literals = condition.literals();
        switch (condition.operator())
        {
            case EQ:
                return equals(value, literals.get(0));
            case NE:
                return !equals(value, literals.get(0));
            case IN:
                return in(value, literals);
            case NOT_IN:
                return !in(value, literals);
            case ALL:
                return all(value, literals);
            case NOT_ALL:
                return !all(value, literals);
            case EXISTS:
                return value != null;
            case NOT_EXISTS:
                return value == null;
            case SIZE:
                return hasSize(value, condition.size());
            case NOT_SIZE:
                return !hasSize(value, condition.size());
            case WILDCARD:
                return hasMatch(value, literals.get(0));
            case NOT_WILDCARD:
                return !hasMatch(value, literals.get(0));
            case HAS_VALUE:
                return hasValue(value, literals.get(0));
            case NOT_HAS_VALUE:
                return !hasValue(value, literals.get(0));
            default:
                return inRange(condition, value, literals.get(0));
        }
    }

    /**
     * Segment by segment: by name in an object, by position in canonical form in an array.
     */
    @Nullable
    static JsonValue resolve(ObjectValue root, List<String> segments)
    {
        JsonValue value = root;
        for (String segment : segments)
        {
            if (value == null)
                return null;
            if (value.kind() == Kind.OBJECT)
            {
                value = ((ObjectValue) value).get(segment);
            }
            else if (value.kind() == Kind.ARRAY)
            {
                int position = position(segment);
                value = position >= 0 && position < value.size() ? ((ArrayValue) value).element(position) : null;
            }
            else
            {
                value = null;
            }
        }
        return value;
    }

    private static int position(String segment)
    {
        if (!segment.matches("0|[1-9][0-9]{0,9}"))
            return -1;
        long position = Long.parseLong(segment);
        return position <= Integer.MAX_VALUE ? (int) position : -1;
    }

    private static boolean equals(@Nullable JsonValue value, JsonValue literal)
    {
        if (value == null)
            return false;
        if (literal.kind() == Kind.NULL)
            return value.kind() == Kind.NULL;
        if (literal.isContainer())
            return same(value, literal);
        return same(value, literal) || hasElement(value, literal);
    }

    private static boolean in(@Nullable JsonValue value, List<JsonValue> literals)
    {
        if (value == null)
            return false;
        for (JsonValue literal : literals)
        {
            if (equals(value, literal) || (literal.kind() == Kind.NULL && hasElement(value, literal)))
                return true;
        }
        return false;
    }

    private static boolean all(@Nullable JsonValue value, List<JsonValue> literals)
    {
        if (value == null)
            return false;
        for (JsonValue literal : literals)
        {
            if (!hasElement(value, literal) && (literal.isContainer() || !same(value, literal)))
                return false;
        }
        return true;
    }

    private static boolean hasElement(JsonValue value, JsonValue literal)
    {
        if (value.kind() != Kind.ARRAY)
            return false;
        for (int i = 0; i < value.size(); i++)
        {
            if (same(((ArrayValue) value).element(i), literal))
                return true;
        }
        return false;
    }

    private static boolean hasSize(@Nullable JsonValue value, long size)
    {
        return value != null && value.kind() == Kind.ARRAY && value.size() == size;
    }

    private static boolean inRange(Filter.Condition condition, @Nullable JsonValue value, JsonValue bound)
    {
        if (value == null || kind(value) != kind(bound))
            return false;
        int order;
        switch (kind(bound))
        {
            case NUMBER:
                Number number = ((NumberValue) value).canonical();
                if (number == null)
                    return false;
                order = Numbers.compare(number, ((NumberValue) bound).canonical());
                break;
            case STRING:
                order = Arrays.compareUnsigned(utf8(value), utf8(bound));
                break;
            case BOOLEAN:
                order = Boolean.compare(((BooleanValue) value).value(), ((BooleanValue) bound).value());
                break;
            case DATE:
                order = Long.compare(((DateValue) value).millis(), ((DateValue) bound).millis());
                break;
            default:
                throw new IllegalArgumentException("A bound of the kind " + bound.kind());
        }
        return compares(condition, order);
    }

    private static boolean compares(Filter.Condition condition, int order)
    {
        switch (condition.operator())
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
                throw new IllegalArgumentException("Not a range: " + condition.operator());
        }
    }

    /**
     * Equality of the model: the same kind and value, an array or an object as a whole and in order. A {@code $binary}
     * and an unrepresentable number equal nothing.
     */
    private static boolean same(JsonValue left, JsonValue right)
    {
        if (kind(left) != kind(right))
            return false;
        switch (kind(left))
        {
            case NULL:
                return true;
            case BOOLEAN:
                return ((BooleanValue) left).value() == ((BooleanValue) right).value();
            case NUMBER:
            {
                Number one = ((NumberValue) left).canonical();
                Number other = ((NumberValue) right).canonical();
                return one != null && other != null && Numbers.compare(one, other) == 0;
            }
            case STRING:
                return ((TextValue) left).text().equals(((TextValue) right).text());
            case DATE:
                return ((DateValue) left).millis() == ((DateValue) right).millis();
            case ARRAY:
            {
                if (left.size() != right.size())
                    return false;
                for (int i = 0; i < left.size(); i++)
                {
                    if (!same(((ArrayValue) left).element(i), ((ArrayValue) right).element(i)))
                        return false;
                }
                return true;
            }
            case OBJECT:
            {
                if (left.size() != right.size())
                    return false;
                ObjectValue one = (ObjectValue) left;
                ObjectValue other = (ObjectValue) right;
                for (int i = 0; i < left.size(); i++)
                {
                    if (!one.name(i).equals(other.name(i)) || !same(one.value(i), other.value(i)))
                        return false;
                }
                return true;
            }
            default:
                return false;
        }
    }

    /**
     * A {@code $uuid} and an {@code $objectId} are the string of their text.
     */
    private static Kind kind(JsonValue value)
    {
        return value.kind() == Kind.UUID || value.kind() == Kind.OBJECT_ID ? Kind.STRING : value.kind();
    }

    private static byte[] utf8(JsonValue value)
    {
        return ((TextValue) value).text().getBytes(StandardCharsets.UTF_8);
    }
}
