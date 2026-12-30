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

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import org.junit.Test;

import org.apache.cassandra.index.json.model.IndexedPaths;
import org.apache.cassandra.index.json.model.PathTree;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Random filters are written as JSON. What the parser gives is compared with the push-down of {@code $not} and the
 * simplification as they are defined, one after the other, and must match the same documents as the filter as written.
 * Every filter has its own fixed seed, named by a failure.
 */
public class RandomFiltersTest
{
    private static final int FILTERS = 50_000;
    private static final int DEPTH = 5;
    private static final int MAX_OPERATORS = 100;

    private static final String NONCE = "00112233445566778899aabbccddeeff";
    private static final String VECTOR = "v.w";

    private static final String EVERYTHING = "{}";
    private static final String NOTHING = "{\"$or\":[]}";

    private static final String[] PATHS = { "a", "b.c", "a&.b", ".x", "d.0", "\u20ac", "a,*", "_id", VECTOR,
                                            "$vector" };
    private static final String[] SCALARS = { "0", "-1.50", "1e2", "true", "false", "\"\"", "\"x y\"",
                                              "\"\ud83d\ude00\"", "{\"$date\":7}",
                                              "{\"$objectId\":\"0123456789abcdef01234567\"}" };
    private static final String[] OTHER_LITERALS = { "null", "[]", "{}", "[1,[null]]", "{\"x\":{\"y\":[{}]}}" };
    private static final String[][] INVALID = { { "$gt", "null" }, { "$lte", "[1]" }, { "$in", "5" }, { "$all", "[]" },
                                                { "$size", "-1" }, { "$exists", "1" }, { "$nor", "1" },
                                                { "$eq", "1e400" }, { "$ne", "{\"$x\":1}" },
                                                { "$nin", "[1,\"\\ud800\"]" } };

    private static final List<Map<String, Value>> DOCUMENTS = documents();

    @Test
    public void testFiltersAreParsedAsDefined() throws Exception
    {
        Set<Filter.Kind> kinds = EnumSet.noneOf(Filter.Kind.class);
        int tooLarge = 0;
        for (int seed = 0; seed < FILTERS; seed++)
        {
            Random random = new Random(seed);
            Node written = Node.random(random, DEPTH);
            String text = "{\"filter\":" + written.text(random) + '}';
            if (written.conditions().size() > MAX_OPERATORS)
            {
                tooLarge++;
                assertInvalid(seed, text);
                continue;
            }

            Filter parsed = parse(text);
            String printed = FilterPrinter.print(parsed);
            assertThat(printed).as("seed %d", seed).isEqualTo(written.pushDown(false).simplify().normalized());
            assertThat(FilterPrinter.print(parseReplica(text))).as("seed %d", seed).isEqualTo(printed);
            // what is left is not changed by another pass
            String again = FilterPrinter.print(parse("{\"filter\":" + printed + '}'));
            assertThat(again).as("seed %d", seed).isEqualTo(printed);
            for (Map<String, Value> document : DOCUMENTS)
                assertThat(matches(parsed, document)).as("seed %d", seed).isEqualTo(written.matches(document, false));
            kinds.add(parsed.kind());
        }
        assertThat(kinds).containsExactlyInAnyOrder(Filter.Kind.values());
        assertThat(tooLarge).isPositive();
    }

    /**
     * Wherever it is, also in a part that does not change the result.
     */
    @Test
    public void testOneInvalidConditionIsFound()
    {
        int invalid = 0;
        for (int seed = 0; seed < FILTERS; seed++)
        {
            Random random = new Random(seed);
            Node filter = Node.random(random, DEPTH);
            List<Node> conditions = filter.conditions();
            if (conditions.isEmpty())
                continue;
            Node condition = conditions.get(random.nextInt(conditions.size()));
            String[] replacement = INVALID[random.nextInt(INVALID.length)];
            condition.operator = replacement[0];
            condition.operand = replacement[1];
            assertInvalid(seed, "{\"filter\":" + filter.text(random) + '}');
            invalid++;
        }
        assertThat(invalid).isGreaterThan(FILTERS / 3);
    }

    private static void assertInvalid(int seed, String text)
    {
        assertThatThrownBy(() -> parse(text)).as("seed %d", seed).isInstanceOf(InvalidExpressionException.class);
        assertThatThrownBy(() -> parseReplica(text)).as("seed %d", seed).isInstanceOf(InvalidExpressionException.class);
    }

    private static Filter parse(String text) throws InvalidExpressionException
    {
        FilterLimits limits = FilterLimits.builder().maxProperties(MAX_OPERATORS).maxObjects(1_000).build();
        return QueryExpressionParser.parseStatement(utf8(text), 100, PathTree.of(List.of(VECTOR)),
                                                    IndexedPaths.EVERYTHING, TextIndexes.NONE, limits).filter();
    }

    private static Filter parseReplica(String text) throws InvalidExpressionException
    {
        ByteBuffer value = ReplicaExpression.encode(NONCE, List.of(), utf8(text));
        return QueryExpressionParser.parseReplica(ReplicaExpression.decode(value), 100,
                                                  IndexedPaths.EVERYTHING, TextIndexes.NONE).filter();
    }

    private static ByteBuffer utf8(String text)
    {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    private static <T> T any(Random random, T[] values)
    {
        return values[random.nextInt(values.length)];
    }

    private static String literal(Random random, boolean isScalar)
    {
        return any(random, isScalar || random.nextInt(3) > 0 ? SCALARS : OTHER_LITERALS);
    }

    /**
     * Documents as the values at the paths of the filters.
     */
    private static List<Map<String, Value>> documents()
    {
        Random random = new Random(0);
        List<Map<String, Value>> documents = new ArrayList<>();
        for (int i = 0; i < 20; i++)
        {
            Map<String, Value> document = new HashMap<>();
            for (String path : PATHS)
            {
                // the first document has only a key
                if (path.equals("_id"))
                    document.put(path, new Value(any(random, SCALARS), null));
                else if (i > 0 && random.nextInt(4) > 0)
                    document.put(path, Value.random(random));
            }
            documents.add(document);
        }
        return documents;
    }

    private static boolean matches(Filter filter, Map<String, Value> document)
    {
        switch (filter.kind())
        {
            case EVERY_DOCUMENT:
                return true;
            case NOTHING:
                return false;
            case AND:
                for (Filter member : ((Filter.Group) filter).members())
                {
                    if (!matches(member, document))
                        return false;
                }
                return true;
            case OR:
                for (Filter member : ((Filter.Group) filter).members())
                {
                    if (matches(member, document))
                        return true;
                }
                return false;
            default:
                return matches((Filter.Condition) filter, document);
        }
    }

    private static boolean matches(Filter.Condition condition, Map<String, Value> document)
    {
        Value value = document.get(condition.path());
        List<String> literals = new ArrayList<>();
        condition.literals().forEach(literal -> literals.add(FilterPrinter.print(literal)));
        switch (condition.operator())
        {
            case EQ:
                return Value.matches("$eq", value, literals);
            case NE:
                return !Value.matches("$eq", value, literals);
            case GT:
                return Value.matches("$gt", value, literals);
            case GTE:
                return Value.matches("$gte", value, literals);
            case LT:
                return Value.matches("$lt", value, literals);
            case LTE:
                return Value.matches("$lte", value, literals);
            case IN:
                return Value.matches("$in", value, literals);
            case NOT_IN:
                return !Value.matches("$in", value, literals);
            case ALL:
                return Value.matches("$all", value, literals);
            case NOT_ALL:
                return !Value.matches("$all", value, literals);
            case EXISTS:
                return value != null;
            case NOT_EXISTS:
                return value == null;
            case SIZE:
                return Value.matches("$size", value, literals);
            case NOT_SIZE:
                return !Value.matches("$size", value, literals);
            default:
                throw new AssertionError(condition.operator());
        }
    }

    /**
     * A value of a document, as its JSON. The literals are chosen so that two are equal when their texts are.
     */
    private static final class Value
    {
        private final String text;
        /** Of an array; else {@code null}. */
        private final List<String> elements;

        private Value(String text, List<String> elements)
        {
            this.text = text;
            this.elements = elements;
        }

        private static Value random(Random random)
        {
            if (random.nextBoolean())
            {
                List<String> elements = new ArrayList<>();
                for (int i = random.nextInt(4); i > 0; i--)
                    elements.add(literal(random, false));
                return new Value('[' + String.join(",", elements) + ']', elements);
            }
            String text = literal(random, false);
            if (text.equals("[1,[null]]"))
                return new Value(text, List.of("1", "[null]"));
            return new Value(text, text.equals("[]") ? List.of() : null);
        }

        /**
         * @param operator one without a negation
         */
        private static boolean matches(String operator, Value value, List<String> literals)
        {
            if (value == null)
                return false;
            switch (operator)
            {
                case "$eq":
                    return value.equalTo(literals.get(0), !literals.get(0).equals("null"));
                case "$in":
                    for (String literal : literals)
                    {
                        if (value.equalTo(literal, true))
                            return true;
                    }
                    return false;
                case "$all":
                    for (String literal : literals)
                    {
                        boolean isElement = value.elements != null && value.elements.contains(literal);
                        if (!isElement && (isContainer(literal) || !value.text.equals(literal)))
                            return false;
                    }
                    return true;
                case "$size":
                    return value.elements != null && value.elements.size() == Integer.parseInt(literals.get(0));
                default:
                    return value.isInRange(operator, literals.get(0));
            }
        }

        private boolean equalTo(String literal, boolean orElement)
        {
            return text.equals(literal)
                   || (orElement && !isContainer(literal) && elements != null && elements.contains(literal));
        }

        private static boolean isContainer(String text)
        {
            return text.startsWith("[") || (text.startsWith("{") && !text.startsWith("{\"$"));
        }

        private boolean isInRange(String operator, String literal)
        {
            Comparable<Object> left = ordered(text);
            Comparable<Object> right = ordered(literal);
            if (left == null || left.getClass() != right.getClass())
                return false;
            int order = left.compareTo(right);
            switch (operator)
            {
                case "$gt":
                    return order > 0;
                case "$gte":
                    return order >= 0;
                case "$lt":
                    return order < 0;
                case "$lte":
                    return order <= 0;
                default:
                    throw new AssertionError(operator);
            }
        }

        /**
         * @return a value of a class for each type that has an order, or {@code null}
         */
        @SuppressWarnings("unchecked")
        private static Comparable<Object> ordered(String text)
        {
            Object value = null;
            if (text.startsWith("\""))
                value = text.substring(1, text.length() - 1);
            else if (text.startsWith("{\"$objectId\":"))
                value = text.substring(text.indexOf(':') + 2, text.length() - 2);
            else if (text.startsWith("{\"$date\":"))
                value = Long.valueOf(text.substring(text.indexOf(':') + 1, text.length() - 1));
            else if (text.equals("true") || text.equals("false"))
                value = Boolean.valueOf(text);
            else if (!text.equals("null") && !isContainer(text))
                value = new BigDecimal(text);
            return (Comparable<Object>) value;
        }
    }

    /**
     * A part of a filter:
     * <ul>
     * <li>one operator, with a path and an operand;
     * <li>the operators on one path: no operator, and the path;
     * <li>a filter object: no operator and no path;
     * <li>{@code $and}, {@code $or} or {@code $not}, without a path;
     * <li>a constant, with only an operand, once it is simplified.
     * </ul>
     */
    private static final class Node
    {
        private String operator;
        private final String path;
        private String operand;
        private final List<Node> members = new ArrayList<>();

        private Node(String operator, String path, String operand)
        {
            this.operator = operator;
            this.path = path;
            this.operand = operand;
        }

        private static Node random(Random random, int depth)
        {
            Node filter = new Node(null, null, null);
            Set<String> names = new HashSet<>();
            for (int i = random.nextInt(4); i > 0; i--)
            {
                boolean isLogical = depth > 0 && random.nextInt(3) > 0;
                String name = isLogical ? any(random, new String[]{ "$and", "$or", "$not" }) : any(random, PATHS);
                if (!names.add(name))
                    continue;
                Node member = isLogical ? new Node(name, null, null) : onPath(random, name);
                if (isLogical)
                {
                    for (int j = name.equals("$not") ? 1 : random.nextInt(4); j > 0; j--)
                        member.members.add(random(random, depth - 1));
                }
                filter.members.add(member);
            }
            return filter;
        }

        private static Node onPath(Random random, String path)
        {
            String[] operators = { "$exists" };
            if (path.equals("_id"))
                operators = new String[]{ "$eq", "$ne", "$gt", "$in", "$nin", "$exists" };
            else if (!path.equals(VECTOR) && !path.equals("$vector"))
                operators = new String[]{ "$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$in", "$nin", "$all", "$exists",
                                          "$size" };
            Node node = new Node(null, path, null);
            Set<String> names = new HashSet<>();
            for (int i = 1 + random.nextInt(3); i > 0; i--)
            {
                String operator = any(random, operators);
                if (names.add(operator))
                    node.members.add(new Node(operator, path, operand(random, operator, path.equals("_id"))));
            }
            return node;
        }

        private static String operand(Random random, String operator, boolean isId)
        {
            switch (operator)
            {
                case "$exists":
                    return Boolean.toString(random.nextBoolean());
                case "$size":
                    return Integer.toString(random.nextInt(3));
                case "$in":
                case "$nin":
                case "$all":
                    return '[' + String.join(",", list(random, operator.equals("$all") ? 1 : 0, isId)) + ']';
                case "$eq":
                case "$ne":
                    return literal(random, isId);
                default:
                    return any(random, SCALARS);
            }
        }

        private static List<String> list(Random random, int minimum, boolean isId)
        {
            List<String> values = new ArrayList<>();
            for (int i = random.nextInt(4) + minimum; i > 0; i--)
                values.add(literal(random, isId));
            return values;
        }

        private boolean isOperator()
        {
            return path != null && operand != null;
        }

        /**
         * @return every operator with an operand, in the order in which they are written
         */
        private List<Node> conditions()
        {
            List<Node> conditions = new ArrayList<>();
            if (isOperator())
                conditions.add(this);
            for (Node member : members)
                conditions.addAll(member.conditions());
            return conditions;
        }

        /**
         * @return the text; of what is a member of an object, its name and value
         */
        private String text(Random random)
        {
            if (isOperator())
                return '"' + operator + "\" :" + operand;

            String space = random.nextInt(4) == 0 ? " \n" : "";
            boolean isImplicit = path != null && members.size() == 1 && "$eq".equals(members.get(0).operator)
                                 && random.nextBoolean();
            if (isImplicit)
                return FilterPrinter.string(path) + ':' + space + members.get(0).operand;

            List<String> texts = new ArrayList<>();
            for (Node member : members)
                texts.add(space + member.text(random) + space);
            String list = String.join(",", texts);
            if (operator == null)
                return (path == null ? "" : FilterPrinter.string(path) + ':') + '{' + list + space + '}';
            return '"' + operator + '"' + space + ':' + (operator.equals("$not") ? list : '[' + list + ']');
        }

        /**
         * The filter as written, by the definition of each operator and of its negation.
         */
        private boolean matches(Map<String, Value> document, boolean isNegated)
        {
            if (isOperator())
                return operatorMatches(document.get(path), isNegated);
            if ("$not".equals(operator))
                return members.get(0).matches(document, !isNegated);

            boolean needsAll = "$or".equals(operator) == isNegated;
            for (Node member : members)
            {
                if (member.matches(document, isNegated) != needsAll)
                    return !needsAll;
            }
            return needsAll;
        }

        private boolean operatorMatches(Value value, boolean isNegated)
        {
            switch (operator)
            {
                case "$exists":
                    return (value != null) == (operand.equals("true") != isNegated);
                case "$ne":
                    return Value.matches("$eq", value, List.of(operand)) == isNegated;
                case "$nin":
                    return Value.matches("$in", value, listed()) == isNegated;
                case "$in":
                case "$all":
                    return Value.matches(operator, value, listed()) != isNegated;
                case "$eq":
                case "$size":
                    return Value.matches(operator, value, List.of(operand)) != isNegated;
                default:
                    // the opposite range, which does not match another type either
                    return Value.matches(isNegated ? negated(operator) : operator, value, List.of(operand));
            }
        }

        /** The values of a list: the separators that are not inside one of them. */
        private List<String> listed()
        {
            List<String> values = new ArrayList<>();
            int depth = 0;
            int start = 1;
            for (int i = 1; i < operand.length(); i++)
            {
                char c = operand.charAt(i);
                if (depth == 0 && (c == ',' || i == operand.length() - 1))
                {
                    if (i > start)
                        values.add(operand.substring(start, i));
                    start = i + 1;
                }
                else if (c == '[' || c == '{')
                    depth++;
                else if (c == ']' || c == '}')
                    depth--;
            }
            return values;
        }

        private Node pushDown(boolean isNegated)
        {
            if (isOperator())
                return new Node(isNegated ? negated(operator) : operator, path, operand);
            if ("$not".equals(operator))
                return members.get(0).pushDown(!isNegated);

            Node result = new Node("$or".equals(operator) == isNegated ? "$and" : "$or", null, null);
            for (Node member : members)
            {
                Node pushed = member.pushDown(isNegated);
                // the operators on a path are members of the filter object
                if (member.path != null && !member.isOperator())
                    result.members.addAll(pushed.members);
                else
                    result.members.add(pushed);
            }
            return result;
        }

        private static String negated(String operator)
        {
            switch (operator)
            {
                case "$eq":
                    return "$ne";
                case "$ne":
                    return "$eq";
                case "$gt":
                    return "$lte";
                case "$gte":
                    return "$lt";
                case "$lt":
                    return "$gte";
                case "$lte":
                    return "$gt";
                case "$in":
                    return "$nin";
                case "$nin":
                    return "$in";
                default:
                    return "not " + operator;
            }
        }

        /**
         * @return an operator, a group or a constant
         */
        private Node simplify()
        {
            if (isOperator())
            {
                boolean isNegated = operator.startsWith("not ");
                if (path.equals("_id") && operator.endsWith("$exists"))
                    return constant(operand.equals("true") != isNegated);
                if (operand.equals("[]") && (operator.equals("$in") || operator.equals("$nin")))
                    return constant(operator.equals("$nin"));
                return this;
            }

            String neutral = operator.equals("$and") ? EVERYTHING : NOTHING;
            Node result = new Node(operator, null, null);
            Node absorbing = null;
            for (Node member : members)
            {
                Node simplified = member.simplify();
                if (simplified.operator != null)
                    result.members.add(simplified);
                else if (!simplified.operand.equals(neutral))
                    absorbing = simplified;
            }
            if (absorbing != null)
                return absorbing;
            if (result.members.isEmpty())
                return constant(neutral.equals(EVERYTHING));
            return result.members.size() == 1 ? result.members.get(0) : result;
        }

        private static Node constant(boolean isEverything)
        {
            return new Node(null, null, isEverything ? EVERYTHING : NOTHING);
        }

        private String normalized()
        {
            if (operator == null)
                return operand;
            if (path == null)
            {
                List<String> texts = new ArrayList<>();
                for (Node member : members)
                    texts.add(member.normalized());
                return "{\"" + operator + "\":[" + String.join(",", texts) + "]}";
            }
            if (operator.equals("not $exists"))
                return new Node("$exists", path, Boolean.toString(operand.equals("false"))).normalized();
            if (operator.startsWith("not "))
                return "{\"$not\":" + new Node(operator.substring(4), path, operand).normalized() + '}';
            return '{' + FilterPrinter.string(path) + ":{\"" + operator + "\":" + operand + "}}";
        }
    }
}
