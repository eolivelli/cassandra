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

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.IndexedPaths;
import org.apache.cassandra.index.json.model.InvalidJsonException;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.ParsedDocument;
import org.apache.cassandra.index.json.model.PathTree;
import org.apache.cassandra.index.json.model.SpecialNames;
import org.apache.cassandra.index.json.model.ValuePath;

/**
 * The parser of the expression of a query. Every part is checked, also one that does not change the result. In the same
 * pass every {@code $not} is pushed down to the operators and the constants are simplified away.
 * <p>
 * Time and memory are proportional to the text, which has at most {@link ReplicaExpression#MAX_BYTES}. Nothing is
 * recursive: a filter as it is written can have up to 1,000 levels, too many for the stack of a thread of the node.
 */
public final class QueryExpressionParser
{
    private static final int VERSION = 1;

    private static final String MAX_COUNT = "max_count";

    private static final String AND = "$and";
    private static final String OR = "$or";
    private static final String NOT = "$not";

    private static final Map<String, Operator> OPERATORS = Map.ofEntries(Map.entry("$eq", Operator.EQ),
                                                                         Map.entry("$ne", Operator.NE),
                                                                         Map.entry("$gt", Operator.GT),
                                                                         Map.entry("$gte", Operator.GTE),
                                                                         Map.entry("$lt", Operator.LT),
                                                                         Map.entry("$lte", Operator.LTE),
                                                                         Map.entry("$in", Operator.IN),
                                                                         Map.entry("$nin", Operator.NOT_IN),
                                                                         Map.entry("$all", Operator.ALL),
                                                                         Map.entry("$exists", Operator.EXISTS),
                                                                         Map.entry("$size", Operator.SIZE),
                                                                         Map.entry("$wildcard", Operator.WILDCARD),
                                                                         Map.entry("$hasValue", Operator.HAS_VALUE));
    /** Its key is a list of paths and not one path. */
    private static final String MATCH = "$match";

    /** The keys of the features that are not implemented yet. */
    private static final Map<String, String> UNSUPPORTED_KEYS = Map.of("strict", "strict reads",
                                                                       "degraded", "degraded reads",
                                                                       "route", "routing of sorted queries",
                                                                       "rerank_factor", "vector search",
                                                                       "aggs", "aggregations",
                                                                       "verify", "verified aggregations",
                                                                       "consistency", "a consistency level");

    private final int maxNumberLength;
    private final PathTree vectorPaths;
    private final IndexedPaths indexedPaths;
    private final TextIndexes textIndexes;
    private final FilterLimits limits;
    private int properties;
    private int objects;
    private int patterns;
    @Nullable
    private ValuePath idPath;
    private final List<Filter.Condition> idConditions = new ArrayList<>();
    private final List<ValuePath> idConditionPaths = new ArrayList<>();
    /** The nonces of those that a condition names. */
    private final Set<String> usedTextIndexes = new HashSet<>();

    private QueryExpressionParser(int maxNumberLength,
                                  PathTree vectorPaths,
                                  IndexedPaths indexedPaths,
                                  TextIndexes textIndexes,
                                  FilterLimits limits)
    {
        this.maxNumberLength = maxNumberLength;
        this.vectorPaths = vectorPaths;
        this.indexedPaths = indexedPaths;
        this.textIndexes = textIndexes;
        this.limits = limits;
    }

    /**
     * Parses the expression of a statement.
     *
     * @param text as the client wrote it; its position is not changed
     * @param maxNumberLength the characters above which a number is unrepresentable
     * @param vectorPaths the paths of all the vector indexes of the table
     * @param indexedPaths the paths that the document index has: the expression can name no other
     * @param textIndexes the path indexes with an analyzer of the table
     */
    public static QueryExpression parseStatement(ByteBuffer text,
                                                 int maxNumberLength,
                                                 PathTree vectorPaths,
                                                 IndexedPaths indexedPaths,
                                                 TextIndexes textIndexes,
                                                 FilterLimits limits) throws InvalidExpressionException
    {
        ReplicaExpression.checkSize(ReplicaExpression.MIN_PREFIX_BYTES, text);
        if (ReplicaExpression.isEncoded(text))
            throw new InvalidExpressionException("The expression starts with the identity of an index, which only a " +
                                                 "node can add: it must be a JSON object");
        return new QueryExpressionParser(maxNumberLength, vectorPaths, indexedPaths, textIndexes, limits).parse(text);
    }

    /**
     * Parses an expression that a coordinator sent. What depends on the settings or on the other indexes of the table
     * is not checked, since the coordinator has done it: only the maxima of the limits on the filter and on the text
     * of the sort apply, and the path of a vector index is an ordinary path, whose documents the matcher tests.
     * <p>
     * To be called once the nonces of the expression are those of the indexes of this node, which then have the same
     * frozen options as on the coordinator.
     *
     * @throws InvalidExpressionException if the coordinator accepts what this node does not know. The node cannot
     * answer the query, but another one may
     */
    public static QueryExpression parseReplica(ReplicaExpression expression,
                                               int maxNumberLength,
                                               IndexedPaths indexedPaths,
                                               TextIndexes textIndexes) throws InvalidExpressionException
    {
        return new QueryExpressionParser(maxNumberLength, PathTree.EMPTY, indexedPaths, textIndexes,
                                         FilterLimits.MAXIMA).parse(expression.text());
    }

    private QueryExpression parse(ByteBuffer text) throws InvalidExpressionException
    {
        ParsedDocument document;
        try
        {
            document = DocumentParser.parseExpression(text, maxNumberLength);
        }
        catch (InvalidJsonException e)
        {
            throw new InvalidExpressionException(e.getMessage());
        }
        if (document.duplicateMember() != null)
            throw InvalidExpressionException.at(document.duplicateMember(), "Duplicate member name");
        if (document.loneSurrogate() != null)
            throw InvalidExpressionException.at(document.loneSurrogate(), "String with a lone surrogate");

        ObjectValue root = document.root();
        // before the other keys, which depend on it
        checkVersion(root.get("v"));

        Filter filter = Filter.EVERY_DOCUMENT;
        boolean waitsForRefresh = false;
        List<Sort.Key> sortKeys = List.of();
        Long maxCount = null;
        for (int i = 0; i < root.size(); i++)
        {
            String key = root.name(i);
            JsonValue value = root.value(i);
            ValuePath path = ValuePath.ROOT.member(key);
            switch (key)
            {
                case "v":
                    break;
                case "filter":
                    filter = parseFilter(value, path);
                    break;
                case "refresh":
                    if (value.kind() != Kind.STRING || !((TextValue) value).text().equals("wait_for"))
                        throw InvalidExpressionException.at(path, "The only value is \"wait_for\"");
                    waitsForRefresh = true;
                    break;
                case Sort.SORT:
                    sortKeys = parseSort(value, path);
                    break;
                case MAX_COUNT:
                    maxCount = integerValue(value, path);
                    if (maxCount < 1 || maxCount > Integer.MAX_VALUE)
                        throw InvalidExpressionException.at(path, "Not an integer from 1 to " + Integer.MAX_VALUE);
                    break;
                // they depend on the sort
                case Sort.AFTER:
                case Sort.SKIP:
                    break;
                default:
                    if (UNSUPPORTED_KEYS.containsKey(key))
                        throw unsupported(UNSUPPORTED_KEYS.get(key), path);
                    throw InvalidExpressionException.at(path, "Unknown key");
            }
        }
        if (maxCount != null && !sortKeys.isEmpty())
            throw InvalidExpressionException.at(ValuePath.ROOT.member(MAX_COUNT), "Not accepted with a sort");
        return new QueryExpression(filter, waitsForRefresh, idPath, idConditions, idConditionPaths, maxNumberLength,
                                   indexedPaths, usedTextIndexes,
                                   parsePage(sortKeys, root.get(Sort.AFTER), root.get(Sort.SKIP)), maxCount);
    }

    /**
     * @return the keys of the sort, none when it is empty
     */
    private List<Sort.Key> parseSort(JsonValue sort, ValuePath path) throws InvalidExpressionException
    {
        if (sort.kind() != Kind.OBJECT && sort.kind() != Kind.ARRAY)
            throw InvalidExpressionException.at(path, "Not an object or an array with paths to sort by");
        List<Sort.Key> keys = new ArrayList<>(sort.size());
        Set<String> paths = new HashSet<>();
        for (int i = 0; i < sort.size(); i++)
        {
            ObjectValue object;
            int member = i;
            ValuePath position = path;
            if (sort.kind() == Kind.OBJECT)
            {
                object = (ObjectValue) sort;
            }
            else
            {
                JsonValue element = ((ArrayValue) sort).element(i);
                position = path.element(i);
                if (element.kind() != Kind.OBJECT || element.size() != 1)
                    throw InvalidExpressionException.at(position, "Not an object with one path to sort by");
                object = (ObjectValue) element;
                member = 0;
            }
            String name = object.name(member);
            Sort.Key key = parseSortKey(name, object.value(member), position.member(name));
            if (!paths.add(key.path))
                throw InvalidExpressionException.at(key.position, "The sort has this path twice");
            keys.add(key);
            if (keys.size() > 1 && (key.text != null || keys.get(0).text != null))
                throw InvalidExpressionException.at(key.position, "A sort by the score of a text has no other key");
        }
        return keys;
    }

    private Sort.Key parseSortKey(String name, JsonValue value, ValuePath position) throws InvalidExpressionException
    {
        if (value.kind() == Kind.STRING)
            return parseTextSort(name, ((TextValue) value).text(), position);
        Field field = parseField(name, position);
        if (value.kind() == Kind.ARRAY || value.kind() == Kind.BINARY)
            throw unsupported("vector search", position);
        Number direction = value.kind() == Kind.NUMBER ? ((NumberValue) value).canonical() : null;
        if (!Long.valueOf(1).equals(direction) && !Long.valueOf(-1).equals(direction))
            throw InvalidExpressionException.at(position, "The order of a sort path is 1 or -1, or a text for a path " +
                                                          "index with an analyzer");
        return new Sort.Key(field.path, field.isId, (Long) direction < 0, position);
    }

    /**
     * @param paths a list, as an index with an analyzer declares it
     */
    private Sort.Key parseTextSort(String paths, String text, ValuePath position) throws InvalidExpressionException
    {
        TextQuery query;
        try
        {
            TextIndexes.Target target = textIndexes.find(paths);
            if (target.path != TextIndex.EVERY_PATH)
                throw new IllegalArgumentException("The score is that of a whole path index, " +
                                                   target.index.quotedPaths() + ", not of one of its paths");
            query = TextQuery.of(target, text, limits.maxSortWords, "search_max_sort_words");
        }
        catch (IllegalArgumentException e)
        {
            throw InvalidExpressionException.at(position, e.getMessage());
        }
        usedTextIndexes.add(query.index().nonce());
        return new Sort.Key(paths, query, position);
    }

    /**
     * @return the sort with where its page starts, or {@code null} when there is none
     */
    @Nullable
    private static Sort parsePage(List<Sort.Key> keys, @Nullable JsonValue after, @Nullable JsonValue skip)
    throws InvalidExpressionException
    {
        ValuePath afterPath = ValuePath.ROOT.member(Sort.AFTER);
        ValuePath skipPath = ValuePath.ROOT.member(Sort.SKIP);
        long skipped = skip == null ? 0 : integerValue(skip, skipPath);
        if (after != null && after.kind() != Kind.ARRAY)
            throw InvalidExpressionException.at(afterPath, "Not an array with a position in the sort");
        if (keys.isEmpty())
        {
            if (after != null || skip != null)
                throw InvalidExpressionException.at(after != null ? afterPath : skipPath,
                                                    "Accepted only with a sort by paths");
            return null;
        }
        if (keys.get(0).text != null && (after != null || skip != null))
            throw InvalidExpressionException.at(after != null ? afterPath : skipPath,
                                                "Not accepted with a sort by the score of a text, which has one page");
        if (after != null && skip != null)
            throw InvalidExpressionException.at(skipPath, "Not accepted together with " + Sort.AFTER);
        if (after != null && after.size() != keys.size() + 1)
            throw InvalidExpressionException.at(afterPath, "Array of " + after.size() + " values: a value for each " +
                                                           "of the " + keys.size() + " sort paths and the partition " +
                                                           "key are expected");
        return new Sort(keys, skipped, (ArrayValue) after);
    }

    private static void checkVersion(@Nullable JsonValue version) throws InvalidExpressionException
    {
        if (version == null)
            return;
        ValuePath path = ValuePath.ROOT.member("v");
        if (integerValue(version, path) != VERSION)
            throw InvalidExpressionException.at(path, "Unknown version, the only one is " + VERSION);
    }

    private static InvalidExpressionException unsupported(String feature, ValuePath path)
    {
        return InvalidExpressionException.at(path, "This release does not support " + feature);
    }

    private static boolean booleanValue(JsonValue value, ValuePath path) throws InvalidExpressionException
    {
        if (value.kind() != Kind.BOOLEAN)
            throw InvalidExpressionException.at(path, "Not a boolean");
        return ((BooleanValue) value).value();
    }

    private static long integerValue(JsonValue value, ValuePath path) throws InvalidExpressionException
    {
        Number number = value.kind() == Kind.NUMBER ? ((NumberValue) value).canonical() : null;
        if (!(number instanceof Long) || (Long) number < 0)
            throw InvalidExpressionException.at(path, "Not an integer of 0 or more");
        return (Long) number;
    }

    private Filter parseFilter(JsonValue filter, ValuePath path) throws InvalidExpressionException
    {
        Level level = openObject(null, filter, path, 0, false);
        while (true)
        {
            if (level.next == level.source.size())
            {
                Filter result = level.result();
                if (level.parent == null)
                    return result;
                level = level.parent;
                level.add(result);
                continue;
            }

            int position = level.next++;
            if (level.source.kind() == Kind.ARRAY)
            {
                JsonValue member = ((ArrayValue) level.source).element(position);
                level = openObject(level, member, level.path.element(position), level.depth, level.isNegated);
                continue;
            }

            String name = ((ObjectValue) level.source).name(position);
            JsonValue value = ((ObjectValue) level.source).value(position);
            ValuePath memberPath = level.path.member(name);
            switch (name)
            {
                case AND:
                case OR:
                    checkDepth(level, memberPath);
                    if (value.kind() != Kind.ARRAY)
                        throw InvalidExpressionException.at(memberPath, "Not an array of filters");
                    level = new Level(level, value, memberPath, level.depth + 1, level.isNegated,
                                      name.equals(AND) != level.isNegated);
                    break;
                case NOT:
                    checkDepth(level, memberPath);
                    level = openObject(level, value, memberPath, level.depth + 1, !level.isNegated);
                    break;
                default:
                    parseConditions(level, name, value, memberPath);
            }
        }
    }

    private void checkDepth(Level level, ValuePath path) throws InvalidExpressionException
    {
        if (level.depth == limits.maxDepth)
            throw InvalidExpressionException.at(path, "More than " + limits.maxDepth + " nested $and, $or and $not");
    }

    /**
     * All the members of a filter object must hold, so one of them is enough when it is negated.
     */
    private Level openObject(@Nullable Level parent, JsonValue filter, ValuePath path, int depth, boolean isNegated)
    throws InvalidExpressionException
    {
        if (filter.kind() != Kind.OBJECT)
            throw InvalidExpressionException.at(path, "Not an object with conditions");
        objects++;
        if (objects > limits.maxObjects)
            throw InvalidExpressionException.at(path, "More than " + limits.maxObjects + " filter objects");
        return new Level(parent, filter, path, depth, isNegated, !isNegated);
    }

    /**
     * @param name the path of the field, or an unknown operator
     * @param position of the operand in the expression
     */
    private void parseConditions(Level level, String name, JsonValue operand, ValuePath position)
    throws InvalidExpressionException
    {
        if (!hasOperators(operand))
        {
            Field field = parseField(name, position);
            level.add(parseOperator(field, Operator.EQ, operand, position, level.isNegated));
            return;
        }

        ObjectValue operators = (ObjectValue) operand;
        // before the name is read as one path
        if (operators.get(MATCH) != null)
        {
            ValuePath matchPosition = position.member(MATCH);
            if (operators.size() > 1)
                throw InvalidExpressionException.at(matchPosition, "Not accepted beside another operator: write an " +
                                                                   "$and of two conditions");
            level.add(parseMatch(name, operators.get(MATCH), matchPosition, level.isNegated));
            return;
        }
        for (int i = 0; i < operators.size(); i++)
        {
            String operator = operators.name(i);
            if (!OPERATORS.containsKey(operator))
                throw InvalidExpressionException.at(position.member(operator), "Unknown operator");
        }

        Field field = parseField(name, position);
        for (int i = 0; i < operators.size(); i++)
        {
            String operator = operators.name(i);
            level.add(parseOperator(field, OPERATORS.get(operator), operators.value(i), position.member(operator),
                                    level.isNegated));
        }
    }

    /**
     * An object with a name that starts with $ has only operators, unless it is written for an extended value: a valid
     * one is not an object.
     */
    private static boolean hasOperators(JsonValue operand)
    {
        if (operand.kind() != Kind.OBJECT)
            return false;
        ObjectValue object = (ObjectValue) operand;
        if (object.size() == 1 && SpecialNames.isExtendedValue(object.name(0)))
            return false;
        for (int i = 0; i < object.size(); i++)
        {
            if (object.name(i).startsWith("$"))
                return true;
        }
        return false;
    }

    private Field parseField(String name, ValuePath position) throws InvalidExpressionException
    {
        if (name.isEmpty())
            throw InvalidExpressionException.at(position, "Empty path");
        List<String> segments;
        try
        {
            segments = EscapedPaths.split(name);
        }
        catch (IllegalArgumentException e)
        {
            throw InvalidExpressionException.at(position, "An ampersand must be followed by a dot or an ampersand");
        }

        String first = segments.get(0);
        boolean isId = first.equals(SpecialNames.ID);
        boolean isReserved = SpecialNames.isReservedField(first);
        for (int i = isReserved ? 1 : 0; i < segments.size(); i++)
        {
            if (segments.get(i).startsWith("$"))
                throw InvalidExpressionException.at(position, "Unknown operator, or path segment that starts with $");
        }
        boolean isVector = false;
        PathTree node = vectorPaths;
        for (int i = 0; i < segments.size() && node != null && !isVector; i++)
        {
            node = node.child(segments.get(i));
            if (node != null && node.isPath())
            {
                isVector = true;
                if (i < segments.size() - 1)
                    throw InvalidExpressionException.at(position, "Path inside the value of a vector index");
            }
        }
        if (segments.size() > 1 && (isId || isReserved))
            throw InvalidExpressionException.at(position, "Path below " + first);
        if (isId && idPath == null)
            idPath = position;
        List<IndexedPaths> indexed = indexedPaths.find(segments);
        if (indexed.isEmpty())
            throw InvalidExpressionException.at(position, "Path that is not indexed");
        return new Field(name, segments, indexed, isId, isReserved || isVector);
    }

    private Filter parseExists(Field field, JsonValue value, ValuePath position, boolean isNegated)
    throws InvalidExpressionException
    {
        boolean exists = booleanValue(value, position) != isNegated;
        if (field.isId)
            return exists ? Filter.EVERY_DOCUMENT : Filter.NOTHING;
        return new Filter.Condition(field.path, field.segments, exists ? Operator.EXISTS : Operator.NOT_EXISTS,
                                    Collections.emptyList());
    }

    private Filter parseOperator(Field field, Operator operator, JsonValue value, ValuePath position, boolean isNegated)
    throws InvalidExpressionException
    {
        countProperty(position);
        if (operator == Operator.EXISTS)
            return parseExists(field, value, position, isNegated);
        if (field.hasOnlyExistence)
            throw InvalidExpressionException.at(position, "Only $exists is accepted on this path");
        if (operator == Operator.WILDCARD)
            return parseWildcard(field, value, position, isNegated);

        List<JsonValue> literals;
        switch (operator)
        {
            case IN:
            case NOT_IN:
            case ALL:
                literals = parseList(field, value, position);
                break;
            case SIZE:
                integerValue(value, position);
                literals = Collections.singletonList(value);
                break;
            default:
                checkLiteral(field, value, position);
                if (operator.isRange() && !isOrdered(value))
                    throw InvalidExpressionException.at(position, "Not a value with an order");
                literals = Collections.singletonList(value);
        }
        if (operator == Operator.ALL && literals.isEmpty())
            throw InvalidExpressionException.at(position, "Empty list");
        if (field.isId && (operator == Operator.ALL || operator == Operator.SIZE || operator == Operator.HAS_VALUE))
            throw InvalidExpressionException.at(position, "The operator is not accepted on " + SpecialNames.ID);

        Operator result = isNegated ? operator.negation() : operator;
        if (literals.isEmpty())
            return result == Operator.IN ? Filter.NOTHING : Filter.EVERY_DOCUMENT;
        Filter.Condition condition = new Filter.Condition(field.path, field.segments, result, literals);
        if (field.isId)
        {
            idConditions.add(condition);
            idConditionPaths.add(position);
        }
        return condition;
    }

    /**
     * A pattern without a wildcard is the equality with a string.
     */
    private Filter parseWildcard(Field field, JsonValue value, ValuePath position, boolean isNegated)
    throws InvalidExpressionException
    {
        if (field.isId)
            throw InvalidExpressionException.at(position, "The operator is not accepted on " + SpecialNames.ID);
        if (value.kind() != Kind.STRING)
            throw InvalidExpressionException.at(position, "Not a string with a pattern");
        String text = ((TextValue) value).text();
        int bytes = text.getBytes(StandardCharsets.UTF_8).length;
        if (bytes > limits.maxPatternBytes)
            throw InvalidExpressionException.at(position, "Pattern of " + bytes + " bytes, more than " +
                                                          limits.maxPatternBytes);
        patterns++;
        if (patterns > limits.maxPatterns)
            throw InvalidExpressionException.at(position, "More than " + limits.maxPatterns + " patterns");
        WildcardOperand operand;
        try
        {
            operand = WildcardOperand.parse(text);
        }
        catch (IllegalArgumentException e)
        {
            throw InvalidExpressionException.at(position, e.getMessage());
        }
        if (operand.pattern == null)
            return new Filter.Condition(field.path, field.segments, isNegated ? Operator.NE : Operator.EQ,
                                        Collections.singletonList(JsonValue.string(operand.literal)));
        return new Filter.Condition(field.path, field.segments,
                                    isNegated ? Operator.NOT_WILDCARD : Operator.WILDCARD, value,
                                    operand.pattern);
    }

    /**
     * @param paths a list, as an index with an analyzer declares it
     */
    private Filter parseMatch(String paths, JsonValue value, ValuePath position, boolean isNegated)
    throws InvalidExpressionException
    {
        countProperty(position);
        if (value.kind() != Kind.STRING)
            throw InvalidExpressionException.at(position, "Not a string with the words to search");
        TextQuery text;
        try
        {
            text = TextQuery.of(textIndexes.find(paths), ((TextValue) value).text(), TextQuery.MAX_TOKENS, null);
        }
        catch (IllegalArgumentException e)
        {
            throw InvalidExpressionException.at(position, e.getMessage());
        }
        usedTextIndexes.add(text.index().nonce());
        return new Filter.Condition(paths, isNegated ? Operator.NOT_MATCH : Operator.MATCH, value, text);
    }

    private void countProperty(ValuePath position) throws InvalidExpressionException
    {
        properties++;
        if (properties > limits.maxProperties)
            throw InvalidExpressionException.at(position, "More than " + limits.maxProperties + " operators");
    }

    private List<JsonValue> parseList(Field field, JsonValue list, ValuePath position) throws InvalidExpressionException
    {
        if (list.kind() != Kind.ARRAY)
            throw InvalidExpressionException.at(position, "Not an array of values");
        if (list.size() > limits.maxInValues)
            throw InvalidExpressionException.at(position, "List of " + list.size() + " values, more than " +
                                                          limits.maxInValues);
        List<JsonValue> literals = new ArrayList<>(list.size());
        for (int i = 0; i < list.size(); i++)
        {
            JsonValue literal = ((ArrayValue) list).element(i);
            checkLiteral(field, literal, position.element(i));
            literals.add(literal);
        }
        return literals;
    }

    private static boolean isOrdered(JsonValue value)
    {
        return value.kind() != Kind.NULL && !value.isContainer();
    }

    private void checkLiteral(Field field, JsonValue literal, ValuePath position) throws InvalidExpressionException
    {
        if (field.isId && literal.kind() == Kind.NULL)
            throw InvalidExpressionException.at(position, "null is not accepted on " + SpecialNames.ID);
        checkScalar(literal, position);
        if (!literal.isContainer())
            return;

        Deque<JsonValue> containers = new ArrayDeque<>();
        Deque<ValuePath> positions = new ArrayDeque<>();
        Deque<List<IndexedPaths>> indexed = new ArrayDeque<>();
        containers.add(literal);
        positions.add(position);
        indexed.add(field.indexed);
        while (!containers.isEmpty())
        {
            JsonValue container = containers.poll();
            ValuePath containerPosition = positions.poll();
            List<IndexedPaths> containerIndexed = indexed.poll();
            boolean isArray = container.kind() == Kind.ARRAY;
            for (int i = 0; i < container.size(); i++)
            {
                JsonValue value;
                ValuePath valuePosition;
                List<IndexedPaths> valueIndexed = containerIndexed;
                if (isArray)
                {
                    value = ((ArrayValue) container).element(i);
                    valuePosition = containerPosition.element(i);
                }
                else
                {
                    ObjectValue object = (ObjectValue) container;
                    value = object.value(i);
                    valuePosition = containerPosition.member(object.name(i));
                    checkName(object, object.name(i), valuePosition);
                    valueIndexed = IndexedPaths.member(containerIndexed, object.name(i));
                    // the index would compare the documents without it, and find nothing
                    if (valueIndexed.isEmpty())
                        throw InvalidExpressionException.at(valuePosition, "Member that is not indexed");
                }
                checkScalar(value, valuePosition);
                if (value.isContainer())
                {
                    containers.add(value);
                    positions.add(valuePosition);
                    indexed.add(valueIndexed);
                }
            }
        }
    }

    private static void checkName(ObjectValue object, String name, ValuePath position)
    throws InvalidExpressionException
    {
        if (!name.startsWith("$"))
            return;
        if (object.size() == 1 && SpecialNames.isExtendedValue(name))
            throw InvalidExpressionException.at(position, "Invalid value");
        throw InvalidExpressionException.at(position, "Member name that starts with $ in a value");
    }

    private void checkScalar(JsonValue value, ValuePath position) throws InvalidExpressionException
    {
        if (value.kind() == Kind.BINARY)
            throw InvalidExpressionException.at(position, "$binary is not accepted in a filter");
        if (value.kind() == Kind.NUMBER && ((NumberValue) value).canonical() == null)
            throw InvalidExpressionException.at(position, "Number out of range, or with more than " +
                                                          maxNumberLength + " characters");
    }

    private static final class Field
    {
        private final String path;
        private final List<String> segments;
        /** What is indexed at the path, in each of its readings. */
        private final List<IndexedPaths> indexed;
        private final boolean isId;
        private final boolean hasOnlyExistence;

        private Field(String path,
                      List<String> segments,
                      List<IndexedPaths> indexed,
                      boolean isId,
                      boolean hasOnlyExistence)
        {
            this.path = path;
            this.segments = segments;
            this.indexed = indexed;
            this.isId = isId;
            this.hasOnlyExistence = hasOnlyExistence;
        }
    }

    /**
     * A filter object, or the array of an {@code $and} or {@code $or}, whose end is not reached yet.
     */
    private static final class Level
    {
        @Nullable
        private final Level parent;
        private final JsonValue source;
        private final ValuePath path;
        /** Whether an odd number of {@code $not} is around. */
        private final boolean isNegated;
        /** Whether all the members must hold, once {@code $not} is pushed down; otherwise one is enough. */
        private final boolean isConjunction;
        private final List<Filter> members = new ArrayList<>();
        /** The {@code $and}, {@code $or} and {@code $not} around the members. */
        private final int depth;
        private int next;
        /** A constant member gives the result, whatever the others are. */
        private boolean isDecided;

        private Level(@Nullable Level parent,
                      JsonValue source,
                      ValuePath path,
                      int depth,
                      boolean isNegated,
                      boolean isConjunction)
        {
            this.parent = parent;
            this.source = source;
            this.path = path;
            this.depth = depth;
            this.isNegated = isNegated;
            this.isConjunction = isConjunction;
        }

        private void add(Filter member)
        {
            Filter.Kind kind = member.kind();
            if (kind == (isConjunction ? Filter.Kind.NOTHING : Filter.Kind.EVERY_DOCUMENT))
                isDecided = true;
            else if (kind != Filter.Kind.NOTHING && kind != Filter.Kind.EVERY_DOCUMENT)
                members.add(member);
        }

        private Filter result()
        {
            if (isDecided)
                return isConjunction ? Filter.NOTHING : Filter.EVERY_DOCUMENT;
            if (members.isEmpty())
                return isConjunction ? Filter.EVERY_DOCUMENT : Filter.NOTHING;
            if (members.size() == 1)
                return members.get(0);
            return new Filter.Group(isConjunction ? Filter.Kind.AND : Filter.Kind.OR, members);
        }
    }
}
