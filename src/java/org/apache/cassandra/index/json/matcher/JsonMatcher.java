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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.IntConsumer;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.IndexedPaths;
import org.apache.cassandra.index.json.model.InvalidJsonException;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.Numbers;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.query.IdConditions;
import org.apache.cassandra.index.json.query.IdType;
import org.apache.cassandra.index.json.query.IdValue;
import org.apache.cassandra.index.json.query.Operator;
import org.apache.cassandra.index.json.query.TextIndex;
import org.apache.cassandra.index.json.query.TextQuery;

/**
 * Tells whether a row, as it is stored, satisfies the filter of a query. It defines the result of a query: the index
 * only gives the rows to test.
 * <p>
 * A value that is excluded from the index is one that the document does not have. Of the limits of the index only the
 * length of a number has an effect: a stored document over the others is matched as a whole. A row whose document is
 * null or not a valid one matches no filter, whatever the filter says of its key. The text is parsed into a tree only
 * when a condition reads a value of the document.
 * <p>
 * Immutable, and safe to share between threads.
 */
public final class JsonMatcher
{
    private final Test filter;
    private final int maxNumberLength;
    private final IndexedPaths indexedPaths;

    /**
     * @param idConditions those of the expression to match, which hold it and the type of the partition key; the
     * numbers of the documents have the length limit of the expression, and their values the paths that it has indexed
     */
    public JsonMatcher(IdConditions idConditions)
    {
        this(idConditions, null);
    }

    /**
     * @param text of which the document must have a word too, in all the paths of its index; {@code null} for none
     */
    public JsonMatcher(IdConditions idConditions, @Nullable TextQuery text)
    {
        Map<TextIndex, WantedTokens> wanted = new IdentityHashMap<>();
        Test filter = test(idConditions.expression().filter(), idConditions, wanted);
        this.filter = text == null ? filter
                                   : new GroupTest(true, filter, new SomeWordTest(text, wanted));
        this.maxNumberLength = idConditions.expression().maxNumberLength();
        this.indexedPaths = idConditions.expression().indexedPaths();
    }

    /**
     * The text is read once at most, and not at all when the key alone excludes the row.
     *
     * @param key the serialized partition key; its position is not changed
     * @param document the stored text, or {@code null} when the row has none; its position is not changed
     * @param stopped asked before and after the text is read, between the members of a group, and every 1,024 elements
     * of an array that a condition searches, every 1,024 tokens of a text, and every 65,536 steps of the
     * comparison of strings with a pattern
     * @throws OperationStoppedException as soon as {@code stopped} says so
     */
    public boolean matches(ByteBuffer key, @Nullable ByteBuffer document, BooleanSupplier stopped)
    {
        return matches(key, document, stopped, tokens -> {});
    }

    /**
     * @param analyzed gets the number of tokens of each analysis of the document
     */
    public boolean matches(ByteBuffer key, @Nullable ByteBuffer document, BooleanSupplier stopped, IntConsumer analyzed)
    {
        if (document == null)
            return false;
        Row row = new Row(key, document, maxNumberLength, indexedPaths, stopped, analyzed);
        // a filter that did not look at the document says nothing of its validity
        return filter.matches(row) && row.isValid();
    }

    private static void checkStopped(BooleanSupplier stopped)
    {
        if (stopped.getAsBoolean())
            throw new OperationStoppedException();
    }

    /**
     * @param wanted receives the tokens that the conditions on words look for, by index
     */
    private static Test test(Filter filter, IdConditions idConditions, Map<TextIndex, WantedTokens> wanted)
    {
        IdType idType = idConditions.type();
        switch (filter.kind())
        {
            case EVERY_DOCUMENT:
                return new Test(false)
                {
                    @Override
                    boolean matches(Row row)
                    {
                        return true;
                    }
                };
            case NOTHING:
                return new Test(false)
                {
                    @Override
                    boolean matches(Row row)
                    {
                        return false;
                    }
                };
            case AND:
            case OR:
                return new GroupTest((Filter.Group) filter, idConditions, wanted);
            case CONDITION:
            {
                Filter.Condition condition = (Filter.Condition) filter;
                if (condition.operator().isText())
                    return new TextTest(condition, wanted);
                if (!condition.path().equals("_id"))
                    return new PathTest(condition);
                if (condition.operator().isRange())
                    return new KeyRangeTest(condition.operator(), idConditions.bound(condition), idType);
                if (condition.operator() == Operator.EQ || condition.operator() == Operator.IN)
                    return new KeyTest(idConditions.keys(condition));
                return new OtherKeyTest(idConditions.keys(condition), idConditions.excludedNumbers(condition), idType);
            }
            default:
                throw new IllegalArgumentException("Unknown kind " + filter.kind());
        }
    }

    /**
     * What the conditions of a filter share while they test one row.
     */
    private static final class Row
    {
        private final ByteBuffer key;
        private final ByteBuffer text;
        private final int maxNumberLength;
        private final IndexedPaths indexedPaths;
        private final BooleanSupplier stopped;
        private final IntConsumer analyzed;
        private boolean isParsed;
        @Nullable
        private ObjectValue document;
        @Nullable
        private IdValue id;
        /** The tokens found in the document, by index. */
        private final Map<WantedTokens, WantedTokens.Found> tokens = new IdentityHashMap<>(4);

        private Row(ByteBuffer key,
                    ByteBuffer text,
                    int maxNumberLength,
                    IndexedPaths indexedPaths,
                    BooleanSupplier stopped,
                    IntConsumer analyzed)
        {
            this.key = key;
            this.text = text;
            this.maxNumberLength = maxNumberLength;
            this.indexedPaths = indexedPaths;
            this.stopped = stopped;
            this.analyzed = analyzed;
        }

        /**
         * Builds no tree unless {@link #document()} was called.
         */
        private boolean isValid()
        {
            if (isParsed)
                return document != null;
            checkStopped(stopped);
            boolean isValid;
            try
            {
                DocumentParser.check(text, DocumentParser.UNLIMITED_VALUES);
                isValid = true;
            }
            catch (InvalidJsonException e)
            {
                isValid = false;
            }
            checkStopped(stopped);
            return isValid;
        }

        /**
         * @return {@code null} if the document is not valid
         */
        @Nullable
        private ObjectValue document()
        {
            if (!isParsed)
            {
                checkStopped(stopped);
                isParsed = true;
                try
                {
                    document = DocumentParser.parse(text, maxNumberLength, DocumentParser.UNLIMITED_VALUES,
                                                    indexedPaths).root();
                }
                catch (InvalidJsonException e)
                {
                    // such a row can only have been written without the validation of the index
                    document = null;
                }
                checkStopped(stopped);
            }
            return document;
        }

        /**
         * @param document of this row
         */
        private WantedTokens.Found tokens(ObjectValue document, WantedTokens wanted)
        {
            WantedTokens.Found found = tokens.get(wanted);
            if (found == null)
            {
                found = wanted.findIn(document, stopped);
                analyzed.accept(found.tokens());
                tokens.put(wanted, found);
            }
            return found;
        }

        private IdValue id(IdType type)
        {
            if (id == null)
                id = type.value(key);
            return id;
        }
    }

    /**
     * A filter, prepared to test many rows. On a row whose document is not valid the result has no meaning.
     */
    private abstract static class Test
    {
        private final boolean usesDocument;

        private Test(boolean usesDocument)
        {
            this.usesDocument = usesDocument;
        }

        abstract boolean matches(Row row);
    }

    private static final class GroupTest extends Test
    {
        private final boolean isAnd;
        /** First those that need the key only. */
        private final Test[] members;

        private GroupTest(Filter.Group group, IdConditions idConditions, Map<TextIndex, WantedTokens> wanted)
        {
            this(group.kind() == Filter.Kind.AND, tests(group.members(), idConditions, wanted));
        }

        private GroupTest(boolean isAnd, Test... members)
        {
            super(members[members.length - 1].usesDocument);
            this.isAnd = isAnd;
            this.members = members;
        }

        private static Test[] tests(List<Filter> filters,
                                    IdConditions idConditions,
                                    Map<TextIndex, WantedTokens> wanted)
        {
            List<Test> tests = new ArrayList<>(filters.size());
            List<Test> onDocument = new ArrayList<>(filters.size());
            for (Filter filter : filters)
            {
                Test test = test(filter, idConditions, wanted);
                (test.usesDocument ? onDocument : tests).add(test);
            }
            tests.addAll(onDocument);
            return tests.toArray(new Test[0]);
        }

        @Override
        boolean matches(Row row)
        {
            for (int i = 0; i < members.length; i++)
            {
                if (i > 0)
                    checkStopped(row.stopped);
                if (members[i].matches(row) != isAnd)
                    return !isAnd;
            }
            return isAnd;
        }
    }

    private static final class PathTest extends Test
    {
        private final PathCondition condition;

        private PathTest(Filter.Condition condition)
        {
            super(true);
            this.condition = new PathCondition(condition);
        }

        @Override
        boolean matches(Row row)
        {
            ObjectValue document = row.document();
            return document != null && condition.matches(document, row.stopped);
        }
    }

    /**
     * The words of the text of a document, with the analyzer that indexed it.
     */
    private static final class TextTest extends Test
    {
        private final TextQuery text;
        private final boolean isNegated;
        private final WantedTokens wanted;

        private TextTest(Filter.Condition condition, Map<TextIndex, WantedTokens> wantedByIndex)
        {
            super(true);
            this.text = condition.text();
            this.isNegated = condition.operator() == Operator.NOT_MATCH;
            this.wanted = wantedByIndex.computeIfAbsent(text.index(), WantedTokens::new);
            this.wanted.add(text);
        }

        @Override
        boolean matches(Row row)
        {
            ObjectValue document = row.document();
            return document != null && row.tokens(document, wanted).hasEveryWord(text) != isNegated;
        }
    }

    /**
     * As {@link TextTest}, for the text of a sort.
     */
    private static final class SomeWordTest extends Test
    {
        private final TextQuery text;
        private final WantedTokens wanted;

        private SomeWordTest(TextQuery text, Map<TextIndex, WantedTokens> wantedByIndex)
        {
            super(true);
            this.text = text;
            this.wanted = wantedByIndex.computeIfAbsent(text.index(), WantedTokens::new);
            this.wanted.add(text);
        }

        @Override
        boolean matches(Row row)
        {
            ObjectValue document = row.document();
            return document != null && row.tokens(document, wanted).hasSomeWord(text);
        }
    }

    /**
     * Equality of the serialized keys, with one or a list.
     */
    private static final class KeyTest extends Test
    {
        private final Set<ByteBuffer> keys;

        private KeyTest(Set<ByteBuffer> keys)
        {
            super(false);
            this.keys = keys;
        }

        @Override
        boolean matches(Row row)
        {
            return keys.contains(row.key);
        }
    }

    /**
     * The negation of an equality, with one key or a list, and of numbers that keys can hold in several forms.
     */
    private static final class OtherKeyTest extends Test
    {
        private final Set<ByteBuffer> keys;
        private final List<Number> numbers;
        private final IdType type;

        private OtherKeyTest(Set<ByteBuffer> keys, List<Number> numbers, IdType type)
        {
            super(false);
            this.keys = keys;
            this.numbers = numbers;
            this.type = type;
        }

        @Override
        boolean matches(Row row)
        {
            if (keys.contains(row.key))
                return false;
            if (numbers.isEmpty())
                return true;
            IdValue id = row.id(type);
            if (id.kind() != Kind.NUMBER || id.number() == null)
                return true;
            for (Number number : numbers)
            {
                if (Numbers.compare(id.number(), number) == 0)
                    return false;
            }
            return true;
        }
    }

    private static final class KeyRangeTest extends Test
    {
        private final Operator operator;
        private final IdValue bound;
        private final IdType type;

        /**
         * @param type not {@code null}: an expression with a condition on {@code _id} has a type for it
         */
        private KeyRangeTest(Operator operator, IdValue bound, IdType type)
        {
            super(false);
            this.operator = operator;
            this.bound = bound;
            this.type = type;
        }

        @Override
        boolean matches(Row row)
        {
            IdValue id = row.id(type);
            if (id.kind() != bound.kind())
                return false;
            switch (bound.kind())
            {
                case STRING:
                    // the key may not be well-formed UTF-8
                    return accepts(Arrays.compareUnsigned(id.utf8(), bound.utf8()));
                case NUMBER:
                    return id.number() != null && accepts(Numbers.compare(id.number(), bound.number()));
                case BOOLEAN:
                    return accepts(Boolean.compare(id.bool(), bound.bool()));
                case DATE:
                    return accepts(Long.compare(id.millis(), bound.millis()));
                default:
                    throw new IllegalStateException("No order for the kind " + bound.kind());
            }
        }

        private boolean accepts(int order)
        {
            return PathCondition.accepts(operator, order);
        }
    }
}
