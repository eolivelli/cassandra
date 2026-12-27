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

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.GenericArrayType;
import java.lang.reflect.Method;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.lang.reflect.WildcardType;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The value classes that describe fields, documents and queries.
 */
public class EngineDescriptionsTest
{
    private static final FieldDescription STRING = FieldDescription.of("s:p", FieldType.KEYWORD);
    private static final FieldDescription ELEMENT = FieldDescription.of("c:p", FieldType.KEYWORD);
    private static final FieldDescription NUMBER = FieldDescription.of("d:p", FieldType.DOUBLE);
    private static final FieldDescription LENGTH = FieldDescription.of("n:p", FieldType.INT);
    private static final FieldDescription POINT = FieldDescription.of("_anyn", FieldType.BYTES_POINT);
    private static final FieldDescription TEXT = FieldDescription.of("x:1f", FieldType.TEXT);
    private static final Bytes A = Bytes.wrap((byte) 'a');
    private static final Bytes B = Bytes.wrap((byte) 'b');
    private static final DocumentKey KEY = DocumentKey.of(A, A, 1);

    /**
     * Every type that can be reached from the interface, by a signature or a field, is free of Lucene.
     */
    @Test
    public void testNoLuceneType()
    {
        Set<String> found = new TreeSet<>();
        Deque<Class<?>> todo = new ArrayDeque<>(List.of(ShardEngine.class));
        while (!todo.isEmpty())
        {
            Class<?> type = todo.pop();
            if (!found.add(type.getName()) || type.getPackage() != ShardEngine.class.getPackage())
                continue;
            todo.addAll(Arrays.asList(type.getDeclaredClasses()));
            todo.addAll(Arrays.asList(type.getInterfaces()));
            if (type.getSuperclass() != null)
                todo.add(type.getSuperclass());
            for (Field field : type.getDeclaredFields())
                addClasses(todo, field.getGenericType());
            for (Constructor<?> constructor : type.getDeclaredConstructors())
                addClasses(todo, constructor.getGenericParameterTypes());
            for (Method method : type.getDeclaredMethods())
            {
                addClasses(todo, method.getGenericReturnType());
                addClasses(todo, method.getGenericParameterTypes());
                addClasses(todo, method.getGenericExceptionTypes());
            }
        }
        assertThat(found).contains(ShardReader.class.getName(), QueryDescription.And.class.getName(),
                                   FieldValue.class.getName(), PinnedCommit.class.getName())
                         .noneMatch(name -> name.startsWith("org.apache.lucene"));
    }

    private static void addClasses(Deque<Class<?>> todo, Type... types)
    {
        for (Type type : types)
        {
            if (type instanceof Class)
            {
                Class<?> found = (Class<?>) type;
                while (found.isArray())
                    found = found.getComponentType();
                todo.add(found);
            }
            else if (type instanceof ParameterizedType)
            {
                addClasses(todo, ((ParameterizedType) type).getRawType());
                addClasses(todo, ((ParameterizedType) type).getActualTypeArguments());
            }
            else if (type instanceof WildcardType)
            {
                addClasses(todo, ((WildcardType) type).getUpperBounds());
                addClasses(todo, ((WildcardType) type).getLowerBounds());
            }
            else if (type instanceof GenericArrayType)
            {
                addClasses(todo, ((GenericArrayType) type).getGenericComponentType());
            }
        }
    }

    @Test
    public void testFieldsOfTheEngine()
    {
        for (String name : List.of("_pk", "_token", "_dead", ""))
            assertInvalid(() -> FieldDescription.of(name, FieldType.TERMS));
        assertInvalid(() -> FieldDescription.of("name", FieldType.KEY));
        assertThat(FieldDescription.vectorId("1f")).isEqualTo(FieldDescription.of("_vord:1f", FieldType.LONG_VALUE));
        assertThat(FieldDescription.vectorHash("1f")).isEqualTo(FieldDescription.of("_vvh:1f", FieldType.LONG_VALUE));
        assertInvalid(() -> FieldDescription.of("_vord:1f", FieldType.TERMS));
        assertInvalid(() -> FieldDescription.of("_vvh:1f", FieldType.LONG_VALUES));
        assertThat(STRING).isNotEqualTo(FieldDescription.of("s:p", FieldType.TERMS));
    }

    @Test
    public void testValuesOfFields()
    {
        assertInvalid(() -> FieldValue.ofLong(STRING, 1));
        assertInvalid(() -> FieldValue.ofLong(NUMBER, 1));
        assertInvalid(() -> FieldValue.ofBytes(NUMBER, A));
        assertInvalid(() -> FieldValue.ofDouble(NUMBER, Double.NaN));
        assertInvalid(() -> FieldValue.ofBytes(POINT, A));
        assertInvalid(() -> FieldValue.ofLong(LENGTH, 1L << 31));
        assertInvalid(() -> FieldValue.mark(STRING));
        assertInvalid(() -> FieldValue.ofTokens(TEXT, List.of(new TextToken(A, 0))));
        assertInvalid(() -> new TextToken(A, -1));
        assertThat(FieldValue.ofLong(LENGTH, Integer.MAX_VALUE).longValue()).isEqualTo(Integer.MAX_VALUE);
    }

    @Test
    public void testNullsAreRefusedAtOnce()
    {
        assertThatThrownBy(() -> DocumentKey.of(null, A, 1)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> DocumentUpdate.remove(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new ShardEngine.Part(null, TokenIntervals.ALL, new CommitData(Map.of(), Set.of())))
        .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> DocumentKey.withHashedTerm(A, null, 1)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> DocumentDescription.document(null, List.of()))
        .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> SearchRequest.builder(null, TokenIntervals.ALL, 1))
        .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> SearchRequest.builder(QueryDescription.everyDocument(), null, 1))
        .isInstanceOf(NullPointerException.class);
    }

    @Test
    public void testKeys()
    {
        assertThat(KEY.isTermHashed()).isFalse();
        assertThat(DocumentKey.withHashedTerm(A, A, 1).isTermHashed()).isTrue();
        assertThat(DocumentKey.withHashedTerm(A, B, 1)).isNotEqualTo(DocumentKey.withHashedTerm(A, A, 1));
    }

    /** The texts end in logs, so they have the names of the fields and not their values. */
    @Test
    public void testTextsWithoutValues()
    {
        DocumentDescription document = DocumentDescription.document(KEY, List.of(FieldValue.ofBytes(STRING, B)));
        assertThat(document).hasToString("document 61@1 with 1 values");
        assertThat(DocumentUpdate.replace(document)).hasToString("REPLACE document 61@1 with 1 values");
        assertThat(new OperationStoppedException().getStackTrace()).isEmpty();
    }

    @Test
    public void testDocuments()
    {
        FieldValue value = FieldValue.ofBytes(STRING, A);
        FieldValue otherType = FieldValue.ofBytes(FieldDescription.of("s:p", FieldType.TERMS), A);
        FieldValue text = FieldValue.ofTokens(TEXT, List.of());
        assertThat(DocumentDescription.document(KEY, List.of(value, value)).values()).hasSize(2);
        assertInvalid(() -> DocumentDescription.document(KEY, List.of(value, otherType)));
        assertInvalid(() -> DocumentDescription.tombstone(KEY, List.of(text, text)));
        assertThat(DocumentDescription.document(KEY, List.of(value)))
        .isEqualTo(DocumentDescription.document(KEY, List.of(FieldValue.ofBytes(STRING, Bytes.wrap((byte) 'a')))))
        .isNotEqualTo(DocumentDescription.tombstone(KEY, List.of(value)));
    }

    @Test
    public void testQueries()
    {
        assertInvalid(() -> QueryDescription.term(NUMBER, A));
        assertInvalid(() -> QueryDescription.terms(STRING, List.of()));
        assertInvalid(() -> QueryDescription.marked(STRING));
        assertInvalid(() -> QueryDescription.longRange(NUMBER, 1, 2));
        assertInvalid(() -> QueryDescription.longRange(LENGTH, 0, 1L << 31));
        assertInvalid(() -> QueryDescription.longs(LENGTH, List.of(1L << 31)));
        assertInvalid(() -> QueryDescription.doubles(NUMBER, List.of(Double.NaN)));
        assertInvalid(() -> QueryDescription.doubleRange(NUMBER, Double.NaN, 1));
        assertInvalid(() -> QueryDescription.pointRange(POINT, A, B));
        assertInvalid(() -> QueryDescription.and(List.of()));
        assertInvalid(() -> QueryDescription.or(Collections.nCopies(QueryDescription.MAX_CLAUSES + 1,
                                                                    QueryDescription.noDocument())));

        QueryDescription terms = QueryDescription.terms(STRING, List.of(B, A, B));
        assertThat(terms).isEqualTo(QueryDescription.terms(STRING, List.of(A, B)))
                         .isNotEqualTo(QueryDescription.term(STRING, A))
                         .hasToString("s:p in 2 values");
        QueryDescription range = QueryDescription.termRange(STRING, A, true, null, true);
        assertThat(range).isEqualTo(QueryDescription.termRange(STRING, A, true, null, false))
                         .isNotEqualTo(QueryDescription.termRange(STRING, A, false, null, false))
                         .hasToString("s:p in a range");
        assertThat(QueryDescription.and(List.of(terms, range)))
        .isEqualTo(QueryDescription.and(List.of(terms, range)))
        .isNotEqualTo(QueryDescription.or(List.of(terms, range)));
        assertThat(QueryDescription.andNot(terms, range)).isNotEqualTo(QueryDescription.andNot(range, terms));
    }

    /**
     * The terms that begin with some bytes: up to those bytes with the last one below FF plus one.
     */
    @Test
    public void testTermsFrom()
    {
        assertThat(QueryDescription.termsFrom(STRING, bytes(0x50, 0x61)))
        .isEqualTo(QueryDescription.termRange(STRING, bytes(0x50, 0x61), true, bytes(0x50, 0x62), false));
        assertThat(QueryDescription.termsFrom(STRING, bytes(0x50, 0xFF, 0xFF)))
        .isEqualTo(QueryDescription.termRange(STRING, bytes(0x50, 0xFF, 0xFF), true, bytes(0x51), false));
        assertThat(QueryDescription.termsFrom(STRING, bytes(0x7F)))
        .isEqualTo(QueryDescription.termRange(STRING, bytes(0x7F), true, bytes(0x80), false));
        for (Bytes open : List.of(bytes(), bytes(0xFF)))
        {
            assertThat(QueryDescription.termsFrom(STRING, open))
            .isEqualTo(QueryDescription.termRange(STRING, open, true, null, false));
        }
        assertInvalid(() -> QueryDescription.termsFrom(NUMBER, A));
    }

    @Test
    public void testWildcards()
    {
        WildcardPattern pattern = WildcardPattern.builder().literal((byte) 'a', (byte) 'b').anyString().build();
        QueryDescription wildcard = QueryDescription.wildcard(STRING, bytes(0x50), pattern, 3, false);
        assertThat(wildcard).isEqualTo(QueryDescription.wildcard(STRING, bytes(0x50), pattern, 3, false))
                            .hasSameHashCodeAs(QueryDescription.wildcard(STRING, bytes(0x50), pattern, 3, false))
                            .isNotEqualTo(QueryDescription.wildcard(ELEMENT, bytes(0x50), pattern, 3, false))
                            .isNotEqualTo(QueryDescription.wildcard(STRING, bytes(), pattern, 3, false))
                            .isNotEqualTo(QueryDescription.wildcard(STRING, bytes(0x50),
                                                                    WildcardPattern.builder().build(), 3, false))
                            .isNotEqualTo(QueryDescription.wildcard(STRING, bytes(0x50), pattern, 4, false))
                            .isNotEqualTo(QueryDescription.wildcard(STRING, bytes(0x50), pattern, 3, true))
                            .hasToString("s:p like a pattern of 3 symbols");
        assertInvalid(() -> QueryDescription.wildcard(NUMBER, bytes(), pattern, 3, false));
        assertInvalid(() -> QueryDescription.wildcard(TEXT, bytes(), pattern, 3, false));
        assertInvalid(() -> QueryDescription.wildcard(STRING, bytes(), pattern, 0, false));
    }

    /**
     * The literal start is cut like the string of a term, after the prefix.
     */
    @Test
    public void testRangeOfAWildcard()
    {
        WildcardPattern pattern = WildcardPattern.builder().literal((byte) 'a', (byte) 'b').anyCharacter().build();
        assertThat(range(bytes(), pattern, 3)).isEqualTo(QueryDescription.termsFrom(STRING, bytes('a', 'b')));
        assertThat(range(bytes(0x50), pattern, 2))
        .isEqualTo(QueryDescription.termsFrom(STRING, bytes(0x50, 'a', 'b')));
        assertThat(range(bytes(0x50), pattern, 1)).isEqualTo(QueryDescription.termsFrom(STRING, bytes(0x50, 'a')));
        WildcardPattern any = WildcardPattern.builder().anyString().literal((byte) 'a').build();
        assertThat(range(bytes(0x02, 0x50), any, 3))
        .isEqualTo(QueryDescription.termRange(STRING, bytes(0x02, 0x50), true, bytes(0x02, 0x51), false));
        assertThat(range(bytes(), any, 3)).isEqualTo(QueryDescription.termsFrom(STRING, bytes()));
    }

    private static QueryDescription range(Bytes prefix, WildcardPattern pattern, int maxStringBytes)
    {
        return ((QueryDescription.Wildcard) QueryDescription.wildcard(STRING, prefix, pattern, maxStringBytes, false))
               .range();
    }

    private static boolean accepts(WildcardPattern pattern, boolean certain, int... term)
    {
        byte[] array = new byte[term.length + 2];
        System.arraycopy(bytes(term).array(), 0, array, 1, term.length);
        return ((QueryDescription.Wildcard) QueryDescription.wildcard(STRING, bytes(0x50), pattern, 3, certain))
               .accepts(array, 1, term.length);
    }

    /**
     * A string as long as a term holds may be the beginning of a longer one, which matters unless the pattern matches
     * whatever follows.
     */
    @Test
    public void testTermsThatAWildcardAccepts()
    {
        WildcardPattern pattern = WildcardPattern.builder().literal((byte) 'a').anyString().literal((byte) 'b').build();
        WildcardPattern open = WildcardPattern.builder().anyString().literal((byte) 'b').anyString().build();
        for (boolean certain : new boolean[]{ false, true })
        {
            assertThat(accepts(pattern, certain, 0x50, 'a', 'b')).isTrue();
            assertThat(accepts(pattern, certain, 0x50, 'a', 'c')).isFalse();
            assertThat(accepts(pattern, certain, 0x51, 'a', 'b')).isFalse();
            assertThat(accepts(pattern, certain, 0x50, 'c', 'a', 'b')).isFalse();
            assertThat(accepts(pattern, certain, 0x50)).isFalse();
            assertThat(accepts(pattern, certain)).isFalse();
            assertThat(accepts(pattern, certain, 0x50, 'a', 'c', 'c')).isEqualTo(!certain);
            assertThat(accepts(pattern, certain, 0x50, 'a', 'c', 'b')).isEqualTo(!certain);
            assertThat(accepts(open, certain, 0x50, 'c', 'b', 'c')).isTrue();
            assertThat(accepts(open, certain, 0x50, 'c', 'c', 'c')).isEqualTo(!certain);
            assertThat(accepts(open, certain, 0x50, 'c', 'c')).isFalse();
        }
    }

    private static BitSet positions(int... positions)
    {
        BitSet set = new BitSet();
        for (int position : positions)
            set.set(position);
        return set;
    }

    @Test
    public void testMembersThatMayBeLeftOut()
    {
        QueryDescription first = QueryDescription.term(STRING, A);
        QueryDescription second = QueryDescription.term(STRING, B);
        List<QueryDescription> members = List.of(first, second);
        BitSet positions = positions(1);
        QueryDescription.And and = (QueryDescription.And) QueryDescription.and(members, positions);
        positions.set(0);
        assertThat(and.mayBeLeftOut(0)).isFalse();
        assertThat(and.mayBeLeftOut(1)).isTrue();
        assertThat(and).isEqualTo(QueryDescription.and(members, positions(1)))
                       .hasSameHashCodeAs(QueryDescription.and(members, positions(1)))
                       .isNotEqualTo(QueryDescription.and(members, positions(0)))
                       .isNotEqualTo(QueryDescription.and(members));
        assertThat(QueryDescription.and(members)).isEqualTo(QueryDescription.and(members, positions()));
        assertInvalid(() -> QueryDescription.and(members, positions(2)));
        // at least one member is searched
        assertInvalid(() -> QueryDescription.and(members, positions(0, 1)));
        assertInvalid(() -> QueryDescription.and(List.of(first), positions(0)));
        assertThat(and).hasToString("And[s:p in 1 values, s:p in 1 values], may leave out {1}");
        assertThat(QueryDescription.and(members)).hasToString("And[s:p in 1 values, s:p in 1 values]");
    }

    /**
     * An excluded query that matched more documents would exclude documents that match.
     */
    @Test
    public void testMembersOfAnExcludedQueryMayNotBeLeftOut()
    {
        QueryDescription term = QueryDescription.term(STRING, A);
        QueryDescription and = QueryDescription.and(List.of(term, term), positions(0));
        List<QueryDescription> queries = List.of(and, QueryDescription.or(List.of(term, and)),
                                                 QueryDescription.and(List.of(term, and)),
                                                 QueryDescription.and(List.of(QueryDescription.or(List.of(and)))),
                                                 QueryDescription.andNot(and, term));
        for (QueryDescription query : queries)
        {
            assertInvalid(() -> QueryDescription.andNot(term, query));
            assertThat(QueryDescription.andNot(query, term)).isNotNull();
        }
        assertThat(QueryDescription.andNot(term, QueryDescription.and(List.of(term, term)))).isNotNull();
    }

    /**
     * Leaving out a member of a disjunction would lose its documents: only a conjunction can say it of its members, and
     * of a whole disjunction.
     */
    @Test
    public void testADisjunctionMayBeLeftOutAsAWhole()
    {
        QueryDescription term = QueryDescription.term(STRING, A);
        QueryDescription or = QueryDescription.or(List.of(term, term));
        assertThat(((QueryDescription.And) QueryDescription.and(List.of(term, or), positions(1))).mayBeLeftOut(1))
        .isTrue();
    }

    @Test
    public void testMembersAreNotLeftOutByDefault()
    {
        SearchRequest.Builder request = SearchRequest.builder(QueryDescription.everyDocument(), TokenIntervals.ALL, 1);
        assertThat(request.build().mayLeaveMembersOut()).isFalse();
        assertThat(request.mayLeaveMembersOut().build().mayLeaveMembersOut()).isTrue();
    }

    private static Bytes bytes(int... values)
    {
        byte[] bytes = new byte[values.length];
        for (int i = 0; i < values.length; i++)
            bytes[i] = (byte) values[i];
        return Bytes.wrap(bytes);
    }

    @Test
    public void testTokenIntervals()
    {
        TokenIntervals intervals = TokenIntervals.of(List.of(interval(10, 20), interval(-5, -1), interval(15, 30),
                                                             interval(0, 3), interval(12, 13), interval(32, 32)));
        assertThat(intervals.intervals()).containsExactly(interval(-5, 3), interval(10, 30), interval(32, 32));
        for (long token : new long[]{ -5, 0, 3, 10, 30, 32 })
            assertThat(intervals.contains(token)).as("%s", token).isTrue();
        for (long token : new long[]{ Long.MIN_VALUE, -6, 4, 9, 31, 33, Long.MAX_VALUE })
            assertThat(intervals.contains(token)).as("%s", token).isFalse();

        assertThat(TokenIntervals.of(List.of(interval(Long.MIN_VALUE, Long.MAX_VALUE), interval(3, Long.MAX_VALUE))))
        .isEqualTo(TokenIntervals.ALL);
        assertThat(TokenIntervals.of(List.of())).isEqualTo(TokenIntervals.NONE);
        assertInvalid(() -> interval(1, 0));
    }

    private static TokenIntervals.Interval interval(long first, long last)
    {
        return new TokenIntervals.Interval(first, last);
    }

    private static void assertInvalid(Runnable call)
    {
        assertThatThrownBy(call::run).isInstanceOf(IllegalArgumentException.class);
    }
}
