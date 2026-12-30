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
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;

import com.google.common.base.Strings;
import org.junit.Test;

import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.DocumentDescription;
import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.FieldValue;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.engine.WildcardPattern;
import org.apache.cassandra.index.json.matcher.JsonMatcher;
import org.apache.cassandra.index.json.model.Cut;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.model.IndexedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.PathTree;
import org.apache.cassandra.index.json.model.TypedValueEncoder;
import org.apache.cassandra.index.json.query.IdConditions;
import org.apache.cassandra.index.json.query.IdFormat;
import org.apache.cassandra.index.json.query.IdType;
import org.apache.cassandra.index.json.query.QueryExpression;
import org.apache.cassandra.index.json.query.QueryExpressionParser;
import org.apache.cassandra.index.json.query.ReplicaExpression;
import org.apache.cassandra.index.json.query.TextIndexes;

import static org.apache.cassandra.index.json.engine.QueryDescription.and;
import static org.apache.cassandra.index.json.engine.QueryDescription.andNot;
import static org.apache.cassandra.index.json.engine.QueryDescription.doubleRange;
import static org.apache.cassandra.index.json.engine.QueryDescription.doubles;
import static org.apache.cassandra.index.json.engine.QueryDescription.longRange;
import static org.apache.cassandra.index.json.engine.QueryDescription.longs;
import static org.apache.cassandra.index.json.engine.QueryDescription.marked;
import static org.apache.cassandra.index.json.engine.QueryDescription.noDocument;
import static org.apache.cassandra.index.json.engine.QueryDescription.or;
import static org.apache.cassandra.index.json.engine.QueryDescription.pointRange;
import static org.apache.cassandra.index.json.engine.QueryDescription.termRange;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The query of each operator on a dedicated path, a catch-all path and a path that is both, as written by
 * {@link DocumentBuilder}: path {@code a} with {@code max_exact_bytes} 8.
 */
public class QueryBuilderTest
{
    private static final int MAX_EXACT_BYTES = 8;
    private static final int MAX_NUMBER_LENGTH = 100;
    private static final String NONCE = Strings.repeat("cd", 16);
    private static final TypedValueEncoder ENCODER = new TypedValueEncoder(MAX_EXACT_BYTES);
    private static final DedicatedPath A = new DedicatedPath("a", false, false);
    private static final byte[] HASH = Encodings.pathHash("a");
    private static final QueryDescription VALID = marked(Fields.DOCUMENT);
    private static final QueryDescription RECHECKED = marked(Fields.RECHECK);
    /** {@code Cut(a)} and {@code Cut⁺(a)}. */
    private static final QueryDescription CUT = cuts(Cut.at(""), Cut.below(""), Cut.at("a"));
    private static final QueryDescription CUT_PLUS = cuts(Cut.at(""), Cut.below(""), Cut.at("a"), Cut.below("a"));
    private static final String CAPPED = "\"abcdefgh\"";

    private enum Kind
    {
        DEDICATED, CATCH_ALL, BOTH;

        private boolean hasDedicated()
        {
            return this != CATCH_ALL;
        }

        private boolean hasCatchAll()
        {
            return this != DEDICATED;
        }
    }

    @Test
    public void testConstants() throws Exception
    {
        assertThat(build("{}", Kind.DEDICATED)).isEqualTo(or(List.of(VALID, RECHECKED)));
        // no recheck either
        assertThat(build("{\"a\":{\"$in\":[]}}", Kind.DEDICATED)).isEqualTo(noDocument());
        assertThat(build("{\"$and\":[{},{\"a\":{\"$nin\":[]}}]}", Kind.DEDICATED))
        .isEqualTo(or(List.of(VALID, RECHECKED)));
    }

    /**
     * A document that is cut at the root or that has no sort key is not sorted; the others are, those to recheck too.
     */
    @Test
    public void testUnsortedDocuments() throws Exception
    {
        DocumentBuilder builder = new DocumentBuilder(settings(), DedicatedPaths.create(0, List.of()));
        DocumentDescription valid = RandomQueriesTest.document(builder, "k", 1, "{\"a\":1}");
        assertThat(isUnsorted(valid)).isFalse();
        List<FieldValue> values = new ArrayList<>(valid.values());
        values.add(FieldValue.mark(Fields.RECHECK));
        assertThat(isUnsorted(DocumentDescription.document(valid.key(), values))).isFalse();
        values.add(FieldValue.ofBytes(Fields.CUTS, Bytes.wrap(Encodings.cutTerm(Cut.below("a")))));
        assertThat(isUnsorted(DocumentDescription.document(valid.key(), values))).isFalse();
        values.add(FieldValue.ofBytes(Fields.CUTS, Bytes.wrap(Encodings.cutTerm(Cut.AT_ROOT))));
        assertThat(isUnsorted(DocumentDescription.document(valid.key(), values))).isTrue();
        assertThat(isUnsorted(DocumentDescription.document(valid.key(), List.of(FieldValue.mark(Fields.RECHECK)))))
        .isTrue();
    }

    private static boolean isUnsorted(DocumentDescription document)
    {
        return DescriptionMatcher.matches(QueryBuilder.UNSORTED_DOCUMENTS, document);
    }

    @Test
    public void testEqualityOfAString() throws Exception
    {
        for (Kind kind : Kind.values())
        {
            assertQuery("{\"a\":\"x\"}", kind, anyOf(strings(kind, "x"),
                                                     catchAll(kind, value("\"x\""), element("\"x\"")),
                                                     elements(kind, "\"x\""),
                                                     CUT_PLUS));
        }
    }

    /**
     * In lower case, and as long as {@code max_exact_bytes}: longer strings with the same start are candidates too.
     */
    @Test
    public void testUuidAndObjectIdAreStrings() throws Exception
    {
        String uuid = "\"01234567-89ab-cdef-0123-456789abcdef\"";
        assertQuery("{\"a\":{\"$uuid\":\"01234567-89AB-cdef-0123-456789abcdef\"}}", Kind.DEDICATED,
                      anyOf(strings(Kind.DEDICATED, "01234567"), elements(Kind.DEDICATED, uuid), CUT_PLUS));
        String id = "\"0123456789abcdef01234567\"";
        assertQuery("{\"a\":{\"$objectId\":\"0123456789ABCDEF01234567\"}}", Kind.CATCH_ALL,
                      anyOf(catchAll(Kind.CATCH_ALL, value(id), element(id)), CUT_PLUS));
    }

    /**
     * Shorter than {@code max_exact_bytes} it is the whole string; with as many bytes or more, longer strings have its
     * term too.
     */
    @Test
    public void testEqualityOfACappedString() throws Exception
    {
        assertQuery("{\"a\":\"abcdefg\"}", Kind.DEDICATED,
                    anyOf(strings(Kind.DEDICATED, "abcdefg"), elements(Kind.DEDICATED, "\"abcdefg\""),
                          CUT_PLUS));
        for (Kind kind : Kind.values())
        {
            assertQuery("{\"a\":\"abcdefghij\"}", kind, anyOf(strings(kind, "abcdefgh"),
                                                                catchAll(kind, value(CAPPED), element(CAPPED)),
                                                                elements(kind, CAPPED),
                                                                CUT_PLUS));
        }
    }

    @Test
    public void testEqualityOfNumbers() throws Exception
    {
        for (Kind kind : Kind.values())
        {
            assertQuery("{\"a\":5.0}", kind, anyOf(catchAll(kind, value("5"), element("5")),
                                                   elements(kind, "5"),
                                                   kind.hasDedicated() ? doubles(A.numbers, List.of(5.0)) : null,
                                                   CUT_PLUS));
            assertQuery("{\"a\":0.1}", kind, anyOf(catchAll(kind, value("0.1"), element("0.1")),
                                                   elements(kind, "0.1"),
                                                   kind.hasDedicated() ? doubles(A.numbers, List.of(0.1)) : null,
                                                   CUT_PLUS));
            // a large long has its exact value
            String large = "9007199254740993";
            QueryDescription largeLong = longs(A.largeLongs, List.of(9007199254740993L));
            assertQuery("{\"a\":" + large + '}', kind, anyOf(catchAll(kind, value(large), element(large)),
                                                             elements(kind, large),
                                                             kind.hasDedicated() ? largeLong : null,
                                                             CUT_PLUS));
            // the largest longs are rounded to 2^63 too
            String twoTo63 = "9223372036854775808";
            QueryDescription double63 = andNot(doubles(A.numbers, List.of(0x1p63)),
                                               longRange(A.largeLongs, 1L << 53, Long.MAX_VALUE));
            assertQuery("{\"a\":" + twoTo63 + '}', kind, anyOf(catchAll(kind, value(twoTo63), element(twoTo63)),
                                                               elements(kind, twoTo63),
                                                               kind.hasDedicated() ? double63 : null,
                                                               CUT_PLUS));
        }
    }

    @Test
    public void testEqualityOfBooleansAndDates() throws Exception
    {
        for (Kind kind : Kind.values())
        {
            assertQuery("{\"a\":true}", kind, anyOf(kind.hasDedicated() ? terms(A.booleans, FieldValue.ONE) : null,
                                                    catchAll(kind, value("true"), element("true")),
                                                    elements(kind, "true"),
                                                    CUT_PLUS));
            String date = "{\"$date\":-5}";
            assertQuery("{\"a\":" + date + '}', kind, anyOf(catchAll(kind, value(date), element(date)),
                                                            elements(kind, date),
                                                            kind.hasDedicated() ? longs(A.dates, List.of(-5L)) : null,
                                                            CUT_PLUS));
        }
    }

    /**
     * {@code null}, an array and an object: the value at the path, not an element.
     */
    @Test
    public void testEqualityOfNullAndContainers() throws Exception
    {
        for (Kind kind : Kind.values())
        {
            assertQuery("{\"a\":null}", kind, anyOf(term(Fields.NULLS, Encodings.pathTerm("a")), CUT));
            for (String container : new String[]{ "[1,[\"x\"]]", "{\"x\":{}}", "[]" })
            {
                assertQuery("{\"a\":" + container + '}', kind,
                            anyOf(kind.hasDedicated() ? terms(A.containers, ENCODER.typedValue(literal(container)))
                                                      : null,
                                  catchAll(kind, value(container)),
                                  CUT));
            }
        }
    }

    /**
     * A null in the list also matches an array with a null element; the values of a field are one set.
     */
    @Test
    public void testIn() throws Exception
    {
        String list = "[\"x\",5,null,[1],\"y\"]";
        for (Kind kind : Kind.values())
        {
            assertQuery("{\"a\":{\"$in\":" + list + "}}", kind,
                        anyOf(strings(kind, "x", "y"),
                              catchAll(kind, value("\"x\""), element("\"x\""), value("5"), element("5"), value("[1]"),
                                       value("\"y\""), element("\"y\""), element("null")),
                              elements(kind, "\"x\"", "5", "null", "\"y\""),
                              term(Fields.NULLS, Encodings.pathTerm("a")),
                              kind.hasDedicated() ? terms(A.containers, ENCODER.typedValue(literal("[1]"))) : null,
                              kind.hasDedicated() ? doubles(A.numbers, List.of(5.0)) : null,
                              CUT_PLUS));
        }
    }

    @Test
    public void testAll() throws Exception
    {
        for (Kind kind : Kind.values())
        {
            QueryDescription x = anyOf(strings(kind, "x"), catchAll(kind, value("\"x\""), element("\"x\"")),
                                       elements(kind, "\"x\""));
            QueryDescription array = anyOf(elements(kind, "[1]"), catchAll(kind, element("[1]")));
            QueryDescription nothing = anyOf(term(Fields.NULLS, Encodings.pathTerm("a")), elements(kind, "null"),
                                             catchAll(kind, element("null")));
            // equal values give one member
            assertQuery("{\"a\":{\"$all\":[\"x\",[1],null,\"x\"]}}", kind,
                        or(List.of(and(List.of(x, array, nothing)), CUT_PLUS)));
            assertQuery("{\"a\":{\"$all\":[\"x\"]}}", kind, or(List.of(x, CUT_PLUS)));
        }
    }

    @Test
    public void testRangesOfNumbers() throws Exception
    {
        for (Kind kind : Kind.values())
        {
            QueryDescription points = kind.hasCatchAll() ? numberPoints(Math.nextUp(5.0), Double.POSITIVE_INFINITY)
                                                         : null;
            QueryDescription numbers = kind.hasDedicated() ? doubleRange(A.numbers, Math.nextUp(5.0),
                                                                         Double.POSITIVE_INFINITY)
                                                           : null;
            // _anyn can hold the numbers of two paths whose hashes start alike
            expect(anyOf(numbers, points, CUT)).check("{\"a\":{\"$gt\":5}}", kind);
            expect(anyOf(kind.hasDedicated() ? doubleRange(A.numbers, Double.NEGATIVE_INFINITY, -0.5) : null,
                         kind.hasCatchAll() ? numberPoints(Double.NEGATIVE_INFINITY, -0.5) : null,
                         CUT))
            .check("{\"a\":{\"$lte\":-0.5}}", kind);

            // all that have the nearest double, minus the longs outside; it is that of 2^55 to 2^55 + 4
            long large = (1L << 55) + 1;
            expect(anyOf(kind.hasDedicated() ? andNot(doubleRange(A.numbers, 0x1p55, Double.POSITIVE_INFINITY),
                                                      longRange(A.largeLongs, large - 3, large))
                                             : null,
                         kind.hasCatchAll() ? andNot(numberPoints(0x1p55, Double.POSITIVE_INFINITY),
                                                     longTerms(large - 3, large))
                                            : null,
                         CUT))
            .check("{\"a\":{\"$gt\":" + large + "}}", kind);
            expect(anyOf(kind.hasDedicated() ? andNot(doubleRange(A.numbers, Double.NEGATIVE_INFINITY, 0x1p55),
                                                      longRange(A.largeLongs, large + 1, large + 3))
                                             : null,
                         kind.hasCatchAll() ? andNot(numberPoints(Double.NEGATIVE_INFINITY, 0x1p55),
                                                     longTerms(large + 1, large + 3))
                                            : null,
                         CUT))
            .check("{\"a\":{\"$lte\":" + large + "}}", kind);
            // the largest longs have the nearest double 2^63, which is above them
            long first = Long.MAX_VALUE - 511;
            expect(anyOf(kind.hasDedicated() ? or(List.of(doubleRange(A.numbers, Double.NEGATIVE_INFINITY,
                                                                      Math.nextDown(0x1p63)),
                                                          longRange(A.largeLongs, first, Long.MAX_VALUE)))
                                             : null,
                         kind.hasCatchAll() ? or(List.of(numberPoints(Double.NEGATIVE_INFINITY, Math.nextDown(0x1p63)),
                                                         longTerms(first, Long.MAX_VALUE)))
                                            : null,
                         CUT))
            .check("{\"a\":{\"$lt\":9223372036854775808}}", kind);
        }
    }

    private static QueryDescription longTerms(long first, long last)
    {
        return termRange(Fields.CATCH_ALL, Bytes.wrap(value(Long.toString(first))), true,
                         Bytes.wrap(value(Long.toString(last))), true);
    }

    /**
     * No large number is a false candidate, or missed, of ranges with one bound or two.
     */
    @Test
    public void testMatchesOfRangesOfLargeNumbers() throws Exception
    {
        List<String> numbers = new ArrayList<>(List.of("0.5", "-7", "9223372036854775808", "1e19", "-1e19",
                                                       "9223372036854777856"));
        for (long middle : new long[]{ 1L << 53, 1L << 55, 1L << 60, Long.MAX_VALUE - 1023, Long.MAX_VALUE - 511 })
        {
            for (long distance : new long[]{ -128, -3, -2, -1, 0, 1, 2, 3, 4, 5, 128, 129 })
            {
                numbers.add(Long.toString(middle + distance));
                numbers.add(Long.toString(-middle - distance));
            }
        }
        numbers.addAll(List.of("9223372036854775807", "9223372036854775806", "-9223372036854775808",
                               "-9223372036854775807"));
        String[] operators = { "$gt", "$gte", "$lt", "$lte" };
        Random random = new Random(1);
        QueryBuilder builder = new QueryBuilder(settings());
        for (Kind kind : Kind.values())
        {
            DocumentBuilder documents = new DocumentBuilder(settings(), paths(kind));
            List<DocumentDescription> all = new ArrayList<>();
            for (String number : numbers)
                all.add(RandomQueriesTest.document(documents, "k", 1, "{\"a\":" + number + '}'));
            for (int i = 0; i < 4 * numbers.size() + 1500; i++)
            {
                int bound = i / 4;
                String filter = "{\"a\":{\"" + operators[i % 4] + "\":" + numbers.get(bound % numbers.size()) + "}}";
                if (bound >= numbers.size())
                    filter = "{\"$and\":[" + filter + ",{\"a\":{\"" + operators[random.nextInt(4)] + "\":" +
                             numbers.get(random.nextInt(numbers.size())) + "}}]}";
                QueryExpression expression = parse(filter);
                QueryDescription query = builder.prepare(expression.filter(), ids(expression)).bind(paths(kind));
                for (int n = 0; n < all.size(); n++)
                {
                    ObjectValue root = (ObjectValue) literal("{\"a\":" + numbers.get(n) + '}');
                    assertThat(DescriptionMatcher.matches(query, all.get(n)))
                    .as("%s on %s, %s", filter, numbers.get(n), kind)
                    .isEqualTo(FilterSemantics.accepts(expression.filter(), ids(expression), root, utf8Buffer("k")));
                }
            }
        }
    }

    @Test
    public void testRangesOfDates() throws Exception
    {
        for (Kind kind : Kind.values())
        {
            expect(anyOf(kind.hasDedicated() ? longRange(A.dates, 6, Long.MAX_VALUE) : null,
                         kind.hasCatchAll() ? pointRange(Fields.CATCH_ALL_POINTS,
                                                         Bytes.wrap(Encodings.datePoint(HASH, 6)),
                                                         Bytes.wrap(Encodings.datePoint(HASH, Long.MAX_VALUE)))
                                            : null,
                         CUT))
            .check("{\"a\":{\"$gt\":{\"$date\":5}}}", kind);
            // nothing is above or below them, so no bound is computed
            assertQuery("{\"a\":{\"$gt\":{\"$date\":9223372036854775807}}}", kind, noDocument());
            assertQuery("{\"a\":{\"$lt\":{\"$date\":-9223372036854775808}}}", kind, noDocument());
            assertQuery("{\"$not\":{\"a\":{\"$lte\":{\"$date\":9223372036854775807}}}}", kind, noDocument());
        }
    }

    @Test
    public void testRangesOfStrings() throws Exception
    {
        for (Kind kind : Kind.values())
        {
            Bytes start = Bytes.wrap(TypedValueEncoder.catchAllStringsStart(HASH));
            Bytes end = Bytes.wrap(TypedValueEncoder.catchAllStringsEnd(HASH));
            expect(anyOf(kind.hasDedicated() ? termRange(A.strings, utf8("x"), false, null, false) : null,
                         kind.hasCatchAll() ? termRange(Fields.CATCH_ALL, Bytes.wrap(value("\"x\"")), false, end,
                                                        false)
                                            : null,
                         CUT))
            .check("{\"a\":{\"$gt\":\"x\"}}", kind);
            expect(anyOf(kind.hasDedicated() ? termRange(A.strings, null, false, utf8("x"), true) : null,
                         kind.hasCatchAll() ? termRange(Fields.CATCH_ALL, start, true, Bytes.wrap(value("\"x\"")),
                                                        true)
                                            : null,
                         CUT))
            .check("{\"a\":{\"$lte\":\"x\"}}", kind);
            // a capped bound is inclusive
            expect(anyOf(kind.hasDedicated() ? termRange(A.strings, null, false, utf8("abcdefgh"), true) : null,
                         kind.hasCatchAll() ? termRange(Fields.CATCH_ALL, start, true, Bytes.wrap(value(CAPPED)),
                                                        true)
                                            : null,
                         CUT))
            .check("{\"a\":{\"$lt\":\"abcdefghij\"}}", kind);
        }
    }

    @Test
    public void testRangesOfBooleans() throws Exception
    {
        for (Kind kind : Kind.values())
        {
            assertQuery("{\"a\":{\"$gt\":false}}", kind,
                        anyOf(kind.hasDedicated() ? terms(A.booleans, FieldValue.ONE) : null,
                              kind.hasCatchAll() ? term(Fields.CATCH_ALL, value("true")) : null,
                              CUT));
            assertQuery("{\"a\":{\"$lte\":true}}", kind,
                        anyOf(kind.hasDedicated() ? terms(A.booleans, FieldValue.ZERO, FieldValue.ONE) : null,
                              kind.hasCatchAll() ? terms(Fields.CATCH_ALL, value("false"), value("true")) : null,
                              CUT));
            assertQuery("{\"a\":{\"$gt\":true}}", kind, noDocument());
            assertQuery("{\"a\":{\"$lt\":false}}", kind, noDocument());
        }
    }

    /**
     * The bounds of one type on one path of a conjunction are one range, however the filter is written.
     */
    @Test
    public void testRangesOnOnePath() throws Exception
    {
        for (Kind kind : Kind.values())
        {
            QueryDescription numbers = numbers(kind, 1, Math.nextDown(5.0));
            for (String filter : new String[]{ "{\"a\":{\"$gte\":1,\"$lt\":5}}",
                                               "{\"$and\":[{\"a\":{\"$gte\":1}},{\"a\":{\"$lt\":5}}]}",
                                               "{\"$not\":{\"$or\":[{\"a\":{\"$lt\":1}},{\"a\":{\"$gte\":5}}]}}",
                                               "{\"$and\":[{\"a\":{\"$gte\":0}},{\"a\":{\"$gte\":1}}," +
                                               "{\"a\":{\"$lte\":9}},{\"a\":{\"$lt\":5}}]}" })
                expect(anyOf(numbers, kind.hasCatchAll() ? numberPoints(1, Math.nextDown(5.0)) : null, CUT))
                .check(filter, kind);

            // exclusive bounds that are large longs
            long low = 9007199254740993L;
            long high = 9007199254740999L;
            expect(anyOf(kind.hasDedicated() ? andNot(numbers(kind, low, high),
                                                      or(List.of(longRange(A.largeLongs, low - 1, low),
                                                                 longRange(A.largeLongs, high, high + 2))))
                                             : null,
                         kind.hasCatchAll() ? andNot(numberPoints(low, high),
                                                     or(List.of(longTerms(low - 1, low), longTerms(high, high + 2))))
                                            : null,
                         CUT))
            .check("{\"a\":{\"$gt\":" + low + ",\"$lt\":" + high + "}}", kind);

            expect(anyOf(kind.hasDedicated() ? longRange(A.dates, 6, 9) : null,
                         kind.hasCatchAll() ? pointRange(Fields.CATCH_ALL_POINTS,
                                                         Bytes.wrap(Encodings.datePoint(HASH, 6)),
                                                         Bytes.wrap(Encodings.datePoint(HASH, 9)))
                                            : null,
                         CUT))
            .check("{\"a\":{\"$gt\":{\"$date\":5},\"$lte\":{\"$date\":9}}}", kind);
            assertQuery("{\"a\":{\"$gte\":false,\"$lt\":true}}", kind,
                        anyOf(kind.hasDedicated() ? terms(A.booleans, FieldValue.ZERO) : null,
                              catchAll(kind, value("false")), CUT));

            assertStrings(kind, "\"$gte\":\"x\",\"$lt\":\"y\"", "x", true, "y", false);
            // the narrower of two equal bounds
            assertStrings(kind, "\"$gte\":\"x\",\"$gt\":\"x\",\"$lte\":\"y\"", "x", false, "y", true);
            // a capped bound is inclusive, on each side
            assertStrings(kind, "\"$gt\":\"abcdefghij\",\"$lt\":\"abcdefghzz\"", "abcdefgh", true, "abcdefgh", true);
            assertStrings(kind, "\"$gt\":\"abc\",\"$lt\":\"abcdefghzz\"", "abc", false, "abcdefgh", true);

            // no value is in both
            for (String bounds : new String[]{ "\"$gte\":5,\"$lt\":5", "\"$gt\":6,\"$lt\":5",
                                               "\"$gt\":\"x\",\"$lte\":\"x\"",
                                               "\"$gt\":false,\"$lt\":true",
                                               "\"$gt\":{\"$date\":9223372036854775807},\"$lt\":{\"$date\":5}",
                                               "\"$gte\":{\"$date\":5},\"$lt\":{\"$date\":5}" })
                assertQuery("{\"a\":{" + bounds + "}}", kind, noDocument());
        }
    }

    private static void assertStrings(Kind kind, String bounds, String lower, boolean lowerInclusive, String upper,
                                      boolean upperInclusive) throws Exception
    {
        expect(anyOf(kind.hasDedicated() ? termRange(A.strings, utf8(lower), lowerInclusive, utf8(upper),
                                                     upperInclusive)
                                         : null,
                     kind.hasCatchAll() ? termRange(Fields.CATCH_ALL, Bytes.wrap(value('"' + lower + '"')),
                                                    lowerInclusive, Bytes.wrap(value('"' + upper + '"')),
                                                    upperInclusive)
                                        : null,
                     CUT))
        .check("{\"a\":{" + bounds + "}}", kind);
    }

    private static QueryDescription numbers(Kind kind, double lower, double upper)
    {
        return kind.hasDedicated() ? doubleRange(A.numbers, lower, upper) : null;
    }

    /**
     * Ranges in a disjunction or in two groups, and with bounds of two types, stay apart.
     */
    @Test
    public void testRangesThatAreNotOne() throws Exception
    {
        QueryDescription atLeast = or(List.of(numbers(Kind.DEDICATED, 1, Double.POSITIVE_INFINITY), CUT));
        QueryDescription below = or(List.of(numbers(Kind.DEDICATED, Double.NEGATIVE_INFINITY, Math.nextDown(5.0)),
                                            CUT));
        assertQuery("{\"$or\":[{\"a\":{\"$gte\":1}},{\"a\":{\"$lt\":5}}]}", Kind.DEDICATED,
                    or(List.of(atLeast, below)));
        assertQuery("{\"$not\":{\"a\":{\"$lt\":1,\"$gte\":5}}}", Kind.DEDICATED, or(List.of(atLeast, below)));
        QueryDescription string = or(List.of(termRange(A.strings, null, false, utf8("x"), false), CUT));
        assertQuery("{\"a\":{\"$gte\":1,\"$lt\":\"x\"}}", Kind.DEDICATED, and(List.of(atLeast, string)));
        assertQuery("{\"$and\":[{\"a\":{\"$gte\":1,\"$lt\":5}},{\"a\":{\"$gte\":1}}]}", Kind.DEDICATED,
                    and(List.of(or(List.of(numbers(Kind.DEDICATED, 1, Math.nextDown(5.0)), CUT)), atLeast)));
        // the range takes the place of its first bound
        QueryDescription exists = or(List.of(term(Fields.EXISTS, Encodings.pathTerm("a")), CUT));
        assertQuery("{\"$and\":[{\"a\":{\"$gte\":1}},{\"a\":{\"$exists\":true}},{\"a\":{\"$lt\":\"x\"}}," +
                    "{\"a\":{\"$lt\":5}}]}", Kind.DEDICATED,
                    and(List.of(or(List.of(numbers(Kind.DEDICATED, 1, Math.nextDown(5.0)), CUT)), exists, string)));
    }

    /**
     * A range compares the one value at the path, and never the elements of an array: so a document that passes two
     * ranges has a value that is in both. An array with an element for each bound passes neither.
     */
    @Test
    public void testMatchesOfRangesOnOnePath() throws Exception
    {
        String between = "{\"a\":{\"$gte\":1,\"$lt\":5}}";
        assertMatches(between, "{\"a\":3}", "{\"a\":1}", "{\"a\":4.999}", "{\"a\":[0,10],\"a\":3}");
        assertMatches("{\"$and\":[{\"a\":{\"$gte\":1}},{\"a\":{\"$lt\":5}}]}", "{\"a\":3}", "{\"a\":1}",
                      "{\"a\":4.999}", "{\"a\":[0,10],\"a\":3}");
        assertMatches("{\"$not\":{\"$or\":[{\"a\":{\"$lt\":1}},{\"a\":{\"$gte\":5}}]}}", "{\"a\":3}", "{\"a\":1}",
                      "{\"a\":4.999}", "{\"a\":[0,10],\"a\":3}");
        // outside, not between
        assertMatches("{\"$not\":" + between + '}', "{\"a\":0}", "{\"a\":5}");
        assertMatches("{\"a\":{\"$gte\":1,\"$lt\":\"x\"}}");
        assertMatches("{\"a\":{\"$gte\":\"3\",\"$lt\":\"x\"}}", "{\"a\":\"3\"}", "{\"a\":\"abcdefghm\"}");
        assertMatches("{\"a\":{\"$gt\":\"abcdefghj\",\"$lt\":\"abcdefghz\"}}", "{\"a\":\"abcdefghm\"}");
        assertMatches("{\"a\":{\"$gt\":{\"$date\":2},\"$lt\":{\"$date\":4}}}", "{\"a\":{\"$date\":3}}");
        assertMatches("{\"a\":{\"$gte\":false,\"$lte\":true}}", "{\"a\":true}");
        // an element at a known position is the value of its own path
        assertMatches("{\"a.1\":{\"$gte\":1,\"$lt\":5}}", "{\"a\":[9,3]}");
    }

    /** The filter accepts exactly these of the documents, and the query of each kind of path selects them. */
    private static void assertMatches(String filter, String... accepted) throws Exception
    {
        String[] documents = { "{\"a\":3}", "{\"a\":1}", "{\"a\":4.999}", "{\"a\":0}", "{\"a\":5}", "{\"a\":[0,10]}",
                               "{\"a\":[3]}", "{\"a\":[9,3]}", "{\"a\":[]}", "{\"a\":[0,\"b\"]}",
                               "{\"a\":[0,10],\"a\":3}", "{\"a\":3,\"a\":[0,10]}", "{\"a\":\"3\"}", "{\"a\":\"x\"}",
                               "{\"a\":\"abcdefghm\"}",
                               "{\"a\":true}", "{\"a\":null}", "{\"a\":{\"b\":3}}", "{\"a\":{\"$date\":3}}",
                               "{\"b\":3}", "{}" };
        QueryExpression expression = parse(filter);
        List<String> matches = new ArrayList<>();
        for (String json : documents)
        {
            boolean isAccepted = new JsonMatcher(ids(expression)).matches(utf8Buffer("k"), utf8Buffer(json),
                                                                          () -> false);
            if (isAccepted)
                matches.add(json);
            for (Kind kind : Kind.values())
            {
                DocumentBuilder builder = new DocumentBuilder(settings(), paths(kind));
                boolean isSelected = DescriptionMatcher.matches(build(filter, kind),
                                                                RandomQueriesTest.document(builder, "k", 1, json));
                // strings with the same first eight bytes are candidates too
                if (isAccepted || !json.contains("abcdefgh"))
                    assertThat(isSelected).as(filter + " on " + json + ", " + kind).isEqualTo(isAccepted);
            }
        }
        assertThat(matches).as(filter).containsExactlyInAnyOrder(accepted);
    }

    @Test
    public void testExistsAndSize() throws Exception
    {
        QueryDescription exists = term(Fields.EXISTS, Encodings.pathTerm("a"));
        for (Kind kind : Kind.values())
        {
            assertQuery("{\"a\":{\"$exists\":true}}", kind, or(List.of(exists, CUT)));
            assertQuery("{\"a\":{\"$exists\":false}}", kind, andNot(VALID, exists));
            QueryDescription catchAllSize = kind.hasCatchAll() ? term(Fields.CATCH_ALL,
                                                                      TypedValueEncoder.catchAllLength(HASH, 2))
                                                               : null;
            QueryDescription dedicatedSize = kind.hasDedicated() ? longs(A.lengths, List.of(2L)) : null;
            QueryDescription size = anyOf(catchAllSize, dedicatedSize);
            assertQuery("{\"a\":{\"$size\":2}}", kind, anyOf(catchAllSize, dedicatedSize, CUT));
            assertQuery("{\"$not\":{\"a\":{\"$size\":2}}}", kind, andNot(VALID, size));
            // no array is that long: a query without documents in the place of the operator
            assertQuery("{\"a\":{\"$size\":2147483648}}", kind, noDocument());
            assertQuery("{\"$not\":{\"a\":{\"$size\":2147483648}}}", kind, VALID);
            assertQuery("{\"a\":{\"$size\":2147483647}}", kind,
                        anyOf(kind.hasCatchAll() ? term(Fields.CATCH_ALL,
                                                        TypedValueEncoder.catchAllLength(HASH, Integer.MAX_VALUE))
                                                 : null,
                              kind.hasDedicated() ? longs(A.lengths, List.of((long) Integer.MAX_VALUE)) : null,
                              CUT));
        }
    }

    /**
     * The negations subtract what a field shows for certain: a capped string shows nothing.
     */
    @Test
    public void testNegations() throws Exception
    {
        for (Kind kind : Kind.values())
        {
            assertQuery("{\"a\":{\"$ne\":\"x\"}}", kind,
                        andNot(VALID, anyOf(strings(kind, "x"), catchAll(kind, value("\"x\""), element("\"x\"")),
                                            elements(kind, "\"x\""))));
            assertQuery("{\"a\":{\"$ne\":null}}", kind, andNot(VALID, term(Fields.NULLS, Encodings.pathTerm("a"))));
            assertQuery("{\"a\":{\"$ne\":[1]}}", kind,
                        andNot(VALID, anyOf(kind.hasDedicated() ? terms(A.containers,
                                                                        ENCODER.typedValue(literal("[1]")))
                                                                : null,
                                            catchAll(kind, value("[1]")))));
            assertQuery("{\"a\":{\"$ne\":\"abcdefghij\"}}", kind, VALID);

            assertQuery("{\"a\":{\"$nin\":[\"abcdefghij\",null]}}", kind,
                          andNot(VALID, anyOf(term(Fields.NULLS, Encodings.pathTerm("a")),
                                              elements(kind, "null"),
                                              catchAll(kind, element("null")))));
            assertQuery("{\"a\":{\"$nin\":[\"abcdefghij\"]}}", kind, VALID);

            QueryDescription x = anyOf(strings(kind, "x"), catchAll(kind, value("\"x\""), element("\"x\"")),
                                       elements(kind, "\"x\""));
            assertQuery("{\"$not\":{\"a\":{\"$all\":[\"x\"]}}}", kind, andNot(VALID, x));
            assertQuery("{\"$not\":{\"a\":{\"$all\":[\"x\",\"abcdefghij\"]}}}", kind, VALID);
        }
    }

    @Test
    public void testGroups() throws Exception
    {
        QueryDescription exists = or(List.of(term(Fields.EXISTS, Encodings.pathTerm("a")), CUT));
        QueryDescription missing = andNot(VALID, term(Fields.EXISTS, Encodings.pathTerm("a")));
        assertQuery("{\"$or\":[{\"a\":{\"$exists\":true}},{\"$and\":[{\"a\":{\"$exists\":false}},{\"a\":{\"$size\":" +
                    "2147483648}}]}]}", Kind.DEDICATED,
                    or(List.of(exists, and(List.of(missing, noDocument())))));
    }

    /**
     * A range with no value is a query without documents in the place of the operator, also inside a group and negated.
     */
    @Test
    public void testExtremeDateInsideLargerFilter() throws Exception
    {
        byte[] hashB = Encodings.pathHash("b");
        QueryDescription one = or(List.of(terms(Fields.CATCH_ALL, ENCODER.catchAllValue(hashB, literal("1")),
                                                ENCODER.catchAllElement(hashB, literal("1"))),
                                          cuts(Cut.at(""), Cut.below(""), Cut.at("b"), Cut.below("b"))));
        assertQuery("{\"$or\":[{\"a\":{\"$gt\":{\"$date\":9223372036854775807}}},{\"b\":1}]}", Kind.DEDICATED,
                    or(List.of(noDocument(), one)));
        assertQuery("{\"$and\":[{\"$not\":{\"a\":{\"$lte\":{\"$date\":9223372036854775807}}}},{\"b\":1}]}",
                    Kind.DEDICATED, and(List.of(noDocument(), one)));
        assertQuery("{\"$and\":[{\"$not\":{\"a\":{\"$gte\":{\"$date\":-9223372036854775808}}}},{\"b\":1}]}",
                    Kind.DEDICATED, and(List.of(noDocument(), one)));
    }

    /**
     * Each way of writing 2^63 gives the same query, which is a member of the disjunction once.
     */
    @Test
    public void testTwoTo63Once() throws Exception
    {
        QueryDescription twoTo63 = andNot(doubles(A.numbers, List.of(0x1p63)),
                                          longRange(A.largeLongs, 1L << 53, Long.MAX_VALUE));
        String literal = "9223372036854775808";
        assertQuery("{\"a\":{\"$in\":[9223372036854775808,9223372036854775808.0,9.223372036854775808e18]}}",
                    Kind.DEDICATED, anyOf(elements(Kind.DEDICATED, literal), twoTo63, CUT_PLUS));
        assertQuery("{\"a\":{\"$nin\":[9223372036854775808,9.223372036854775808e18]}}", Kind.DEDICATED,
                    andNot(VALID, anyOf(elements(Kind.DEDICATED, literal), twoTo63)));
    }

    /**
     * Two catch-all paths whose hashes start with the same 63 bits share the points of their numbers and dates: a
     * document with a number at one is a candidate of a range at the other.
     */
    @Test
    public void testCatchAllPathsWithTheSamePrefix() throws Exception
    {
        String one = "k73b1442626a11fce";
        String other = "ke699ff3d783e0ae0";
        assertThat(Encodings.pathHash(one)).isNotEqualTo(Encodings.pathHash(other));
        assertThat(Encodings.numberPoint(Encodings.pathHash(one), 5))
        .isEqualTo(Encodings.numberPoint(Encodings.pathHash(other), 5));
        assertThat(Encodings.datePoint(Encodings.pathHash(one), 5))
        .isEqualTo(Encodings.datePoint(Encodings.pathHash(other), 5));

        DocumentBuilder builder = new DocumentBuilder(settings(), DedicatedPaths.create(0, List.of()));
        assertFalseCandidate(builder, "{\"" + one + "\":9223372036854775296}", "{\"" + other + "\":{\"$gte\":-1}}");
        assertFalseCandidate(builder, "{\"" + one + "\":{\"$date\":5}}",
                             "{\"" + other + "\":{\"$lt\":{\"$date\":6}}}");
    }

    private static void assertFalseCandidate(DocumentBuilder builder, String json, String filter) throws Exception
    {
        DocumentDescription document = RandomQueriesTest.document(builder, "k", 1, json);
        QueryDescription query = build(new QueryBuilder(settings()), filter, DedicatedPaths.create(0, List.of()));
        assertThat(DescriptionMatcher.matches(query, document)).as(filter).isTrue();
        QueryExpression expression = parse(filter);
        ObjectValue root = DocumentParser.parse(utf8Buffer(json), MAX_NUMBER_LENGTH, DocumentParser.UNLIMITED_VALUES,
                                                IndexedPaths.EVERYTHING)
                                         .root();
        assertThat(FilterSemantics.accepts(expression.filter(), ids(expression), root, utf8Buffer("k"))).isFalse();
    }

    /**
     * The strings that begin with a literal, as the value and as elements of an array, in the fields of both kinds of
     * paths. A literal of eight bytes or more takes the strings with the same first eight.
     */
    @Test
    public void testStringsThatBeginWithALiteral() throws Exception
    {
        byte[] value = TypedValueEncoder.catchAllStringsStart(HASH);
        byte[] element = TypedValueEncoder.catchAllStringElementsStart(HASH);
        byte[] typed = TypedValueEncoder.stringsStart();
        assertThat(QueryBuilder.stringsFrom(Fields.CATCH_ALL, value, "", MAX_EXACT_BYTES))
        .isEqualTo(termRange(Fields.CATCH_ALL, Bytes.wrap(value), true,
                             Bytes.wrap(TypedValueEncoder.catchAllStringsEnd(HASH)), false));
        byte[] elementsEnd = element.clone();
        elementsEnd[elementsEnd.length - 1] = 0x51;
        assertThat(QueryBuilder.stringsFrom(Fields.CATCH_ALL, element, "", MAX_EXACT_BYTES))
        .isEqualTo(termRange(Fields.CATCH_ALL, Bytes.wrap(element), true, Bytes.wrap(elementsEnd), false));
        assertThat(QueryBuilder.stringsFrom(A.elements, typed, "", MAX_EXACT_BYTES))
        .isEqualTo(termRange(A.elements, Bytes.wrap((byte) 0x50), true, Bytes.wrap((byte) 0x51), false));
        String[] documents = { "\"ab\"", "\"abc\"", "\"ac\"", "\"a\"", "\"abcdefghij\"", "\"abcdefgi\"",
                               "5", "true", "null", "{\"ab\":1}", "[]" };
        for (Kind kind : Kind.values())
        {
            DocumentBuilder builder = new DocumentBuilder(settings(), paths(kind));
            for (String literal : List.of("", "ab", "abcdefgh", "abcdefghxy"))
            {
                String start = literal.substring(0, Math.min(literal.length(), MAX_EXACT_BYTES));
                QueryDescription values = or(stringsFrom(kind, new byte[0], value, literal, A.strings));
                QueryDescription elements = or(stringsFrom(kind, typed, element, literal, A.elements));
                for (String json : documents)
                {
                    boolean expected = json.startsWith("\"" + start);
                    DocumentDescription alone = RandomQueriesTest.document(builder, "k", 1, "{\"a\":" + json + '}');
                    DocumentDescription inArray = RandomQueriesTest.document(builder, "k", 1,
                                                                             "{\"a\":[0," + json + "]}");
                    String context = kind + " " + literal + " " + json;
                    assertThat(DescriptionMatcher.matches(values, alone)).as(context).isEqualTo(expected);
                    assertThat(DescriptionMatcher.matches(elements, alone)).as(context).isFalse();
                    assertThat(DescriptionMatcher.matches(values, inArray)).as(context).isFalse();
                    assertThat(DescriptionMatcher.matches(elements, inArray)).as(context).isEqualTo(expected);
                }
            }
        }
    }

    private static List<QueryDescription> stringsFrom(Kind kind, byte[] dedicatedPrefix, byte[] catchAllPrefix,
                                                      String literal, FieldDescription dedicated)
    {
        List<QueryDescription> queries = new ArrayList<>();
        if (kind.hasDedicated())
            queries.add(QueryBuilder.stringsFrom(dedicated, dedicatedPrefix, literal, MAX_EXACT_BYTES));
        if (kind.hasCatchAll())
            queries.add(QueryBuilder.stringsFrom(Fields.CATCH_ALL, catchAllPrefix, literal, MAX_EXACT_BYTES));
        return queries;
    }

    /**
     * A prepared query gives in each shard the query of its set of dedicated paths.
     */
    @Test
    public void testPreparedQueryInEachShard() throws Exception
    {
        String filter = "{\"$or\":[{\"a\":{\"$in\":[1,\"x\"]}},{\"_id\":\"k\"},{\"a.0\":{\"$exists\":false}}]}";
        QueryExpression expression = parse(filter);
        QueryBuilder.PreparedQuery prepared = new QueryBuilder(settings()).prepare(expression.filter(),
                                                                                    ids(expression));
        for (int round = 0; round < 2; round++)
        {
            for (Kind kind : new Kind[]{ Kind.BOTH, Kind.CATCH_ALL, Kind.DEDICATED })
            {
                assertThat(prepared.bind(paths(kind))).as(kind.toString()).isEqualTo(build(filter, kind));
                assertThat(prepared.bind(paths(kind))).isNotEqualTo(build(filter, kind == Kind.DEDICATED
                                                                                  ? Kind.CATCH_ALL
                                                                                  : Kind.DEDICATED));
            }
        }
    }

    /**
     * Every document with a vector has the mark of a cut there, which leaves nothing to tell but on what is inside.
     */
    @Test
    public void testUndecidedVectors() throws Exception
    {
        DocumentSettings settings = DocumentSettings.builder().vectorPaths(PathTree.of(List.of("v"))).build();
        DocumentBuilder builder = new DocumentBuilder(settings, paths(Kind.CATCH_ALL));
        DocumentDescription document = RandomQueriesTest.document(builder, "k", 1, "{\"v\":[1,2],\"a\":1}");
        assertThat(DescriptionMatcher.has(document, Fields.CUTS)).isTrue();
        assertThat(isUndecided("{}", settings, document)).isFalse();
        assertThat(isUndecided("{\"a\":1}", settings, document)).isFalse();
        assertThat(isUndecided("{\"v\":{\"$exists\":true}}", settings, document)).isFalse();
        assertThat(isUndecided("{\"v\":{\"$exists\":false}}", settings, document)).isFalse();
        assertThat(isUndecided("{\"v\":{\"$size\":2}}", settings, document)).isTrue();
        assertThat(isUndecided("{\"v\":{\"$ne\":1}}", settings, document)).isTrue();
    }

    private static boolean isUndecided(String filter, DocumentSettings settings, DocumentDescription document)
    throws Exception
    {
        QueryExpression expression = parse(filter);
        QueryDescription undecided = new QueryBuilder(settings).prepare(expression.filter(), ids(expression))
                                                               .bindUndecided(paths(Kind.CATCH_ALL));
        return DescriptionMatcher.matches(undecided, document);
    }

    /**
     * The marks of the path and of each of its ancestors, the root included, but none deeper than the walk goes.
     */
    @Test
    public void testCuts() throws Exception
    {
        String long66 = Strings.repeat("p", 66);
        QueryDescription exists = term(Fields.EXISTS, Encodings.pathTerm("b.&&." + long66));
        assertQuery("{\"b.&&." + long66 + "\":{\"$exists\":true}}", Kind.CATCH_ALL,
                    or(List.of(exists, cuts(Cut.at(""), Cut.below(""), Cut.at("b"), Cut.below("b"), Cut.at("b.&&"),
                                            Cut.below("b.&&"), Cut.at("b.&&." + long66)))));

        DocumentSettings settings = DocumentSettings.builder()
                                                    .limits(DocumentLimits.builder().maxDepth(2).build())
                                                    .build();
        QueryBuilder builder = new QueryBuilder(settings);
        QueryDescription deep = query(builder, "{\"b.c.d\":{\"$exists\":true}}", Kind.CATCH_ALL);
        assertThat(deep).isEqualTo(or(List.of(term(Fields.EXISTS, Encodings.pathTerm("b.c.d")),
                                              cuts(Cut.at(""), Cut.below(""), Cut.at("b"), Cut.below("b"),
                                                   Cut.at("b.c"), Cut.below("b.c")))));
        QueryDescription atLimit = query(builder, "{\"b.c\":{\"$exists\":true}}", Kind.CATCH_ALL);
        assertThat(atLimit).isEqualTo(or(List.of(term(Fields.EXISTS, Encodings.pathTerm("b.c")),
                                                 cuts(Cut.at(""), Cut.below(""), Cut.at("b"), Cut.below("b"),
                                                      Cut.at("b.c")))));
    }

    /**
     * Such a path is never dedicated, whatever the set of the shard says.
     */
    @Test
    public void testPathWithAllDigitSegment() throws Exception
    {
        DedicatedPaths paths = DedicatedPaths.restore(10, List.of(new DedicatedPath("a.00", false, false)));
        QueryDescription query = build(new QueryBuilder(settings()), "{\"a.00\":true}", paths);
        byte[] hash = Encodings.pathHash("a.00");
        QueryDescription expected = or(List.of(terms(Fields.CATCH_ALL,
                                                     ENCODER.catchAllValue(hash, literal("true")),
                                                     ENCODER.catchAllElement(hash, literal("true"))),
                                               cuts(Cut.at(""), Cut.below(""), Cut.at("a"), Cut.below("a"),
                                                    Cut.at("a.00"), Cut.below("a.00"))));
        assertThat(query).isEqualTo(or(List.of(expected, RECHECKED)));
    }

    @Test
    public void testId() throws Exception
    {
        QueryDescription k1 = QueryDescription.terms(FieldDescription.KEY, List.of(keyTerm("k1")));
        QueryDescription keys = QueryDescription.terms(FieldDescription.KEY, List.of(keyTerm("k1"), keyTerm("k2")));
        assertQuery("{\"_id\":\"k1\"}", Kind.DEDICATED, and(List.of(VALID, k1)));
        assertQuery("{\"_id\":{\"$in\":[\"k1\",\"k2\",\"k1\"]}}", Kind.DEDICATED, and(List.of(VALID, keys)));
        assertQuery("{\"_id\":{\"$ne\":\"k1\"}}", Kind.DEDICATED, andNot(VALID, k1));
        assertQuery("{\"_id\":{\"$nin\":[\"k1\",\"k2\"]}}", Kind.DEDICATED, andNot(VALID, keys));
        assertQuery("{\"_id\":{\"$gte\":\"k1\"}}", Kind.DEDICATED,
                    termRange(Fields.ID_STRING, utf8("k1"), true, null, false));
        assertQuery("{\"_id\":{\"$lt\":\"abcdefghij\"}}", Kind.DEDICATED,
                      termRange(Fields.ID_STRING, null, false, utf8("abcdefgh"), true));
        assertQuery("{\"_id\":{\"$gte\":\"k1\",\"$lt\":\"k5\"}}", Kind.DEDICATED,
                    termRange(Fields.ID_STRING, utf8("k1"), true, utf8("k5"), false));
        assertQuery("{\"_id\":{\"$gt\":\"abcdefghij\",\"$lt\":\"abcdefghzz\"}}", Kind.DEDICATED,
                    termRange(Fields.ID_STRING, utf8("abcdefgh"), true, utf8("abcdefgh"), true));
        assertQuery("{\"_id\":{\"$gte\":\"k5\",\"$lt\":\"k5\"}}", Kind.DEDICATED, noDocument());
        // a key over 1024 bytes has the hash of its bytes as its term
        String longKey = Strings.repeat("k", 2_000);
        assertQuery("{\"_id\":\"" + longKey + "\"}", Kind.DEDICATED,
                    and(List.of(VALID, QueryDescription.terms(FieldDescription.KEY, List.of(keyTerm(longKey))))));
    }

    /**
     * The matcher would refuse the documents that the query selects in excess, so only this shows them.
     */
    @Test
    public void testDataApiId() throws Exception
    {
        TupleType type = new TupleType(List.of(ByteType.instance, UTF8Type.instance));
        IdType ids = new IdType(type, MAX_NUMBER_LENGTH, IdFormat.DATA_API);
        QueryDescription one = dataApiKeys(type, "2:1");
        assertThat(idQuery(ids, "{\"_id\":\"(2, '1')\"}")).isEqualTo(and(List.of(VALID, one)));
        // the number in any form
        QueryDescription anyOne = QueryDescription.doubles(Fields.ID_NUMBER, List.of(1.0));
        assertThat(idQuery(ids, "{\"_id\":{\"$ne\":\"(2, '1')\"}}")).isEqualTo(andNot(VALID, or(List.of(anyOne, one))));
        long large = 9007199254740993L;
        assertThat(idQuery(ids, "{\"_id\":{\"$nin\":[\"(2, '1')\",\"(2, '" + large + "')\",\"(3, 'true')\"]}}"))
        .isEqualTo(andNot(VALID, or(List.of(QueryDescription.longs(Fields.ID_LARGE_LONG, List.of(large)), anyOne,
                                            dataApiKeys(type, "2:1", "2:" + large, "3:true")))));
        // the other types have no other form, nor has a number that is not representable
        assertThat(idQuery(ids, "{\"_id\":{\"$ne\":\"(1, '1')\"}}")).isEqualTo(andNot(VALID, dataApiKeys(type, "1:1")));
        assertThat(idQuery(ids, "{\"_id\":{\"$ne\":\"(2, '1e400')\"}}"))
        .isEqualTo(andNot(VALID, dataApiKeys(type, "2:1e400")));
        // a range reads the field of the type of its bound
        assertThat(idQuery(ids, "{\"_id\":{\"$gt\":\"(1, 'a')\"}}"))
        .isEqualTo(termRange(Fields.ID_STRING, utf8("a"), false, null, false));
        // bounds of one type are one range
        assertThat(idQuery(ids, "{\"_id\":{\"$gte\":\"(2, '1')\",\"$lte\":\"(2, '5')\"}}"))
        .isEqualTo(doubleRange(Fields.ID_NUMBER, 1, 5));
        assertThat(idQuery(ids, "{\"_id\":{\"$gt\":\"(5, '2')\",\"$lt\":\"(5, '5')\"}}"))
        .isEqualTo(longRange(Fields.ID_DATE, 3, 4));
        assertThat(idQuery(ids, "{\"_id\":{\"$gt\":\"(1, 'a')\",\"$lt\":\"(2, '5')\"}}"))
        .isEqualTo(and(List.of(termRange(Fields.ID_STRING, utf8("a"), false, null, false),
                               doubleRange(Fields.ID_NUMBER, Double.NEGATIVE_INFINITY, Math.nextDown(5.0)))));
    }

    private static QueryDescription idQuery(IdType ids, String filter) throws Exception
    {
        QueryExpression expression = parse(filter);
        QueryDescription query = new QueryBuilder(settings()).prepare(expression.filter(),
                                                                      new IdConditions(expression, ids))
                                                             .bind(paths(Kind.DEDICATED));
        return ((QueryDescription.Or) query).members().get(0);
    }

    private static QueryDescription dataApiKeys(TupleType type, String... keys)
    {
        List<Bytes> terms = new ArrayList<>();
        for (String key : keys)
            terms.add(Bytes.wrap(Encodings.keyTerm(type.fromString(key))));
        return QueryDescription.terms(FieldDescription.KEY, terms);
    }

    /**
     * A literal that gives an empty key is equal to no key, also inside a larger filter and negated.
     */
    @Test
    public void testEmptyKey() throws Exception
    {
        QueryDescription exists = or(List.of(term(Fields.EXISTS, Encodings.pathTerm("a")), CUT));
        assertQuery("{\"_id\":\"\"}", Kind.DEDICATED, noDocument());
        assertQuery("{\"$or\":[{\"_id\":\"\"},{\"a\":{\"$exists\":true}}]}", Kind.DEDICATED,
                    or(List.of(noDocument(), exists)));
        assertQuery("{\"$and\":[{\"_id\":{\"$ne\":\"\"}},{\"a\":{\"$exists\":true}}]}", Kind.DEDICATED,
                    and(List.of(VALID, exists)));
        assertQuery("{\"_id\":{\"$in\":[\"\",\"k1\"]}}", Kind.DEDICATED,
                    and(List.of(VALID, QueryDescription.terms(FieldDescription.KEY, List.of(keyTerm("k1"))))));
        // below every key
        assertQuery("{\"_id\":{\"$gt\":\"\"}}", Kind.DEDICATED,
                    termRange(Fields.ID_STRING, utf8(""), false, null, false));
    }

    /**
     * No conjunction or disjunction passes the limit of the engine with the largest lists and the most conditions.
     */
    @Test
    public void testLargestFilters() throws Exception
    {
        StringBuilder values = new StringBuilder("[");
        for (int i = 0; i < 1_000; i++)
            values.append(i > 0 ? "," : "").append(i);
        values.append(']');
        // as many as an expression can hold
        StringBuilder filter = new StringBuilder("{\"$or\":[");
        for (int i = 0; i < 7; i++)
        {
            filter.append(i > 0 ? "," : "")
                  .append("{\"a\":{\"$in\":").append(values).append("}},")
                  .append("{\"a\":{\"$all\":").append(values).append("}}");
        }
        filter.append("]}");
        for (Kind kind : Kind.values())
        {
            QueryDescription query = build(filter.toString(), kind);
            assertThat(largestCompound(query)).isEqualTo(1_000);
        }
    }

    /**
     * The expected query of the filter, with the documents to recheck.
     */
    private static final class Expected
    {
        private final QueryDescription query;

        private Expected(QueryDescription query)
        {
            this.query = query;
        }

        private void check(String filter, Kind kind) throws Exception
        {
            assertThat(build(filter, kind)).as(filter + " on a " + kind + " path")
                                           .isEqualTo(or(List.of(query, RECHECKED)));
        }
    }

    private static Expected expect(QueryDescription query)
    {
        return new Expected(query);
    }

    private static void assertQuery(String filter, Kind kind, QueryDescription expected) throws Exception
    {
        expect(expected).check(filter, kind);
    }

    private static QueryDescription build(String filter, Kind kind) throws Exception
    {
        return build(new QueryBuilder(settings()), filter, paths(kind));
    }

    private static QueryDescription build(QueryBuilder builder, String filter, DedicatedPaths paths) throws Exception
    {
        QueryExpression expression = parse(filter);
        return builder.prepare(expression.filter(), ids(expression)).bind(paths);
    }

    /**
     * @return the query of the filter, without the documents that every query selects
     */
    private static QueryDescription query(QueryBuilder builder, String filter, Kind kind) throws Exception
    {
        QueryExpression expression = parse(filter);
        QueryDescription query = builder.prepare(expression.filter(), ids(expression)).bind(paths(kind));
        List<QueryDescription> members = ((QueryDescription.Or) query).members();
        assertThat(members.get(1)).isEqualTo(RECHECKED);
        return members.get(0);
    }

    private static DocumentSettings settings()
    {
        return DocumentSettings.builder().maxExactBytes(MAX_EXACT_BYTES).build();
    }

    private static DedicatedPaths paths(Kind kind)
    {
        switch (kind)
        {
            case DEDICATED:
                return DedicatedPaths.restore(10, List.of(new DedicatedPath("a", false, false)));
            case BOTH:
                return DedicatedPaths.restore(10, List.of(new DedicatedPath("a", false, true)));
            default:
                return DedicatedPaths.restore(0, List.of(new DedicatedPath("other", false, false)));
        }
    }

    private static QueryExpression parse(String filter) throws Exception
    {
        ByteBuffer encoded = ReplicaExpression.encode(NONCE, List.of(), utf8Buffer("{\"filter\":" + filter + '}'));
        return QueryExpressionParser.parseReplica(ReplicaExpression.decode(encoded), MAX_NUMBER_LENGTH,
                                                  IndexedPaths.EVERYTHING, TextIndexes.NONE);
    }

    private static IdConditions ids(QueryExpression expression) throws Exception
    {
        return new IdConditions(expression, new IdType(UTF8Type.instance, MAX_NUMBER_LENGTH));
    }

    private static JsonValue literal(String json)
    {
        try
        {
            return DocumentParser.parseExpression(utf8Buffer("{\"v\":" + json + '}'), MAX_NUMBER_LENGTH).root()
                                 .get("v");
        }
        catch (Exception e)
        {
            throw new AssertionError(e);
        }
    }

    private static byte[] value(String literal)
    {
        return ENCODER.catchAllValue(HASH, literal(literal));
    }

    private static byte[] element(String literal)
    {
        return ENCODER.catchAllElement(HASH, literal(literal));
    }

    /**
     * The disjunction of the members that are not {@code null}; one member alone.
     */
    private static QueryDescription anyOf(QueryDescription... members)
    {
        List<QueryDescription> present = new ArrayList<>();
        for (QueryDescription member : members)
        {
            if (member != null)
                present.add(member);
        }
        return present.size() == 1 ? present.get(0) : or(present);
    }

    private static QueryDescription or(List<QueryDescription> members)
    {
        return QueryDescription.or(members);
    }

    private static QueryDescription strings(Kind kind, String... strings)
    {
        if (!kind.hasDedicated())
            return null;
        List<Bytes> terms = new ArrayList<>();
        for (String string : strings)
            terms.add(utf8(string));
        return QueryDescription.terms(A.strings, terms);
    }

    private static QueryDescription elements(Kind kind, String... literals)
    {
        if (!kind.hasDedicated())
            return null;
        List<Bytes> terms = new ArrayList<>();
        for (String literal : literals)
            terms.add(Bytes.wrap(ENCODER.typedValue(literal(literal))));
        return QueryDescription.terms(A.elements, terms);
    }

    private static QueryDescription catchAll(Kind kind, byte[]... terms)
    {
        return kind.hasCatchAll() ? terms(Fields.CATCH_ALL, terms) : null;
    }

    private static QueryDescription numberPoints(double lower, double upper)
    {
        return pointRange(Fields.CATCH_ALL_POINTS, Bytes.wrap(Encodings.numberPoint(HASH, lower)),
                          Bytes.wrap(Encodings.numberPoint(HASH, upper)));
    }

    private static QueryDescription terms(FieldDescription field, byte[]... terms)
    {
        List<Bytes> wrapped = new ArrayList<>();
        for (byte[] term : terms)
            wrapped.add(Bytes.wrap(term));
        return QueryDescription.terms(field, wrapped);
    }

    private static QueryDescription terms(FieldDescription field, Bytes... terms)
    {
        return QueryDescription.terms(field, Arrays.asList(terms));
    }

    private static QueryDescription term(FieldDescription field, byte[] term)
    {
        return QueryDescription.term(field, Bytes.wrap(term));
    }

    private static QueryDescription cuts(Cut... cuts)
    {
        List<Bytes> terms = new ArrayList<>();
        for (Cut cut : cuts)
            terms.add(Bytes.wrap(Encodings.cutTerm(cut)));
        return QueryDescription.terms(Fields.CUTS, terms);
    }

    private static Bytes keyTerm(String key)
    {
        return Bytes.wrap(Encodings.keyTerm(utf8Buffer(key)));
    }

    private static Bytes utf8(String text)
    {
        return Bytes.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    private static ByteBuffer utf8Buffer(String text)
    {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    private static int largestCompound(QueryDescription query)
    {
        if (query instanceof QueryDescription.And)
            return largest(((QueryDescription.And) query).members());
        if (query instanceof QueryDescription.Or)
            return largest(((QueryDescription.Or) query).members());
        if (query instanceof QueryDescription.AndNot)
            return Math.max(largestCompound(((QueryDescription.AndNot) query).included()),
                            largestCompound(((QueryDescription.AndNot) query).excluded()));
        return 0;
    }

    private static int largest(List<QueryDescription> members)
    {
        int largest = members.size();
        for (QueryDescription member : members)
            largest = Math.max(largest, largestCompound(member));
        return largest;
    }

    private static QueryDescription wildcard(FieldDescription field, byte[] prefix, WildcardPattern pattern,
                                             boolean certain)
    {
        return QueryDescription.wildcard(field, Bytes.wrap(prefix), pattern, MAX_EXACT_BYTES, certain);
    }

    private static List<QueryDescription> wildcards(Kind kind, WildcardPattern pattern, boolean certain)
    {
        List<QueryDescription> queries = new ArrayList<>();
        if (kind.hasDedicated())
        {
            queries.add(wildcard(A.strings, new byte[0], pattern, certain));
            queries.add(wildcard(A.elements, TypedValueEncoder.stringsStart(), pattern, certain));
        }
        if (kind.hasCatchAll())
        {
            queries.add(wildcard(Fields.CATCH_ALL, TypedValueEncoder.catchAllStringsStart(HASH), pattern, certain));
            queries.add(wildcard(Fields.CATCH_ALL, TypedValueEncoder.catchAllStringElementsStart(HASH), pattern,
                                 certain));
        }
        return queries;
    }

    private static List<QueryDescription> prefixes(Kind kind, String literal)
    {
        List<QueryDescription> queries = new ArrayList<>();
        queries.addAll(stringsFrom(kind, new byte[0], TypedValueEncoder.catchAllStringsStart(HASH), literal,
                                   A.strings));
        queries.addAll(stringsFrom(kind, TypedValueEncoder.stringsStart(),
                                   TypedValueEncoder.catchAllStringElementsStart(HASH), literal, A.elements));
        return queries;
    }

    private static Set<QueryDescription> membersOf(QueryDescription query)
    {
        return new HashSet<>(((QueryDescription.Or) query).members());
    }

    /**
     * A pattern takes the strings of which a term has the beginning, its negation excludes only whole ones.
     */
    @Test
    public void testWildcard() throws Exception
    {
        WildcardPattern pattern = WildcardPattern.builder().literal((byte) 'x').anyString().literal((byte) 'y').build();
        for (Kind kind : Kind.values())
        {
            List<QueryDescription> expected = wildcards(kind, pattern, false);
            expected.add(CUT_PLUS);
            QueryDescription.Or found = (QueryDescription.Or) build("{\"a\":{\"$wildcard\":\"x*y\"}}", kind);
            assertThat(found.members().get(1)).isEqualTo(RECHECKED);
            assertThat(membersOf(found.members().get(0))).isEqualTo(new HashSet<>(expected));

            found = (QueryDescription.Or) build("{\"$not\":{\"a\":{\"$wildcard\":\"x*y\"}}}", kind);
            QueryDescription.AndNot negation = (QueryDescription.AndNot) found.members().get(0);
            assertThat(negation.included()).isEqualTo(VALID);
            assertThat(membersOf(negation.excluded())).isEqualTo(new HashSet<>(wildcards(kind, pattern, true)));
        }
    }

    /**
     * A pattern that is a prefix is a range, whose strings are certain unless the literal is longer than a term.
     */
    @Test
    public void testWildcardOfAPrefix() throws Exception
    {
        for (Kind kind : Kind.values())
        {
            for (String literal : List.of("", "ab", "abcdefg", "abcdefgh", "abcde\u20ac", "abcdefghij",
                                          "abcdef\u20ac"))
            {
                String filter = "{\"a\":{\"$wildcard\":\"" + literal + "*\"}}";
                List<QueryDescription> expected = prefixes(kind, literal);
                QueryDescription.Or found = (QueryDescription.Or) build("{\"$not\":" + filter + '}', kind);
                boolean isCut = literal.getBytes(StandardCharsets.UTF_8).length > MAX_EXACT_BYTES;
                QueryDescription negation = found.members().get(0);
                if (isCut)
                    assertThat(negation).as(filter).isEqualTo(VALID);
                else
                    assertThat(membersOf(((QueryDescription.AndNot) negation).excluded()))
                    .as(filter).isEqualTo(new HashSet<>(expected));
                expected.add(CUT_PLUS);
                assertThat(membersOf(((QueryDescription.Or) build(filter, kind)).members().get(0)))
                .as(filter).isEqualTo(new HashSet<>(expected));
            }
        }
    }

    /**
     * For the matcher a conjunction may leave out each whole member with a pattern, and has another member; no other
     * node may leave out anything.
     */
    @Test
    public void testPatternsThatTheMatcherVerifies() throws Exception
    {
        String son = "{\"a\":{\"$wildcard\":\"*son*\"}}";
        String or = "{\"$or\":[" + son + ",{\"a\":5}]}";
        for (String filter : List.of(son, or, "{\"$not\":" + son + '}'))
        {
            QueryDescription.And and = forMatcher(filter);
            assertThat(and.members()).as(filter).hasSize(2);
            assertThat(and.members().get(0))
            .isEqualTo(((QueryDescription.Or) build(filter, Kind.BOTH)).members().get(0));
            assertThat(and.members().get(1)).isEqualTo(VALID);
            assertThat(and.mayBeLeftOut(0)).isTrue();
            assertThat(and.mayBeLeftOut(1)).isFalse();

            and = forMatcher("{\"$and\":[{\"b\":5}," + filter + "]}");
            assertThat(and.members()).as(filter).hasSize(2);
            assertThat(and.mayBeLeftOut(0)).isFalse();
            assertThat(and.mayBeLeftOut(1)).isTrue();
        }
        // a conjunction inside a disjunction
        QueryDescription.And root = forMatcher("{\"$or\":[{\"$and\":[{\"b\":5}," + son + "]},{\"b\":6}]}");
        QueryDescription.Or members = (QueryDescription.Or) root.members().get(0);
        QueryDescription.And inner = (QueryDescription.And) members.members().get(0);
        assertThat(inner.mayBeLeftOut(0)).isFalse();
        assertThat(inner.mayBeLeftOut(1)).isTrue();
        // without a pattern to walk it is the same query
        for (String filter : List.of("{\"a\":5}", "{\"$and\":[{\"b\":5},{\"a\":{\"$wildcard\":\"x*\"}}]}"))
        {
            QueryExpression expression = parse(filter);
            assertThat(new QueryBuilder(settings()).prepare(expression.filter(), ids(expression))
                                                   .bindForMatcher(paths(Kind.BOTH)))
            .isEqualTo(build(filter, Kind.BOTH));
        }
    }

    private static QueryDescription.And forMatcher(String filter) throws Exception
    {
        QueryExpression expression = parse(filter);
        QueryDescription query = new QueryBuilder(settings()).prepare(expression.filter(), ids(expression))
                                                             .bindForMatcher(paths(Kind.BOTH));
        assertThat(((QueryDescription.Or) query).members().get(1)).isEqualTo(RECHECKED);
        return (QueryDescription.And) ((QueryDescription.Or) query).members().get(0);
    }

    /**
     * At a value path the member terms decide; at another one the object may have the value or not.
     */
    @Test
    public void testHasValue() throws Exception
    {
        QueryDescription member = QueryDescription.term(Fields.CATCH_ALL,
                                                        Bytes.wrap(new TypedValueEncoder(MAX_EXACT_BYTES)
                                                                   .memberValue(HASH, JsonValue.string("0123456789"))));
        QueryDescription exists = QueryDescription.term(Fields.EXISTS, Bytes.wrap(Encodings.pathTerm("a")));
        String filter = "{\"a\":{\"$hasValue\":\"0123456789\"}}";
        String negation = "{\"$not\":" + filter + '}';
        for (Kind kind : Kind.values())
        {
            assertThat(build(filter, kind)).isEqualTo(or(List.of(or(List.of(exists, CUT)), RECHECKED)));
            assertThat(build(negation, kind)).isEqualTo(or(List.of(VALID, RECHECKED)));
            assertThat(buildAtValuePath(filter, kind)).isEqualTo(or(List.of(or(List.of(member, CUT_PLUS)), RECHECKED)));
            assertThat(buildAtValuePath(negation, kind)).isEqualTo(or(List.of(andNot(VALID, member), RECHECKED)));
        }
    }

    private static QueryDescription buildAtValuePath(String filter, Kind kind) throws Exception
    {
        DocumentSettings settings = DocumentSettings.builder().maxExactBytes(MAX_EXACT_BYTES).valuePaths(List.of("a"))
                                                    .idType(UTF8Type.instance).build();
        QueryExpression expression = parse(filter);
        return new QueryBuilder(settings).prepare(expression.filter(), ids(expression)).bind(paths(kind));
    }
}
