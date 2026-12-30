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

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.common.base.Strings;
import org.junit.Test;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.index.json.engine.LuceneTextAnalyzer;
import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.index.json.engine.TextAnalyzer;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.IndexedPaths;
import org.apache.cassandra.index.json.model.PathPattern;
import org.apache.cassandra.index.json.model.PathTree;
import org.apache.cassandra.index.json.query.FilterLimits;
import org.apache.cassandra.index.json.query.IdConditions;
import org.apache.cassandra.index.json.query.IdType;
import org.apache.cassandra.index.json.query.QueryExpression;
import org.apache.cassandra.index.json.query.QueryExpressionParser;
import org.apache.cassandra.index.json.query.TextIndex;
import org.apache.cassandra.index.json.query.TextIndexes;

import static org.apache.cassandra.index.json.matcher.Matchers.NEVER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class JsonMatcherTest
{
    private static final ByteBuffer KEY = Int32Type.instance.decompose(1);
    private static final String ID = "5b6962dd-3f90-4c93-8f61-eabfa4a803e2";
    private static final String OBJECT_ID = "0123456789abcdef01234567";

    /** A value of each kind; the containers start at {@link #FIRST_CONTAINER}. */
    private static final String[] KINDS = { "null", "true", "7", "\"s\"", "{\"$date\":7}", "{\"$uuid\":\"" + ID + "\"}",
                                            "{\"$objectId\":\"" + OBJECT_ID + "\"}", "{\"$binary\":\"QQ==\"}", "[7]",
                                            "{\"x\":7}", "[]", "{}", "1e400" };
    private static final int BINARY = 7;
    private static final int FIRST_CONTAINER = 8;
    private static final int UNREPRESENTABLE = 12;

    @Test
    public void testEqualityOfEveryKind() throws Exception
    {
        for (int i = 0; i < KINDS.length; i++)
        {
            if (i == BINARY || i == UNREPRESENTABLE)
                continue;
            String literal = KINDS[i];
            boolean isContainer = i >= FIRST_CONTAINER;
            for (int j = 0; j < KINDS.length; j++)
            {
                // [7] has the element 7
                boolean isElement = i == 2 && j == FIRST_CONTAINER;
                assertOperator("$eq", "$ne", literal, KINDS[j], i == j || isElement);
                assertOperator("$in", "$nin", "[\"-\"," + literal + ']', KINDS[j], i == j || isElement);
                assertOperator("$all", null, '[' + literal + ']', KINDS[j], (i == j && !isContainer) || isElement);

                String array = "[\"+\"," + KINDS[j] + ']';
                assertOperator("$eq", "$ne", literal, array, i == j && !isContainer && i != 0);
                assertOperator("$in", "$nin", "[\"-\"," + literal + ']', array, i == j && !isContainer);
                assertOperator("$all", null, '[' + literal + ']', array, i == j);
                // the elements of the elements are not looked at
                String nested = "[[" + KINDS[j] + "]]";
                assertOperator("$eq", "$ne", literal, nested, false);
                assertOperator("$in", "$nin", "[\"-\"," + literal + ']', nested, false);
                assertOperator("$all", null, '[' + literal + ']', nested, literal.equals('[' + KINDS[j] + ']'));
            }
        }
    }

    /**
     * Also with the operator under a {@code $not}.
     */
    private static void assertOperator(String operator, String negation, String operand, String value, boolean expected)
    throws Exception
    {
        String document = "{\"a\":" + value + '}';
        String condition = "{\"a\":{\"" + operator + "\":" + operand + "}}";
        assertMatches(condition, document, expected);
        assertMatches("{\"$not\":" + condition + '}', document, !expected);
        if (negation != null)
            assertMatches("{\"a\":{\"" + negation + "\":" + operand + "}}", document, !expected);
    }

    @Test
    public void testMissingPath() throws Exception
    {
        for (String condition : List.of("null", "5", "{\"$in\":[null,5]}", "{\"$all\":[null]}", "{\"$gt\":4}",
                                        "{\"$gte\":4}", "{\"$lt\":4}", "{\"$lte\":4}", "{\"$size\":0}",
                                        "{\"$exists\":true}"))
            rejects("{\"a\":" + condition + '}', "{}", "{\"b\":null}");
        for (String condition : List.of("{\"$ne\":null}", "{\"$ne\":5}", "{\"$nin\":[null,5]}", "{\"$exists\":false}"))
            accepts("{\"a\":" + condition + '}', "{}", "{\"b\":null}");
        accepts("{\"$not\":{\"a\":{\"$all\":[1]}}}", "{}");
        accepts("{\"$not\":{\"a\":{\"$size\":0}}}", "{}");
        // the opposite of a range is a range
        rejects("{\"$not\":{\"a\":{\"$gt\":4}}}", "{}", "{\"a\":\"x\"}", "{\"a\":5}");
        accepts("{\"$not\":{\"a\":{\"$gt\":4}}}", "{\"a\":3}", "{\"a\":4}");
    }

    @Test
    public void testEqualityWithContainers() throws Exception
    {
        accepts("{\"a\":{\"x\":1}}", "{\"a\":{\"x\":1.0}}", "{\"a\":{\"x\":3,\"x\":1}}");
        rejects("{\"a\":{\"x\":1}}", "{\"a\":[{\"x\":1}]}", "{\"a\":{\"x\":1,\"y\":2}}", "{\"a\":{\"y\":1}}");
        // in the order of the members, and a duplicate has the position of its last occurrence
        rejects("{\"a\":{\"x\":1,\"y\":2}}", "{\"a\":{\"y\":2,\"x\":1}}", "{\"a\":{\"x\":1,\"y\":2,\"x\":1}}");
        accepts("{\"a\":{\"x\":1,\"y\":2}}", "{\"a\":{\"x\":1,\"y\":2}}", "{\"a\":{\"y\":2,\"x\":1,\"y\":2}}");
        accepts("{\"a\":[1,[2,{\"b\":[]}],3]}", "{\"a\":[1,[2,{\"b\":[]}],3]}");
        rejects("{\"a\":[1,[2,{\"b\":[]}],3]}", "{\"a\":[1,[2,{\"b\":[]}],4]}", "{\"a\":[1,[2,{\"b\":{}}],3]}",
                "{\"a\":[1,[2,{\"b\":[]},3]]}");
        accepts("{\"a\":[]}", "{\"a\":[]}");
        rejects("{\"a\":[]}", "{\"a\":[[]]}", "{\"a\":{}}", "{}");
        accepts("{\"a\":[\"" + ID + "\"]}", "{\"a\":[{\"$uuid\":\"" + ID.toUpperCase() + "\"}]}");
        accepts("{\"a\":{\"$uuid\":\"" + ID + "\"}}", "{\"a\":\"" + ID + "\"}");
        rejects("{\"a\":{\"$uuid\":\"" + ID + "\"}}", "{\"a\":\"" + ID.toUpperCase() + "\"}");
    }

    @Test
    public void testAll() throws Exception
    {
        accepts("{\"a\":{\"$all\":[1,2]}}", "{\"a\":[2,3,1]}", "{\"a\":[1,1,2]}");
        rejects("{\"a\":{\"$all\":[1,2]}}", "{\"a\":[1,1]}", "{\"a\":1}", "{\"a\":[[1,2]]}", "{\"a\":[]}");
        accepts("{\"a\":{\"$all\":[1,1.0,1e0]}}", "{\"a\":1}", "{\"a\":[1]}");
        accepts("{\"a\":{\"$all\":[[1],{\"x\":2},null,\"s\"]}}", "{\"a\":[\"s\",null,{\"x\":2},[0],[1]]}");
        rejects("{\"a\":{\"$all\":[[1],{\"x\":2},null,\"s\"]}}", "{\"a\":[\"s\",null,{\"x\":2},[0]]}");
        accepts("{\"a\":{\"$all\":[[1]]}}", "{\"a\":[[1],2]}");
        rejects("{\"a\":{\"$all\":[[1]]}}", "{\"a\":[1]}");
        rejects("{\"a\":{\"$all\":[{\"x\":1}]}}", "{\"a\":{\"x\":1}}");
        accepts("{\"$not\":{\"a\":{\"$all\":[1,2]}}}", "{\"a\":[1]}", "{\"a\":1}");
    }

    @Test
    public void testSize() throws Exception
    {
        accepts("{\"a\":{\"$size\":0}}", "{\"a\":[]}");
        rejects("{\"a\":{\"$size\":0}}", "{\"a\":{}}", "{\"a\":\"\"}", "{\"a\":[1]}", "{\"a\":null}");
        rejects("{\"a\":{\"$size\":1}}", "{\"a\":{\"x\":1}}");
        accepts("{\"a\":{\"$size\":2.0}}", "{\"a\":[1,[2,3]]}");
        // 2^32 + 1 is not 1
        rejects("{\"a\":{\"$size\":4294967297}}", "{\"a\":[1]}");
        accepts("{\"$not\":{\"a\":{\"$size\":4294967297}}}", "{\"a\":[1]}");
    }

    /**
     * Each list is in order.
     */
    @Test
    public void testRanges() throws Exception
    {
        List<List<String>> types = List.of(
            List.of("-1e308", "-9223372036854775808", "-1.5", "0", "5e-324", "9007199254740992", "9007199254740993",
                    "9223372036854775807", "9223372036854775808", "1e308"),
            // by UTF-8 bytes, not by char
            List.of("\"\"", "\"\\u0000\"", "\"a\"", "\"a\\u0000\"", "\"aa\"", "\"b\"", "\"\u20ac\"", "\"\ue000\"",
                    "\"\uffee\"", "\"\ud83d\ude00\"", "\"\ud83d\ude01\""),
            List.of("false", "true"),
            List.of("{\"$date\":-9223372036854775808}", "{\"$date\":-1}", "{\"$date\":0}",
                    "{\"$date\":9223372036854775807}"));
        for (List<String> type : types)
        {
            for (int bound = 0; bound < type.size(); bound++)
            {
                for (int value = 0; value < type.size(); value++)
                    assertRanges(type.get(bound), type.get(value), Integer.compare(value, bound));
                // the elements of an array are not looked at
                for (String other : List.of("null", '[' + type.get(bound) + ']', "{}", "1e400", "{\"$binary\":\"\"}"))
                    assertOutOfRanges(type.get(bound), other);
                for (List<String> otherType : types)
                {
                    if (otherType != type)
                        assertOutOfRanges(type.get(bound), otherType.get(0));
                }
            }
        }
        assertRanges("{\"$uuid\":\"" + ID + "\"}", "\"z\"", 1);
        assertRanges("\"0\"", "{\"$objectId\":\"" + OBJECT_ID + "\"}", 1);
    }

    private static void assertRanges(String bound, String value, int order) throws Exception
    {
        String document = "{\"a\":" + value + '}';
        assertMatches("{\"a\":{\"$gt\":" + bound + "}}", document, order > 0);
        assertMatches("{\"a\":{\"$gte\":" + bound + "}}", document, order >= 0);
        assertMatches("{\"a\":{\"$lt\":" + bound + "}}", document, order < 0);
        assertMatches("{\"a\":{\"$lte\":" + bound + "}}", document, order <= 0);
    }

    private static void assertOutOfRanges(String bound, String value) throws Exception
    {
        for (String range : List.of("$gt", "$gte", "$lt", "$lte"))
        {
            rejects("{\"a\":{\"" + range + "\":" + bound + "}}", "{\"a\":" + value + '}');
            rejects("{\"$not\":{\"a\":{\"" + range + "\":" + bound + "}}}", "{\"a\":" + value + '}');
        }
    }

    @Test
    public void testNumbers() throws Exception
    {
        accepts("{\"a\":5}", "{\"a\":5}", "{\"a\":5.0}", "{\"a\":0.5e1}", "{\"a\":[1,5]}");
        rejects("{\"a\":5}", "{\"a\":\"5\"}", "{\"a\":[[5]]}", "{\"a\":{\"$date\":5}}");
        accepts("{\"a\":0}", "{\"a\":-0.0}");
        accepts("{\"a\":0.1}", "{\"a\":0.10000000000000000001}");
        rejects("{\"a\":9007199254740993}", "{\"a\":9007199254740992}");
    }

    @Test
    public void testPaths() throws Exception
    {
        accepts("{\"a.b\":1}", "{\"a\":{\"b\":1}}");
        rejects("{\"a.b\":1}", "{\"a.b\":1}", "{\"a\":[{\"b\":1}]}", "{\"a\":\"b\"}", "{\"a\":null}");
        accepts("{\"a&.b\":1}", "{\"a.b\":1}");
        accepts("{\"a&&\":1}", "{\"a&\":1}");
        accepts("{\"a.1.b\":1}", "{\"a\":[0,{\"b\":1}]}", "{\"a\":{\"1\":{\"b\":1}}}");
        rejects("{\"a.1\":1}", "{\"a\":[1]}", "{\"a\":{\"01\":1}}");
        // not the canonical form of a position
        rejects("{\"a.01\":1}", "{\"a\":[0,1]}");
        accepts("{\"a.01\":1}", "{\"a\":{\"01\":1}}");
        rejects("{\"a.4294967296\":1}", "{\"a\":[1]}");
        accepts("{\".x\":1}", "{\"\":{\"x\":1}}");
        accepts("{\"a.\":1}", "{\"a\":{\"\":1}}");
        accepts("{\"a._id\":1}", "{\"a\":{\"_id\":1}}");
        // an extended value is a scalar, and no part of the text is a path
        rejects("{\"a.x\":{\"$exists\":true}}", "{\"a\":{\"$date\":1}}", "{\"a\":\"{\\\"x\\\":1}\"}");
        accepts("{\"$vector\":{\"$exists\":true}}", "{\"$vector\":[1,2]}", "{\"$vector\":null}");
        rejects("{\"$vector\":{\"$exists\":true}}", "{\"a\":{\"$vector\":[1]}}");
        // more members than those that are searched one by one
        accepts("{\"k9\":9}", "{\"k0\":0,\"k1\":1,\"k2\":2,\"k3\":3,\"k4\":4,\"k5\":5,\"k6\":6,\"k7\":7,\"k9\":9}");
    }

    @Test
    public void testGroups() throws Exception
    {
        accepts("{\"a\":1,\"b\":2}", "{\"a\":1,\"b\":2}");
        rejects("{\"a\":1,\"b\":2}", "{\"a\":1}", "{\"b\":2}");
        accepts("{\"$or\":[{\"a\":1},{\"b\":2}]}", "{\"a\":1}", "{\"b\":2}");
        rejects("{\"$or\":[{\"a\":1},{\"b\":2}]}", "{\"a\":2,\"b\":1}");
        accepts("{\"$not\":{\"a\":1,\"b\":2}}", "{\"a\":1}", "{\"b\":2}", "{}");
        rejects("{\"$not\":{\"a\":1,\"b\":2}}", "{\"a\":1,\"b\":2}");
        rejects("{\"a\":{\"$gt\":1,\"$lt\":3}}", "{\"a\":1}", "{\"a\":3}");
        accepts("{\"a\":{\"$gt\":1,\"$lt\":3}}", "{\"a\":2}");
        accepts("{}", "{}", "{\"a\":1}");
        rejects("{\"$or\":[]}", "{}", "{\"a\":1}");
    }

    /**
     * Whatever the filter says, and also when only the key is in it.
     */
    @Test
    public void testDocumentThatIsNotValid() throws Exception
    {
        List<String> filters = List.of("{}", "{\"a\":{\"$ne\":1}}", "{\"a\":{\"$exists\":false}}", "{\"_id\":1}",
                                       "{\"_id\":{\"$ne\":2}}", "{\"_id\":{\"$gte\":1}}",
                                       "{\"$or\":[{\"_id\":1},{\"a\":1}]}", "{\"$or\":[{\"a\":1},{\"_id\":1}]}",
                                       "{\"$or\":[{\"_id\":2},{\"a\":{\"$ne\":1}}]}",
                                       "{\"$or\":[{\"a\":{\"$ne\":1}},{\"b\":{\"$ne\":1}}]}");
        List<ByteBuffer> invalid = new ArrayList<>();
        for (String text : List.of("", " ", "null", "1", "[{\"a\":1}]", "\"a\"", "{", "{\"a\":1}}", "{\"a\":1}{}",
                                   "{\"a\":01}", "{a:1}", "{\"\\ud800\":1}", "{\"a\":NaN}", "\ufeff{}"))
            invalid.add(Matchers.utf8(text));
        invalid.add(Matchers.utf8("{\"a\":" + "[".repeat(1_000) + "]".repeat(1_000) + '}'));
        invalid.add(ByteBuffer.wrap(new byte[]{ '{', '"', 'a', '"', ':', '"', (byte) 0xC0, (byte) 0x80, '"', '}' }));
        for (String filter : filters)
        {
            for (JsonMatcher matcher : matchers(filter, Int32Type.instance))
            {
                assertThat(matcher.matches(KEY, Matchers.utf8("{}"), NEVER)).as(filter).isTrue();
                assertThat(matcher.matches(KEY, null, NEVER)).as(filter).isFalse();
                for (ByteBuffer document : invalid)
                    assertThat(matcher.matches(KEY, document, NEVER)).as(filter).isFalse();
            }
        }
    }

    @Test
    public void testDocumentThatBypassedValidation() throws Exception
    {
        accepts("{\"a\":\"x\ufffdy\"}", "{\"a\":\"x\\ud800y\"}");
        accepts("{\"a\":2}", "{\"a\":1,\"a\":2}");
        rejects("{\"a\":1}", "{\"a\":1,\"a\":2}");
        accepts("{\"a\":{\"$date\":2}}", "{\"a\":{\"$date\":\"x\",\"$date\":2}}");

        // neither the infinity nor the largest number, also when it is an element
        String unrepresentable = "{\"a\":1e400,\"b\":[1e400],\"c\":1" + "0".repeat(100) + '}';
        accepts("{\"a\":{\"$exists\":true},\"b\":{\"$size\":1},\"c\":{\"$ne\":1e100}}", unrepresentable);
        accepts("{\"a\":{\"$ne\":5,\"$nin\":[5,null]},\"$not\":{\"a\":{\"$all\":[5]}}}", unrepresentable);
        rejects("{\"b\":{\"$in\":[1e308,null]}}", unrepresentable);
        rejects("{\"b\":[1e308]}", unrepresentable);

        // an extended value that is not valid is an object
        String invalidDate = "{\"a\":{\"$date\":{\"x\":[1.5]}}}";
        accepts("{\"a\":{\"$exists\":true,\"$ne\":{\"$date\":1}}}", invalidDate);
        rejects("{\"a\":{\"$gt\":{\"$date\":1}}}", invalidDate);
        accepts("{\"a.b\":1}", "{\"a\":{\"$x\":0,\"b\":1}}");
        // the root is not an extended value
        accepts("{\"a\":{\"$exists\":false}}", "{\"$date\":5}");

        // deeper, longer and larger than the limits of the index
        accepts("{\"" + "a.".repeat(500) + "b\":1}", "{\"a\":".repeat(500) + "{\"b\":1}" + "}".repeat(500));
        accepts("{\"a.150000\":1}", "{\"a\":[" + "0,".repeat(150_000) + "1]}");
    }

    @Test
    public void testKeys() throws Exception
    {
        AbstractType<Integer> type = Int32Type.instance;
        assertKeys(type, "{\"_id\":1}", List.of(1), List.of(-1, 0, 2));
        assertKeys(type, "{\"_id\":{\"$ne\":1}}", List.of(0, 2), List.of(1));
        assertKeys(type, "{\"_id\":{\"$in\":[1,3]}}", List.of(1, 3), List.of(2));
        assertKeys(type, "{\"_id\":{\"$nin\":[1,3]}}", List.of(2), List.of(1, 3));
        assertKeys(type, "{\"_id\":{\"$gt\":1}}", List.of(2), List.of(-1, 1));
        assertKeys(type, "{\"_id\":{\"$gte\":1}}", List.of(1, 2), List.of(0));
        assertKeys(type, "{\"_id\":{\"$lt\":1}}", List.of(-1, 0), List.of(1, 2));
        assertKeys(type, "{\"_id\":{\"$lte\":1}}", List.of(-1, 1), List.of(2));
        assertKeys(type, "{\"$not\":{\"_id\":{\"$gt\":1}}}", List.of(0, 1), List.of(2));
        assertKeys(type, "{\"_id\":{\"$gt\":1,\"$lt\":3}}", List.of(2), List.of(1, 3));
        // a member of the document is not the key
        assertKeys(type, "{\"$or\":[{\"_id\":1},{\"a\":5}]}", List.of(1), List.of(5));

        assertKeys(UTF8Type.instance, "{\"_id\":{\"$gt\":\"\uffee\"}}", List.of("\ud83d\ude00"), List.of("", "a"));
        // equal to no key, and below every key
        assertKeys(UTF8Type.instance, "{\"_id\":\"\"}", List.of(), List.of("a"));
        assertKeys(UTF8Type.instance, "{\"_id\":{\"$ne\":\"\",\"$gt\":\"\"}}", List.of("a"), List.of());
        assertKeys(BooleanType.instance, "{\"_id\":{\"$lt\":true}}", List.of(false), List.of(true));
        assertKeys(TimestampType.instance, "{\"_id\":{\"$gte\":{\"$date\":5}}}", List.of(new Date(5), new Date(6)),
                   List.of(new Date(4)));
        assertKeys(UUIDType.instance, "{\"_id\":\"" + ID.toUpperCase() + "\"}", List.of(UUID.fromString(ID)),
                   List.of(new UUID(0, 0)));
    }

    /**
     * Equality is that of the bytes; a range uses the numbers.
     */
    @Test
    public void testKeysThatAreNumbers() throws Exception
    {
        DoubleType doubles = DoubleType.instance;
        assertKeys(doubles, "{\"_id\":0}", List.of(0.0), List.of(-0.0));
        assertKeys(doubles, "{\"_id\":{\"$gte\":0,\"$lte\":0}}", List.of(0.0, -0.0), List.of());
        List<Double> notFinite = List.of(Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY);
        for (String range : List.of("$gt", "$gte", "$lt", "$lte"))
            assertKeys(doubles, "{\"_id\":{\"" + range + "\":0}}", List.of(), notFinite);
        assertKeys(doubles, "{\"_id\":{\"$ne\":0}}", notFinite, List.of());

        DecimalType decimals = DecimalType.instance;
        assertKeys(decimals, "{\"_id\":1.10}", List.of(new BigDecimal("1.10")), List.of(new BigDecimal("1.1")));
        assertKeys(decimals, "{\"_id\":{\"$gte\":1.10}}",
                   List.of(new BigDecimal("1.1"), new BigDecimal("1e300")),
                   List.of(new BigDecimal("1e400"), new BigDecimal(BigInteger.TEN.pow(200))));
    }

    @SafeVarargs
    private static <T> void assertKeys(AbstractType<T> type, String filter, List<? extends T>... keys) throws Exception
    {
        for (JsonMatcher matcher : matchers(filter, type))
        {
            for (int i = 0; i < 2; i++)
            {
                for (T key : keys[i])
                {
                    boolean matches = matcher.matches(type.decompose(key), Matchers.utf8("{\"_id\":5}"), NEVER);
                    assertThat(matches).as("%s on %s", filter, key).isEqualTo(i == 0);
                }
            }
        }
    }

    /**
     * Also from memory outside the heap, and with a filter that does not build the tree.
     */
    @Test
    public void testBuffersAreNotMoved() throws Exception
    {
        for (String filter : List.of("{\"$or\":[{\"_id\":{\"$gt\":7}},{\"_id\":7},{\"a\":1}]}", "{\"_id\":1}"))
        {
            JsonMatcher matcher = Matchers.onReplica(filter, Int32Type.instance);
            for (int kind = 0; kind < 4; kind++)
            {
                ByteBuffer key = Matchers.buffer(new byte[]{ 0, 0, 0, 1 }, kind);
                ByteBuffer document = Matchers.buffer("{\"a\":1}".getBytes(StandardCharsets.UTF_8), kind);
                int keyPosition = key.position();
                int documentPosition = document.position();
                for (int i = 0; i < 2; i++)
                    assertThat(matcher.matches(key, document, NEVER)).as("%s, kind %d", filter, kind).isTrue();
                assertThat(key.position()).isEqualTo(keyPosition);
                assertThat(key.remaining()).isEqualTo(4);
                assertThat(document.position()).isEqualTo(documentPosition);
                assertThat(document.remaining()).isEqualTo(7);
            }
        }
    }

    @Test
    public void testPartitionKeyOfSeveralColumns() throws Exception
    {
        ByteBuffer key = ByteBuffer.wrap(new byte[]{ 1, 2, 3 });
        for (JsonMatcher matcher : matchers("{\"a\":1}", null))
        {
            assertThat(matcher.matches(key, Matchers.utf8("{\"a\":1}"), NEVER)).isTrue();
            assertThat(matcher.matches(key, Matchers.utf8("{\"a\":2}"), NEVER)).isFalse();
        }
    }

    @Test
    public void testNumberLengthsMustAgree() throws Exception
    {
        QueryExpression expression = parse("{\"filter\":{\"_id\":1}}");
        IdType otherLength = new IdType(Int32Type.instance, Matchers.MAX_NUMBER_LENGTH + 1);
        assertThatThrownBy(() -> new IdConditions(expression, otherLength))
        .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * The key of the type of the partition key accepts, but no literal can name.
     */
    @Test
    public void testKeysThatNoLiteralNames() throws Exception
    {
        // an encoded surrogate: a string, ordered by its bytes
        ByteBuffer surrogate = ByteBuffer.wrap(new byte[]{ (byte) 0xED, (byte) 0xA0, (byte) 0x80 });
        UTF8Type.instance.validate(surrogate);
        assertKey(UTF8Type.instance, surrogate, List.of("{\"_id\":{\"$gt\":\"\ud7ff\"}}",
                                                        "{\"_id\":{\"$lt\":\"\ue000\"}}",
                                                        "{\"_id\":{\"$ne\":\"\ud7ff\"}}",
                                                        "{\"$not\":{\"_id\":{\"$gt\":\"\ue000\"}}}"),
                  List.of("{\"_id\":{\"$lt\":\"\ud7ff\"}}", "{\"_id\":{\"$gt\":\"\ue000\"}}",
                          "{\"$not\":{\"_id\":{\"$lt\":\"\ue000\"}}}", "{\"_id\":\"\ufffd\"}"));

        // a scale without digits: an unrepresentable number
        ByteBuffer noDigits = ByteBuffer.wrap(new byte[]{ 0, 0, 0, 1 });
        DecimalType.instance.validate(noDigits);
        assertKey(DecimalType.instance, noDigits, List.of("{\"_id\":{\"$ne\":0}}", "{\"_id\":{\"$nin\":[0,1]}}"),
                  List.of("{\"_id\":{\"$gt\":0}}", "{\"_id\":{\"$lt\":0}}", "{\"_id\":0}",
                          "{\"$not\":{\"_id\":{\"$gt\":0}}}", "{\"$not\":{\"_id\":{\"$lte\":0}}}"));
    }

    private static void assertKey(AbstractType<?> type, ByteBuffer key, List<String> accepting, List<String> rejecting)
    throws Exception
    {
        for (int i = 0; i < 2; i++)
        {
            for (String filter : i == 0 ? accepting : rejecting)
            {
                for (JsonMatcher matcher : matchers(filter, type))
                    assertThat(matcher.matches(key, Matchers.utf8("{}"), NEVER)).as(filter).isEqualTo(i == 0);
            }
        }
    }

    /**
     * The caller is asked whether to stop before and after the text is read, between the members of a group and
     * every 1,024 elements of an array that is searched, and the matcher stops at the first yes.
     */
    @Test
    public void testStopped() throws Exception
    {
        int elements = 100_001;
        ByteBuffer document = Matchers.utf8("{\"a\":[" + "[1],".repeat(elements - 1) + "[2]]}");
        int inArray = elements / 1024;
        Map<String, Integer> questions = Map.of("{\"a\":{\"$all\":[[9],[8]]}}", 2 + inArray,
                                                "{\"a\":{\"$in\":[9,8]}}", 2 + inArray,
                                                "{\"a\":9}", 2 + inArray,
                                                "{\"$or\":[{\"a\":9},{\"b\":1}]}", 2 + inArray + 1,
                                                "{\"$or\":[{\"_id\":2},{\"_id\":1}]}", 1 + 2,
                                                "{\"a\":{\"$size\":1}}", 2);
        for (Map.Entry<String, Integer> filter : questions.entrySet())
        {
            JsonMatcher matcher = Matchers.onReplica(filter.getKey(), Int32Type.instance);
            int[] asked = new int[1];
            boolean matches = matcher.matches(KEY, document, () -> ++asked[0] < 0);
            assertThat(asked[0]).as(filter.getKey()).isEqualTo(filter.getValue());
            for (int stop = 1; stop <= filter.getValue(); stop++)
            {
                int[] askedBeforeStop = new int[1];
                int last = stop;
                assertThatThrownBy(() -> matcher.matches(KEY, document, () -> ++askedBeforeStop[0] == last))
                .as(filter.getKey()).isInstanceOf(OperationStoppedException.class);
                assertThat(askedBeforeStop[0]).as(filter.getKey()).isEqualTo(stop);
            }
            assertThat(matcher.matches(KEY, document, NEVER)).isEqualTo(matches);
        }
    }

    /** The caller is asked during the analysis of a text too, also when no word comes out of it. */
    @Test
    public void testStoppedInAnAnalysis() throws Exception
    {
        TextAnalyzer analyzer = LuceneTextAnalyzer.forIndex("standard");
        TextIndex index = new TextIndex("ks.t.i", "00".repeat(16), List.of(PathPattern.parse("a")), analyzer, analyzer);
        TextIndexes indexes = new TextIndexes(List.of(index));
        QueryExpression expression =
            QueryExpressionParser.parseStatement(Matchers.utf8("{\"filter\":{\"a\":{\"$match\":\"x\"}}}"),
                                                 Matchers.MAX_NUMBER_LENGTH, PathTree.EMPTY, IndexedPaths.EVERYTHING,
                                                 indexes, FilterLimits.builder().build());
        JsonMatcher matcher = new JsonMatcher(new IdConditions(expression, null));
        // the last two are the same in many short values
        for (String text : List.of("word ".repeat(100_000), "? ".repeat(250_000), "word\",\"".repeat(100_000),
                                   "\",\"".repeat(200_000)))
        {
            ByteBuffer document = Matchers.utf8("{\"a\":[\"" + text + "\"]}");
            AtomicInteger asked = new AtomicInteger();
            assertThat(matcher.matches(KEY, document, () -> asked.incrementAndGet() < 0)).isFalse();
            assertThat(asked.get()).isGreaterThan(text.length() / 20_000);
            asked.set(0);
            assertThatThrownBy(() -> matcher.matches(KEY, document, () -> asked.incrementAndGet() == 20))
            .isInstanceOf(OperationStoppedException.class);
            assertThat(asked.get()).isEqualTo(20);
        }
    }

    /**
     * The filter has the most groups inside each other, and the values as many levels as a document can have.
     */
    @Test
    public void testDeepFilterAndDocuments() throws Exception
    {
        StringBuilder filter = new StringBuilder();
        for (int i = 0; i < 99; i++)
            filter.append(i % 2 == 0 ? "{\"$or\":[{\"b\":" : "{\"$and\":[{\"c\":").append(i).append("},");
        filter.append("{\"a\":1}").append("]}".repeat(99));
        String levels = "[".repeat(DocumentParser.MAX_NESTING - 5);
        String ends = "]".repeat(DocumentParser.MAX_NESTING - 5);
        String deep = "{\"a\":" + levels + "1" + ends + '}';
        String other = "{\"a\":" + levels + "2" + ends + '}';

        Throwable[] failure = new Throwable[1];
        // a few frames for each level would not fit
        Thread thread = new Thread(null, () -> {
            try
            {
                rejects(filter.toString(), "{\"a\":1}", deep);
                accepts(deep, deep);
                rejects(deep, other);
                accepts("{\"a\":{\"$in\":[1," + levels + "2" + ends + "]}}", other);
                accepts("{\"a\":{\"$all\":[" + levels + "2" + ends + "]}}", "{\"a\":[1," + levels + "2" + ends + "]}");
            }
            catch (Throwable t)
            {
                failure[0] = t;
            }
        }, "small stack", 256 * 1024);
        thread.start();
        thread.join();
        assertThat(failure[0]).isNull();
    }

    /**
     * Without a search in the lists each filter needs a billion comparisons.
     */
    @Test(timeout = 60_000)
    public void testLongListsAndWideDocuments() throws Exception
    {
        StringBuilder scalars = new StringBuilder("[-1");
        StringBuilder arrays = new StringBuilder("[[-1]");
        for (int i = 1; i < 1_000; i++)
        {
            scalars.append(",-").append(i + 1);
            arrays.append(",[-").append(i + 1).append(']');
        }
        String wideScalars = "{\"a\":[" + "1,".repeat(1_000_000) + "-1000]}";
        String wideArrays = "{\"a\":[" + "[1],".repeat(1_000_000) + "[-1000]]}";
        accepts("{\"a\":{\"$in\":" + scalars + "]}}", wideScalars);
        rejects("{\"a\":{\"$all\":" + scalars + "]}}", wideScalars);
        rejects("{\"a\":{\"$in\":" + arrays + "]}}", wideArrays);
        rejects("{\"a\":{\"$all\":" + arrays + "]}}", wideArrays);
        String longString = "x".repeat(60_000);
        accepts("{\"a\":{\"$gt\":\"" + longString + "\"}}", "{\"a\":\"" + "x".repeat(4_000_000) + "\"}");
    }

    @Test
    public void testSharedBetweenThreads() throws Exception
    {
        String filter = "{\"$or\":[{\"_id\":{\"$lt\":100}}," +
                        "{\"a\":{\"$all\":[[1,[2]],3]}},{\"b\":{\"$in\":[5,\"x\"]}}]}";
        JsonMatcher matcher = Matchers.onReplica(filter, Int32Type.instance);
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try
        {
            List<Future<?>> results = new ArrayList<>();
            for (int thread = 0; thread < 4; thread++)
            {
                results.add(executor.submit(() -> {
                    for (int i = 0; i < 20_000; i++)
                    {
                        ByteBuffer document = Matchers.utf8("{\"b\":[" + i % 7 + "],\"a\":[[1,[2]]," + i % 5 + "]}");
                        boolean expected = i < 100 || i % 5 == 3 || i % 7 == 5;
                        ByteBuffer key = Int32Type.instance.decompose(i);
                        assertThat(matcher.matches(key, document, NEVER)).isEqualTo(expected);
                    }
                }));
            }
            for (Future<?> result : results)
                result.get();
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    private static QueryExpression parse(String text) throws Exception
    {
        return QueryExpressionParser.parseStatement(Matchers.utf8(text), Matchers.MAX_NUMBER_LENGTH, PathTree.EMPTY,
                                                    IndexedPaths.EVERYTHING, TextIndexes.NONE,
                                                    FilterLimits.builder().build());
    }

    private static List<JsonMatcher> matchers(String filter, AbstractType<?> keyType) throws Exception
    {
        return List.of(Matchers.onCoordinator(filter, keyType), Matchers.onReplica(filter, keyType));
    }

    private static void accepts(String filter, String... documents) throws Exception
    {
        for (String document : documents)
            assertMatches(filter, document, true);
    }

    private static void rejects(String filter, String... documents) throws Exception
    {
        for (String document : documents)
            assertMatches(filter, document, false);
    }

    private static void assertMatches(String filter, String document, boolean expected) throws Exception
    {
        for (JsonMatcher matcher : matchers(filter, Int32Type.instance))
            assertThat(matcher.matches(KEY, Matchers.utf8(document), NEVER))
            .as("%s on %s", cut(filter), cut(document)).isEqualTo(expected);
    }

    private static String cut(String text)
    {
        return text.length() > 200 ? text.substring(0, 200) + "..." : text;
    }

    @Test
    public void testWildcard() throws Exception
    {
        for (int i = 0; i < KINDS.length; i++)
        {
            // the string, the uuid and the object id
            boolean isString = i == 3 || i == 5 || i == 6;
            assertOperator("$wildcard", null, "\"*\"", KINDS[i], isString);
            assertOperator("$wildcard", null, "\"*\"", "[7," + KINDS[i] + ']', isString);
            assertOperator("$wildcard", null, "\"*\"", "[[" + KINDS[i] + "]]", false);
        }
        assertOperator("$wildcard", null, "\"a*c\"", "\"abc\"", true);
        // the case and the accents count
        assertOperator("$wildcard", null, "\"a*c\"", "\"aBC\"", false);
        assertOperator("$wildcard", null, "\"caf?\"", "\"caf\u00e9\"", true);
        assertOperator("$wildcard", null, "\"cafe*\"", "\"caf\u00e9\"", false);
        assertOperator("$wildcard", null, "\"b*\"", "[\"abc\",\"bc\"]", true);
        rejects("{\"a\":{\"$wildcard\":\"*\"}}", "{}", "{\"b\":\"x\"}");
        accepts("{\"$not\":{\"a\":{\"$wildcard\":\"*\"}}}", "{}", "{\"b\":\"x\"}");
    }

    /**
     * The signal is asked inside the comparison of one string.
     */
    @Test
    public void testWildcardOnALongStringIsStopped() throws Exception
    {
        String filter = "{\"a\":{\"$wildcard\":\"*" + Strings.repeat("?", 200) + "b*\"}}";
        JsonMatcher matcher = Matchers.onReplica(filter, Int32Type.instance);
        ByteBuffer document = Matchers.utf8("{\"a\":\"" + Strings.repeat("a", 1 << 20) + "\"}");
        AtomicInteger questions = new AtomicInteger();
        assertThatThrownBy(() -> matcher.matches(KEY, document,
                                                 () -> questions.incrementAndGet() == 10))
        .isInstanceOf(OperationStoppedException.class);
    }

    @Test
    public void testHasValue() throws Exception
    {
        for (int i = 0; i < KINDS.length; i++)
        {
            boolean isEqual = i == 1;
            assertOperator("$hasValue", null, KINDS[1], KINDS[i], false);
            assertOperator("$hasValue", null, KINDS[1], "{\"x\":" + KINDS[i] + '}', isEqual);
        }
        accepts("{\"a\":{\"$hasValue\":5}}", "{\"a\":{\"x\":5}}", "{\"a\":{\"x\":1,\"y\":5.0}}");
        // one level, and an array as a whole
        rejects("{\"a\":{\"$hasValue\":5}}", "{}", "{\"a\":5}", "{\"a\":[5]}", "{\"a\":{\"x\":{\"y\":5}}}",
                "{\"a\":{\"x\":[5]}}", "{\"a\":[{\"x\":5}]}", "{\"a\":{\"x\":1e400}}");
        accepts("{\"a\":{\"$hasValue\":[5]}}", "{\"a\":{\"x\":[5]}}");
        accepts("{\"a\":{\"$hasValue\":null}}", "{\"a\":{\"x\":null}}");
        rejects("{\"a\":{\"$hasValue\":null}}", "{\"a\":{}}", "{\"a\":null}");
        accepts("{\"$not\":{\"a\":{\"$hasValue\":5}}}", "{}", "{\"a\":5}", "{\"a\":{\"x\":[5]}}");
        rejects("{\"$not\":{\"a\":{\"$hasValue\":5}}}", "{\"a\":{\"x\":5}}");
    }
}
