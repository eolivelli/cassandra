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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import com.google.common.base.Strings;
import org.junit.Test;

import org.apache.cassandra.index.json.engine.WildcardPattern;
import org.apache.cassandra.index.json.model.IndexedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.PathTree;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class QueryExpressionParserTest
{
    private static final int MAX_NUMBER_LENGTH = 30;
    private static final PathTree VECTORS = PathTree.of(List.of("v", "a.v"));
    private static final String NONCE = "00112233445566778899aabbccddeeff";

    @Test
    public void testTopLevelKeys() throws Exception
    {
        QueryExpression expression = parse("{}");
        assertThat(expression.filter().kind()).isEqualTo(Filter.Kind.EVERY_DOCUMENT);
        assertThat(expression.waitsForRefresh()).isFalse();

        expression = parse("\n{\"filter\": {\"a\": 1}, \"refresh\": \"wait_for\", \"v\": 1}");
        assertThat(FilterPrinter.print(expression.filter())).isEqualTo("{\"a\":{\"$eq\":1}}");
        assertThat(expression.waitsForRefresh()).isTrue();
        assertThat(parseReplica("{\"refresh\": \"wait_for\"}").waitsForRefresh()).isTrue();
        expression = parse("{\"sort\": {\"a\": 1}, \"refresh\": \"wait_for\"}");
        assertThat(expression.waitsForRefresh()).isTrue();
        assertThat(expression.sort()).isNotNull();

        assertInvalid("{\"filter\": []}", "Not an object with conditions, at path 'filter'");
        assertInvalid("{\"filter\": null}", "Not an object with conditions, at path 'filter'");
        assertInvalid("{\"filter\": {\"$date\": 5}}", "Not an object with conditions, at path 'filter'");
        assertThat(expression.maxCount()).isNull();
        assertThat(parse("{\"max_count\": 1}").maxCount()).isEqualTo(1);
        assertThat(parseReplica("{\"max_count\": 2147483647}").maxCount()).isEqualTo(Integer.MAX_VALUE);
        assertThat(parse("{\"max_count\": 5, \"sort\": {}}").maxCount()).isEqualTo(5);
        assertInvalid("{\"max_count\": 0}", "Not an integer from 1 to 2147483647, at path 'max_count'");
        assertInvalid("{\"max_count\": 2147483648}", "Not an integer from 1 to 2147483647, at path 'max_count'");
        assertInvalid("{\"max_count\": 1.5}", "Not an integer of 0 or more, at path 'max_count'");
        assertInvalid("{\"max_count\": \"1\"}", "Not an integer of 0 or more, at path 'max_count'");
        assertInvalid("{\"max_count\": 5, \"sort\": {\"a\": 1}}", "Not accepted with a sort, at path 'max_count'");
        assertInvalid("{\"refresh\": true}", "The only value is \"wait_for\", at path 'refresh'");
        assertInvalid("{\"refresh\": \"now\"}", "The only value is \"wait_for\", at path 'refresh'");
        assertInvalid("{\"Filter\": {}}", "Unknown key, at path 'Filter'");
        assertInvalid("{\"a\": 1}", "Unknown key, at path 'a'");
        assertInvalid("{\"$and\": []}", "Unknown key, at path '$and'");
    }

    @Test
    public void testVersion() throws Exception
    {
        for (String version : List.of("1", "1.0", "10e-1"))
            assertThat(parse("{\"v\": " + version + '}')).isNotNull();
        for (String version : List.of("0", "2", "1e1"))
            assertInvalid("{\"v\": " + version + '}', "Unknown version, the only one is 1, at path 'v'");
        for (String version : List.of("-1", "1.5", "\"1\"", "null", "true", "1e400", "[1]"))
            assertInvalid("{\"v\": " + version + '}', "Not an integer of 0 or more, at path 'v'");
        // another version can have other keys
        assertInvalid("{\"x\": 1, \"v\": 2}", "Unknown version, the only one is 1, at path 'v'");
    }

    @Test
    public void testKeysOfLaterReleases()
    {
        for (String key : List.of("strict", "degraded", "route", "rerank_factor", "aggs", "verify", "consistency"))
        {
            // the value is not looked at
            for (String value : List.of("{}", "[]", "true", "1"))
                assertThatThrownBy(() -> parse("{\"" + key + "\": " + value + '}'))
                .isInstanceOf(InvalidExpressionException.class)
                .hasMessageStartingWith("This release does not support ")
                .hasMessageEndingWith(", at path '" + key + '\'');
        }

        String message = "No path index with an analyzer has this path, at path 'filter.a.$match'";
        assertInvalidFilter("{\"a\": {\"$match\": \"x\"}}", message);
        assertInvalidFilter("{\"a\": {\"$exists\": true, \"$match\": \"x\"}}",
                            "Not accepted beside another operator: write an $and of two conditions, " +
                            "at path 'filter.a.$match'");
        assertInvalidFilter("{\"$not\": {\"$not\": {\"$lexical\": {\"$match\": \"x\"}}}}",
                            "No path index with an analyzer has this path, " +
                            "at path 'filter.$not.$not.$lexical.$match'");
        // the name is not one path for this operator
        assertInvalidFilter("{\"a&\": {\"$match\": \"x\"}}",
                            "The list of paths has an ampersand that is not followed by . & , * or a space in 'a&', " +
                            "at path 'filter.a&&.$match'");
    }

    @Test
    public void testSort() throws Exception
    {
        for (String none : List.of("{}", "{\"sort\": {}}", "{\"sort\": []}"))
            assertThat(parse(none).sort()).as(none).isNull();

        for (String sort : List.of("{\"a.b\": -1, \"c&.d\": 1.0, \"_id\": 1}",
                                   "[{\"a.b\": -1}, {\"c&.d\": 1}, {\"_id\": 1}]"))
        {
            for (QueryExpression expression : List.of(parse("{\"sort\": " + sort + '}'),
                                                      parseReplica("{\"sort\": " + sort + '}')))
            {
                List<String> keys = new ArrayList<>();
                for (Sort.Key key : expression.sort().keys)
                    keys.add(key.path + (key.isDescending ? " descending" : "") + (key.isId ? " id" : ""));
                assertThat(keys).containsExactly("a.b descending", "c&.d", "_id id");
                assertThat(expression.sort().skip).isZero();
                assertThat(expression.sort().after).isNull();
                assertThat(expression.usesId()).isTrue();
            }
        }
        assertThat(parse("{\"sort\": {\"a\": 1}}").usesId()).isFalse();
        assertThat(parse("{\"skip\": 2e1, \"sort\": {\"a\": 1}}").sort().skip).isEqualTo(20);
        assertThat(parse("{\"after\": [1, 2], \"sort\": {\"a\": 1}}").sort().after.size()).isEqualTo(2);

        String type = "Not an object or an array with paths to sort by, at path 'sort'";
        assertInvalid("{\"sort\": \"a\"}", type);
        assertInvalid("{\"sort\": null}", type);
        assertInvalid("{\"sort\": [\"a\"]}", "Not an object with one path to sort by, at path 'sort.0'");
        assertInvalid("{\"sort\": [{\"a\": 1}, {}]}", "Not an object with one path to sort by, at path 'sort.1'");
        assertInvalid("{\"sort\": [{\"a\": 1, \"b\": 1}]}", "Not an object with one path to sort by, at path 'sort.0'");
        assertInvalid("{\"sort\": [{\"a\": 1}, {\"a\": -1}]}", "The sort has this path twice, at path 'sort.1.a'");
        for (String order : List.of("0", "2", "1.5", "true", "null", "{}", "1e400"))
            assertInvalid("{\"sort\": {\"a\": " + order + "}}",
                          "The order of a sort path is 1 or -1, or a text for a path index with an analyzer, " +
                          "at path 'sort.a'");
        assertInvalid("{\"sort\": {\"\": 1}}", "Empty path, at path 'sort.'");
        assertInvalid("{\"sort\": {\"_id.a\": 1}}", "Path below _id, at path 'sort._id&.a'");
        assertInvalid("{\"sort\": {\"$x\": 1}}",
                      "Unknown operator, or path segment that starts with $, at path 'sort.$x'");
        assertInvalid("{\"sort\": {\"$lexical\": \"words\"}}",
                      "No path index with an analyzer has this path, at path 'sort.$lexical'");
        for (String vector : List.of("[0.1, 0.2]", "{\"$binary\": \"AAAAAA==\"}"))
            assertInvalid("{\"sort\": {\"$vector\": " + vector + "}}",
                          "This release does not support vector search, at path 'sort.$vector'");
    }

    @Test
    public void testKeysThatNeedASort()
    {
        for (String sort : List.of("", ", \"sort\": {}"))
        {
            assertInvalid("{\"skip\": 0" + sort + '}', "Accepted only with a sort by paths, at path 'skip'");
            assertInvalid("{\"after\": []" + sort + '}', "Accepted only with a sort by paths, at path 'after'");
        }
        String sort = ", \"sort\": {\"a\": 1}}";
        assertInvalid("{\"skip\": -1" + sort, "Not an integer of 0 or more, at path 'skip'");
        assertInvalid("{\"skip\": 0, \"after\": [1, 2]" + sort, "Not accepted together with after, at path 'skip'");
        assertInvalid("{\"after\": 1" + sort, "Not an array with a position in the sort, at path 'after'");
        for (String after : List.of("[]", "[1]", "[1, 2, 3]"))
            assertThatThrownBy(() -> parse("{\"after\": " + after + sort))
            .hasMessageEndingWith("a value for each of the 1 sort paths and the partition key are expected, " +
                                  "at path 'after'");
    }

    @Test
    public void testText()
    {
        assertInvalid("", "The text is empty");
        assertInvalid("  ", "The text is empty");
        assertInvalid("[]", "The root of the JSON is not an object");
        assertInvalid("{} {}", "The JSON is followed by more text");
        assertInvalid("{\"filter\": {\"a\": secret}}",
                      "The text is not valid JSON, at line 1, column 18");
        assertInvalid("\ufeff{}", "The text is not valid JSON, at line 1, column 1");
        assertThatThrownBy(() -> parse(ByteBuffer.wrap(new byte[]{ '{', (byte) 0xC0, (byte) 0x80, '}' })))
        .isInstanceOf(InvalidExpressionException.class).hasMessage("The text is not valid UTF-8");
    }

    @Test
    public void testDuplicateKeys()
    {
        assertInvalid("{\"v\": 2, \"v\": 1}", "Duplicate member name, at path 'v'");
        assertInvalidFilter("{\"a\": 1, \"a\": 1}", "Duplicate member name, at path 'filter.a'");
        assertInvalidFilter("{\"$or\": [{\"a\": {\"$gt\": 1, \"$gt\": 2}}]}",
                            "Duplicate member name, at path 'filter.$or.0.a.$gt'");
        assertInvalidFilter("{\"a\": [{\"x\": 1, \"\\u0078\": 2}]}", "Duplicate member name, at path 'filter.a.0.x'");
        assertInvalidFilter("{\"_id\": {\"x\": 1, \"x\": 2}}", "Duplicate member name, at path 'filter._id.x'");
    }

    @Test
    public void testImplicitEquality() throws Exception
    {
        for (String literal : List.of("null", "true", "5", "5.0", "\"x\"", "[]", "[1,[null]]", "{}",
                                      "{\"x\":{\"y\":[]}}",
                                      "{\"$date\":-5}", "{\"$objectId\":\"0123456789abcdef01234567\"}",
                                      "{\"$uuid\":\"01234567-89ab-cdef-0123-456789abcdef\"}",
                                      "{\"x\":{\"$date\":5}}"))
        {
            assertFilter("{\"a\": " + literal + '}', "{\"a\":{\"$eq\":" + literal + "}}");
            assertFilter("{\"a\": {\"$eq\": " + literal + "}}", "{\"a\":{\"$eq\":" + literal + "}}");
            assertFilter("{\"a\": {\"$ne\": " + literal + "}}", "{\"a\":{\"$ne\":" + literal + "}}");
        }
    }

    @Test
    public void testObjectAsOperand()
    {
        assertInvalidFilter("{\"a\": {\"$date\": \"x\"}}", "Invalid value, at path 'filter.a.$date'");
        assertInvalidFilter("{\"a\": {\"$date\": 1.5}}", "Invalid value, at path 'filter.a.$date'");
        assertInvalidFilter("{\"a\": {\"$uuid\": \"x\"}}", "Invalid value, at path 'filter.a.$uuid'");
        assertInvalidFilter("{\"a\": {\"$objectId\": 1}}", "Invalid value, at path 'filter.a.$objectId'");
        assertInvalidFilter("{\"a\": {\"$binary\": \"?\"}}", "Invalid value, at path 'filter.a.$binary'");
        assertInvalidFilter("{\"a\": {\"$binary\": \"AAAA\"}}",
                            "$binary is not accepted in a filter, at path 'filter.a'");

        assertInvalidFilter("{\"a\": {\"$gte \": 5}}", "Unknown operator, at path 'filter.a.$gte '");
        assertInvalidFilter("{\"a\": {\"$gt\": 1, \"x\": 2}}", "Unknown operator, at path 'filter.a.x'");
        assertInvalidFilter("{\"a\": {\"x\": 2, \"$gt\": 1}}", "Unknown operator, at path 'filter.a.x'");
        assertInvalidFilter("{\"a\": {\"$date\": 1, \"$gt\": 1}}", "Unknown operator, at path 'filter.a.$date'");
        for (String operator : List.of("$not", "$and", "$or", "$nor", "$elemMatch", "$regex", "$", "$EQ"))
            assertInvalidFilter("{\"a\": {\"" + operator + "\": {\"$gt\": 1}}}",
                                "Unknown operator, at path 'filter.a." + operator + '\'');
    }

    @Test
    public void testLiterals() throws Exception
    {
        // an operator is not a literal
        String message = "Member name that starts with $ in a value, at path 'filter.a.";
        assertInvalidFilter("{\"a\": {\"$in\": [{\"$gt\": 1}]}}", message + "$in.0.$gt'");
        assertInvalidFilter("{\"a\": {\"$eq\": {\"$gt\": 1}}}", message + "$eq.$gt'");
        assertInvalidFilter("{\"a\": {\"x\": {\"$gt\": 1}}}", message + "x.$gt'");
        assertInvalidFilter("{\"a\": [{\"x\": 1, \"$date\": 1}]}", message + "0.$date'");
        assertInvalidFilter("{\"a\": {\"x\": {\"$vector\": 1}}}", message + "x.$vector'");
        assertInvalidFilter("{\"a\": {\"$ne\": [{\"$uuid\": \"x\"}]}}",
                            "Invalid value, at path 'filter.a.$ne.0.$uuid'");
        assertInvalidFilter("{\"a\": {\"$all\": [[{\"$binary\": \"\"}]]}}",
                            "$binary is not accepted in a filter, at path 'filter.a.$all.0.0'");

        // a question mark is not a marker
        assertFilter("{\"a\": \"?\"}", "{\"a\":{\"$eq\":\"?\"}}");
    }

    /**
     * Without this the filter would find the replacement character that a document has.
     */
    @Test
    public void testLoneSurrogate() throws Exception
    {
        assertInvalidFilter("{\"a\": \"\\ud800\"}", "String with a lone surrogate, at path 'filter.a'");
        assertInvalidFilter("{\"a\": {\"$in\": [\"x\", \"\\udc00\\ud800\"]}}",
                            "String with a lone surrogate, at path 'filter.a.$in.1'");
        assertInvalidFilter("{\"_id\": \"\\ud800\"}", "String with a lone surrogate, at path 'filter._id'");
        for (String filter : List.of("{\"\\ud800\": 1}", "{\"a\": {\"\\ud800\": 1}}"))
            assertThatThrownBy(() -> filter(filter)).isInstanceOf(InvalidExpressionException.class);
        // written as characters it is not valid UTF-8
        byte[] raw = "{\"filter\":{\"a\":\"xyz\"}}".getBytes(StandardCharsets.UTF_8);
        int start = new String(raw, StandardCharsets.UTF_8).indexOf('x');
        raw[start] = (byte) 0xED;
        raw[start + 1] = (byte) 0xA0;
        raw[start + 2] = (byte) 0x80;
        assertThatThrownBy(() -> parse(ByteBuffer.wrap(raw))).isInstanceOf(InvalidExpressionException.class)
                                                             .hasMessage("The text is not valid UTF-8");
        assertFilter("{\"a\": \"\\ud83d\\ude00\\ufffd\"}", "{\"a\":{\"$eq\":\"\ud83d\ude00\ufffd\"}}");
    }

    @Test
    public void testUnrepresentableNumbers() throws Exception
    {
        String longNumber = "1" + Strings.repeat("0", MAX_NUMBER_LENGTH);
        String message = "Number out of range, or with more than " + MAX_NUMBER_LENGTH +
                         " characters, at path 'filter.";
        for (String number : List.of("1e400", "-1e400", longNumber))
        {
            assertInvalidFilter("{\"a\": " + number + '}', message + "a'");
            assertInvalidFilter("{\"a\": {\"$lt\": " + number + "}}", message + "a.$lt'");
            assertInvalidFilter("{\"a\": {\"$nin\": [1, " + number + "]}}", message + "a.$nin.1'");
            assertInvalidFilter("{\"a\": {\"x\": [0, {\"y\": " + number + "}]}}", message + "a.x.1.y'");
            assertInvalidFilter("{\"_id\": " + number + '}', message + "_id'");
        }
        assertFilter("{\"a\": " + longNumber.substring(1).replaceFirst("0", "1") + '}',
                     "{\"a\":{\"$eq\":" + longNumber.substring(1).replaceFirst("0", "1") + "}}");
        // the text is kept
        assertFilter("{\"a\": 1.10}", "{\"a\":{\"$eq\":1.10}}");
    }

    @Test
    public void testRanges() throws Exception
    {
        for (String operator : List.of("$gt", "$gte", "$lt", "$lte"))
        {
            for (String literal : List.of("5", "\"x\"", "false", "{\"$date\":5}",
                                          "{\"$uuid\":\"01234567-89ab-cdef-0123-456789abcdef\"}"))
                assertFilter("{\"a\": {\"" + operator + "\": " + literal + "}}",
                             "{\"a\":{\"" + operator + "\":" + literal + "}}");
            for (String literal : List.of("null", "[]", "[1]", "{}", "{\"x\":1}"))
                assertInvalidFilter("{\"a\": {\"" + operator + "\": " + literal + "}}",
                                    "Not a value with an order, at path 'filter.a." + operator + '\'');
        }
        // the conditions that match nothing for another reason than a constant are kept
        for (String filter : List.of("{\"a\":{\"$gt\":{\"$date\":9223372036854775807}}}",
                                     "{\"a\":{\"$size\":3000000000}}",
                                     "{\"_id\":{\"$eq\":\"\"}}"))
            assertFilter(filter, filter);
    }

    @Test
    public void testLists() throws Exception
    {
        assertFilter("{\"a\": {\"$in\": [1, 1, 1.0, null, [2], {}]}}", "{\"a\":{\"$in\":[1,1,1.0,null,[2],{}]}}");
        assertFilter("{\"a\": {\"$nin\": [\"x\"]}}", "{\"a\":{\"$nin\":[\"x\"]}}");
        assertFilter("{\"a\": {\"$all\": [null, [1]]}}", "{\"a\":{\"$all\":[null,[1]]}}");
        for (String operator : List.of("$in", "$nin", "$all"))
        {
            for (String operand : List.of("1", "null", "{}", "\"x\"", "{\"$date\":1}"))
                assertInvalidFilter("{\"a\": {\"" + operator + "\": " + operand + "}}",
                                    "Not an array of values, at path 'filter.a." + operator + '\'');
        }
        assertInvalidFilter("{\"a\": {\"$all\": []}}", "Empty list, at path 'filter.a.$all'");
        assertInvalidFilter("{\"$not\": {\"a\": {\"$all\": []}}}", "Empty list, at path 'filter.$not.a.$all'");
    }

    @Test
    public void testExistsAndSize() throws Exception
    {
        assertFilter("{\"a\": {\"$exists\": true}}", "{\"a\":{\"$exists\":true}}");
        assertFilter("{\"a\": {\"$exists\": false}}", "{\"a\":{\"$exists\":false}}");
        assertInvalidFilter("{\"a\": {\"$exists\": 1}}", "Not a boolean, at path 'filter.a.$exists'");

        for (String size : List.of("0", "-0", "0.0", "1e-400"))
            assertFilter("{\"a\": {\"$size\": " + size + "}}", "{\"a\":{\"$size\":0}}");
        assertFilter("{\"a\": {\"$size\": 1e1}}", "{\"a\":{\"$size\":10}}");
        for (String size : List.of("-1", "0.5", "1e19", "1e400", "\"1\"", "null", "[]", "{\"$date\":1}"))
            assertInvalidFilter("{\"a\": {\"$size\": " + size + "}}",
                                "Not an integer of 0 or more, at path 'filter.a.$size'");
    }

    @Test
    public void testAllTheOperatorsHold() throws Exception
    {
        assertFilter("{\"b\": 1, \"a\": {\"$gt\": 1, \"$lt\": 5, \"$exists\": true}}",
                     "{\"$and\":[{\"b\":{\"$eq\":1}},{\"a\":{\"$gt\":1}}," +
                     "{\"a\":{\"$lt\":5}},{\"a\":{\"$exists\":true}}]}");
        assertFilter("{\"$not\": {\"b\": 1, \"a\": {\"$gt\": 1, \"$lt\": 5}}}",
                     "{\"$or\":[{\"b\":{\"$ne\":1}},{\"a\":{\"$lte\":1}},{\"a\":{\"$gte\":5}}]}");
    }

    @Test
    public void testLogicalOperators() throws Exception
    {
        assertFilter("{\"$or\": [{\"a\": 1}, {\"b\": 2, \"c\": 3}]}",
                     "{\"$or\":[{\"a\":{\"$eq\":1}},{\"$and\":[{\"b\":{\"$eq\":2}},{\"c\":{\"$eq\":3}}]}]}");
        // groups of the same kind are not merged
        assertFilter("{\"$and\": [{\"a\": 1, \"b\": 2}, {\"c\": 3}]}",
                     "{\"$and\":[{\"$and\":[{\"a\":{\"$eq\":1}},{\"b\":{\"$eq\":2}}]},{\"c\":{\"$eq\":3}}]}");

        for (String operator : List.of("$and", "$or"))
        {
            for (String operand : List.of("{}", "null", "1", "{\"a\": 1}"))
                assertInvalidFilter("{\"" + operator + "\": " + operand + '}',
                                    "Not an array of filters, at path 'filter." + operator + '\'');
            for (String member : List.of("[]", "null", "1", "{\"$date\": 1}"))
                assertInvalidFilter("{\"" + operator + "\": [{}, " + member + "]}",
                                    "Not an object with conditions, at path 'filter." + operator + ".1'");
        }
        assertInvalidFilter("{\"$not\": [{}]}", "Not an object with conditions, at path 'filter.$not'");
        for (String operator : List.of("$nor", "$eq", "$", "$AND"))
            assertInvalidFilter("{\"" + operator + "\": []}",
                                "Unknown operator, or path segment that starts with $, at path 'filter." +
                                operator + '\'');
    }

    @Test
    public void testNegation() throws Exception
    {
        assertNegation("{\"a\":{\"$eq\":1}}", "{\"a\":{\"$ne\":1}}");
        assertNegation("{\"a\":{\"$in\":[1,2]}}", "{\"a\":{\"$nin\":[1,2]}}");
        assertNegation("{\"a\":{\"$gt\":1}}", "{\"a\":{\"$lte\":1}}");
        assertNegation("{\"a\":{\"$gte\":1}}", "{\"a\":{\"$lt\":1}}");
        assertNegation("{\"a\":{\"$exists\":true}}", "{\"a\":{\"$exists\":false}}");
        assertNegation("{\"$vector\":{\"$exists\":true}}", "{\"$vector\":{\"$exists\":false}}");
        assertNegation("{\"$and\":[{\"a\":{\"$eq\":1}},{\"b\":{\"$gt\":2}}]}",
                       "{\"$or\":[{\"a\":{\"$ne\":1}},{\"b\":{\"$lte\":2}}]}");
        assertNegation("{}", "{\"$or\":[]}");

        Filter.Condition size = (Filter.Condition) filter("{\"$not\": {\"a\": {\"$size\": 2}}}");
        assertThat(size.operator()).isEqualTo(Operator.NOT_SIZE);
        assertThat(size.size()).isEqualTo(2);
        Filter.Condition all = (Filter.Condition) filter("{\"$not\": {\"a\": {\"$all\": [1, 2]}}}");
        assertThat(all.operator()).isEqualTo(Operator.NOT_ALL);
        assertThat(all.literals()).hasSize(2);
        assertFilter("{\"$not\": {\"$not\": {\"a\": {\"$size\": 2}}}}", "{\"a\":{\"$size\":2}}");
        assertFilter("{\"$not\": {\"$not\": {\"a\": {\"$all\": [2]}}}}", "{\"a\":{\"$all\":[2]}}");
        for (Operator operator : Operator.values())
            assertThat(operator.negation().negation()).isEqualTo(operator).isNotEqualTo(operator.negation());

        // the $not that is one of several members
        assertFilter("{\"a\": 1, \"$not\": {\"b\": 1, \"$or\": [{\"c\": 1}, {\"$not\": {\"d\": 1}}]}}",
                     "{\"$and\":[{\"a\":{\"$eq\":1}},{\"$or\":[{\"b\":{\"$ne\":1}}," +
                     "{\"$and\":[{\"c\":{\"$ne\":1}},{\"d\":{\"$eq\":1}}]}]}]}");
    }

    @Test
    public void testConstants() throws Exception
    {
        String everything = "{}";
        String nothing = "{\"$or\":[]}";
        String a = "{\"a\":{\"$eq\":1}}";
        for (String filter : List.of("{}", "{\"$and\": []}", "{\"$and\": [{}, {}]}", "{\"a\": {\"$nin\": []}}",
                                     "{\"_id\": {\"$exists\": true}}", "{\"$or\": [" + a + ", {}]}", "{\"$or\": [{}]}",
                                     "{\"$not\": {\"$or\": []}}", "{\"$not\": {\"a\": {\"$in\": []}}}",
                                     "{\"$not\": {\"_id\": {\"$exists\": false}}}", "{\"_id\": {\"$nin\": []}}",
                                     "{\"$not\": {\"$and\": [" + a + ", {\"$or\": []}]}}"))
            assertFilter(filter, everything);
        for (String filter : List.of("{\"$or\": []}", "{\"a\": {\"$in\": []}}", "{\"$not\": {}}",
                                     "{\"_id\": {\"$exists\": false}}", "{\"$and\": [" + a + ", {\"$or\": []}]}",
                                     "{\"a\": 1, \"b\": {\"$in\": []}}", "{\"$not\": {\"$and\": []}}",
                                     "{\"$not\": {\"a\": {\"$nin\": []}}}", "{\"_id\": {\"$in\": []}}",
                                     "{\"$not\": {\"$or\": [" + a + ", {}]}}"))
            assertFilter(filter, nothing);
        // a group of one filter is that filter
        for (String filter : List.of("{\"$and\": [" + a + "]}",
                                     "{\"$or\": [{\"$and\": [" + a + ", {}]}, {\"$or\": []}]}",
                                     "{\"a\": 1, \"_id\": {\"$exists\": true}}", "{\"a\": {\"$eq\": 1, \"$nin\": []}}"))
            assertFilter(filter, a);
    }

    /**
     * Also in a part that does not change the result.
     */
    @Test
    public void testEveryPartIsChecked()
    {
        assertInvalidFilter("{\"$or\": [{}, {\"a\": {\"$gt\": null}}]}",
                            "Not a value with an order, at path 'filter.$or.1.a.$gt'");
        assertInvalidFilter("{\"$and\": [{\"$or\": []}, {\"a\": {\"$size\": -1}}]}",
                            "Not an integer of 0 or more, at path 'filter.$and.1.a.$size'");
        assertInvalidFilter("{\"a&\": {\"$nin\": []}}",
                            "An ampersand must be followed by a dot or an ampersand, at path 'filter.a&&'");
    }

    @Test
    public void testPaths() throws Exception
    {
        assertThat(condition("{\"address.city\": 1}").segments()).containsExactly("address", "city");
        assertThat(condition("{\"a&.b.c&&\": 1}").segments()).containsExactly("a.b", "c&");
        assertThat(condition("{\"a&.b.c&&\": 1}").path()).isEqualTo("a&.b.c&&");
        assertThat(condition("{\"a..\": 1}").segments()).containsExactly("a", "", "");
        assertThat(condition("{\".a\": 1}").segments()).containsExactly("", "a");
        assertThat(condition("{\"a.0.b\": 1}").segments()).containsExactly("a", "0", "b");
        assertThat(condition("{\"a,*\": 1}").segments()).containsExactly("a,*");
        assertThat(condition("{\"a._id\": 1}").segments()).containsExactly("a", "_id");
        assertThat(condition("{\"a$\": 1}").segments()).containsExactly("a$");

        assertInvalidFilter("{\"\": 1}", "Empty path, at path 'filter.'");
        assertInvalidFilter("{\"a&b\": 1}",
                            "An ampersand must be followed by a dot or an ampersand, at path 'filter.a&&b'");
        for (String path : List.of("a.$b", "a.$vector", ".$", "$x.y"))
            assertInvalidFilter("{\"" + path + "\": 1}",
                                "Unknown operator, or path segment that starts with $, at path 'filter." +
                                path.replace(".", "&.") + '\'');
    }

    @Test
    public void testReservedAndVectorPaths() throws Exception
    {
        for (String path : List.of("$vector", "$vectorize", "$lexical", "v", "a.v"))
        {
            String place = ", at path 'filter." + path.replace(".", "&.");
            assertFilter("{\"" + path + "\": {\"$exists\": true}}", "{\"" + path + "\":{\"$exists\":true}}");
            assertInvalidStatement("{\"" + path + "\": 1}", "Only $exists is accepted on this path" + place + '\'');
            for (String operator : List.of("\"$eq\": 1", "\"$in\": []", "\"$size\": 1", "\"$all\": [1]", "\"$gt\": 1"))
                assertInvalidStatement("{\"" + path + "\": {" + operator + "}}",
                                    "Only $exists is accepted on this path" + place + '.' +
                                    operator.substring(1, operator.indexOf('"', 1)) + '\'');
            assertThatThrownBy(() -> filter("{\"" + path + ".x\": {\"$exists\": true}}"))
            .isInstanceOf(InvalidExpressionException.class);
        }
        assertInvalidFilter("{\"$vector.0\": {\"$exists\": true}}", "Path below $vector, at path 'filter.$vector&.0'");
        assertInvalidStatement("{\"a.v.0\": {\"$exists\": true}}",
                            "Path inside the value of a vector index, at path 'filter.a&.v&.0'");
        // the parent of a vector is an ordinary path
        assertFilter("{\"a\": 1}", "{\"a\":{\"$eq\":1}}");
        assertFilter("{\"a.vx\": 1}", "{\"a.vx\":{\"$eq\":1}}");
    }

    @Test
    public void testId() throws Exception
    {
        for (String operator : List.of("$eq", "$ne", "$gt", "$gte", "$lt", "$lte"))
        {
            assertFilter("{\"_id\": {\"" + operator + "\": 1}}", "{\"_id\":{\"" + operator + "\":1}}");
            assertInvalidFilter("{\"_id\": {\"" + operator + "\": null}}",
                                "null is not accepted on _id, at path 'filter._id." + operator + '\'');
        }
        assertFilter("{\"_id\": {\"$in\": [1, 1.0]}}", "{\"_id\":{\"$in\":[1,1.0]}}");
        assertInvalidFilter("{\"_id\": null}", "null is not accepted on _id, at path 'filter._id'");
        assertInvalidFilter("{\"_id\": {\"$nin\": [1, null]}}",
                            "null is not accepted on _id, at path 'filter._id.$nin.1'");
        assertInvalidFilter("{\"_id\": {\"$size\": 1}}",
                            "The operator is not accepted on _id, at path 'filter._id.$size'");
        assertInvalidFilter("{\"_id\": {\"$all\": [1]}}",
                            "The operator is not accepted on _id, at path 'filter._id.$all'");
        assertInvalidFilter("{\"_id.x\": 1}", "Path below _id, at path 'filter._id&.x'");
        assertInvalidFilter("{\"_id.x\": {\"$exists\": true}}", "Path below _id, at path 'filter._id&.x'");
    }

    @Test
    public void testIdConditions() throws Exception
    {
        assertIdConditions("{\"a\": 1, \"b\": {\"_id\": 1}, \"c._id\": 1}", false);
        assertIdConditions("{\"_id\": 5}", true, "'_id' EQ");
        assertIdConditions("{\"_id\": {\"$gt\": 1, \"$in\": [2, 3], \"$nin\": [], \"$exists\": true}}", true,
                           "'_id' GT", "'_id' IN");
        assertIdConditions("{\"$not\": {\"$or\": [{\"_id\": {\"$ne\": 1}}, {\"_id\": {\"$lt\": 2}}]}}", true,
                           "'_id' EQ", "'_id' GTE");
        // also where they do not change the result
        assertIdConditions("{\"$or\": [{}, {\"_id\": {\"$date\": 1}}]}", true, "'_id' EQ");
        assertIdConditions("{\"$and\": [{\"$or\": []}, {\"_id\": 5}]}", true, "'_id' EQ");
        assertIdConditions("{\"_id\": {\"$exists\": true}}", true);
        assertIdConditions("{\"$not\": {\"_id\": {\"$exists\": true}}}", true);
        assertIdConditions("{\"_id\": {\"$in\": []}}", true);

        QueryExpression expression = parse("{\"filter\": {\"$or\": [{}, {\"_id\": {\"$date\": 1}}]}}");
        assertThat(expression.idConditions().get(0).literals().get(0).kind()).isEqualTo(JsonValue.Kind.DATE);
        assertThatThrownBy(() -> expression.idConditions().clear()).isInstanceOf(UnsupportedOperationException.class);
        QueryExpression single = parse("{\"filter\": {\"_id\": 1}}");
        assertThat(single.idConditions().get(0)).isSameAs(single.filter());
    }

    private static void assertIdConditions(String filter, boolean usesId, String... conditions)
    throws InvalidExpressionException
    {
        for (QueryExpression expression : List.of(parse("{\"filter\": " + filter + '}'),
                                                  parseReplica("{\"filter\": " + filter + '}')))
        {
            assertThat(expression.usesId()).as(filter).isEqualTo(usesId);
            List<String> found = new ArrayList<>();
            for (Filter.Condition condition : expression.idConditions())
                found.add(condition.toString());
            assertThat(found).as(filter).containsExactly(conditions);
        }
    }

    @Test
    public void testMaxInValues() throws Exception
    {
        for (String operator : List.of("$in", "$nin", "$all"))
        {
            FilterLimits.Builder limits = FilterLimits.builder().maxInValues(2);
            assertAccepted("{\"a\": {\"" + operator + "\": [1]}}", limits);
            assertAccepted("{\"a\": {\"" + operator + "\": [1, 1]}, \"b\": {\"" + operator + "\": [1, 1]}}", limits);
            assertRejected("{\"a\": {\"" + operator + "\": [1, 1, 1]}}", limits,
                           "List of 3 values, more than 2, at path 'filter.a." + operator + '\'');
        }
        // not in an ordinary array
        assertAccepted("{\"a\": [1, 1, 1]}", FilterLimits.builder().maxInValues(2));
    }

    @Test
    public void testMaxProperties() throws Exception
    {
        FilterLimits.Builder limits = FilterLimits.builder().maxProperties(3);
        for (String filter : List.of("{\"a\": 1, \"b\": {\"x\": 1, \"y\": 2, \"z\": 3}}",
                                     "{\"a\": 1, \"b\": {\"$gt\": 1, \"$lt\": 2}}",
                                     "{\"$or\": [{\"a\": 1}, {\"$not\": {\"b\": 1}}, {\"$and\": [{\"c\": 1}]}]}"))
            assertAccepted(filter, limits);
        // counted as written: also what is simplified away
        for (String last : List.of("1", "{\"$nin\": []}"))
            assertRejected("{\"a\": 1, \"b\": {\"$gt\": 1, \"$lt\": 2}, \"c\": " + last + '}', limits,
                           "More than 3 operators, at path 'filter.c" + (last.equals("1") ? "'" : ".$nin'"));
        assertRejected("{\"a\": 1, \"b\": {\"$gt\": 1, \"$lt\": 2}, \"_id\": {\"$exists\": true}}", limits,
                       "More than 3 operators, at path 'filter._id.$exists'");
    }

    @Test
    public void testPathsThatAreNotIndexed() throws Exception
    {
        IndexedPaths others = IndexedPaths.allBut(List.of("a.b", "c"));
        for (String filter : List.of("{\"a.b\": 1}", "{\"a.b.x\": 1}", "{\"c\": {\"$exists\": true}}",
                                     "{\"c\": {\"$size\": 0}}", "{\"c\": {\"$in\": []}}", "{\"$or\": [{}, {\"c\": 1}]}",
                                     "{\"$not\": {\"c\": 1}}",
                                     "{\"a.0.b\": 1}", "{\"c.0\": 1}", "{\"c\": {\"$wildcard\": \"*x\"}}",
                                     "{\"$not\": {\"a.b\": {\"$wildcard\": \"x\"}}}", "{\"a.b\": {\"$hasValue\": 1}}"))
        {
            assertThatThrownBy(() -> parse(filter, others)).as(filter).isInstanceOf(InvalidExpressionException.class)
                                                           .hasMessageStartingWith("Path that is not indexed, at ");
        }
        for (String filter : List.of("{\"a\": {\"x\": 1}}", "{\"a\": {}}", "{\"a\": {\"$in\": [{\"x\": {\"b\": 1}}]}}",
                                     "{\"_id\": 1}", "{\"a.x\": {\"b\": 1}}", "{\"x\": {\"c\": 1}}",
                                     "{\"a\": {\"$hasValue\": 1}}", "{\"a.x\": {\"$wildcard\": \"*x\"}}"))
            assertThat(parse(filter, others).indexedPaths()).isSameAs(others);
        assertThatThrownBy(() -> parse("{\"a\": {\"$in\": [1, {\"x\": 1, \"b\": 2}]}}", others))
        .hasMessage("Member that is not indexed, at path 'filter.a.$in.1.b'");
        assertThatThrownBy(() -> parse("{\"a\": [[{\"b\": 2}]]}", others))
        .hasMessage("Member that is not indexed, at path 'filter.a.0.0.b'");
        assertThatThrownBy(() -> parse("{\"a.0\": {\"b\": 2}}", others))
        .hasMessage("Member that is not indexed, at path 'filter.a&.0.b'");

        IndexedPaths some = IndexedPaths.only(List.of("a.b"));
        assertThat(parse("{\"a.b\": {\"x\": 1}}", some)).isNotNull();
        for (String filter : List.of("{\"a\": {\"b\": 1}}", "{\"a\": {\"$exists\": true}}", "{\"x\": 1}",
                                     "{\"a.0.b\": 1}", "{\"a\": {\"$hasValue\": 1}}"))
            assertThatThrownBy(() -> parse(filter, some)).as(filter).hasMessageStartingWith("Path that is not indexed");

        ByteBuffer sort = utf8("{\"sort\": {\"x\": 1}}");
        assertThatThrownBy(() -> QueryExpressionParser.parseStatement(sort, MAX_NUMBER_LENGTH, VECTORS, some,
                                                                      TextIndexes.NONE,
                                                                      FilterLimits.builder().build()))
        .hasMessage("Path that is not indexed, at path 'sort.x'");
    }

    private static QueryExpression parse(String filter, IndexedPaths indexedPaths) throws InvalidExpressionException
    {
        return QueryExpressionParser.parseStatement(utf8("{\"filter\": " + filter + '}'), MAX_NUMBER_LENGTH, VECTORS,
                                                    indexedPaths, TextIndexes.NONE, FilterLimits.builder().build());
    }

    @Test
    public void testMaxObjects() throws Exception
    {
        FilterLimits.Builder limits = FilterLimits.builder().maxObjects(3);
        assertAccepted("{\"$or\": [{\"a\": {\"$gt\": 1}}, {}]}", limits);
        assertAccepted("{\"$not\": {\"$not\": {\"a\": {\"x\": {}}}}}", limits);
        assertRejected("{\"$or\": [{}, {}, {}]}", limits, "More than 3 filter objects, at path 'filter.$or.2'");
        assertRejected("{\"$not\": {\"$not\": {\"$not\": {}}}}", limits,
                       "More than 3 filter objects, at path 'filter.$not.$not.$not'");
        assertAccepted("{}", FilterLimits.builder().maxObjects(1));
    }

    @Test
    public void testMaxDepth() throws Exception
    {
        FilterLimits.Builder limits = FilterLimits.builder().maxDepth(2);
        assertAccepted("{\"$and\": [{\"$not\": {\"a\": 1}}], \"$or\": [{\"$or\": [{\"a\": [[[1]]]}]}]}", limits);
        assertRejected("{\"$and\": [{\"$not\": {\"$or\": []}}]}", limits,
                       "More than 2 nested $and, $or and $not, at path 'filter.$and.0.$not.$or'");
        assertRejected("{\"$not\": {\"$not\": {\"$not\": {}}}}", limits,
                       "More than 2 nested $and, $or and $not, at path 'filter.$not.$not.$not'");
    }

    @Test
    public void testDefaultLimits() throws Exception
    {
        FilterLimits limits = FilterLimits.builder().build();
        assertThat(limits.maxInValues).isEqualTo(100);
        assertThat(limits.maxProperties).isEqualTo(64);
        assertThat(limits.maxObjects).isEqualTo(256);
        assertThat(limits.maxDepth).isEqualTo(16);
        for (FilterLimits.Builder builder : List.of(FilterLimits.builder().maxInValues(0),
                                                    FilterLimits.builder().maxProperties(0),
                                                    FilterLimits.builder().maxObjects(0),
                                                    FilterLimits.builder().maxDepth(0),
                                                    FilterLimits.builder().maxPatterns(0),
                                                    FilterLimits.builder().maxPatternBytes(0),
                                                    FilterLimits.builder().maxPatterns(17),
                                                    FilterLimits.builder().maxPatternBytes(1_001),
                                                    FilterLimits.builder().maxInValues(1_001),
                                                    FilterLimits.builder().maxProperties(101),
                                                    FilterLimits.builder().maxObjects(1_001)))
            assertThatThrownBy(builder::build).isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * The limits are settings of the coordinator: a replica applies their maxima.
     */
    @Test
    public void testLimitsOfAReplica() throws Exception
    {
        String values = Strings.repeat("1,", 999) + '1';
        assertThat(((Filter.Condition) replicaFilter("{\"a\":{\"$in\":[" + values + "]}}")).literals()).hasSize(1_000);
        assertInvalidReplicaFilter("{\"a\":{\"$in\":[1," + values + "]}}",
                                   "List of 1001 values, more than 1000, at path 'filter.a.$in'");

        String filters = Strings.repeat("{\"a\":1},", 99) + "{\"a\":1}";
        assertThat(((Filter.Group) replicaFilter("{\"$or\":[" + filters + "]}")).members()).hasSize(100);
        assertInvalidReplicaFilter("{\"$or\":[" + filters + ",{\"b\":1}]}",
                                   "More than 100 operators, at path 'filter.$or.100.b'");

        String objects = Strings.repeat("{},", 998) + "{}";
        assertThat(replicaFilter("{\"$and\":[" + objects + "]}").kind()).isEqualTo(Filter.Kind.EVERY_DOCUMENT);
        assertInvalidReplicaFilter("{\"$and\":[" + objects + ",{}]}",
                                   "More than 1000 filter objects, at path 'filter.$and.999'");
    }

    /**
     * Its index can be new for the replica, or already dropped.
     */
    @Test
    public void testReplicaAcceptsTheVectorPaths() throws Exception
    {
        assertInvalidStatement("{\"v\":{\"$ne\":1}}", "Only $exists is accepted on this path, at path 'filter.v.$ne'");
        assertThat(FilterPrinter.print(replicaFilter("{\"v\":{\"$ne\":1}}"))).isEqualTo("{\"v\":{\"$ne\":1}}");
        assertThat(FilterPrinter.print(replicaFilter("{\"a.v.0\":1}"))).isEqualTo("{\"a.v.0\":{\"$eq\":1}}");
        assertInvalidReplicaFilter("{\"$vector\":1}",
                                   "Only $exists is accepted on this path, at path 'filter.$vector'");
    }

    /**
     * A text can have about as many levels on a replica as the JSON can be nested, and the threads of a node have small
     * stacks. The parsed filter has much less: each group has a condition of its own.
     */
    @Test
    public void testDeepestFilterOnASmallStack() throws Exception
    {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicReference<Filter> parsed = new AtomicReference<>();
        Thread thread = new Thread(null, () -> {
            try
            {
                assertThat(FilterPrinter.print(replicaFilter(nested("{\"$not\":", 996, "{\"a\":1}", "}"))))
                .isEqualTo("{\"a\":{\"$eq\":1}}");
                parsed.set(replicaFilter(nested("{\"b\":1,\"$or\":[{\"c\":1},", 49, "{\"a\":1,\"d\":1}", "]}")));

                String arrays = nested("[", 996, "", "]");
                assertThat(replicaFilter("{\"a\":" + arrays + '}').kind()).isEqualTo(Filter.Kind.CONDITION);
                String longName = "{\"" + Strings.repeat("n", 40_000) + "\":" + nested("[", 990, "1e400", "]") + '}';
                assertThatThrownBy(() -> replicaFilter(longName)).isInstanceOf(InvalidExpressionException.class);
                assertThatThrownBy(() -> replicaFilter(nested("{\"$not\":", 1_000, "{\"a\":1}", "}")))
                .hasMessage("The JSON has more than 1000 nested levels");
            }
            catch (Throwable t)
            {
                failure.set(t);
            }
        }, "small-stack", 256 << 10);
        thread.start();
        thread.join();
        assertThat(failure.get()).isNull();

        int levels = 0;
        for (Filter filter = parsed.get(); filter.kind() != Filter.Kind.CONDITION; levels++)
        {
            List<Filter> members = ((Filter.Group) filter).members();
            assertThat(filter.kind()).isEqualTo(levels % 2 == 0 ? Filter.Kind.AND : Filter.Kind.OR);
            assertThat(members).hasSize(2);
            filter = members.get(1);
        }
        assertThat(levels).isEqualTo(99);
    }

    @Test
    public void testErrorsDoNotQuoteTheValues()
    {
        for (String filter : List.of("{\"a\": {\"$gt\": [\"secret\"]}}", "{\"a\": {\"$date\": \"secret\"}}",
                                     "{\"a\": {\"$in\": \"secret\"}}", "{\"a\": {\"$size\": \"secret\"}}"))
            assertThatThrownBy(() -> filter(filter)).isInstanceOf(InvalidExpressionException.class)
                                                    .hasMessageNotContaining("secret")
                                                    .hasNoCause();
        assertInvalid("{\"a\\n\\u202e\": 1}", "Unknown key, at path 'a\\u000a\\u202e'");
        assertInvalid("{\"" + Strings.repeat("x", 201) + "\": 1}",
                      "Unknown key, at path '" + Strings.repeat("x", 200) + "...'");
    }

    @Test
    public void testConditionIsImmutable() throws Exception
    {
        Filter.Condition condition = condition("{\"a\": {\"$in\": [1, 2]}}");
        assertThatThrownBy(() -> condition.literals().remove(0)).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> condition.segments().add("x")).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(condition::size).isInstanceOf(IllegalStateException.class);
        Filter.Group group = (Filter.Group) filter("{\"a\": 1, \"b\": 1}");
        assertThatThrownBy(() -> group.members().clear()).isInstanceOf(UnsupportedOperationException.class);
        assertThat(condition("{\"a\": {\"$exists\": true}}").literals()).isEmpty();
        assertThat(condition("{\"a\": {\"$date\": 5}}").literals().get(0).kind()).isEqualTo(JsonValue.Kind.DATE);
    }

    @Test
    public void testToString() throws Exception
    {
        assertThat(filter("{\"a.b\": \"secret\", \"$or\": [{\"c\": {\"$in\": [5]}}, {\"d\\n\": {\"$exists\": true}}]}"))
        .hasToString("AND['a.b' EQ, OR['c' IN, 'd\\u000a' EXISTS]]");
        assertThat(filter("{}")).hasToString("EVERY_DOCUMENT");
        assertThat(filter("{\"$or\": []}")).hasToString("NOTHING");
    }

    private static String nested(String start, int levels, String inner, String end)
    {
        return Strings.repeat(start, levels) + inner + Strings.repeat(end, levels);
    }

    private static void assertNegation(String filter, String negation) throws InvalidExpressionException
    {
        assertFilter(filter, filter);
        assertFilter("{\"$not\": " + filter + '}', negation);
        assertFilter("{\"$not\": " + negation + '}', filter);
        assertFilter("{\"$not\": {\"$not\": " + filter + "}}", filter);
    }

    private static void assertFilter(String filter, String expected) throws InvalidExpressionException
    {
        assertThat(FilterPrinter.print(filter(filter))).as(filter).isEqualTo(expected);
        assertThat(FilterPrinter.print(replicaFilter(filter))).as(filter).isEqualTo(expected);
    }

    private static void assertInvalidFilter(String filter, String message)
    {
        assertInvalidStatement(filter, message);
        assertInvalidReplicaFilter(filter, message);
    }

    private static void assertInvalidStatement(String filter, String message)
    {
        assertInvalid("{\"filter\": " + filter + '}', message);
    }

    private static void assertInvalidReplicaFilter(String filter, String message)
    {
        assertThatThrownBy(() -> replicaFilter(filter)).as(filter)
                                                       .isInstanceOf(InvalidExpressionException.class)
                                                       .hasMessage(message);
    }

    private static void assertInvalid(String expression, String message)
    {
        assertThatThrownBy(() -> parse(expression)).as(expression)
                                                   .isInstanceOf(InvalidExpressionException.class)
                                                   .hasMessage(message);
    }

    private static void assertAccepted(String filter, FilterLimits.Builder limits) throws InvalidExpressionException
    {
        parse("{\"filter\": " + filter + '}', limits.build());
    }

    private static void assertRejected(String filter, FilterLimits.Builder limits, String message)
    {
        assertThatThrownBy(() -> parse("{\"filter\": " + filter + '}', limits.build()))
        .isInstanceOf(InvalidExpressionException.class)
        .hasMessage(message);
    }

    private static Filter.Condition condition(String filter) throws InvalidExpressionException
    {
        return (Filter.Condition) filter(filter);
    }

    private static Filter filter(String filter) throws InvalidExpressionException
    {
        return parse("{\"filter\": " + filter + '}').filter();
    }

    private static Filter replicaFilter(String filter) throws InvalidExpressionException
    {
        return parseReplica("{\"filter\":" + filter + '}').filter();
    }

    private static QueryExpression parseReplica(String expression) throws InvalidExpressionException
    {
        ByteBuffer value = ReplicaExpression.encode(NONCE, List.of(), utf8(expression));
        return QueryExpressionParser.parseReplica(ReplicaExpression.decode(value), MAX_NUMBER_LENGTH,
                                                  IndexedPaths.EVERYTHING, TextIndexes.NONE);
    }

    private static QueryExpression parse(String expression) throws InvalidExpressionException
    {
        return parse(expression, FilterLimits.builder().build());
    }

    private static QueryExpression parse(String expression, FilterLimits limits) throws InvalidExpressionException
    {
        return QueryExpressionParser.parseStatement(utf8(expression), MAX_NUMBER_LENGTH, VECTORS,
                                                    IndexedPaths.EVERYTHING, TextIndexes.NONE, limits);
    }

    private static QueryExpression parse(ByteBuffer expression) throws InvalidExpressionException
    {
        return QueryExpressionParser.parseStatement(expression, MAX_NUMBER_LENGTH, VECTORS, IndexedPaths.EVERYTHING,
                                                    TextIndexes.NONE, FilterLimits.builder().build());
    }

    private static ByteBuffer utf8(String text)
    {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    private static boolean matches(String pattern, String string) throws InvalidExpressionException
    {
        Filter.Condition condition = condition("{\"a\": {\"$wildcard\": \"" + pattern + "\"}}");
        assertThat(condition.operator()).as(pattern).isEqualTo(Operator.WILDCARD);
        byte[] utf8 = string.getBytes(StandardCharsets.UTF_8);
        return condition.pattern().matches(utf8, 0, utf8.length, new WildcardPattern.Steps(() -> false));
    }

    @Test
    public void testWildcard() throws Exception
    {
        assertThat(matches("a*c?", "abbcd")).isTrue();
        assertThat(matches("a*c?", "abbc")).isFalse();
        assertThat(matches("*?*?", "ab")).isTrue();
        assertThat(matches("*?*?", "a")).isFalse();
        assertThat(matches("?\u20ac*", "\ud83d\ude00\u20ac")).isTrue();
        // each backslash is written twice in JSON
        assertThat(matches("\\\\**", "*x")).isTrue();
        assertThat(matches("\\\\**", "ax")).isFalse();
        assertThat(matches("\\\\?*", "?")).isTrue();
        assertThat(matches("\\\\?*", "a")).isFalse();
        assertThat(matches("\\\\\\\\*", "\\x")).isTrue();
        assertThat(matches("\\\\\\\\*", "*")).isFalse();
        assertThat(filter("{\"a\": {\"$wildcard\": \"x*\", \"$ne\": \"xy\"}}").toString())
        .isEqualTo("AND['a' WILDCARD, 'a' NE]");
        assertFilter("{\"$not\":{\"$not\":{\"a\":{\"$wildcard\":\"x*\"}}}}", "{\"a\":{\"$wildcard\":\"x*\"}}");
        assertThat(condition("{\"$not\": {\"a\": {\"$wildcard\": \"x*\"}}}").operator())
        .isEqualTo(Operator.NOT_WILDCARD);
    }

    /** Without a wildcard it is the equality with the string. */
    @Test
    public void testWildcardWithoutWildcards() throws Exception
    {
        assertFilter("{\"a\": {\"$wildcard\": \"xy\"}}", "{\"a\":{\"$eq\":\"xy\"}}");
        assertFilter("{\"a\": {\"$wildcard\": \"\"}}", "{\"a\":{\"$eq\":\"\"}}");
        assertFilter("{\"$not\": {\"a\": {\"$wildcard\": \"xy\"}}}", "{\"a\":{\"$ne\":\"xy\"}}");
        Filter.Condition escaped = condition("{\"a\": {\"$wildcard\": \"x\\\\*\\\\?\\\\\\\\\"}}");
        assertThat(escaped.operator()).isEqualTo(Operator.EQ);
        assertThat(((JsonValue.TextValue) escaped.literals().get(0)).text()).isEqualTo("x*?\\");
    }

    @Test
    public void testInvalidWildcard()
    {
        String at = ", at path 'filter.a.$wildcard'";
        for (String pattern : List.of("\\\\", "x*\\\\", "\\\\x", "*\\\\n"))
            assertInvalidFilter("{\"a\": {\"$wildcard\": \"" + pattern + "\"}}",
                                "A backslash must be followed by *, ? or a backslash" + at);
        for (String operand : List.of("5", "null", "[\"x*\"]", "{}", "{\"$objectId\":\"0123456789abcdef01234567\"}"))
            assertInvalidFilter("{\"a\": {\"$wildcard\": " + operand + "}}", "Not a string with a pattern" + at);
        assertInvalidFilter("{\"_id\": {\"$wildcard\": \"x*\"}}",
                            "The operator is not accepted on _id, at path 'filter._id.$wildcard'");
        assertInvalidStatement("{\"$lexical\": {\"$wildcard\": \"x*\"}}",
                               "Only $exists is accepted on this path, at path 'filter.$lexical.$wildcard'");
        assertInvalidStatement("{\"v\": {\"$wildcard\": \"x*\"}}",
                               "Only $exists is accepted on this path, at path 'filter.v.$wildcard'");
    }

    @Test
    public void testLimitsOnPatterns() throws Exception
    {
        FilterLimits.Builder bytes = FilterLimits.builder().maxPatternBytes(4);
        assertAccepted("{\"a\": {\"$wildcard\": \"\u20ac*\"}}", bytes);
        // each escape counts as it is written
        assertRejected("{\"a\": {\"$wildcard\": \"\u20acx*\"}}", bytes,
                       "Pattern of 5 bytes, more than 4, at path 'filter.a.$wildcard'");
        assertRejected("{\"a\": {\"$wildcard\": \"\\\\*\\\\*x\"}}", bytes,
                       "Pattern of 5 bytes, more than 4, at path 'filter.a.$wildcard'");

        String two = "{\"a\": {\"$wildcard\": \"x*\"}, \"$or\": [{\"b\": {\"$wildcard\": \"x\"}}, {\"b\": 1}]}";
        assertAccepted(two, FilterLimits.builder().maxPatterns(2).maxProperties(3));
        assertRejected(two, FilterLimits.builder().maxPatterns(1),
                       "More than 1 patterns, at path 'filter.$or.0.b.$wildcard'");
        assertRejected(two, FilterLimits.builder().maxProperties(2), "More than 2 operators, at path 'filter.$or.1.b'");

        // a replica applies the maxima
        String longest = "{\"a\":{\"$wildcard\":\"" + Strings.repeat("x", 999) + "*\"}}";
        assertThat(replicaFilter(longest)).isNotNull();
        assertInvalidReplicaFilter(longest.replace("*", "x*"),
                                   "Pattern of 1001 bytes, more than 1000, at path 'filter.a.$wildcard'");
        StringBuilder many = new StringBuilder("{\"$and\":[");
        for (int i = 0; i < 16; i++)
            many.append(i == 0 ? "" : ",").append("{\"a\":{\"$wildcard\":\"x*\"}}");
        assertThat(replicaFilter(many + "]}")).isNotNull();
        assertInvalidReplicaFilter(many + ",{\"a\":{\"$wildcard\":\"x*\"}}]}",
                                   "More than 16 patterns, at path 'filter.$and.16.a.$wildcard'");
    }

    @Test
    public void testHasValue() throws Exception
    {
        for (String literal : List.of("5", "null", "\"x\"", "[1,{\"a\":2}]", "{}", "{\"x\":[]}", "{\"$date\":5}"))
        {
            String filter = "{\"a\":{\"$hasValue\":" + literal + "}}";
            assertThat(condition(filter).operator()).isEqualTo(Operator.HAS_VALUE);
            assertThat(condition(filter).literals()).hasSize(1);
            assertThat(condition("{\"$not\":" + filter + '}').operator()).isEqualTo(Operator.NOT_HAS_VALUE);
            assertThat(condition("{\"$not\":{\"$not\":" + filter + "}}").operator()).isEqualTo(Operator.HAS_VALUE);
        }
        assertThat(filter("{\"a\": {\"$hasValue\": 1, \"$exists\": true}}"))
        .hasToString("AND['a' HAS_VALUE, 'a' EXISTS]");
        String at = ", at path 'filter.a.$hasValue'";
        assertInvalidFilter("{\"a\": {\"$hasValue\": 1e400}}",
                            "Number out of range, or with more than 30 characters" + at);
        assertInvalidFilter("{\"_id\": {\"$hasValue\": 1}}",
                            "The operator is not accepted on _id, at path 'filter._id.$hasValue'");
        assertInvalidStatement("{\"v\": {\"$hasValue\": 1}}",
                               "Only $exists is accepted on this path, at path 'filter.v.$hasValue'");
    }
}
