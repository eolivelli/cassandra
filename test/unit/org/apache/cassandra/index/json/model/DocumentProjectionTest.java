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

package org.apache.cassandra.index.json.model;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.Test;

import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class DocumentProjectionTest
{
    private static final String DOCUMENT = "{\"_id\":\"x\",\"a\":1,\"b\":{\"c\":2,\"d\":{\"e\":3}},\"f\":[1,2,3,4,5]," +
                                           "\"$vector\":[0.5],\"$vectorize\":\"v\",\"$lexical\":\"l\"}";

    private static String project(String document, String projection) throws Exception
    {
        ByteBuffer text = ByteBufferUtil.bytes(document);
        String projected = ByteBufferUtil.string(DocumentProjection.parse(ByteBufferUtil.bytes(projection)).apply(text));
        assertThat(text.remaining()).isEqualTo(ByteBufferUtil.bytes(document).remaining());
        return projected;
    }

    private static void assertProjected(String document, String projection, String expected) throws Exception
    {
        assertThat(project(document, projection)).as(projection).isEqualTo(expected);
    }

    private static void assertInvalidProjection(String projection, String message)
    {
        assertThatThrownBy(() -> DocumentProjection.parse(ByteBufferUtil.bytes(projection)))
        .as(projection).isInstanceOf(InvalidJsonException.class).hasMessageContaining(message);
    }

    private static void assertInvalidDocument(String document, String message)
    {
        // what is wrong is left out, or it is everything
        assertThatThrownBy(() -> project(document, "{\"a\": 1}"))
        .as(document).isInstanceOf(InvalidJsonException.class).hasMessageContaining(message);
    }

    @Test
    public void testInclusion() throws Exception
    {
        assertProjected(DOCUMENT, "{\"a\": 1}", "{\"_id\":\"x\",\"a\":1}");
        assertProjected(DOCUMENT, "{\"a\": true, \"b.c\": -0.5}", "{\"_id\":\"x\",\"a\":1,\"b\":{\"c\":2}}");
        assertProjected(DOCUMENT, "{\"b\": 1}", "{\"_id\":\"x\",\"b\":{\"c\":2,\"d\":{\"e\":3}}}");
        assertProjected(DOCUMENT, "{\"b\": {\"c\": 1, \"d.e\": 1}}", "{\"_id\":\"x\",\"b\":{\"c\":2,\"d\":{\"e\":3}}}");
        // the order is that of the document
        assertProjected(DOCUMENT, "{\"f\": 1, \"a\": 1}", "{\"_id\":\"x\",\"a\":1,\"f\":[1,2,3,4,5]}");
        // an object on the way is there also when it has nothing of the path
        assertProjected(DOCUMENT, "{\"b.none\": 1, \"none\": 1}", "{\"_id\":\"x\",\"b\":{}}");
    }

    @Test
    public void testExclusion() throws Exception
    {
        assertProjected(DOCUMENT, "{\"a\": 0, \"b.d\": false}", "{\"_id\":\"x\",\"b\":{\"c\":2},\"f\":[1,2,3,4,5]}");
        assertProjected(DOCUMENT, "{\"b\": {\"c\": 0.00, \"d\": {\"e\": -0}}, \"f\": 0, \"none.x\": 0}",
                        "{\"_id\":\"x\",\"a\":1,\"b\":{\"d\":{}}}");
        assertProjected("{\"a\":1}", "{\"a\": 0}", "{}");
    }

    @Test
    public void testEmptyProjection() throws Exception
    {
        String withoutReserved = "{\"_id\":\"x\",\"a\":1,\"b\":{\"c\":2,\"d\":{\"e\":3}},\"f\":[1,2,3,4,5]}";
        assertProjected(DOCUMENT, "{}", withoutReserved);
        // objects without paths say nothing
        assertProjected(DOCUMENT, "{\"a\": {}, \"b\": {\"c\": {}}}", withoutReserved);
        assertProjected(DOCUMENT, "{\"a\": 1, \"b\": {\"c\": {}}}", "{\"_id\":\"x\",\"a\":1}");
        for (String projection : List.of("{}", "{\"a\": 1}", "{\"a\": 0}", "{\"*\": 1}", "{\"*\": 0}"))
            assertProjected(" { } ", projection, "{}");
    }

    @Test
    public void testEverythingAndNothing() throws Exception
    {
        String small = "0." + "0".repeat(200) + "1";
        for (String included : List.of("1", "true", "0.125", "-1", "1e-400", "1e400", "-0.1E-99999999999", small))
            assertProjected(DOCUMENT, "{\"*\": " + included + "}", DOCUMENT);
        for (String excluded : List.of("0", "false", "0.00", "-0.0", "0e5", "0.0E+99999999999", "0." + "0".repeat(200)))
            assertProjected(DOCUMENT, "{\"*\": " + excluded + "}", "{}");
        assertInvalidProjection("{\"*\": \"x\"}", "neither a number nor a boolean");
        assertInvalidProjection("{\"*\": 1, \"a\": 1}", "only alone");
        assertInvalidProjection("{\"a\": {\"*\": 1}}", "only alone");
    }

    @Test
    public void testIdAndReservedFields() throws Exception
    {
        assertProjected(DOCUMENT, "{\"_id\": 0, \"a\": 1}", "{\"a\":1}");
        assertProjected(DOCUMENT, "{\"a\": 1, \"_id\": 1, \"$vector\": 1}", "{\"_id\":\"x\",\"a\":1,\"$vector\":[0.5]}");
        assertProjected(DOCUMENT, "{\"a\": 1, \"$vector\": 0}", "{\"_id\":\"x\",\"a\":1}");
        assertProjected(DOCUMENT, "{\"b\": 0, \"f\": 0, \"$lexical\": 1, \"_id\": 1}",
                        "{\"_id\":\"x\",\"a\":1,\"$lexical\":\"l\"}");
        // alone they do not make an inclusion
        assertProjected("{\"_id\":1,\"a\":2,\"$vector\":[3]}", "{\"_id\": 1}", "{\"_id\":1,\"a\":2}");
        assertProjected("{\"_id\":1,\"a\":2,\"$vector\":[3]}", "{\"_id\": 0, \"$vector\": 1}", "{\"a\":2,\"$vector\":[3]}");
        // they are special at the top level only
        assertProjected("{\"a\":{\"_id\":1,\"$vector\":2}}", "{}", "{\"a\":{\"_id\":1,\"$vector\":2}}");
        assertProjected("{\"a\":{\"_id\":1,\"b\":2}}", "{\"a.b\": 1}", "{\"a\":{\"b\":2}}");
        assertProjected("{\"a\":{\"_id\":1,\"b\":2}}", "{\"a._id\": 1}", "{\"a\":{\"_id\":1}}");
        for (String field : List.of("_id", "$vector", "$vectorize", "$lexical"))
        {
            assertInvalidProjection("{\"" + field + ".x\": 1}", "Path below " + field);
            assertInvalidProjection("{\"" + field + "\": {\"x\": 1}}", "Path below " + field);
        }
    }

    @Test
    public void testArrays() throws Exception
    {
        String document = "{\"a\":[{\"x\":1,\"y\":2},{\"y\":3},4,[{\"x\":5,\"y\":6},[]],null],\"b\":[7]}";
        assertProjected(document, "{\"a.x\": 1}", "{\"a\":[{\"x\":1},{},4,[{\"x\":5},[]],null]}");
        assertProjected(document, "{\"a.x\": 0}", "{\"a\":[{\"y\":2},{\"y\":3},4,[{\"y\":6},[]],null],\"b\":[7]}");
        // a number is the name of a member, not a position
        assertProjected("{\"a\":[{\"0\":1,\"x\":2}],\"b\":{\"0\":3}}", "{\"a.0\": 1, \"b.0\": 1}",
                        "{\"a\":[{\"0\":1}],\"b\":{\"0\":3}}");
    }

    @Test
    public void testPathThroughAScalar() throws Exception
    {
        String document = "{\"a\":5,\"b\":\"s\",\"c\":null}";
        assertProjected(document, "{\"a.x\": 1, \"b.x.y\": 1}", "{\"a\":5,\"b\":\"s\"}");
        assertProjected(document, "{\"a.x\": 0, \"b.x.y\": 0}", document);
    }

    @Test
    public void testEscapes() throws Exception
    {
        String document = "{\"p.x\":1,\"p&y\":2,\"p\":{\"x\":3,\"\":4},\"&.\":5}";
        assertProjected(document, "{\"p&.x\": 1}", "{\"p.x\":1}");
        assertProjected(document, "{\"p&&y\": 1, \"&&&.\": 1}", "{\"p&y\":2,\"&.\":5}");
        assertProjected(document, "{\"p.x\": 1}", "{\"p\":{\"x\":3}}");
        // an empty segment is the name of a member, as in a filter
        assertProjected(document, "{\"p.\": 1}", "{\"p\":{\"\":4}}");
        for (String path : List.of("a&", "a&b", "&"))
            assertInvalidProjection("{\"" + path + "\": 1}", "An ampersand must be followed by");
        assertInvalidProjection("{\"\": 1}", "Empty path");
        assertInvalidProjection("{\"a\": {\"\": 1}}", "Empty path");
    }

    @Test
    public void testSlices() throws Exception
    {
        String[][] cases = { { "2", "[1,2]" }, { "0", "[]" }, { "5", "[1,2,3,4,5]" }, { "9", "[1,2,3,4,5]" },
                             { "-2", "[4,5]" }, { "-5", "[1,2,3,4,5]" }, { "-9", "[1,2,3,4,5]" }, { "2.0", "[1,2]" },
                             { "[1, 3]", "[2,3,4]" }, { "[1, 99]", "[2,3,4,5]" }, { "[5, 1]", "[]" }, { "[1, 0]", "[]" },
                             { "[-3, 2]", "[3,4]" }, { "[-3, 99]", "[3,4,5]" }, { "[-9, 2]", "[1,2]" },
                             { "[-3, 0]", "[]" }, { "[-1, 1]", "[5]" }, { "[0, 9000000000]", "[1,2,3,4,5]" },
                             { "-9000000000", "[1,2,3,4,5]" }, { "9000000000", "[1,2,3,4,5]" },
                             { "[2147483647, 2147483647]", "[]" }, { "[-9000000000, 2147483647]", "[1,2,3,4,5]" },
                             { "99999999999999999999", "[1,2,3,4,5]" }, { "-9223372036854775809", "[1,2,3,4,5]" },
                             { "1e400", "[1,2,3,4,5]" }, { "0e9", "[]" }, { "20e-1", "[1,2]" } };
        for (String[] slice : cases)
        {
            // alone it is not an inclusion
            assertProjected("{\"f\":[1,2,3,4,5],\"g\":1}", "{\"f\": {\"$slice\": " + slice[0] + "}}",
                            "{\"f\":" + slice[1] + ",\"g\":1}");
            assertProjected("{\"f\":[1,2,3,4,5],\"g\":1,\"h\":2}", "{\"f\": {\"$slice\": " + slice[0] + "}, \"h\": 1}",
                            "{\"f\":" + slice[1] + ",\"h\":2}");
            assertProjected("{\"f\":[],\"g\":1}", "{\"f\": {\"$slice\": " + slice[0] + "}}", "{\"f\":[],\"g\":1}");
        }
    }

    @Test
    public void testSlicesOfNestedValues() throws Exception
    {
        assertProjected("{\"a\":{\"b\":[[1,2,3],{\"c\":[4,5]},\"],[\"],\"d\":1}}", "{\"a.b\": {\"$slice\": -2}, \"x\": 1}",
                        "{\"a\":{\"b\":[{\"c\":[4,5]},\"],[\"]}}");
        // every array that the path leads to, but only the outer one of nested arrays
        assertProjected("{\"a\":[{\"b\":[1,2]},{\"b\":[[3,4],5]}]}", "{\"a.b\": {\"$slice\": 1}}",
                        "{\"a\":[{\"b\":[1]},{\"b\":[[3,4]]}]}");
        assertProjected("{\"a\":[{\"b\":[1,2]},{\"b\":[[3,4],5]}]}", "{\"a.b\": {\"$slice\": -1}}",
                        "{\"a\":[{\"b\":[2]},{\"b\":[5]}]}");
        // an object without paths beside it says nothing
        assertProjected("{\"a\":[1,2]}", "{\"a\": {\"$slice\": 1, \"b\": {}}}", "{\"a\":[1]}");
        // not an array
        assertProjected("{\"a\":{\"b\":[1,2]},\"c\":3}", "{\"a\": {\"$slice\": 1}, \"c\": {\"$slice\": -1}}",
                        "{\"a\":{\"b\":[1,2]},\"c\":3}");
        // a reserved field is left out by default, which is another rule for the same path
        assertInvalidProjection("{\"$vector\": {\"$slice\": 1}}", "above or below");
        assertProjected("{\"a\":1,\"$vector\":[1,2]}", "{\"$vector\": {\"$slice\": 1}, \"a\": 1}",
                        "{\"a\":1,\"$vector\":[1]}");
    }

    @Test
    public void testInvalidSlices()
    {
        for (String slice : List.of("\"x\"", "null", "{}", "1.5", "[1]", "[1, 2, 3]", "[1, \"x\"]", "[0.5, 1]",
                                     "0.99999999999999999999", "1e-400"))
            assertInvalidProjection("{\"a\": {\"$slice\": " + slice + "}}", "A slice is an integer");
        assertInvalidProjection("{\"a\": {\"$slice\": [1, -1]}}", "is negative");
        assertInvalidProjection("{\"a\": {\"$slice\": " + "1".repeat(101) + "}}", "more than 100 characters");
        assertInvalidProjection("{\"a\": {\"$slice\": 1e99999999999}}", "too large exponent at path 'a'");
        assertInvalidProjection("{\"a\": {\"$slice\": 1, \"b\": 1}}", "above or below it at path 'a'");
        assertInvalidProjection("{\"$vector\": {\"$slice\": 1, \"b\": 1}, \"a\": 1}", "Path below $vector");
        assertInvalidProjection("{\"$slice\": 1}", "Unknown operator");
    }

    @Test
    public void testInvalidProjections()
    {
        assertInvalidProjection("", "The text is empty");
        assertInvalidProjection("{\"a\": 1", "not valid JSON");
        for (String root : List.of("[1]", "\"*\"", "1", "null"))
            assertInvalidProjection(root, "not an object");
        for (String value : List.of("null", "\"1\"", "[]"))
            assertInvalidProjection("{\"a\": " + value + "}", "neither a number nor a boolean at path 'a'");
        assertInvalidProjection("{\"a\": 1, \"a\": 1}", "Duplicate member name");
        for (String mixed : List.of("{\"a\": 1, \"b\": 0}", "{\"a\": 0, \"b\": 1}", "{\"a\": {\"b\": 1, \"c\": 0}}"))
            assertInvalidProjection(mixed, "cannot both include");
        for (String conflict : List.of("{\"a\": 1, \"a.b.c\": 1}", "{\"a.b.c\": 1, \"a\": 1}", "{\"a.b\": 0, \"a\": {\"b\": 0}}",
                                       "{\"a\": {\"$slice\": 1}, \"a.b\": 1}", "{\"a.b\": {\"$slice\": 1}, \"a\": 1}",
                                       "{\"a\": 1, \"a.b\": {\"c\": 1}}"))
            assertInvalidProjection(conflict, "above or below");
        for (String name : List.of("{\"$similarity\": 1}", "{\"a\": {\"$set\": 1}}", "{\"a.$b\": 1}", "{\"a\": {\"$vector\": 1}}"))
            assertInvalidProjection(name, "starts with $");
        // the path of a message is the one to write in a projection
        assertInvalidProjection("{\"a.b.$c\": 1}", "at path 'a.b.$c'");
        assertInvalidProjection("{\"a.b&.c\": {\"d.e\": {\"$f\": 1}}}", "at path 'a.b&.c.d.e.$f'");
        assertInvalidProjection("{\"_id.x\": 1}", "at path '_id.x'");
        assertInvalidProjection("{\"a.b\": {\"c.d\": null}}", "at path 'a.b.c.d'");
        assertInvalidProjection("{\"a.b\": {\"c&\": 1}}", "at path 'a.b.c&'");
        assertInvalidProjection("{\"a.b\": {\"\": 1}}", "Empty path at path 'a.b'");
        assertInvalidProjection("{\"a.b\": 1, \"a\": {\"b.c\": 1}}", "at path 'a.b.c'");
    }

    @Test
    public void testSizeOfAProjection() throws Exception
    {
        String projection = "{\"a\": 1, \"" + "b".repeat(DocumentProjection.MAX_BYTES - 15) + "\": 1}";
        assertThat(projection.length()).isEqualTo(DocumentProjection.MAX_BYTES);
        assertProjected("{\"a\":1}", projection, "{\"a\":1}");
        assertInvalidProjection(projection + ' ', "The text has 65536 bytes, more than 65535");
    }

    @Test
    public void testInvalidDocuments()
    {
        for (String document : List.of("{", "{\"b\":}", "{\"b\":tru}", "{\"b\":\"\\x\"}", "{\"b\":[1,]}", "{\"b\":\"x", "{b:1}",
                                       "{\"b\":01}", "{\"b\":NaN}", "{'b':1}", "{\"b\":{\"c\":[}}}", "{\"b\":\"\n\"}", "x"))
            assertInvalidDocument(document, "not valid JSON");
        for (String document : List.of("[{\"a\": 1}]", "1", "\"a\"", "null", "true"))
            assertInvalidDocument(document, "not an object");
        assertInvalidDocument(" ", "The text is empty");
        assertInvalidDocument("{} {}", "followed by more text");
        assertThatThrownBy(() -> DocumentProjection.parse(ByteBufferUtil.bytes("{}"))
                                                   .apply(ByteBuffer.wrap(new byte[]{ '{', '"', (byte) 0xC0, '"' })))
        .isInstanceOf(InvalidJsonException.class).hasMessageContaining("not valid UTF-8");
    }

    @Test
    public void testValuesAreCopiedAsWritten() throws Exception
    {
        List<String> values = List.of("1.0", "1e400", "-0", "-0.0", "1E+2", "12345678901234567890123456789",
                                      "0.1000000000000000055511151231257827", "\"\"", "\"\\u0041\\n\\/\\\\\"",
                                      "\"\\ud83d\\ude00\"", "\"\\ud800\"", "\"\ud83d\ude00 \u00e8 \u4e2d\"", "\"\\\\\\\"\"",
                                      "true", "false", "null", "{}", "[]", "{\"\\u0061 b\":[{\"c\":[[]]}]}");
        for (String value : values)
        {
            String member = "{\"a\":" + value + "}";
            assertProjected("{\"a\": " + value + " , \"b\": " + value + "}", "{\"a\": 1}", member);
            assertProjected("{\"b\": " + value + ", \"a\":\n" + value + "}", "{\"b\": 0}", member);
            assertProjected("{\"a\":[" + value + " , " + value + "]}", "{\"a\": {\"$slice\": -1}}",
                            "{\"a\":[" + value + "]}");
            assertProjected("{\"a\":[0,\t" + value + "]}", "{\"a\": {\"$slice\": [1, 1]}}", "{\"a\":[" + value + "]}");
        }
        // a name is compared without its escapes, and copied with them
        assertProjected("{\"\\u0061\":1,\"b\\\"\":2,\"c\":3}", "{\"a\": 1, \"b\\\"\": 1}", "{\"\\u0061\":1,\"b\\\"\":2}");
        assertProjected(" {\r\n \"a\" : [ 1 ,\t{ \"b\" : \" x \" } ] } ", "{}", "{\"a\":[1,{\"b\":\" x \"}]}");
    }

    @Test
    public void testDuplicateMembers() throws Exception
    {
        assertProjected("{\"a\":1,\"b\":2,\"a\":{\"x\":3,\"x\":4,\"y\":5}}", "{\"a.x\": 1}", "{\"a\":1,\"a\":{\"x\":3,\"x\":4}}");
        assertProjected("{\"a\":1,\"b\":2,\"a\":3}", "{\"a\": 0}", "{\"b\":2}");
    }

    @Test
    public void testDeepTexts() throws Exception
    {
        int depth = DocumentParser.MAX_NESTING;
        String arrays = "{\"a\":" + "[".repeat(depth - 1) + "]".repeat(depth - 1) + "}";
        assertProjected(arrays, "{}", arrays);
        assertProjected(arrays, "{\"b\": 1}", "{}");
        assertProjected(arrays, "{\"a.b\": 0}", arrays);
        String tooDeep = "{\"a\":" + "[".repeat(depth) + "]".repeat(depth) + "}";
        for (String projection : List.of("{}", "{\"a\": 0}", "{\"a\": 1}"))
            assertThatThrownBy(() -> project(tooDeep, projection))
            .isInstanceOf(InvalidJsonException.class).hasMessageContaining("more than 1000 nested levels");

        String objects = "{\"a\":".repeat(depth) + "1" + "}".repeat(depth);
        assertProjected(objects, objects, objects);
        assertInvalidProjection("{\"a\":".repeat(depth + 1) + "1" + "}".repeat(depth + 1), "nested levels");
        String path = String.join(".", Collections.nCopies(15_000, "a"));
        assertProjected(objects, "{\"" + path + "\": 1}", objects);
        // the members of the last object of a long path
        StringBuilder many = new StringBuilder("{\"" + path + "\": {\"m\": 1");
        for (int i = 0; i < 3_000; i++)
            many.append(",\"").append(i).append("\":1");
        assertProjected(objects, many.append("}}").toString(), objects);
    }

    @Test
    public void testLargeDocument() throws Exception
    {
        int elements = 500_000;
        StringBuilder array = new StringBuilder("[");
        for (int i = 0; i < elements; i++)
            array.append(i == 0 ? "" : ",").append(i);
        String document = "{\"a\":" + array + "],\"b\":\"" + "x".repeat(1_000_000) + "\"}";
        assertProjected(document, "{\"*\": 1}", document);
        assertProjected(document, "{\"a\": {\"$slice\": [-2, 1]}, \"b\": 0}", "{\"a\":[" + (elements - 2) + "]}");
        assertProjected(document, "{\"a\": {\"$slice\": [" + (elements - 1) + ", 9]}, \"b\": 0}",
                        "{\"a\":[" + (elements - 1) + "]}");
    }

    /**
     * Random documents and projections against the definition of the result, by the prefixes of the paths.
     */
    @Test
    public void testRandomProjections() throws Exception
    {
        ObjectMapper mapper = new ObjectMapper();
        Random random = new Random(740);
        int changed = 0;
        int nested = 0;
        for (int i = 0; i < 20_000; i++)
        {
            Members document = new Members();
            for (String special : List.of("_id", "$vector", "$vectorize", "$lexical"))
            {
                if (random.nextBoolean())
                    document.add(Map.entry(special, randomScalar(random)));
            }
            addMembers(document, random, 0);

            boolean includes = random.nextBoolean();
            // null for a path, else the arguments of a slice
            Map<String, int[]> leaves = new TreeMap<>();
            for (int j = random.nextInt(4); j >= 0; j--)
                addLeaf(leaves, randomPath(random), random.nextInt(3) == 0 ? randomSlice(random) : null);
            boolean isInclusion = includes && leaves.containsValue(null);
            ObjectNode projection = mapper.createObjectNode();
            for (Map.Entry<String, int[]> leaf : leaves.entrySet())
            {
                ObjectNode parent = projection;
                String name = leaf.getKey();
                // the first segments as an object of their own, several times
                for (int dot = randomSeparator(name, random); dot > 0; dot = randomSeparator(name, random))
                {
                    JsonNode below = parent.get(name.substring(0, dot));
                    parent = below != null ? (ObjectNode) below : parent.putObject(name.substring(0, dot));
                    name = name.substring(dot + 1);
                    nested++;
                }
                if (leaf.getValue() == null)
                    parent.put(name, includes ? 1 : 0);
                else
                    parent.putObject(name).putArray("$slice").add(leaf.getValue()[0]).add(leaf.getValue()[1]);
            }
            for (String special : List.of("_id", "$vector", "$vectorize", "$lexical"))
            {
                boolean isIncluded = special.equals("_id");
                if (random.nextInt(4) == 0)
                {
                    isIncluded = random.nextBoolean();
                    projection.put(special, isIncluded);
                }
                if (isIncluded == isInclusion)
                    leaves.put(special, null);
            }

            String text = expected(document, "", Map.of(), false);
            String projected = project(text, projection.toString());
            assertThat(projected).as("%s of %s", projection, text)
                                 .isEqualTo(expected(document, "", leaves, isInclusion));
            if (!projected.equals(text) && !projected.equals("{}"))
                changed++;
        }
        assertThat(changed).isGreaterThan(5_000);
        assertThat(nested).isGreaterThan(5_000);
    }

    /** The members of an object, whose names can be equal. An array is another list, and a scalar its text. */
    private static final class Members extends ArrayList<Map.Entry<String, Object>>
    {
    }

    /**
     * @return the index of a dot between two segments, or -1
     */
    private static int randomSeparator(String path, Random random)
    {
        int dot = -1;
        for (int i = 1; i < path.length(); i++)
        {
            if (path.charAt(i) == '.' && path.charAt(i - 1) != '&' && random.nextBoolean())
                dot = i;
        }
        return dot;
    }

    private static String randomPath(Random random)
    {
        List<String> segments = new ArrayList<>();
        for (int i = random.nextInt(3); i >= 0; i--)
            segments.add(escape(randomName(random)));
        return String.join(".", segments);
    }

    private static String escape(String name)
    {
        return name.replace("&", "&&").replace(".", "&.");
    }

    private static String randomName(Random random)
    {
        return List.of("a", "b", "c", "x.y", "p&q").get(random.nextInt(5));
    }

    private static String randomScalar(Random random)
    {
        return List.of("1", "2.50", "1e400", "null", "true", "\"],{\"", "\"\\u0041\\\"\"").get(random.nextInt(7));
    }

    private static int[] randomSlice(Random random)
    {
        return new int[]{ random.nextInt(9) - 4, random.nextInt(4) };
    }

    private static void addLeaf(Map<String, int[]> leaves, String path, int[] slice)
    {
        for (String other : leaves.keySet())
        {
            if ((path + '.').startsWith(other + '.') || (other + '.').startsWith(path + '.'))
                return;
        }
        leaves.put(path, slice);
    }

    private static Object randomValue(Random random, int depth)
    {
        int kind = random.nextInt(depth < 4 ? 4 : 2);
        if (kind < 2)
            return randomScalar(random);
        if (kind == 2)
        {
            Members object = new Members();
            addMembers(object, random, depth + 1);
            return object;
        }
        List<Object> array = new ArrayList<>();
        for (int i = random.nextInt(5); i > 0; i--)
            array.add(randomValue(random, depth + 1));
        return array;
    }

    private static void addMembers(Members object, Random random, int depth)
    {
        for (int i = random.nextInt(5); i > 0; i--)
            object.add(Map.entry(randomName(random), randomValue(random, depth)));
    }

    /**
     * @param prefix the path of the value and a dot, or empty for the root
     */
    private static String expected(Object value, String prefix, Map<String, int[]> leaves, boolean isInclusion)
    {
        if (value instanceof String)
            return (String) value;

        List<String> parts = new ArrayList<>();
        if (!(value instanceof Members))
        {
            for (Object element : (List<?>) value)
                parts.add(expected(element, prefix, leaves, isInclusion));
            return '[' + String.join(",", parts) + ']';
        }
        for (Map.Entry<String, Object> member : (Members) value)
        {
            String path = prefix + escape(member.getKey());
            Object kept = member.getValue();
            boolean isPartial = leaves.keySet().stream().anyMatch(leaf -> leaf.startsWith(path + '.'));
            if (leaves.containsKey(path))
            {
                int[] slice = leaves.get(path);
                if (slice != null)
                    kept = slice(kept, slice[0], slice[1]);
                else if (!isInclusion)
                    continue;
            }
            else if (isInclusion && !isPartial)
            {
                continue;
            }
            parts.add('"' + member.getKey() + "\":" + (isPartial ? expected(kept, path + '.', leaves, isInclusion)
                                                                 : expected(kept, "", Map.of(), false)));
        }
        return '{' + String.join(",", parts) + '}';
    }

    private static Object slice(Object value, int skip, int count)
    {
        if (value instanceof String || value instanceof Members)
            return value;
        List<?> array = (List<?>) value;
        int from = skip < 0 ? Math.max(0, array.size() + skip) : Math.min(skip, array.size());
        return new ArrayList<>(array.subList(from, Math.min(from + count, array.size())));
    }
}
