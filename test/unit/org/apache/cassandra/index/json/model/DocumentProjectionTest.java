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
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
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
        for (String included : List.of("1", "true", "0.125", "-1"))
            assertProjected(DOCUMENT, "{\"*\": " + included + "}", DOCUMENT);
        for (String excluded : List.of("0", "false", "0.00", "-0.0"))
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
                             { "[2147483647, 2147483647]", "[]" }, { "[-9000000000, 2147483647]", "[1,2,3,4,5]" } };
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
        for (String slice : List.of("\"x\"", "null", "{}", "1.5", "[1]", "[1, 2, 3]", "[1, \"x\"]", "[0.5, 1]", "1e400"))
            assertInvalidProjection("{\"a\": {\"$slice\": " + slice + "}}", "A slice is an integer");
        assertInvalidProjection("{\"a\": {\"$slice\": [1, -1]}}", "is negative");
        assertInvalidProjection("{\"a\": {\"$slice\": 1, \"b\": 1}}", "beside it");
        assertInvalidProjection("{\"$slice\": 1}", "Unknown operator");
    }

    @Test
    public void testInvalidProjections()
    {
        assertInvalidProjection("", "The text is empty");
        assertInvalidProjection("{\"a\": 1", "not valid JSON");
        for (String root : List.of("[1]", "\"*\"", "1", "null"))
            assertInvalidProjection(root, "not an object");
        for (String value : List.of("null", "\"1\"", "[]", "1e400"))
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
        String path = String.join(".", Collections.nCopies(100_000, "a"));
        assertProjected(objects, "{\"" + path + "\": 1}", objects);
        // the members of the last object of a long path
        StringBuilder many = new StringBuilder("{\"" + path + "\": {\"m\": 1");
        for (int i = 0; i < 50_000; i++)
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
     * Random documents and projections against the definition of the result on the tree of the document.
     */
    @Test
    public void testRandomProjections() throws Exception
    {
        ObjectMapper mapper = new ObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
        Random random = new Random(740);
        int changed = 0;
        for (int i = 0; i < 20_000; i++)
        {
            ObjectNode document = mapper.createObjectNode();
            for (String special : List.of("_id", "$vector", "$lexical"))
            {
                if (random.nextBoolean())
                    document.put(special, random.nextInt(10));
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
                if (leaf.getValue() == null)
                    projection.put(leaf.getKey(), includes ? 1 : 0);
                else
                    projection.putObject(leaf.getKey()).putArray("$slice").add(leaf.getValue()[0]).add(leaf.getValue()[1]);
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

            String text = mapper.writeValueAsString(document);
            String projected = project(text, projection.toString());
            JsonNode expected = expected(document.deepCopy(), "", leaves, isInclusion);
            assertThat(projected).as("%s of %s", projection, text).isEqualTo(expected.toString());
            if (!projected.equals(text) && !projected.equals("{}"))
                changed++;
        }
        assertThat(changed).isGreaterThan(5_000);
    }

    private static String randomPath(Random random)
    {
        List<String> segments = new ArrayList<>();
        for (int i = random.nextInt(3); i >= 0; i--)
            segments.add(randomName(random));
        return String.join(".", segments);
    }

    private static String randomName(Random random)
    {
        return String.valueOf((char) ('a' + random.nextInt(4)));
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

    private static void addMembers(ObjectNode object, Random random, int depth)
    {
        for (int i = random.nextInt(5); i > 0; i--)
        {
            String name = randomName(random);
            int kind = random.nextInt(depth < 4 ? 4 : 2);
            if (kind == 0)
                object.put(name, random.nextInt(100));
            else if (kind == 1)
                object.put(name, "],{" + random.nextInt(100));
            else if (kind == 2)
                addMembers(object.putObject(name), random, depth + 1);
            else
                addElements(object.putArray(name), random, depth + 1);
        }
    }

    private static void addElements(ArrayNode array, Random random, int depth)
    {
        for (int i = random.nextInt(5); i > 0; i--)
        {
            int kind = random.nextInt(depth < 4 ? 3 : 1);
            if (kind == 0)
                array.add(random.nextInt(100));
            else if (kind == 1)
                addMembers(array.addObject(), random, depth + 1);
            else
                addElements(array.addArray(), random, depth + 1);
        }
    }

    private static JsonNode expected(JsonNode node, String path, Map<String, int[]> leaves, boolean isInclusion)
    {
        if (node.isArray())
        {
            for (JsonNode element : node)
                expected(element, path, leaves, isInclusion);
        }
        if (!node.isObject())
            return node;

        for (Iterator<Map.Entry<String, JsonNode>> members = node.fields(); members.hasNext(); )
        {
            Map.Entry<String, JsonNode> member = members.next();
            String memberPath = path + member.getKey();
            if (leaves.containsKey(memberPath))
            {
                int[] slice = leaves.get(memberPath);
                if (slice != null)
                    slice(member.getValue(), slice[0], slice[1]);
                else if (!isInclusion)
                    members.remove();
            }
            else if (leaves.keySet().stream().anyMatch(leaf -> leaf.startsWith(memberPath + '.')))
            {
                expected(member.getValue(), memberPath + '.', leaves, isInclusion);
            }
            else if (isInclusion)
            {
                members.remove();
            }
        }
        return node;
    }

    private static void slice(JsonNode node, int skip, int count)
    {
        if (!node.isArray())
            return;
        int size = node.size();
        int from = skip < 0 ? Math.max(0, size + skip) : skip;
        for (int i = size - 1; i >= 0; i--)
        {
            if (i < from || i >= from + count)
                ((ArrayNode) node).remove(i);
        }
    }
}
