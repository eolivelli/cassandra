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
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import com.google.common.base.Strings;
import org.junit.Test;

import static org.apache.cassandra.index.json.model.Cut.AT_ROOT;
import static org.assertj.core.api.Assertions.assertThat;

public class DocumentWalkTest
{
    private final DocumentLimits.Builder limits = DocumentLimits.builder();
    private List<String> vectors = List.of();
    private List<String> valuePaths = List.of();
    private List<String> declared = List.of();
    private RecordingVisitor visitor;

    @Test
    public void testDocumentOrderDepthFirst() throws Exception
    {
        assertThat(walk("{\"b\":{\"d\":[1,[2],{\"x\":3}],\"c\":null},\"a.a\":\"s\"}")).isEmpty();
        assertThat(visitor.visited).containsExactly("b", "b.d", "b.d.0", "b.d.1", "b.d.1.0", "b.d.2", "b.d.2.x", "b.c",
                                                    "a&.a");
        assertThat(visitor.arraysOfElements).containsExactly("b.d", "b.d", "b.d.1", "b.d");
        assertThat(visitor.existence).isEmpty();
    }

    @Test
    public void testEmptyDocumentAndContainers() throws Exception
    {
        assertThat(walk("{}")).isEmpty();
        assertThat(visitor.visited).isEmpty();
        assertThat(walk("{\"a\":[],\"b\":{}}")).isEmpty();
        assertThat(visitor.visited).containsExactly("a", "b");
    }

    @Test
    public void testExtendedValueIsALeaf() throws Exception
    {
        walk("{\"a\":{\"$date\":5},\"b\":[{\"$uuid\":\"00000000-0000-0000-0000-000000000000\"}]}");
        assertThat(visitor.visited).containsExactly("a", "b", "b.0");
        assertThat(visitor.arraysOfElements).containsExactly("b");
        assertThat(visitor.existence).isEmpty();
    }

    @Test
    public void testExtendedValueAsTheRoot() throws Exception
    {
        assertThat(walk("{\"$date\":5}")).isEmpty();
        assertThat(visitor.visited).containsExactly("$date");
        walk("{\"$binary\":\"QQ==\"}");
        assertThat(visitor.visited).containsExactly("$binary");
        assertThat(visitor.existence).isEmpty();
    }

    @Test
    public void testInvalidExtendedValueIsAnObject() throws Exception
    {
        walk("{\"a\":{\"$date\":\"x\"}}");
        assertThat(visitor.visited).containsExactly("a", "a.$date");
    }

    @Test
    public void testValuesWithOnlyTheirExistence() throws Exception
    {
        assertThat(walk("{\"$vector\":[1],\"$vectorize\":\"x\",\"$lexical\":{\"y\":1},\"b\":{\"$binary\":\"\"}," +
                        "\"n\":[1e400,{\"$binary\":\"\"}],\"a\":{\"$vector\":[1]}}")).isEmpty();
        assertThat(visitor.visited).containsExactly("$vector", "$vectorize", "$lexical", "b", "n", "n.0", "n.1", "a",
                                                    "a.$vector", "a.$vector.0");
        assertThat(visitor.existence).containsExactly("$vector", "$vectorize", "$lexical", "b", "n.0", "n.1");
        assertThat(visitor.arraysOfElements).containsExactly("a.$vector");
    }

    @Test
    public void testTopLevelIdIsSkipped() throws Exception
    {
        limits.maxPathLength(1);
        assertThat(walk("{\"_id\":{\"x\":1},\"a\":1}")).isEmpty();
        assertThat(visitor.visited).containsExactly("a");
        limits.maxPathLength(5);
        walk("{\"a\":{\"_id\":1},\"\":{\"_id\":1}}");
        assertThat(visitor.visited).containsExactly("a", "a._id", "._id");
    }

    @Test
    public void testRootMemberWithAnEmptyName() throws Exception
    {
        limits.maxIndexedValues(2);
        assertThat(walk("{\"\":[1,2]}")).isEmpty();
        assertThat(visitor.visited).containsExactly(".0", ".1");
        assertThat(visitor.arraysOfElements).isEmpty();
        assertThat(visitor.existence).isEmpty();

        limits.maxIndexedValues(1);
        assertThat(walk("{\"\":[1,2]}")).containsExactly(below(""));
        assertThat(visitor.visited).containsExactly(".0");

        assertThat(walk("{\"\":1}")).isEmpty();
        assertThat(visitor.visited).isEmpty();

        assertThat(walk("{\"\":{\"x\":1,\"y\":2}}")).containsExactly(at(".y"));
        assertThat(visitor.visited).containsExactly(".x");
    }

    @Test
    public void testVectorPath() throws Exception
    {
        vectors = List.of("a.v", "$vector");
        assertThat(walk("{\"a\":{\"v\":[1,2],\"w\":1},\"$vector\":[1]}")).containsExactly(at("a.v"));
        assertThat(visitor.visited).containsExactly("a", "a.v", "a.w", "$vector");
        assertThat(visitor.existence).containsExactly("a.v", "$vector");
        // any value
        assertThat(walk("{\"a\":{\"v\":null}}")).containsExactly(at("a.v"));
        // not visited: no mark of its own
        limits.maxPathLength(2);
        assertThat(walk("{\"a\":{\"v\":[1]}}")).containsExactly(below("a"));
        assertThat(walk("{\"a\":[{\"v\":[1]}]}")).containsExactly(below("a"));
    }

    @Test
    public void testDepth() throws Exception
    {
        String text = "{\"a\":{\"b\":{\"c\":1}}}";
        limits.maxDepth(3);
        assertThat(walk(text)).isEmpty();
        limits.maxDepth(2);
        assertThat(walk(text)).containsExactly(below("a.b"));
        assertThat(visitor.visited).containsExactly("a", "a.b");
        // nothing is lost in an empty container, or in a scalar
        assertThat(walk("{\"a\":{\"b\":{},\"c\":[],\"d\":{\"$date\":1}}}")).isEmpty();
        assertThat(visitor.visited).containsExactly("a", "a.b", "a.c", "a.d");
        limits.maxDepth(1);
        assertThat(walk("{\"\":{\"a\":1}}")).containsExactly(below(""));
        assertThat(visitor.visited).isEmpty();
    }

    @Test
    public void testDepthInsideArraysNamesTheOutermostOne() throws Exception
    {
        limits.maxDepth(2);
        assertThat(walk("{\"a\":[{\"b\":1},[2]]}")).containsExactly(below("a"));
        assertThat(visitor.visited).containsExactly("a", "a.0", "a.1");
        assertThat(visitor.arraysOfElements).containsExactly("a", "a");
        limits.maxDepth(1);
        assertThat(walk("{\"a\":[1]}")).containsExactly(below("a"));
        limits.maxDepth(3);
        assertThat(walk("{\"o\":{\"a\":[{\"b\":1}]}}")).containsExactly(below("o.a"));
    }

    @Test
    public void testPathLength() throws Exception
    {
        String text = "{\"a\":{\"bc\":{\"d\":1},\"e\":1},\"long\":1}";
        limits.maxPathLength(6);
        assertThat(walk(text)).isEmpty();
        limits.maxPathLength(4);
        assertThat(walk(text)).containsExactly(below("a.bc"));
        limits.maxPathLength(3);
        assertThat(walk(text)).containsExactly(below("a"), below(""));
        assertThat(visitor.visited).containsExactly("a", "a.e");
        // a position adds nothing
        assertThat(walk("{\"a\":[[{\"b\":1,\"cc\":1}]]}")).containsExactly(below("a"));
        assertThat(visitor.visited).containsExactly("a", "a.0", "a.0.0", "a.0.0.b");
    }

    @Test
    public void testMaxIndexedValues() throws Exception
    {
        String text = "{\"a\":{\"b\":1,\"c\":{\"d\":2}},\"e\":3}";
        limits.maxIndexedValues(5);
        assertThat(walk(text)).isEmpty();
        limits.maxIndexedValues(4);
        assertThat(walk(text)).containsExactly(at("e"));
        limits.maxIndexedValues(2);
        // containers already visited are descended into, the others are not
        assertThat(walk(text)).containsExactly(at("a.c"), at("e"));
        assertThat(visitor.visited).containsExactly("a", "a.b");
    }

    @Test
    public void testMaxIndexedValuesInsideArraysNamesTheOutermostOne() throws Exception
    {
        limits.maxIndexedValues(3);
        assertThat(walk("{\"a\":[[1,2],3],\"b\":[1],\"c\":2}")).containsExactly(below("a"), at("b"), at("c"));
        assertThat(visitor.visited).containsExactly("a", "a.0", "a.0.0");
    }

    @Test
    public void testLengthAndDepthComeBeforeTheNumberOfValues() throws Exception
    {
        limits.maxIndexedValues(1).maxPathLength(3).maxDepth(2);
        assertThat(walk("{\"a\":{\"long\":1},\"long\":1}")).containsExactly(below("a"), below(""));
        // the container is over both limits
        assertThat(walk("{\"a\":{\"b\":{\"c\":1}}}")).containsExactly(below("a.b"), at("a.b"));
        assertThat(walk("{\"a\":{\"b\":{}}}")).containsExactly(at("a.b"));
        assertThat(walk("{\"a\":[[1]]}")).containsExactly(below("a"));
    }

    @Test
    public void testPropertiesAndArrayLengthDoNotCut() throws Exception
    {
        limits.maxProperties(1).maxArrayLength(1);
        assertThat(walk("{\"a\":[1,2],\"b\":1}")).isEmpty();
        assertThat(visitor.visited).hasSize(4);
    }

    @Test
    public void testDeclaredPathsFirst() throws Exception
    {
        declared = List.of("c.d", "b", ".x");
        assertThat(walk("{\"a\":1,\"b\":[1,[2]],\"c\":{\"e\":1,\"d\":{\"f\":1}},\"\":{\"w\":1,\"x\":2}}")).isEmpty();
        assertThat(visitor.visited).containsExactly("c", "c.d", "b", "b.0", "b.1", ".x",
                                                    "a", "b.1.0", "c.e", "c.d.f", ".w");
        assertThat(visitor.arraysOfElements).containsExactly("b", "b", "b.1");
    }

    @Test
    public void testDeclaredPathWithSharedPrefixOrWithoutValue() throws Exception
    {
        declared = List.of("a.b", "a.c", "a.b.x", "a.y.z", "s.x", "l.x", "none.x");
        assertThat(walk("{\"s\":1,\"l\":[{\"x\":1}],\"a\":{\"c\":1,\"b\":2,\"y\":{}}}")).isEmpty();
        // the objects on the way are visited even if the value is missing
        assertThat(visitor.visited).containsExactly("a", "a.b", "a.c", "a.y", "s", "l", "l.0", "l.0.x");
    }

    @Test
    public void testDeclaredPathsWithinTheLimits() throws Exception
    {
        declared = List.of("z.y");
        limits.maxIndexedValues(3);
        assertThat(walk("{\"a\":1,\"z\":{\"x\":0,\"y\":[1,2]}}"))
        .containsExactlyInAnyOrder(at("a"), at("z.x"), below("z.y"));
        assertThat(visitor.visited).containsExactly("z", "z.y", "z.y.0");

        limits.maxIndexedValues(10).maxDepth(2);
        assertThat(walk("{\"z\":{\"y\":[1,2]}}")).containsExactly(below("z.y"));
        assertThat(visitor.visited).containsExactly("z", "z.y");

        limits.maxDepth(1);
        assertThat(walk("{\"z\":{\"y\":[1,2]}}")).containsExactly(below("z"));
        assertThat(visitor.visited).containsExactly("z");

        limits.maxDepth(16).maxPathLength(2);
        assertThat(walk("{\"z\":{\"y\":[1,2]}}")).containsExactly(below("z"));
        assertThat(visitor.visited).containsExactly("z");
    }

    @Test
    public void testDeclaredPathAndVectorPath() throws Exception
    {
        vectors = List.of("a.v");
        declared = List.of("a.v.x", "a.v");
        assertThat(walk("{\"a\":{\"w\":1,\"v\":{\"x\":1}}}")).containsExactly(at("a.v"));
        assertThat(visitor.visited).containsExactly("a", "a.v", "a.w");
        assertThat(walk("{\"a\":{\"w\":1,\"v\":[1]}}")).containsExactly(at("a.v"));
        assertThat(visitor.visited).containsExactly("a", "a.v", "a.w");
    }

    @Test
    public void testNumberOfCuts() throws Exception
    {
        limits.maxIndexedValues(1);
        assertThat(walk(members(100))).hasSize(99).doesNotContain(AT_ROOT);
        assertThat(walk(members(101))).hasSize(100).doesNotContain(AT_ROOT);
        assertThat(walk(members(102))).containsExactly(AT_ROOT);
        assertThat(visitor.visited).containsExactly("m0");
    }

    @Test
    public void testVisitGoesOnAfterTooManyCuts() throws Exception
    {
        limits.maxDepth(2);
        StringBuilder text = new StringBuilder("{");
        for (int i = 0; i < 101; i++)
            text.append("\"m").append(i).append("\":[[1]],");
        assertThat(walk(text + "\"last\":1}")).containsExactly(AT_ROOT);
        assertThat(visitor.visited).hasSize(2 * 101 + 1).contains("last");
    }

    @Test
    public void testLongNamesAreNotInTheCuts() throws Exception
    {
        limits.maxIndexedValues(1);
        assertThat(walk("{\"a\":1,\"" + Strings.repeat("n", 40_000) + "\":1}")).containsExactly(below(""));
    }

    @Test
    public void testCutsOfVectorPathsAreNotCounted() throws Exception
    {
        vectors = new ArrayList<>();
        StringBuilder text = new StringBuilder("{");
        for (int i = 0; i < 101; i++)
        {
            vectors.add("v" + i);
            text.append("\"v").append(i).append("\":[1],");
        }
        assertThat(walk(text + "\"z\":1}")).hasSize(101).contains(at("v0"), at("v100"));

        String last = members(100);
        limits.maxIndexedValues(101);
        assertThat(walk(text + last.substring(1))).hasSize(201).doesNotContain(AT_ROOT);
        assertThat(walk(text + "\"z\":1," + last.substring(1))).containsExactly(AT_ROOT);
    }

    @Test
    public void testTextOverTheLimitsIsNotParsed() throws Exception
    {
        String text = "{\"a\":[1,2]}";
        limits.maxDocumentBytes(11);
        assertThat(walk(text)).isEmpty();
        assertThat(visitor.document).isNotNull();
        limits.maxDocumentBytes(10);
        for (String large : List.of(text, "not valid JSON"))
        {
            assertThat(walk(large)).containsExactly(AT_ROOT);
            assertThat(visitor.document).isNull();
            assertThat(visitor.visited).isEmpty();
        }

        limits.maxDocumentBytes(100).maxParsedValues(3).maxIndexedValues(3).maxArrayLength(3);
        assertThat(walk(text)).isEmpty();
        limits.maxParsedValues(2).maxIndexedValues(2).maxArrayLength(2);
        assertThat(walk(text)).containsExactly(AT_ROOT);
        assertThat(visitor.document).isNull();
    }

    @Test
    public void testDeclaredArrayIsNotVisitedTwice() throws Exception
    {
        declared = List.of("a", "a", "o.a", "o");
        limits.maxIndexedValues(5);
        assertThat(walk("{\"o\":{\"a\":[1,2,3]},\"a\":[1]}")).containsExactly(below("o.a"));
        assertThat(visitor.visited).containsExactly("a", "a.0", "o", "o.a", "o.a.0");
    }

    /** The limits do not see them, also in a document that was not validated. */
    @Test
    public void testExcludedValues() throws Exception
    {
        limits.maxIndexedValues(2).maxDepth(2);
        String text = "{\"a\":{\"x\":[[1,2,3]],\"b\":1},\"c\":[1,2]}";
        assertThat(walk(text, IndexedPaths.EVERYTHING)).isNotEmpty();
        assertThat(walk(text, IndexedPaths.allBut(List.of("a.x", "c")))).isEmpty();
        assertThat(visitor.visited).containsExactly("a", "a.b");
        valuePaths = List.of("a");
        assertThat(walk(text, IndexedPaths.allBut(List.of("a.x", "c")))).isEmpty();
        assertThat(visitor.membersOfValuePaths).containsExactly("a NUMBER");
    }

    private Set<Cut> walk(String text) throws InvalidJsonException
    {
        return walk(text, IndexedPaths.EVERYTHING);
    }

    private Set<Cut> walk(String text, IndexedPaths indexedPaths) throws InvalidJsonException
    {
        visitor = new RecordingVisitor();
        return DocumentWalk.walk(ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8)), limits.build(),
                                 PathTree.of(vectors), indexedPaths, Set.copyOf(valuePaths), PathTree.of(declared),
                                 visitor);
    }

    private static String members(int count)
    {
        StringBuilder text = new StringBuilder("{");
        for (int i = 0; i < count; i++)
            text.append(i == 0 ? "" : ",").append("\"m").append(i).append("\":1");
        return text.append('}').toString();
    }

    private static Cut at(String path)
    {
        return Cut.at(path);
    }

    private static Cut below(String path)
    {
        return Cut.below(path);
    }

    @Test
    public void testMembersOfValuePaths() throws Exception
    {
        valuePaths = List.of("m", "o.m", "x&.y", "l");
        vectors = List.of("m.v");
        String extended = "\"b\":{\"$binary\":\"QQ==\"},\"n\":1e400,\"d\":{\"$date\":1}";
        // the array of the vector has a term, a binary, a number without a value and what is deeper have none
        assertThat(walk("{\"m\":{\"s\":\"x\",\"z\":null,\"v\":[1],\"o\":{\"p\":1}," + extended + "}}"))
        .containsExactly(Cut.at("m.v"));
        assertThat(visitor.membersOfValuePaths).containsExactly("m STRING", "m NULL", "m ARRAY", "m OBJECT", "m DATE");
        walk("{\"o\":{\"m\":{\"a\":true},\"n\":1},\"x.y\":{\"\":[2]}}");
        assertThat(visitor.membersOfValuePaths).containsExactly("o.m BOOLEAN", "x&.y ARRAY");
        // not an object
        assertThat(walk("{\"m\":[{\"a\":1}],\"o\":{\"m\":5},\"l\":[1]}")).isEmpty();
        assertThat(visitor.membersOfValuePaths).isEmpty();
    }

    /**
     * Whatever limit leaves out a member, the object has the mark "below", also when its other members are visited
     * first.
     */
    @Test
    public void testMembersOfValuePathsOverALimit() throws Exception
    {
        valuePaths = List.of("m", "o.m");
        limits.maxIndexedValues(2);
        assertThat(walk("{\"m\":{\"a\":1,\"b\":2,\"c\":{\"d\":1}},\"z\":1}")).containsExactly(below("m"), at("z"));
        assertThat(visitor.membersOfValuePaths).containsExactly("m NUMBER");
        declared = List.of("m.b");
        assertThat(walk("{\"m\":{\"a\":1,\"b\":2}}")).containsExactly(below("m"));
        assertThat(visitor.membersOfValuePaths).containsExactly("m NUMBER");
        // the object itself is left out
        declared = List.of();
        assertThat(walk("{\"a\":1,\"b\":1,\"m\":{\"a\":1}}")).containsExactly(at("m"));
        assertThat(walk("{\"a\":1,\"o\":{\"m\":{\"a\":1}}}")).containsExactly(at("o.m"));
        // inside an array the array has the mark
        assertThat(walk("{\"m\":{\"a\":[1,2]}}")).containsExactly(below("m.a"));

        limits.maxIndexedValues(100).maxDepth(2);
        assertThat(walk("{\"o\":{\"m\":{\"a\":1}},\"m\":{\"a\":{\"b\":1}}}"))
        .containsExactly(below("o.m"), below("m.a"));
        assertThat(visitor.membersOfValuePaths).containsExactly("m OBJECT");
        limits.maxDepth(16).maxPathLength(3);
        assertThat(walk("{\"m\":{\"a\":1,\"long\":2}}")).containsExactly(below("m"));
        assertThat(visitor.membersOfValuePaths).containsExactly("m NUMBER");
    }
}
