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
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;

import org.junit.Test;

import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Properties of the validation and of the walk on random documents. Every document has its own fixed seed, named by a
 * failure.
 */
public class RandomDocumentsTest
{
    private static final int DOCUMENTS = 20_000;
    private static final int DEPTH = 5;

    private static final Set<String> VECTORS = Set.of("v", "a.v", ".v");
    private static final PathTree VECTOR_PATHS = PathTree.of(VECTORS);
    private static final Set<String> VALUE_PATHS = Set.of("a", "b", "a.b", ".a", "a&.b");
    private static final List<PathTree> DECLARED = List.of(PathTree.EMPTY,
                                                           PathTree.of(List.of("a.b", "b")),
                                                           PathTree.of(List.of(".a", "a.v", "a")));
    private static final Set<String> RESERVED = Set.of("$vector", "$vectorize", "$lexical");

    /**
     * The limits are the measures of the document, which are found without the code under test: it is accepted and not
     * cut. With any of them lowered by one it is rejected.
     */
    @Test
    public void testDocumentAtEveryLimit()
    {
        int documents = 0;
        int vectors = 0;
        int elements = 0;
        int declaredArrays = 0;
        for (int seed = 0; seed < DOCUMENTS; seed++)
        {
            Random random = new Random(seed);
            Generator generator = new Generator(random, false);
            String text = generator.document();
            String description = "seed " + seed + ": " + text;
            assertThat(isAccepted(text, DocumentLimits.builder())).as(description).isTrue();

            Walk unlimited = new Walk(text, DocumentLimits.builder().build(), PathTree.EMPTY);
            Expected expected = new Expected(unlimited.root);
            if (expected.paths.isEmpty())
                continue;

            documents++;
            assertThat(isAccepted(text, limits(expected, generator))).as(description).isTrue();
            int count = expected.paths.size();
            assertLowerIsRejected(text, expected.depth, limits(expected, generator).maxDepth(expected.depth - 1));
            assertLowerIsRejected(text, expected.properties,
                                  limits(expected, generator).maxProperties(expected.properties - 1));
            assertLowerIsRejected(text, expected.arrayLength,
                                  limits(expected, generator).maxArrayLength(expected.arrayLength - 1));
            assertLowerIsRejected(text, expected.pathLength,
                                  limits(expected, generator).maxPathLength(expected.pathLength - 1));
            assertLowerIsRejected(text, count, limits(expected, generator).maxIndexedValues(count - 1));
            // the indexed values and the elements of an array are parsed values too
            assertLowerIsRejected(text, generator.values,
                                  limits(expected, generator).maxParsedValues(generator.values - 1)
                                                             .maxIndexedValues(Math.min(count, generator.values - 1))
                                                             .maxArrayLength(Math.min(Math.max(1, expected.arrayLength),
                                                                                      generator.values - 1)));

            Set<Cut> vectorCuts = new HashSet<>();
            for (String path : expected.paths)
                if (VECTORS.contains(path))
                    vectorCuts.add(new Cut(Cut.Kind.AT, path));
            PathTree declared = DECLARED.get(random.nextInt(DECLARED.size()));
            Walk walk = new Walk(text, limits(expected, generator).build(), declared);
            assertThat(walk.cuts).as(description).isEqualTo(vectorCuts);
            assertThat(walk.visitor.visited).as(description).containsExactlyInAnyOrderElementsOf(expected.paths);
            assertThat(walk.visitor.arraysOfElements).as(description).hasSize(expected.elements());
            assertThat(walk.visitor.membersOfValuePaths).as(description).hasSize(expected.membersOfValuePaths());

            // the walk stops one value earlier
            if (count > 1)
            {
                Walk lower = new Walk(text, limits(expected, generator).maxIndexedValues(count - 1).build(), declared);
                assertThat(lower.visitor.visited).as(description).hasSize(count - 1);
                assertThat(lower.cuts.size()).as(description).isGreaterThan(0);
            }

            vectors += vectorCuts.isEmpty() ? 0 : 1;
            elements += expected.elements() > 0 ? 1 : 0;
            declaredArrays += declared.child("a") != null && expected.arrays.contains("a") ? 1 : 0;
        }
        assertThat(documents).isGreaterThan(DOCUMENTS / 2);
        assertThat(vectors).isGreaterThan(DOCUMENTS / 10);
        assertThat(elements).isGreaterThan(DOCUMENTS / 5);
        assertThat(declaredArrays).isGreaterThan(DOCUMENTS / 50);
    }

    /**
     * A query on a path must find every document that has a value there: the value is indexed, or a mark covers it.
     */
    @Test
    public void testWhatIsNotVisitedIsMarked()
    {
        int cut = 0;
        int cutAtRoot = 0;
        int membersLeftOut = 0;
        for (int seed = 0; seed < DOCUMENTS; seed++)
        {
            Random random = new Random(seed);
            Generator generator = new Generator(random, true);
            boolean isWide = random.nextInt(20) == 0;
            String text = isWide ? generator.wideDocument() : generator.document();
            DocumentLimits limits = DocumentLimits.builder()
                                                  .maxDepth(1 + random.nextInt(6))
                                                  .maxPathLength(1 + random.nextInt(20))
                                                  .maxIndexedValues(1 + random.nextInt(30))
                                                  .build();
            Walk walk = new Walk(text, limits, DECLARED.get(random.nextInt(DECLARED.size())));
            Expected expected = new Expected(walk.root);
            String description = "seed " + seed + ": " + text;

            List<String> visited = walk.visitor.visited;
            Set<String> visitedOnce = new HashSet<>(visited);
            assertThat(visitedOnce).as(description).hasSize(visited.size()).isSubsetOf(expected.paths);
            assertThat(visited.size()).as(description).isLessThanOrEqualTo(limits.maxIndexedValues);
            for (int i = 0; i < expected.paths.size(); i++)
            {
                String path = expected.paths.get(i);
                if (!visitedOnce.contains(path))
                    assertThat(walk.isCut(path, expected.ancestors.get(i))).as("%s in %s", path, description).isTrue();
            }
            for (int i = 0; i < expected.arrays.size(); i++)
            {
                String array = expected.arrays.get(i);
                int elements = Collections.frequency(walk.visitor.arraysOfElements, array);
                assertThat(elements).as(description).isLessThanOrEqualTo(expected.arrayElements.get(i));
                if (elements < expected.arrayElements.get(i))
                    assertThat(walk.cuts.contains(new Cut(Cut.Kind.BELOW, array))
                               || walk.isCut(array, expected.arrayAncestors.get(i)))
                    .as("elements of %s in %s", array, description).isTrue();
            }
            for (int i = 0; i < expected.objects.size(); i++)
            {
                String object = expected.objects.get(i);
                int members = 0;
                for (String member : walk.visitor.membersOfValuePaths)
                    members += member.startsWith(object + ' ') ? 1 : 0;
                assertThat(members).as(description).isLessThanOrEqualTo(expected.objectMembers.get(i));
                if (members < expected.objectMembers.get(i))
                {
                    assertThat(walk.cuts.contains(new Cut(Cut.Kind.BELOW, object))
                               || walk.isCut(object, expected.objectAncestors.get(i)))
                    .as("members of %s in %s", object, description).isTrue();
                    membersLeftOut++;
                }
            }
            cut += walk.cuts.isEmpty() ? 0 : 1;
            cutAtRoot += walk.cuts.contains(Cut.AT_ROOT) ? 1 : 0;
        }
        assertThat(cut).isGreaterThan(DOCUMENTS / 4);
        assertThat(cutAtRoot).isGreaterThan(DOCUMENTS / 100);
        assertThat(membersLeftOut).isGreaterThan(DOCUMENTS / 20);
    }

    private static DocumentLimits.Builder limits(Expected expected, Generator generator)
    {
        return DocumentLimits.builder()
                             .maxDepth(expected.depth)
                             .maxProperties(expected.properties)
                             .maxArrayLength(Math.max(1, expected.arrayLength))
                             .maxPathLength(Math.max(1, expected.pathLength))
                             .maxIndexedValues(expected.paths.size())
                             .maxParsedValues(generator.values);
    }

    private static void assertLowerIsRejected(String text, int measure, DocumentLimits.Builder lower)
    {
        // a limit is at least 1
        if (measure > 1)
            assertThat(isAccepted(text, lower)).as(text).isFalse();
    }

    private static boolean isAccepted(String text, DocumentLimits.Builder limits)
    {
        try
        {
            DocumentValidator.validate(utf8(text), limits.build(), VECTOR_PATHS, IndexedPaths.EVERYTHING);
            return true;
        }
        catch (InvalidJsonException e)
        {
            return false;
        }
    }

    private static ByteBuffer utf8(String text)
    {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    private static final class Generator
    {
        private static final String[] NAMES = { "a", "b", "", "v", "a.b", "&", "0", "00", "_id", "longer", "\u20ac",
                                                "\ud83d\ude00" };
        private static final String[] TOP_LEVEL_NAMES = { "$vector", "$vectorize", "$lexical", "_id", "a", "a", "b",
                                                          "b", "", "v" };
        private static final String[] INVALID_NAMES = { "$x", "$vector", "$date" };
        private static final String[] SCALARS = { "null", "true", "false", "0", "-1.5", "9007199254740993", "\"\"",
                                                  "\"x\"", "\"\u20ac\\u0000\"", "{\"$date\":1}",
                                                  "{\"$binary\":\"QQ==\"}",
                                                  "{\"$objectId\":\"0123456789abcdef01234567\"}",
                                                  "{\"$uuid\":\"01234567-89ab-cdef-0123-456789abcdef\"}" };
        private static final String[] INVALID_SCALARS = { "1e400", "\"\\ud800\"", "{\"$date\":1.5}",
                                                          "{\"$binary\":\"x\"}" };

        private final Random random;
        private final boolean mayBeInvalid;
        private final StringBuilder text = new StringBuilder();
        /** The values written below the root. */
        private int values;

        private Generator(Random random, boolean mayBeInvalid)
        {
            this.random = random;
            this.mayBeInvalid = mayBeInvalid;
        }

        private String document()
        {
            object(DEPTH, true);
            return text.toString();
        }

        /** A document with more members than the marks that are kept. */
        private String wideDocument()
        {
            text.append('{');
            int size = 50 + random.nextInt(200);
            for (int i = 0; i < size; i++)
            {
                text.append(i == 0 ? "\"n" : ",\"n").append(i).append("\":");
                value(1);
            }
            return text.append('}').toString();
        }

        private void value(int depth)
        {
            values++;
            int choice = depth == 0 ? 0 : random.nextInt(4);
            if (choice == 2)
            {
                object(depth - 1, false);
            }
            else if (choice == 3)
            {
                text.append('[');
                int size = random.nextInt(5);
                for (int i = 0; i < size; i++)
                {
                    text.append(i == 0 ? "" : ",");
                    value(depth - 1);
                }
                text.append(']');
            }
            else
            {
                String scalar = pick(isInvalid() ? INVALID_SCALARS : SCALARS);
                values += scalar.startsWith("{") ? 1 : 0;
                text.append(scalar);
            }
        }

        private void object(int depth, boolean isRoot)
        {
            text.append('{');
            int size = random.nextInt(6);
            Set<String> names = new HashSet<>();
            boolean isFirst = true;
            for (int i = 0; i < size; i++)
            {
                String name = pick(isInvalid() ? INVALID_NAMES : isRoot ? TOP_LEVEL_NAMES : NAMES);
                if (!names.add(name) && !mayBeInvalid)
                    continue;
                text.append(isFirst ? "\"" : ",\"").append(name).append("\":");
                isFirst = false;
                value(depth);
            }
            text.append('}');
        }

        private boolean isInvalid()
        {
            return mayBeInvalid && random.nextInt(10) == 0;
        }

        private String pick(String[] choices)
        {
            return choices[random.nextInt(choices.length)];
        }
    }

    private static final class Walk
    {
        private final ObjectValue root;
        private final RecordingVisitor visitor = new RecordingVisitor();
        private final Set<Cut> cuts;

        private Walk(String text, DocumentLimits limits, PathTree declared)
        {
            try
            {
                cuts = DocumentWalk.walk(utf8(text), limits, VECTOR_PATHS, IndexedPaths.EVERYTHING, VALUE_PATHS,
                                         declared, visitor);
            }
            catch (InvalidJsonException e)
            {
                throw new AssertionError(text, e);
            }
            root = visitor.document.root();
        }

        private boolean isCut(String path, List<String> ancestors)
        {
            if (cuts.contains(new Cut(Cut.Kind.AT, path)))
                return true;
            for (String ancestor : ancestors)
                if (cuts.contains(new Cut(Cut.Kind.AT, ancestor)) || cuts.contains(new Cut(Cut.Kind.BELOW, ancestor)))
                    return true;
            return false;
        }
    }

    /**
     * What a walk without limits visits, and the measures of the document, found without the code under test.
     */
    private static final class Expected
    {
        private final List<String> paths = new ArrayList<>();
        private final List<List<String>> ancestors = new ArrayList<>();
        /** The arrays with elements that have terms, and the number of those elements. */
        private final List<String> arrays = new ArrayList<>();
        private final List<Integer> arrayElements = new ArrayList<>();
        private final List<List<String>> arrayAncestors = new ArrayList<>();
        /** The objects at value paths, and the number of their members that have terms. */
        private final List<String> objects = new ArrayList<>();
        private final List<Integer> objectMembers = new ArrayList<>();
        private final List<List<String>> objectAncestors = new ArrayList<>();
        private int depth = 1;
        private int properties;
        private int arrayLength;
        private int pathLength;

        private Expected(ObjectValue root)
        {
            for (int i = 0; i < root.size(); i++)
            {
                String name = root.name(i);
                properties++;
                pathLength = Math.max(pathLength, name.length());
                if (RESERVED.contains(name))
                    add(name, List.of(""));
                else
                    addAll(escape(name), name.length(), root.value(i), 2, List.of(""));
            }
        }

        private static boolean hasTerm(JsonValue value)
        {
            return value.kind() != Kind.BINARY
                   && (value.kind() != Kind.NUMBER || ((NumberValue) value).canonical() != null);
        }

        private int elements()
        {
            int elements = 0;
            for (int count : arrayElements)
                elements += count;
            return elements;
        }

        private int membersOfValuePaths()
        {
            int members = 0;
            for (int count : objectMembers)
                members += count;
            return members;
        }

        private void add(String path, List<String> ancestorsOfPath)
        {
            paths.add(path);
            ancestors.add(ancestorsOfPath);
        }

        private void addAll(String path, int length, JsonValue value, int depthOfValue, List<String> ancestorsOfPath)
        {
            if (!path.isEmpty())
                add(path, ancestorsOfPath);
            if (VECTORS.contains(path) || (value.kind() != Kind.OBJECT && value.kind() != Kind.ARRAY))
                return;

            depth = Math.max(depth, depthOfValue);
            List<String> childAncestors = new ArrayList<>(ancestorsOfPath);
            childAncestors.add(path);
            if (value.kind() == Kind.OBJECT)
            {
                ObjectValue object = (ObjectValue) value;
                if (VALUE_PATHS.contains(path))
                {
                    objects.add(path);
                    objectAncestors.add(ancestorsOfPath);
                    int members = 0;
                    for (int i = 0; i < object.size(); i++)
                        members += hasTerm(object.value(i)) ? 1 : 0;
                    objectMembers.add(members);
                }
                for (int i = 0; i < object.size(); i++)
                {
                    String name = object.name(i);
                    int memberLength = length + 1 + name.length();
                    properties++;
                    pathLength = Math.max(pathLength, memberLength);
                    addAll(path + '.' + escape(name), memberLength, object.value(i), depthOfValue + 1, childAncestors);
                }
                return;
            }

            ArrayValue array = (ArrayValue) value;
            arrayLength = Math.max(arrayLength, array.size());
            int terms = 0;
            for (int i = 0; i < array.size(); i++)
            {
                JsonValue element = array.element(i);
                addAll(path + '.' + i, length, element, depthOfValue + 1, childAncestors);
                if (hasTerm(element))
                    terms++;
            }
            if (!path.isEmpty())
            {
                arrays.add(path);
                arrayElements.add(terms);
                arrayAncestors.add(ancestorsOfPath);
            }
        }

        private static String escape(String name)
        {
            return name.replace("&", "&&").replace(".", "&.");
        }
    }
}
