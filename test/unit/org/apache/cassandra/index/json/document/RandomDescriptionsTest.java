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
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import com.google.common.collect.Sets;
import org.junit.Test;

import org.apache.cassandra.index.json.engine.DocumentDescription;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.FieldType;
import org.apache.cassandra.index.json.engine.FieldValue;
import org.apache.cassandra.index.json.model.Cut;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.DateValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.PathTree;
import org.apache.cassandra.index.json.model.TypedValueEncoder;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Properties of the fields of random documents. Every document has its own fixed seed, named by a failure.
 */
public class RandomDescriptionsTest
{
    private static final int DOCUMENTS = 20_000;
    private static final int MAX_EXACT_BYTES = 64;
    private static final int SORT_KEY_BYTES = 16;
    private static final int MAX_NUMBER_LENGTH = 100;
    private static final String NONCE = "000102030405060708090a0b0c0d0e0f";
    private static final TypedValueEncoder ENCODER = new TypedValueEncoder(MAX_EXACT_BYTES);

    private static final String[] NAMES = { "a", "b", "c", "a.b", "&", "0", "", "\u20ac",
                                            "a-name-that-is-longer-than-the-sixty-four-bytes-of-a-path-in-a-term" };
    /** Spellings of equal values, by line. */
    private static final String[][] SCALARS = {
        { "null" },
        { "true" },
        { "false" },
        { "5", "5.0", "0.5e1", "50e-1" },
        { "0", "-0", "0.0", "1e-400" },
        { "-1.5", "-15e-1", "-1.50" },
        { "9007199254740993", "9007199254740993.0" },
        { "1e19", "10000000000000000000" },
        { "1e400" },
        { "-1e400" },
        { "\"\"" },
        { "\"x\"", "\"\\u0078\"" },
        { "\"\u20ac/\"", "\"\\u20AC\\/\"" },
        { "\"01234567-89ab-cdef-0123-456789abcdef\"", "{\"$uuid\":\"01234567-89AB-cdef-0123-456789abcdef\"}" },
        { "{\"$date\":5}", "{\"$date\":5.0}" },
        { "{\"$binary\":\"QQ==\"}" },
        { "\"a string longer than a term: the rest of it is only in the hashes, 1\"" },
    };

    /** The type of the fields whose names have the same start, over all the documents of a test. */
    private final Map<String, FieldType> types = new HashMap<>();

    /** The paths that the indexes of a table name. */
    private static final class NamedPaths
    {
        private static final NamedPaths NONE = new NamedPaths(List.of(), List.of(), List.of());

        private final List<String> declared;
        private final List<String> vectors;
        private final List<String> sorted;

        private NamedPaths(List<String> declared, List<String> vectors, List<String> sorted)
        {
            this.declared = declared;
            this.vectors = vectors;
            this.sorted = sorted;
        }

        private static NamedPaths random(Random random)
        {
            List<String> vectors = randomPaths(random);
            List<String> sorted = randomPaths(random);
            sorted.removeAll(vectors);
            return new NamedPaths(randomPaths(random), vectors, sorted);
        }

        /** At most two, each of one or two names. */
        private static List<String> randomPaths(Random random)
        {
            Set<String> paths = new LinkedHashSet<>();
            for (int i = random.nextInt(3); i > 0; i--)
            {
                List<String> names = new ArrayList<>();
                for (int j = random.nextInt(2); j >= 0; j--)
                    names.add(NAMES[random.nextInt(4)]);
                paths.add(EscapedPaths.join(names));
            }
            return new ArrayList<>(paths);
        }
    }

    private DocumentDescription describe(String json, DocumentLimits limits, DedicatedPaths paths, NamedPaths named)
    {
        ByteBuffer bytes = ByteBufferUtil.bytes(json);
        List<SortPath> sortPaths = new ArrayList<>();
        for (String path : named.sorted)
            sortPaths.add(new SortPath(NONCE, path));
        DocumentSettings settings = DocumentSettings.builder()
                                                    .limits(limits)
                                                    .maxExactBytes(MAX_EXACT_BYTES)
                                                    .sortKeyBytes(SORT_KEY_BYTES)
                                                    .vectorPaths(PathTree.of(named.vectors))
                                                    .sortPaths(sortPaths)
                                                    .build();
        // the same version for all, since that of a row has the hash of the text
        DocumentStamp stamp = new DocumentStamp(DocumentVersion.of(1, 2, 3, 4, null), 0, false);
        DocumentKey key = DocumentBuilder.key(ByteBufferUtil.bytes("k"), 0);
        DocumentDescription document = new DocumentBuilder(settings, paths).document(key, stamp, bytes, false,
                                                                                    PathIndexer.NONE);
        for (FieldValue value : document.values())
        {
            FieldType type = value.field().type();
            assertThat(types.merge(DescriptionPrinter.tag(value.field()), type, (first, second) -> first))
            .as("%s in %s", value.field().name(), json).isEqualTo(type);
        }
        return document;
    }

    /**
     * What is indexed is what the filters on the values of the document look up. The filters are written with other
     * spellings, and parsed as filters are.
     */
    @Test
    public void testFieldsAreThoseThatFiltersLookUp() throws Exception
    {
        for (int seed = 0; seed < DOCUMENTS; seed++)
        {
            Random random = new Random(seed);
            Node root = randomObject(random, 4);
            String json = root.write(random);
            NamedPaths named = NamedPaths.random(random);
            DedicatedPaths paths = DedicatedPaths.create(random.nextInt(6), named.declared);
            DocumentDescription document = describe(json, DocumentLimits.builder().build(), paths, named);

            Expected expected = new Expected(paths, named);
            expected.addMembers("", root, false, random);
            expected.addSortFields(root, random);
            Set<String> fields = new HashSet<>(expected.lookups.keySet());
            fields.addAll(expected.sortFields);
            // the only marks
            for (String path : expected.vectorPaths)
                fields.add(cutAt(path));
            assertThat(lookedUp(document)).as("seed %s: %s", seed, json).isEqualTo(fields);
        }
    }

    /**
     * Within small limits: nothing is indexed that is not in the document, and what is missing has a mark that a filter
     * on its path looks up. A value that is cut has no field, nor anything below it.
     */
    @Test
    public void testWhatIsNotIndexedIsMarked() throws Exception
    {
        int cutDocuments = 0;
        for (int seed = 0; seed < DOCUMENTS; seed++)
        {
            Random random = new Random(seed);
            Node root = randomObject(random, 5);
            String json = root.write(random);
            DocumentLimits limits = DocumentLimits.builder()
                                                  .maxIndexedValues(1 + random.nextInt(20))
                                                  .maxDepth(1 + random.nextInt(5))
                                                  .maxPathLength(1 + random.nextInt(8))
                                                  .build();
            String description = "seed " + seed + ": " + json;
            NamedPaths named = NamedPaths.random(random);
            DedicatedPaths paths = DedicatedPaths.create(random.nextInt(6), named.declared);
            DocumentDescription document = describe(json, limits, paths, named);
            Set<String> found = lookedUp(document);
            Set<String> cuts = new HashSet<>();
            found.removeIf(line -> line.startsWith("_trunc") && cuts.add(line));
            cutDocuments += cuts.isEmpty() ? 0 : 1;

            Expected expected = new Expected(paths, named);
            expected.addMembers("", root, false, random);
            expected.addSortFields(root, random);
            assertSortFields(description, named, found, expected.sortFields, cuts);
            found.removeIf(RandomDescriptionsTest::isSortField);
            for (String path : expected.vectorPaths)
                assertThat(isCut(new Lookup(EscapedPaths.split(path), false), cuts)).as(description).isTrue();
            Map<String, Lookup> lookups = expected.lookups;
            assertThat(lookups.keySet()).as(description).containsAll(found);
            assertThat(existing(document)).as(description).isLessThanOrEqualTo(limits.maxIndexedValues);
            for (Map.Entry<String, Lookup> lookup : lookups.entrySet())
            {
                boolean isCut = isCut(lookup.getValue(), cuts);
                if (!found.contains(lookup.getKey()))
                    assertThat(isCut).as("%s: no mark for %s", description, lookup).isTrue();
                // the value at a vector path is visited and marked all the same
                else if (!cuts.contains(cut(Cut.AT_ROOT)) && !lookup.getValue().isVector)
                    assertThat(isBelowCutValue(lookup.getValue().segments, cuts))
                    .as("%s: %s is cut", description, lookup).isFalse();
            }
        }
        assertThat(cutDocuments).isGreaterThan(DOCUMENTS / 4);
    }

    /**
     * The limits of the walk do not apply to the fields of the sort paths. Their only cut has a mark.
     */
    private static void assertSortFields(String description,
                                         NamedPaths named,
                                         Set<String> found,
                                         Set<String> expected,
                                         Set<String> cuts)
    {
        for (String path : named.sorted)
        {
            Set<String> missing = new HashSet<>(expected);
            missing.removeAll(found);
            missing.removeIf(line -> !line.contains(NONCE + ':' + path + ' '));
            if (!missing.isEmpty())
                assertThat(isCut(new Lookup(EscapedPaths.split(path), true), cuts)).as(description).isTrue();
            assertThat(missing).as(description).noneMatch(line -> line.startsWith("o:"));
        }
        assertThat(expected).as(description).containsAll(Sets.filter(found, RandomDescriptionsTest::isSortField));
    }

    private static boolean isSortField(String line)
    {
        return line.contains(NONCE);
    }

    /**
     * The order of the members of the root is not in any field. That of another object is only in its hash and in those
     * of the values around it.
     */
    @Test
    public void testOrderOfMembersAndSpelling() throws Exception
    {
        DocumentLimits limits = DocumentLimits.builder().build();
        for (int seed = 0; seed < DOCUMENTS; seed++)
        {
            Random random = new Random(seed);
            Node root = randomObject(random, 4);
            Set<String> fields = lookedUp(describe(root.write(random), limits, allPaths(), NamedPaths.NONE));
            String description = "seed " + seed + ": " + root.write(random);
            Collections.shuffle(root.names, random);
            assertThat(lookedUp(describe(root.write(random), limits, allPaths(), NamedPaths.NONE))).as(description).isEqualTo(fields);

            root.shuffle(random);
            Set<String> shuffled = lookedUp(describe(root.write(random), limits, allPaths(), NamedPaths.NONE));
            assertThat(withoutHashes(shuffled)).as(description).isEqualTo(withoutHashes(fields));
        }
    }

    private static DedicatedPaths allPaths()
    {
        return DedicatedPaths.create(Integer.MAX_VALUE, List.of());
    }

    private static Set<String> withoutHashes(Set<String> lines)
    {
        Set<String> result = new HashSet<>();
        for (String line : lines)
        {
            // an array or an object: after the path hash and the kind in a catch-all term
            String bytes = line.substring(line.lastIndexOf(' ') + 1);
            int tag = line.startsWith("_any ") ? 34 : 0;
            boolean isTyped = line.startsWith("_any ") || line.startsWith("c:") || line.startsWith("h:");
            if (!isTyped || !(bytes.startsWith("60", tag) || bytes.startsWith("61", tag)))
                result.add(line);
        }
        return result;
    }

    /** The fields that filters read, as lines. */
    private static Set<String> lookedUp(DocumentDescription document)
    {
        Set<String> lines = new HashSet<>();
        for (FieldValue value : document.values())
        {
            if (!Set.of("_ver", "_ldt", "_pb", "_epoch", "_doc").contains(value.field().name()))
                lines.add(value.field().name() + ' ' + DescriptionPrinter.bytes(value));
        }
        return lines;
    }

    private static int existing(DocumentDescription document)
    {
        int values = 0;
        for (FieldValue value : document.values())
            values += value.field() == Fields.EXISTS ? 1 : 0;
        return values;
    }

    /** Whether a positive operator on the path finds the document by one of its marks. */
    private static boolean isCut(Lookup lookup, Set<String> cuts)
    {
        List<String> segments = lookup.segments;
        for (int length = 0; length < segments.size(); length++)
        {
            String ancestor = EscapedPaths.join(segments.subList(0, length));
            if (cuts.contains(cutAt(ancestor)) || cuts.contains(cut(Cut.below(ancestor))))
                return true;
        }
        String path = EscapedPaths.join(segments);
        return cuts.contains(cutAt(path)) || (lookup.isElement && cuts.contains(cut(Cut.below(path))));
    }

    private static boolean isBelowCutValue(List<String> segments, Set<String> cuts)
    {
        for (int length = 1; length <= segments.size(); length++)
        {
            if (cuts.contains(cutAt(EscapedPaths.join(segments.subList(0, length)))))
                return true;
        }
        return false;
    }

    private static String cutAt(String path)
    {
        return "_trunc 01" + hex(Encodings.pathTerm(path));
    }

    private static String cut(Cut cut)
    {
        return "_trunc " + hex(Encodings.cutTerm(cut));
    }

    private static String hex(byte[] bytes)
    {
        return ByteBufferUtil.bytesToHex(ByteBuffer.wrap(bytes));
    }

    /** What a filter looks up: on which path, and whether among the elements. */
    private static final class Lookup
    {
        private final List<String> segments;
        private final boolean isElement;
        private final boolean isVector;

        private Lookup(List<String> segments, boolean isElement)
        {
            this(segments, isElement, false);
        }

        private Lookup(List<String> segments, boolean isElement, boolean isVector)
        {
            this.isVector = isVector;
            this.segments = segments;
            this.isElement = isElement;
        }

        @Override
        public String toString()
        {
            return EscapedPaths.join(segments) + (isElement ? " element" : "");
        }
    }

    /**
     * The terms and points of the filters on every value of a document, found from its description by nodes and not from
     * its parsed text.
     */
    private static final class Expected
    {
        private final DedicatedPaths paths;
        private final List<String> segments = new ArrayList<>();
        private final NamedPaths named;
        private final Map<String, Lookup> lookups = new HashMap<>();
        /** Those that have a value. */
        private final List<String> vectorPaths = new ArrayList<>();
        private final Set<String> sortFields = new HashSet<>();

        private Expected(DedicatedPaths paths, NamedPaths named)
        {
            this.paths = paths;
            this.named = named;
        }

        private void addMembers(String parent, Node node, boolean hasDigits, Random random) throws Exception
        {
            for (int i = 0; i < node.children.size(); i++)
            {
                String name = node.isArray ? Integer.toString(i) : node.names.get(i);
                Node child = node.isArray ? node.children.get(i) : node.members.get(name);
                boolean childHasDigits = hasDigits || node.isArray || EscapedPaths.isAllDigits(name);
                segments.add(name);
                String path = EscapedPaths.join(segments);
                if (named.vectors.contains(path))
                {
                    lookups.put("_exists " + hex(Encodings.pathTerm(path)),
                                new Lookup(List.copyOf(segments), false, true));
                    vectorPaths.add(path);
                    segments.remove(segments.size() - 1);
                    continue;
                }
                JsonValue operand = child.operand(random);
                if (!path.isEmpty())
                    addValue(path, operand, childHasDigits);
                if (node.isArray && !parent.isEmpty() && hasTypedValue(operand))
                    addElement(parent, operand, hasDigits);
                addMembers(path, child, childHasDigits, random);
                segments.remove(segments.size() - 1);
            }
        }

        private void addSortFields(Node root, Random random) throws Exception
        {
            for (String path : named.sorted)
            {
                Node value = root;
                for (String name : EscapedPaths.split(path))
                    value = value == null ? null : value.members.get(name);
                JsonValue operand = value == null ? null : value.operand(random);
                String name = NONCE + ':' + path + ' ';
                sortFields.add("o:" + name + hex(Encodings.sortKey(operand, SORT_KEY_BYTES)));
                if (operand != null)
                    addAggregated(name, operand);
            }
        }

        private void addAggregated(String name, JsonValue value)
        {
            if (value.kind() == Kind.ARRAY)
            {
                for (int i = 0; i < value.size(); i++)
                    addAggregated(name, ((ArrayValue) value).element(i));
                return;
            }
            if (value.kind() == Kind.NULL || value.kind() == Kind.OBJECT || !hasTypedValue(value))
                return;
            sortFields.add("as:" + name + hex(ENCODER.typedValue(value)));
            if (value.kind() == Kind.NUMBER)
            {
                double number = ((NumberValue) value).canonical().doubleValue();
                sortFields.add("an:" + name + String.format("%016x", Double.doubleToLongBits(number)));
            }
            else if (value.kind() == Kind.DATE)
            {
                sortFields.add("at:" + name + String.format("%016x", ((DateValue) value).millis()));
            }
        }

        private static boolean hasTypedValue(JsonValue value)
        {
            return value.kind() != Kind.BINARY
                   && (value.kind() != Kind.NUMBER || ((NumberValue) value).canonical() != null);
        }

        private void add(String field, String bytes)
        {
            lookups.put(field + ' ' + bytes, new Lookup(List.copyOf(segments), false));
        }

        private void addElement(String arrayPath, JsonValue operand, boolean hasDigits)
        {
            boolean isDedicated = !hasDigits && paths.find(arrayPath) != null;
            String line = isDedicated ? "c:" + arrayPath + ' ' + hex(ENCODER.typedValue(operand))
                                      : "_any " + hex(ENCODER.catchAllElement(Encodings.pathHash(arrayPath), operand));
            lookups.putIfAbsent(line, new Lookup(List.copyOf(segments.subList(0, segments.size() - 1)), true));
        }

        private void addValue(String path, JsonValue operand, boolean hasDigits)
        {
            add("_exists", hex(Encodings.pathTerm(path)));
            if (!hasTypedValue(operand))
                return;
            if (operand.kind() == Kind.NULL)
            {
                add("_null", hex(Encodings.pathTerm(path)));
                return;
            }

            byte[] pathHash = Encodings.pathHash(path);
            boolean isDedicated = !hasDigits && paths.find(path) != null;
            if (!isDedicated)
                add("_any", hex(ENCODER.catchAllValue(pathHash, operand)));
            switch (operand.kind())
            {
                case NUMBER:
                    Number number = ((NumberValue) operand).canonical();
                    if (!isDedicated)
                        add("_anyn", hex(Encodings.numberPoint(pathHash, number.doubleValue())));
                    else
                        add("d:" + path, String.format("%016x", Double.doubleToLongBits(number.doubleValue())));
                    if (isDedicated && number instanceof Long && Math.abs((long) number) >= 1L << 53)
                        add("l:" + path, String.format("%016x", (long) number));
                    break;
                case DATE:
                    long millis = ((DateValue) operand).millis();
                    if (!isDedicated)
                        add("_anyn", hex(Encodings.datePoint(pathHash, millis)));
                    else
                        add("t:" + path, String.format("%016x", millis));
                    break;
                case BOOLEAN:
                    if (isDedicated)
                        add("b:" + path, ((BooleanValue) operand).value() ? "01" : "00");
                    break;
                case ARRAY:
                case OBJECT:
                    if (isDedicated)
                        add("h:" + path, hex(ENCODER.typedValue(operand)));
                    if (operand.kind() == Kind.ARRAY && isDedicated)
                        add("n:" + path, String.format("%016x", operand.size()));
                    else if (operand.kind() == Kind.ARRAY)
                        add("_any", hex(TypedValueEncoder.catchAllLength(pathHash, operand.size())));
                    break;
                default:
                    if (isDedicated)
                        add("s:" + path, hex(Encodings.stringTerm(((TextValue) operand).text(), MAX_EXACT_BYTES)));
            }
        }
    }

    private static Node randomObject(Random random, int depth)
    {
        Node node = new Node(null, false);
        int size = random.nextInt(6);
        for (int i = 0; i < size; i++)
            node.add(NAMES[random.nextInt(NAMES.length)], randomValue(random, depth - 1));
        return node;
    }

    private static Node randomValue(Random random, int depth)
    {
        int choice = depth == 0 ? 0 : random.nextInt(4);
        if (choice == 2)
            return randomObject(random, depth);
        if (choice != 3)
            return new Node(SCALARS[random.nextInt(SCALARS.length)], false);

        Node array = new Node(null, true);
        int size = random.nextInt(5);
        for (int i = 0; i < size; i++)
            array.children.add(randomValue(random, depth - 1));
        return array;
    }

    /** A value that can be written in several ways. */
    private static final class Node
    {
        /** {@code null} for a container. */
        private final String[] spellings;
        private final boolean isArray;
        /** The elements of an array; of an object only the number counts. */
        private final List<Node> children = new ArrayList<>();
        private final List<String> names = new ArrayList<>();
        private final Map<String, Node> members = new LinkedHashMap<>();

        private Node(String[] spellings, boolean isArray)
        {
            this.spellings = spellings;
            this.isArray = isArray;
        }

        private void add(String name, Node member)
        {
            if (members.putIfAbsent(name, member) != null)
                return;
            names.add(name);
            children.add(member);
        }

        private void shuffle(Random random)
        {
            Collections.shuffle(names, random);
            for (Node child : children)
                child.shuffle(random);
        }

        private String write(Random random)
        {
            StringBuilder text = new StringBuilder();
            write(text, random);
            return text.toString();
        }

        private void write(StringBuilder text, Random random)
        {
            if (spellings != null)
            {
                text.append(spellings[random.nextInt(spellings.length)]);
                return;
            }
            text.append(isArray ? '[' : '{');
            for (int i = 0; i < children.size(); i++)
            {
                text.append(i == 0 ? "" : ",").append(random.nextInt(8) == 0 ? " " : "");
                if (!isArray)
                    text.append('"').append(names.get(i)).append("\":");
                (isArray ? children.get(i) : members.get(names.get(i))).write(text, random);
            }
            text.append(isArray ? ']' : '}');
        }

        private JsonValue operand(Random random) throws Exception
        {
            String filter = "{\"operand\":" + write(random) + '}';
            return DocumentParser.parseExpression(ByteBufferUtil.bytes(filter), MAX_NUMBER_LENGTH).root().get("operand");
        }
    }
}
