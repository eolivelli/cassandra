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

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

import com.google.common.base.Strings;
import com.google.common.collect.Iterables;
import org.junit.Test;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.SimpleDateType;
import org.apache.cassandra.db.marshal.TimeType;
import org.apache.cassandra.db.marshal.TimeUUIDType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.DocumentDescription;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.FieldType;
import org.apache.cassandra.index.json.engine.FieldValue;
import org.apache.cassandra.index.json.engine.TextToken;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.index.json.model.IndexedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.PathTree;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.TimeUUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Which fields a document has. All the bytes of whole documents are in {@link GoldenDocumentsTest}.
 */
public class DocumentBuilderTest
{
    private static final String NONCE = "000102030405060708090a0b0c0d0e0f";
    private static final String OTHER_NONCE = "f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff";
    private static final DocumentKey KEY = DocumentBuilder.key(ByteBufferUtil.bytes("key"), 5);
    private static final int MAX_PATHS = 100;

    private static final String CUT_AT_ROOT = "01";
    private static final String CUT_AT = "01";
    private static final String CUT_BELOW = "02";
    private static final String MARK = "01";

    private final DocumentSettings.Builder settings = DocumentSettings.builder();
    private DedicatedPaths paths = DedicatedPaths.create(MAX_PATHS, List.of());

    private DocumentDescription document(String json)
    {
        return document(json, false, false, PathIndexer.NONE);
    }

    private DocumentDescription document(String json, boolean isLate, boolean mustRecheck, PathIndexValues values)
    {
        return document(json, isLate, mustRecheck, (key, parsed) -> values);
    }

    private DocumentDescription document(String json, boolean isLate, boolean mustRecheck, PathIndexer indexer)
    {
        ByteBuffer bytes = ByteBufferUtil.bytes(json);
        DocumentStamp stamp = new DocumentStamp(DocumentVersion.of(1, 2, 3, 4, bytes), 6, isLate);
        return new DocumentBuilder(settings.build(), paths).document(KEY, stamp, bytes, mustRecheck, indexer);
    }

    private static List<String> values(DocumentDescription document, String field)
    {
        List<String> values = new ArrayList<>();
        for (FieldValue value : document.values())
        {
            if (value.field().name().equals(field))
                values.add(DescriptionPrinter.bytes(value));
        }
        return values;
    }

    /** The fields other than those of every document with a valid text and those of the existence of paths. */
    private static TreeSet<String> fields(DocumentDescription document)
    {
        TreeSet<String> names = new TreeSet<>();
        for (FieldValue value : document.values())
            names.add(value.field().name());
        names.removeAll(List.of("_ver", "_ldt", "_pb", "_epoch", "_doc", "_exists"));
        return names;
    }

    private static String hex(String text)
    {
        return ByteBufferUtil.bytesToHex(ByteBufferUtil.bytes(text));
    }

    private static String hex(long value)
    {
        return String.format("%016x", value);
    }

    private static String hex(double value)
    {
        return hex(Double.doubleToLongBits(value));
    }

    /** A document has the fields of one without the values that are not indexed. */
    @Test
    public void testExcludedValues()
    {
        String text = "{\"a\": {\"x\": [1, \"y\"], \"b\": 5}, \"c\": \"z\", \"l\": [{\"n\": 1, \"m\": 2}], " +
                      "\"0\": {\"q\": 1}}";
        assertSameFields(text, IndexedPaths.allBut(List.of("a.x", "c", "l.n", "0")),
                         "{\"a\": {\"b\": 5}, \"l\": [{\"m\": 2}]}");
        assertSameFields(text, IndexedPaths.allBut(List.of("a", "c", "l", "0")), "{}");
        assertSameFields(text, IndexedPaths.only(List.of()), "{}");
        assertSameFields(text, IndexedPaths.only(List.of("c", "l")), "{\"c\": \"z\", \"l\": [{\"n\": 1, \"m\": 2}]}");
        // nothing of the object on the way
        settings.indexedPaths(IndexedPaths.only(List.of("a.b")));
        DocumentDescription document = document(text);
        assertThat(values(document, "_exists")).hasSize(1);
        assertThat(fields(document)).containsExactly("d:a.b");
        assertThat(paths.findOrAdd("a.b")).isNotNull();
    }

    private void assertSameFields(String text, IndexedPaths indexedPaths, String projected)
    {
        paths = DedicatedPaths.create(MAX_PATHS, List.of());
        settings.sortPaths(List.of(new SortPath("ab".repeat(16), "a.b"))).indexedPaths(indexedPaths);
        List<String> fields = descriptions(document(text));
        settings.indexedPaths(IndexedPaths.EVERYTHING);
        paths = DedicatedPaths.create(MAX_PATHS, List.of());
        assertThat(fields).isEqualTo(descriptions(document(projected)));
        settings.sortPaths(List.of());
    }

    private static List<String> descriptions(DocumentDescription document)
    {
        List<String> descriptions = new ArrayList<>();
        for (FieldValue value : document.values())
        {
            // it has the hash of the text
            if (!value.field().name().equals("_ver"))
                descriptions.add(value.field().name() + ' ' + value);
        }
        return descriptions;
    }

    @Test
    public void testSystemFields()
    {
        DocumentDescription document = document("{}");
        assertThat(document.isTombstone()).isFalse();
        assertThat(values(document, "_ldt")).containsExactly(hex(2));
        assertThat(values(document, "_pb")).containsExactly(hex(4));
        assertThat(values(document, "_epoch")).containsExactly(hex(6));
        assertThat(values(document, "_doc")).containsExactly(MARK);
        assertThat(values(document, "_ver")).containsExactly("0000000000000001" + "0000000000000002" + "00000003" +
                                                             "0000000000000004" + "44136fa355b3678a1146ad16f7e8649e");
        assertThat(document.values()).hasSize(5);
    }

    @Test
    public void testLateAndRecheck()
    {
        DocumentDescription document = document("{}", true, true, PathIndexer.NONE);
        assertThat(values(document, "_late")).containsExactly(MARK);
        assertThat(values(document, "_recheck")).containsExactly(MARK);
        assertThat(values(document, "_doc")).containsExactly(MARK);
        assertThat(values(document, "_reindex")).isEmpty();
    }

    @Test
    public void testKey()
    {
        assertThat(KEY.term()).isEqualTo(Bytes.wrap((byte) 0, (byte) 'k', (byte) 'e', (byte) 'y'));
        assertThat(KEY.key()).isEqualTo(Bytes.wrap((byte) 'k', (byte) 'e', (byte) 'y'));
        assertThat(KEY.isTermHashed()).isFalse();
        assertThat(KEY.token()).isEqualTo(5);

        ByteBuffer longest = ByteBuffer.allocate(1026);
        longest.position(2);
        assertThat(DocumentBuilder.key(longest, 5).isTermHashed()).isFalse();
        longest.position(1);
        DocumentKey hashed = DocumentBuilder.key(longest, 5);
        assertThat(hashed.isTermHashed()).isTrue();
        assertThat(hashed.term()).hasToString("01c55b90509b8cb9bac53fbdddfc93d4e5");
        assertThat(hashed.key().length()).isEqualTo(1025);
        assertThat(longest.position()).isEqualTo(1);
    }

    @Test
    public void testExistence()
    {
        DocumentDescription document = document("{\"a\":{\"b.c\":[null]},\"\":{\"x\":1},\"$lexical\":\"t\"}");
        assertThat(values(document, "_exists"))
        .containsExactly(hex("a"), hex("a.b&.c"), hex("a.b&.c.0"), hex(".x"), hex("$lexical"));
        assertThat(values(document, "_null")).containsExactly(hex("a.b&.c.0"));
    }

    @Test
    public void testDedicatedString()
    {
        settings.maxExactBytes(64);
        DocumentDescription document = document("{\"a\":\"" + Strings.repeat("x", 63) + "\u20ac\"}");
        assertThat(fields(document)).containsExactly("s:a");
        assertThat(values(document, "s:a")).containsExactly(hex(Strings.repeat("x", 63)) + "e2");
    }

    @Test
    public void testDedicatedIdentifiers()
    {
        DocumentDescription document = document("{\"u\":{\"$uuid\":\"01234567-89AB-cdef-0123-456789abcdef\"}," +
                                                "\"o\":{\"$objectId\":\"0123456789ABCDEF01234567\"}}");
        assertThat(fields(document)).containsExactly("s:o", "s:u");
        assertThat(values(document, "s:u")).containsExactly(hex("01234567-89ab-cdef-0123-456789abcdef"));
        assertThat(values(document, "s:o")).containsExactly(hex("0123456789abcdef01234567"));
        assertThat(values(document, "_exists")).containsExactly(hex("u"), hex("o"));
    }

    @Test
    public void testDedicatedNumbers()
    {
        long limit = 1L << 53;
        DocumentDescription document = document("{\"a\":" + (limit - 1) + ",\"b\":" + limit + ",\"c\":0.5}");
        assertThat(fields(document)).containsExactly("d:a", "d:b", "d:c", "l:b");
        assertThat(values(document, "d:a")).containsExactly(hex((double) (limit - 1)));
        assertThat(values(document, "d:b")).containsExactly(hex((double) limit));
        assertThat(values(document, "l:b")).containsExactly(hex(limit));
        assertThat(values(document, "d:c")).containsExactly(hex(0.5));
    }

    @Test
    public void testDedicatedBooleansAndDates()
    {
        DocumentDescription document = document("{\"a\":true,\"b\":false,\"c\":{\"$date\":-7}}");
        assertThat(fields(document)).containsExactly("b:a", "b:b", "t:c");
        assertThat(values(document, "b:a")).containsExactly("01");
        assertThat(values(document, "b:b")).containsExactly("00");
        assertThat(values(document, "t:c")).containsExactly(hex(-7));
    }

    @Test
    public void testDedicatedContainers()
    {
        DocumentDescription document = document("{\"a\":[1,null,[],1],\"b\":[],\"c\":{}}");
        assertThat(fields(document)).containsExactly("_any", "_anyn", "_null", "c:a", "h:a", "h:b", "h:c", "n:a", "n:b");
        assertThat(values(document, "n:a")).containsExactly(hex(4));
        assertThat(values(document, "c:a")).containsExactly("308000000000000001", "10",
                                                            "6048bfe6d7a4da65ee726ac13429cac11a", "308000000000000001");
        assertThat(values(document, "n:b")).containsExactly(hex(0));
        assertThat(values(document, "h:b")).containsExactly("6048bfe6d7a4da65ee726ac13429cac11a");
        assertThat(values(document, "h:c")).containsExactly("618de8cd75798aab2cec56bcc45f463021");
    }

    @Test
    public void testCatchAllValues()
    {
        paths = DedicatedPaths.create(0, List.of());
        String status = "073c1634c496cdb649d1afe0a312bbb4";
        DocumentDescription document = document("{\"status\":\"active\"}");
        assertThat(fields(document)).containsExactly("_any");
        assertThat(values(document, "_any")).containsExactly(status + "01" + "50616374697665");

        document = document("{\"status\":5}");
        assertThat(values(document, "_any")).containsExactly(status + "01" + "308000000000000005");
        assertThat(values(document, "_anyn")).containsExactly("073c1634c496cdb6" + "c014000000000000");

        document = document("{\"status\":{\"$date\":5}}");
        assertThat(values(document, "_any")).containsExactly(status + "01" + "408000000000000005");
        assertThat(values(document, "_anyn")).containsExactly("073c1634c496cdb7" + "8000000000000005");

        document = document("{\"status\":[]}");
        assertThat(values(document, "_any")).containsExactly(status + "01" + "6048bfe6d7a4da65ee726ac13429cac11a",
                                                             status + "03" + "00000000");

        document = document("{\"status\":[null]}");
        assertThat(values(document, "_any")).hasSize(3).contains(status + "03" + "00000001", status + "02" + "10");
        assertThat(values(document, "_null")).containsExactly(hex("status.0"));

        document = document("{\"status\":null}");
        assertThat(fields(document)).containsExactly("_null");
    }

    @Test
    public void testPathWithDigitsIsNeverDedicated()
    {
        DocumentDescription document = document("{\"0\":1,\"a\":{\"00\":{\"b\":1}},\"1x\":[{\"c\":1}]}");
        assertThat(paths.paths()).extracting(DedicatedPath::path).containsExactly("a", "1x");
        assertThat(fields(document)).containsExactly("_any", "_anyn", "c:1x", "h:1x", "h:a", "n:1x");
        assertThat(values(document, "_anyn")).hasSize(3);
    }

    @Test
    public void testValuesWithoutFieldsTakeNoPlace()
    {
        settings.vectorPaths(PathTree.of(List.of("v")));
        DocumentDescription document = document("{\"n\":null,\"b\":{\"$binary\":\"QQ==\"},\"big\":1e400," +
                                                "\"$vector\":[1],\"$vectorize\":\"x\",\"v\":[1],\"_id\":7}");
        assertThat(paths.paths()).isEmpty();
        assertThat(fields(document)).containsExactly("_null", "_trunc");
        assertThat(values(document, "_exists")).containsExactly(hex("n"), hex("b"), hex("big"), hex("$vector"),
                                                                hex("$vectorize"), hex("v"));
        assertThat(values(document, "_trunc")).containsExactly(CUT_AT + hex("v"));
    }

    @Test
    public void testElementsWithoutTypedValue()
    {
        DocumentDescription document = document("{\"a\":[{\"$binary\":\"QQ==\"},1e400,true]}");
        assertThat(values(document, "c:a")).containsExactly("2001");
        assertThat(values(document, "n:a")).containsExactly(hex(3));
        assertThat(values(document, "_exists")).hasSize(4);
        assertThat(values(document, "_any")).hasSize(1);
    }

    /**
     * New documents of a path that some older documents have in the catch-all fields.
     */
    @Test
    public void testPathMarkedBoth()
    {
        paths = DedicatedPaths.restore(0, List.of(new DedicatedPath("a", false, true)));
        assertThat(fields(document("{\"a\":[1]}"))).containsExactly("_any", "_anyn", "c:a", "h:a", "n:a");
        assertThat(fields(document("{\"a\":1}"))).containsExactly("d:a");
    }

    @Test
    public void testFullShardWhenAPathIsDeclared()
    {
        paths = DedicatedPaths.create(1, List.of());
        document("{\"p\":1}");
        paths = DedicatedPaths.restore(1, paths.paths());
        settings.sortPaths(List.of(new SortPath(NONCE, "p")));
        assertThat(fields(document("{\"p\":1,\"q\":\"x\"}")))
        .containsExactly("_any", "an:" + NONCE + ":p", "as:" + NONCE + ":p", "d:p", "o:" + NONCE + ":p");
    }

    @Test
    public void testDeclaredPathComesBeforeTheLimit()
    {
        settings.limits(DocumentLimits.builder().maxIndexedValues(2).build());
        paths = DedicatedPaths.create(MAX_PATHS, List.of("z.y"));
        DocumentDescription document = document("{\"a\":1,\"z\":{\"x\":1,\"y\":2}}");
        assertThat(fields(document)).containsExactly("_trunc", "d:z.y", "h:z");
        assertThat(values(document, "_trunc")).containsExactly(CUT_AT + hex("a"), CUT_AT + hex("z.x"));
    }

    @Test
    public void testDocumentBytes()
    {
        String json = "{\"a\":1}";
        settings.limits(DocumentLimits.builder().maxDocumentBytes(json.length()).build());
        assertThat(fields(document(json))).containsExactly("d:a");
        assertNotParsed(document(json + ' '));
    }

    @Test
    public void testParsedValues()
    {
        settings.limits(DocumentLimits.builder().maxParsedValues(2).maxArrayLength(2).maxIndexedValues(2).build());
        assertThat(fields(document("{\"a\":1,\"_id\":1}"))).containsExactly("d:a");
        assertNotParsed(document("{\"a\":1,\"_id\":1,\"b\":1}"));
    }

    /**
     * The parser stops at the token of the value that is one too many, and does not read the rest of the text.
     */
    @Test
    public void testNotValidAfterTooManyValues()
    {
        settings.limits(DocumentLimits.builder().maxParsedValues(2).maxArrayLength(2).maxIndexedValues(2).build());
        // before the value, and in its token
        for (String value : List.of(",", "trux", "truex", "true1", "falseb", "01"))
            assertThat(fields(document("{\"a\":1,\"b\":1,\"c\":" + value))).as(value).isEmpty();
        // in the rest of a string, and after the token
        for (String value : List.of("\"not closed", "0e999b", "1x", "1 x", "false}}", "1"))
            assertNotParsed(document("{\"a\":1,\"b\":1,\"c\":" + value));
    }

    private static void assertNotParsed(DocumentDescription document)
    {
        assertThat(fields(document)).containsExactly("_trunc");
        assertThat(values(document, "_trunc")).containsExactly(CUT_AT_ROOT);
        assertThat(values(document, "_doc")).containsExactly(MARK);
        assertThat(values(document, "_exists")).isEmpty();
    }

    @Test
    public void testDepth()
    {
        settings.limits(DocumentLimits.builder().maxDepth(2).build());
        assertThat(fields(document("{\"a\":{\"b\":1}}"))).containsExactly("d:a.b", "h:a");
        DocumentDescription document = document("{\"a\":{\"b\":{\"c\":1}}}");
        assertThat(fields(document)).containsExactly("_trunc", "h:a", "h:a.b");
        assertThat(values(document, "_trunc")).containsExactly(CUT_BELOW + hex("a.b"));
    }

    @Test
    public void testPathLength()
    {
        settings.limits(DocumentLimits.builder().maxPathLength(3).build());
        assertThat(fields(document("{\"a\":{\"b\":1}}"))).containsExactly("d:a.b", "h:a");
        DocumentDescription document = document("{\"a\":{\"bc\":1},\"long\":2}");
        assertThat(fields(document)).containsExactly("_trunc", "h:a");
        assertThat(values(document, "_trunc")).containsExactly(CUT_BELOW + hex("a"), CUT_BELOW);
    }

    @Test
    public void testNumberLength()
    {
        settings.limits(DocumentLimits.builder().maxNumberLength(3).build());
        assertThat(fields(document("{\"a\":123}"))).containsExactly("d:a");
        DocumentDescription document = document("{\"a\":1234}");
        assertThat(fields(document)).isEmpty();
        assertThat(values(document, "_exists")).containsExactly(hex("a"));
    }

    @Test
    public void testIndexedValues()
    {
        settings.limits(DocumentLimits.builder().maxIndexedValues(3).build());
        assertThat(fields(document("{\"a\":[1,2]}"))).doesNotContain("_trunc");
        DocumentDescription document = document("{\"a\":[1,2,3],\"b\":1}");
        assertThat(fields(document)).containsExactly("_any", "_anyn", "_trunc", "c:a", "h:a", "n:a");
        assertThat(values(document, "_exists")).containsExactly(hex("a"), hex("a.0"), hex("a.1"));
        assertThat(values(document, "c:a")).hasSize(2);
        assertThat(values(document, "n:a")).containsExactly(hex(3));
        assertThat(values(document, "_trunc")).containsExactly(CUT_BELOW + hex("a"), CUT_AT + hex("b"));
        assertThat(paths.paths()).extracting(DedicatedPath::path).containsExactly("a");
    }

    @Test
    public void testLimitsThatCutNothing()
    {
        settings.limits(DocumentLimits.builder().maxProperties(1).maxArrayLength(1).build());
        assertThat(fields(document("{\"a\":1,\"b\":[1,2]}"))).doesNotContain("_trunc");
    }

    /**
     * Too many marks become one, but the text was parsed to the end: the document keeps its vector, its text and its
     * sort key.
     */
    @Test
    public void testManyCuts()
    {
        settings.limits(DocumentLimits.builder().maxIndexedValues(1).build())
                .vectorIndexes(List.of(NONCE))
                .sortPaths(List.of(new SortPath(NONCE, "z")));
        PathIndexValues values = PathIndexValues.builder().vector(NONCE, 9, 8).build();
        DocumentDescription document = document(members(101) + ",\"z\":[1,2]}", false, false, values);
        assertThat(values(document, "_trunc")).hasSize(1).containsExactly(CUT_AT_ROOT);
        assertThat(values(document, "_vord:" + NONCE)).containsExactly(hex(9));
        assertThat(values(document, "_vvh:" + NONCE)).containsExactly(hex(8));
        assertThat(values(document, "o:" + NONCE + ":z")).containsExactly("38");

        assertThat(values(document(members(100) + ",\"y\":2}"), "_trunc")).hasSize(100);
    }

    private static String members(int count)
    {
        StringBuilder json = new StringBuilder("{\"m0\":0");
        for (int i = 1; i < count; i++)
            json.append(",\"m").append(i).append("\":0");
        return json.toString();
    }

    @Test
    public void testNotValid()
    {
        settings.vectorIndexes(List.of(NONCE)).sortPaths(List.of(new SortPath(NONCE, "a")));
        PathIndexValues values = PathIndexValues.builder()
                                                .vector(NONCE, 9, 8)
                                                .text(OTHER_NONCE, List.of(token("t")), List.of(), true)
                                                .build();
        for (String json : List.of("", " ", "{", "5", "\"a\"", "null", "[1]", "{\"a\":1}x", "{\"a\":01}",
                                   nested(1001)))
        {
            DocumentDescription document = document(json, true, true, values);
            assertThat(DescriptionPrinter.print(document)).as(json).hasSize(9);
            assertThat(fields(document)).as(json).containsExactly("_late", "_vord:" + NONCE);
            assertThat(values(document, "_vord:" + NONCE)).containsExactly(hex(-1));
            assertThat(values(document, "_doc")).isEmpty();
        }
        assertThat(paths.paths()).isEmpty();
    }

    /** As many containers as the parser accepts: {@code {"a":[[...]]}}. */
    private static String nested(int depth)
    {
        return "{\"a\":" + Strings.repeat("[", depth - 1) + "1" + Strings.repeat("]", depth - 1) + '}';
    }

    @Test
    public void testDeepestDocument() throws Exception
    {
        settings.limits(DocumentLimits.builder().maxDepth(100).build())
                .sortPaths(List.of(new SortPath(NONCE, "a")));
        DocumentDescription[] document = new DocumentDescription[1];
        Throwable[] failure = new Throwable[1];
        // the stack of a thread of a node
        Thread thread = new Thread(null, () -> document[0] = document(nested(1000)), "small stack", 256 * 1024);
        thread.setUncaughtExceptionHandler((t, e) -> failure[0] = e);
        thread.start();
        thread.join();
        assertThat(failure[0]).isNull();
        assertThat(values(document[0], "_trunc")).containsExactly(CUT_BELOW + hex("a"));
        assertThat(values(document[0], "_exists")).hasSize(100);
        assertThat(values(document[0], "h:a")).hasSize(1);
        assertThat(values(document[0], "an:" + NONCE + ":a")).containsExactly(hex(1.0));
    }

    @Test
    public void testSortKeys()
    {
        settings.sortKeyBytes(16).sortPaths(List.of(new SortPath(NONCE, "a.b")));
        String field = "o:" + NONCE + ":a.b";
        assertThat(values(document("{}"), field)).containsExactly("10");
        assertThat(values(document("{\"a\":5}"), field)).containsExactly("10");
        assertThat(values(document("{\"a\":[{\"b\":5}]}"), field)).containsExactly("10");
        assertThat(values(document("{\"a\":{\"b\":null}}"), field)).containsExactly("18");
        assertThat(values(document("{\"a\":{\"b\":5}}"), field)).containsExactly("20c014000000000000");
        assertThat(values(document("{\"a\":{\"b\":1e400}}"), field)).containsExactly("20ffffffffffffffff");
        assertThat(values(document("{\"a\":{\"b\":\"" + Strings.repeat("x", 17) + "\"}}"), field))
        .containsExactly("28" + hex(Strings.repeat("x", 16)));
        assertThat(values(document("not valid"), field)).isEmpty();

        settings.limits(DocumentLimits.builder().maxDocumentBytes(5).build());
        assertThat(values(document("{\"a\":{\"b\":5}}"), field)).containsExactly("10");
    }

    @Test
    public void testAggregationValues()
    {
        settings.sortPaths(List.of(new SortPath(NONCE, "a")));
        DocumentDescription document = document("{\"a\":[9007199254740993,[\"x\",[{\"$date\":3}],null],{\"b\":1}," +
                                                "{\"$binary\":\"QQ==\"},1e400,true,0.5]}");
        assertThat(values(document, "an:" + NONCE + ":a")).containsExactly(hex(9007199254740992.0), hex(0.5));
        assertThat(values(document, "at:" + NONCE + ":a")).containsExactly(hex(3));
        assertThat(values(document, "as:" + NONCE + ":a"))
        .containsExactly("30" + "8020000000000001", "50" + "78", "40" + "8000000000000003", "2001",
                         "31" + "bfe0000000000000");
        assertThat(values(document("{\"a\":null}"), "as:" + NONCE + ":a")).isEmpty();
        assertThat(values(document("{\"a\":{\"b\":1}}"), "as:" + NONCE + ":a")).isEmpty();
    }

    @Test
    public void testAggregationValuesStopAtTheLimit()
    {
        settings.limits(DocumentLimits.builder().maxIndexedValues(4).build())
                .sortPaths(List.of(new SortPath(NONCE, "a.b")));
        // a and a.b are visited, and two elements
        DocumentDescription document = document("{\"a\":{\"b\":[1,2]}}");
        assertThat(values(document, "_trunc")).isEmpty();

        // values that are not aggregated do not count
        document = document("{\"a\":{\"b\":[1,2,3,4,null]}}");
        assertThat(values(document, "an:" + NONCE + ":a.b")).hasSize(4);
        document = document("{\"a\":{\"b\":[1,2,3,4,5]}}");
        assertThat(values(document, "an:" + NONCE + ":a.b")).hasSize(4);
        assertThat(values(document, "_trunc")).containsExactly(CUT_BELOW + hex("a.b"));
    }

    /**
     * The array itself comes after the limit, but the aggregations read the document and not the walk.
     */
    @Test
    public void testAggregationCutOfItsOwn()
    {
        settings.limits(DocumentLimits.builder().maxIndexedValues(1).build())
                .sortPaths(List.of(new SortPath(NONCE, "a")));
        assertThat(values(document("{\"b\":0,\"a\":[1]}"), "_trunc")).containsExactly(CUT_AT + hex("a"));
        DocumentDescription document = document("{\"b\":0,\"a\":[1,2]}");
        assertThat(values(document, "an:" + NONCE + ":a")).containsExactly(hex(1.0));
        assertThat(values(document, "_trunc")).containsExactly(CUT_AT + hex("a"), CUT_BELOW + hex("a"));
    }

    @Test
    public void testSortPathCannotBeAVectorPath()
    {
        settings.vectorPaths(PathTree.of(List.of("a.v", "b"))).sortPaths(List.of(new SortPath(NONCE, "a")));
        settings.build();
        settings.sortPaths(List.of(new SortPath(NONCE, "c"), new SortPath(NONCE, "a.v")));
        assertThatThrownBy(settings::build).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("'a.v'");
    }

    @Test
    public void testAnalyzedText()
    {
        PathIndexValues values = PathIndexValues.builder()
                                                .text(NONCE, List.of(token("t")), List.of(token("p")), true)
                                                .text(OTHER_NONCE, List.of(), List.of(), false)
                                                .build();
        DocumentDescription document = document("{}", false, false, values);
        assertThat(fields(document)).containsExactly("_trunc", "x:" + NONCE, "xp:" + NONCE);
        assertThat(values(document, "x:" + NONCE)).containsExactly("74+1");
        assertThat(values(document, "xp:" + NONCE)).containsExactly("70+1");
        assertThat(values(document, "_trunc")).containsExactly("03" + NONCE);
    }

    private static TextToken token(String text)
    {
        return new TextToken(Bytes.wrap(text.getBytes(StandardCharsets.UTF_8)), 1);
    }

    @Test
    public void testVectorsOfAValidDocument()
    {
        settings.vectorIndexes(List.of(NONCE, OTHER_NONCE));
        DocumentDescription document = document("{}", false, false,
                                                PathIndexValues.builder().vector(NONCE, 0, -5).build());
        assertThat(values(document, "_vord:" + NONCE)).containsExactly(hex(0));
        assertThat(values(document, "_vvh:" + NONCE)).containsExactly(hex(-5));
        assertThat(values(document, "_vord:" + OTHER_NONCE)).containsExactly(hex(-1));
        assertThat(values(document, "_vvh:" + OTHER_NONCE)).isEmpty();
    }

    @Test
    public void testVectorOfATextThatIsNotParsed()
    {
        settings.vectorIndexes(List.of(NONCE)).limits(DocumentLimits.builder().maxDocumentBytes(1).build());
        DocumentDescription document = document("{}", false, false,
                                                PathIndexValues.builder().vector(NONCE, 9, 8).build());
        assertThat(fields(document)).containsExactly("_trunc", "_vord:" + NONCE);
        assertThat(values(document, "_vord:" + NONCE)).containsExactly(hex(-1));
    }

    /**
     * No vector is stored for a text that is not valid or not parsed to the end.
     */
    @Test
    public void testPathIndexerIsGivenTheParsedDocument()
    {
        settings.limits(DocumentLimits.builder().maxDocumentBytes(20).build());
        List<JsonValue> parsed = new ArrayList<>();
        PathIndexer indexer = (key, document) ->
        {
            parsed.add(document.root().get("a"));
            return PathIndexValues.NONE;
        };
        document("{\"a\":", false, false, indexer);
        document("{\"a\":\"" + Strings.repeat("x", 20) + "\"}", false, false, indexer);
        assertThat(parsed).isEmpty();
        document("{\"a\":true}", false, false, indexer);
        assertThat(parsed).extracting(JsonValue::kind).containsExactly(JsonValue.Kind.BOOLEAN);
    }

    /** What is before the first colon of a name says which type the field has. */
    @Test
    public void testTypesOfFields()
    {
        Map<String, FieldType> types = new HashMap<>();
        types.put("_ver", FieldType.VERSION);
        for (String name : List.of("_ldt", "_pb", "_epoch"))
            types.put(name, FieldType.INDEXED_LONG_VALUE);
        for (String name : List.of("_doc", "_recheck", "_late", "_reindex"))
            types.put(name, FieldType.MARK);
        for (String name : List.of("_exists", "_null", "_trunc", "_any", "h"))
            types.put(name, FieldType.TERMS);
        types.put("_anyn", FieldType.BYTES_POINT);
        types.put("s", FieldType.KEYWORD);
        types.put("c", FieldType.KEYWORD);
        types.put("d", FieldType.DOUBLE);
        types.put("l", FieldType.LONG);
        types.put("t", FieldType.LONG);
        types.put("b", FieldType.BOOLEAN);
        types.put("n", FieldType.INT);
        types.put("o", FieldType.SORT_KEY);
        types.put("an", FieldType.DOUBLE_VALUES);
        types.put("at", FieldType.LONG_VALUES);
        types.put("as", FieldType.BYTES_VALUES);
        types.put("x", FieldType.TEXT);
        types.put("xp", FieldType.TEXT_WITHOUT_NORMS);
        types.put("_vord", FieldType.LONG_VALUE);
        types.put("_vvh", FieldType.LONG_VALUE);

        DedicatedPath path = new DedicatedPath("p", false, false);
        SortPath sortPath = new SortPath(NONCE, "p");
        Set<String> tags = new HashSet<>();
        for (FieldDescription field : List.of(
            Fields.VERSION, Fields.LOCAL_DELETION_TIME, Fields.PURGE_BASE, Fields.EPOCH, Fields.DOCUMENT, Fields.RECHECK,
            Fields.LATE, Fields.REINDEX, Fields.EXISTS, Fields.NULLS, Fields.CUTS, Fields.CATCH_ALL,
            Fields.CATCH_ALL_POINTS, Fields.ID_STRING, Fields.ID_NUMBER, Fields.ID_LARGE_LONG, Fields.ID_DATE,
            Fields.ID_BOOLEAN, Fields.ID_SORT_KEY, Fields.text(NONCE), Fields.textByPath(NONCE),
            path.strings, path.numbers, path.largeLongs, path.dates, path.booleans, path.elements, path.containers,
            path.lengths, sortPath.sortKeys, sortPath.numbers, sortPath.dates, sortPath.scalars,
            FieldDescription.vectorId(NONCE), FieldDescription.vectorHash(NONCE)))
        {
            assertThat(field.type()).as(field.name()).isEqualTo(types.get(DescriptionPrinter.tag(field)));
            tags.add(DescriptionPrinter.tag(field));
        }
        assertThat(tags).isEqualTo(types.keySet());
    }

    private List<String> idFields(AbstractType<?> type, ByteBuffer serializedKey)
    {
        settings.idType(type);
        DocumentKey key = DocumentBuilder.key(serializedKey, 5);
        ByteBuffer json = ByteBufferUtil.bytes("{\"_id\":\"not the key\"}");
        DocumentStamp stamp = new DocumentStamp(DocumentVersion.of(1, 2, 3, 4, json), 6, false);
        DocumentBuilder builder = new DocumentBuilder(settings.build(), paths);
        List<String> lines = DescriptionPrinter.print(builder.document(key, stamp, json, false, PathIndexer.NONE));
        lines.removeIf(line -> !line.contains(":_id "));
        return lines;
    }

    private <T> List<String> idFieldsOf(AbstractType<T> type, T key)
    {
        return idFields(type, type.decompose(key));
    }

    private static String[] idNumber(double nearest, String sortKey)
    {
        return new String[]{ "d:_id DOUBLE " + hex(nearest), "o:_id SORT_KEY 20" + sortKey };
    }

    @Test
    public void testStringKeys()
    {
        settings.maxExactBytes(64).sortKeyBytes(16);
        assertThat(idFieldsOf(UTF8Type.instance, "\u20ac")).containsExactly("s:_id KEYWORD e282ac",
                                                                          "o:_id SORT_KEY 28e282ac");
        assertThat(idFieldsOf(AsciiType.instance, Strings.repeat("a", 65)))
        .containsExactly("s:_id KEYWORD " + Strings.repeat("61", 64), "o:_id SORT_KEY 28" + Strings.repeat("61", 16));
    }

    /** The types accept these keys. No string has their bytes. */
    @Test
    public void testStringKeysThatAreNotWellFormed()
    {
        for (String hex : List.of("61c080", "eda080"))
        {
            ByteBuffer key = ByteBufferUtil.hexToBytes(hex);
            UTF8Type.instance.validate(key);
            assertThat(idFields(UTF8Type.instance, key)).containsExactly("s:_id KEYWORD " + hex,
                                                                         "o:_id SORT_KEY 28" + hex);
        }
    }

    /** Every key that a type accepts has a document. */
    @Test
    public void testRandomKeyBytes()
    {
        List<AbstractType<?>> ordered = List.of(UTF8Type.instance, AsciiType.instance, ByteType.instance,
                                                ShortType.instance, Int32Type.instance, LongType.instance,
                                                IntegerType.instance, FloatType.instance, DoubleType.instance,
                                                DecimalType.instance, BooleanType.instance, TimestampType.instance);
        List<AbstractType<?>> others = List.of(UUIDType.instance, TimeUUIDType.instance, InetAddressType.instance,
                                               TimeType.instance, SimpleDateType.instance, BytesType.instance,
                                               ListType.getInstance(Int32Type.instance, false),
                                               new TupleType(List.of(Int32Type.instance, UTF8Type.instance)));
        // those that start, continue or are never in a character, or are ASCII
        byte[] ofUtf8 = ByteBufferUtil.hexToBytes("0061c080ed80a0bfe282acf09f8080fff4c3").array();
        Random random = new Random(1);
        for (AbstractType<?> type : Iterables.concat(ordered, others))
        {
            int accepted = 0;
            for (int i = 0; i < 100_000; i++)
            {
                byte[] key = new byte[1 + random.nextInt(17)];
                random.nextBytes(key);
                if (i % 2 == 0)
                {
                    for (int j = 0; j < key.length; j++)
                        key[j] = ofUtf8[random.nextInt(ofUtf8.length)];
                }
                if (!accepts(type, key))
                    continue;
                accepted++;
                assertThat(idFields(type, ByteBuffer.wrap(key)).isEmpty())
                .as("%s %s", type, ByteBufferUtil.bytesToHex(ByteBuffer.wrap(key))).isEqualTo(others.contains(type));
            }
            assertThat(accepted).as(type.toString()).isGreaterThan(20);
        }
    }

    private static boolean accepts(AbstractType<?> type, byte[] key)
    {
        try
        {
            type.validate(ByteBuffer.wrap(key));
            return true;
        }
        catch (MarshalException e)
        {
            return false;
        }
    }

    @Test
    public void testNumericKeys()
    {
        String[] five = idNumber(5, "c014000000000000");
        assertThat(idFieldsOf(ByteType.instance, (byte) 5)).containsExactly(five);
        assertThat(idFieldsOf(ShortType.instance, (short) 5)).containsExactly(five);
        assertThat(idFieldsOf(Int32Type.instance, 5)).containsExactly(five);
        assertThat(idFieldsOf(LongType.instance, 5L)).containsExactly(five);
        assertThat(idFieldsOf(IntegerType.instance, BigInteger.valueOf(5))).containsExactly(five);
        assertThat(idFieldsOf(FloatType.instance, 5f)).containsExactly(five);
        assertThat(idFieldsOf(DoubleType.instance, 5d)).containsExactly(five);
        assertThat(idFieldsOf(DecimalType.instance, new BigDecimal("5.00"))).containsExactly(five);

        // the exact value of the float
        assertThat(idFieldsOf(FloatType.instance, 0.1f)).containsExactly(idNumber(0.1f, "bfb99999a0000000"));
        assertThat(idFieldsOf(DoubleType.instance, -0.0)).containsExactly(idNumber(0, "8000000000000000"));
        assertThat(idFieldsOf(LongType.instance, 9007199254740993L))
        .containsExactly("d:_id DOUBLE 4340000000000000", "l:_id LONG 0020000000000001",
                         "o:_id SORT_KEY 20c3400000000000008020000000000001");
    }

    /** Outside every range, but still sorted. */
    @Test
    public void testKeysThatAreNotRepresentable()
    {
        String[] last = { "o:_id SORT_KEY 20ffffffffffffffff" };
        assertThat(idFieldsOf(DoubleType.instance, Double.NaN)).containsExactly(last);
        assertThat(idFieldsOf(FloatType.instance, Float.NEGATIVE_INFINITY)).containsExactly(last);
        assertThat(idFieldsOf(IntegerType.instance, BigInteger.TEN.pow(400))).containsExactly(last);
        assertThat(idFieldsOf(DecimalType.instance, new BigDecimal("1e400"))).containsExactly(last);
        // a scale without digits
        assertThat(idFields(DecimalType.instance, ByteBuffer.allocate(4))).containsExactly(last);
    }

    /** A key is too long for a number when the number would be so in a text. */
    @Test
    public void testLimitOfNumbersAppliesToKeys()
    {
        BigInteger number = BigInteger.TEN.pow(149);
        assertThat(idFieldsOf(IntegerType.instance, number)).hasSize(1);
        settings.limits(DocumentLimits.builder().maxNumberLength(150).build());
        assertThat(idFieldsOf(IntegerType.instance, number)).hasSize(2);
    }

    @Test
    public void testBooleanAndDateKeys()
    {
        assertThat(idFieldsOf(BooleanType.instance, true)).containsExactly("b:_id BOOLEAN 01", "o:_id SORT_KEY 4001");
        assertThat(idFieldsOf(BooleanType.instance, false)).containsExactly("b:_id BOOLEAN 00", "o:_id SORT_KEY 4000");
        assertThat(idFieldsOf(TimestampType.instance, new Date(5)))
        .containsExactly("t:_id LONG " + hex(5), "o:_id SORT_KEY 488000000000000005");
    }

    @Test
    public void testKeysWithoutOrder()
    {
        ByteBuffer eight = ByteBuffer.allocate(8);
        ByteBuffer sixteen = ByteBuffer.allocate(16);
        assertThat(idFields(UUIDType.instance, sixteen)).isEmpty();
        assertThat(idFields(TimeUUIDType.instance, TimeUUIDType.instance.decompose(TimeUUID.minAtUnixMillis(1))))
        .isEmpty();
        assertThat(idFields(InetAddressType.instance, sixteen)).isEmpty();
        assertThat(idFields(TimeType.instance, eight)).isEmpty();
        assertThat(idFields(SimpleDateType.instance, ByteBuffer.allocate(4))).isEmpty();
        assertThat(idFields(BytesType.instance, eight)).isEmpty();
        assertThat(idFields(ListType.getInstance(Int32Type.instance, false),
                            ListType.getInstance(Int32Type.instance, false).decompose(List.of(1)))).isEmpty();
        TupleType tuple = new TupleType(List.of(Int32Type.instance, UTF8Type.instance));
        assertThat(idFields(tuple, ByteBuffer.allocate(8))).isEmpty();
    }

    /** The settings have no type of {@code _id} then: the key is only in the fields that the engine writes. */
    @Test
    public void testKeyOfSeveralColumns()
    {
        assertThat(document("{\"_id\":5}").values()).hasSize(5);
    }

    @Test
    public void testWhichDocumentsHaveIdFields()
    {
        settings.idType(UTF8Type.instance)
                .limits(DocumentLimits.builder().maxDocumentBytes(5).build());
        assertThat(values(document("{}"), "s:_id")).containsExactly(hex("key"));
        DocumentDescription tooLarge = document("{\"a\":1}");
        assertThat(values(tooLarge, "_trunc")).containsExactly(CUT_AT_ROOT);
        assertThat(values(tooLarge, "s:_id")).containsExactly(hex("key"));
        assertThat(values(tooLarge, "o:_id")).containsExactly("28" + hex("key"));

        assertThat(fields(document("{"))).isEmpty();
        DocumentBuilder builder = new DocumentBuilder(settings.build(), paths);
        DocumentStamp stamp = new DocumentStamp(DocumentVersion.of(1, 2, 0, 4, null), 6, false);
        assertThat(fields(builder.tombstone(KEY, stamp))).isEmpty();
        assertThat(fields(builder.rejected(KEY, stamp))).containsExactly("_recheck");
        assertThat(fields(builder.placeholder(KEY, null, false, PathIndexValues.NONE)))
        .containsExactly("_recheck", "_reindex");
    }

    @Test
    public void testTombstoneAndRejected()
    {
        settings.vectorIndexes(List.of(NONCE)).sortPaths(List.of(new SortPath(NONCE, "a")));
        DocumentBuilder builder = new DocumentBuilder(settings.build(), paths);
        DocumentStamp stamp = new DocumentStamp(DocumentVersion.of(1, 2, 0, 4, null), 6, false);
        DocumentStamp late = new DocumentStamp(DocumentVersion.of(1, 2, 0, 4, null), 6, true);

        assertThat(builder.tombstone(KEY, stamp).isTombstone()).isTrue();
        assertThat(fields(builder.tombstone(KEY, stamp))).containsExactly("_vord:" + NONCE);
        assertThat(fields(builder.tombstone(KEY, late))).containsExactly("_late", "_vord:" + NONCE);

        DocumentDescription rejected = builder.rejected(KEY, stamp);
        assertThat(rejected.isTombstone()).isFalse();
        assertThat(fields(rejected)).containsExactly("_recheck", "_vord:" + NONCE);
        assertThat(values(rejected, "_epoch")).containsExactly(hex(6));
        assertThat(values(rejected, "_doc")).isEmpty();
        assertThat(fields(builder.rejected(KEY, late))).containsExactly("_late", "_recheck", "_vord:" + NONCE);
    }

    @Test
    public void testPlaceholder()
    {
        settings.vectorIndexes(List.of(NONCE));
        DocumentBuilder builder = new DocumentBuilder(settings.build(), paths);
        DocumentDescription placeholder = builder.placeholder(KEY, null, false, PathIndexValues.NONE);
        assertThat(DescriptionPrinter.print(placeholder))
        .containsExactly("term 006b6579", "key 6b6579", "token " + hex(5),
                         "_ldt INDEXED_LONG_VALUE " + hex(Long.MAX_VALUE),
                         "_pb INDEXED_LONG_VALUE " + hex(Long.MAX_VALUE),
                         "_epoch INDEXED_LONG_VALUE " + hex(0),
                         "_recheck MARK 01", "_reindex MARK 01");

        DocumentVersion version = DocumentVersion.of(1, 2, 3, 4, null);
        placeholder = builder.placeholder(KEY, version, false, PathIndexValues.builder().vector(NONCE, 9, 8).build());
        assertThat(values(placeholder, "_ver")).containsExactly(Bytes.wrap(version.encode()).toString());
        assertThat(values(placeholder, "_ldt")).containsExactly(hex(Long.MAX_VALUE));
        assertThat(values(placeholder, "_vord:" + NONCE)).containsExactly(hex(9));
        assertThat(values(placeholder, "_vvh:" + NONCE)).containsExactly(hex(8));

        placeholder = builder.placeholder(KEY, null, false, PathIndexValues.builder().noVector(NONCE).build());
        assertThat(values(placeholder, "_vord:" + NONCE)).containsExactly(hex(-1));
    }
}
