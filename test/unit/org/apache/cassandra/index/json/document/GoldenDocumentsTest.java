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

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import com.google.common.base.Strings;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.index.json.engine.AppliedBatch;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.CommitData;
import org.apache.cassandra.index.json.engine.DocumentDescription;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.DocumentUpdate;
import org.apache.cassandra.index.json.engine.EngineSettings;
import org.apache.cassandra.index.json.engine.InMemoryMergeExecutor;
import org.apache.cassandra.index.json.engine.LuceneShards;
import org.apache.cassandra.index.json.engine.MergeExecutor;
import org.apache.cassandra.index.json.engine.MergeGuard;
import org.apache.cassandra.index.json.engine.MergeTask;
import org.apache.cassandra.index.json.engine.ShardEngine;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.engine.TextToken;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.model.PathTree;
import org.apache.cassandra.index.json.query.IdFormat;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Compares documents of every kind with the fields and the bytes in a file, which are the format of the index. The file
 * is changed by hand only: a failure shows what differs, and a difference is a change of the format. Each run leaves
 * the lines that this build prints in {@code build/test/json-index/documents-1.0.txt}.
 * <p>
 * The documents are those of format 1.0. Once the format is frozen neither the list nor the file changes: a later
 * format gets a list and a file of its own, so that its documents do not change what the tests of 1.0 expect.
 */
public class GoldenDocumentsTest
{
    private static final String FORMAT = "1.0";
    private static final Path FILE = file(Paths.get("test/data/json-index"), FORMAT);
    /** The lines that this build prints, without the comments of {@link #FILE}. */
    private static final Path WRITTEN = file(Paths.get("build/test/json-index"), FORMAT);

    private static final String ANALYZER = "000102030405060708090a0b0c0d0e0f";
    public static final String VECTOR = "101112131415161718191a1b1c1d1e1f";
    private static final String SORT = "202122232425262728292a2b2c2d2e2f";
    private static final DocumentKey KEY = DocumentBuilder.key(ByteBufferUtil.bytes("k1"), -2);
    private static final long TIMESTAMP = 1_700_000_000_000_000L;
    private static final long EPOCH = (5L << 40) | 1;
    private static final DocumentStamp DELETION =
    new DocumentStamp(DocumentVersion.of(TIMESTAMP, 1_700_000_100L, 0, 1_700_000_100L, null), EPOCH, false);
    private static final long VECTOR_ID = (3L << 40) | 7;

    private static final String EVERY_KIND =
    "{\"s\":\"\u20ac\",\"i\":5,\"f\":0.1,\"big\":9007199254740993,\"t\":true,\"z\":null,\"d\":{\"$date\":-1}," +
    "\"u\":{\"$uuid\":\"01234567-89AB-CDEF-0123-456789ABCDEF\"},\"y\":{\"$objectId\":\"0123456789ABCDEF01234567\"}," +
    "\"bin\":{\"$binary\":\"QQ==\"},\"e\":[],\"o\":{}," +
    "\"a\":[1,\"x\",null,false,{\"$date\":2},[3],{\"m.n\":0.5},{\"$binary\":\"QQ\"}]}";

    /**
     * A value at each edge of the encodings: signs, the bounds of longs and of the exact integers of a double, the
     * smallest double, -0, an early date, false, the empty string, control and surrogate characters, strings at and
     * over {@link #EDGE_BYTES} with a character across the limit, paths at and over 64 bytes, and duplicates; integers
     * written as decimals, an underflow, the first integers past the range of a long, a number longer than
     * {@code max_number_length}, a member given twice and a lone surrogate.
     */
    private static final String EDGES =
    "{\"f\":false,\"neg\":-0.5,\"z\":-0.0,\"tiny\":4.9e-324,\"huge\":-1.5e300,\"max\":9223372036854775807," +
    "\"min\":-9223372036854775808,\"p53\":9007199254740992,\"p53m\":9007199254740991," +
    "\"n53\":-9007199254740992,\"n53m\":-9007199254740991,\"d\":{\"$date\":-62135596800000}," +
    "\"e\":\"\",\"c0\":\"\\u0000\",\"cf\":\"\uffff\",\"sp\":\"\\ud83d\\ude00\",\"s8\":\"12345678\"," +
    "\"s9\":\"123456789\",\"sm\":\"1234567\u00e9\",\"\\u0000\":1,\"\ud83d\ude00\":2," +
    "\"" + Strings.repeat("p", 64) + "\":3,\"" + Strings.repeat("p", 63) + "\u00e9\":4,\"" +
    Strings.repeat("\ud83d\ude00", 16) + "\":5,\"o\":{\"\":\"\"}," +
    "\"a\":[1,1,\"x\",\"x\",true,true,-0.5,-0.5,\"\",\"123456789\",{\"$date\":-1},{\"$date\":-1},null,null]," +
    "\"r\":5.0,\"x\":1e2,\"under\":1e-400,\"p63\":9223372036854775808,\"m63\":-9223372036854775809," +
    "\"long\":1" + Strings.repeat("0", 100) + ",\"dup\":1,\"ls\":\"a\\ud800b\",\"dup\":\"last\"}";
    private static final int EDGE_BYTES = 8;

    private static final CommitData COMMIT = new CommitData(Map.of(), Set.of());

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private final List<String> lines = new ArrayList<>();
    private final List<DocumentDescription> documents = new ArrayList<>();
    private final Map<String, DocumentDescription> titled = new LinkedHashMap<>();

    private static Path file(Path directory, String format)
    {
        return directory.resolve("documents-" + format + ".txt");
    }

    /**
     * The documents of the file of a format, as {@link DescriptionPrinter} prints them.
     *
     * @return the documents by title, in the order of the file; several have the same key
     */
    public static Map<String, DocumentDescription> read(String format) throws IOException
    {
        Map<String, DocumentDescription> documents = new LinkedHashMap<>();
        DescriptionPrinter.Reader reader = new DescriptionPrinter.Reader();
        String title = null;
        for (String line : golden(file(Paths.get("test/data/json-index"), format)))
        {
            if (line.isEmpty())
                continue;
            if (line.startsWith("== "))
            {
                if (title != null)
                    assertThat(documents.put(title, reader.document())).as(title).isNull();
                title = line.substring(3);
                reader = new DescriptionPrinter.Reader();
            }
            else
            {
                reader.add(line);
            }
        }
        if (title != null)
            assertThat(documents.put(title, reader.document())).as(title).isNull();
        return documents;
    }

    @Test
    public void testDocuments() throws Exception
    {
        Files.deleteIfExists(WRITTEN);
        describe10();
        // for a diff when they differ
        Files.createDirectories(WRITTEN.getParent());
        Files.write(WRITTEN, lines, StandardCharsets.UTF_8);
        assertThat(lines).isEqualTo(golden(FILE));
    }

    /**
     * The file gives back the documents that it prints, so that the golden shard can be checked against it.
     */
    @Test
    public void testFileGivesTheDocuments() throws Exception
    {
        describe10();
        assertThat(read(FORMAT)).isEqualTo(titled);
    }

    /**
     * All of them in one shard, where a field has the same type in every document.
     */
    @Test
    public void testLuceneAcceptsTheDocuments() throws Exception
    {
        describe10();
        MergeExecutor merges = new InMemoryMergeExecutor(new MergeGuard()
        {
            @Override
            public boolean tryStart(MergeTask task)
            {
                return true;
            }

            @Override
            public void ended(MergeTask task)
            {
            }
        });
        ShardEngine.Factory shards = new LuceneShards(new Settings(), directory -> {}, merges);
        try (ShardEngine shard = shards.create(folder.getRoot().toPath().resolve("shard"), COMMIT, ShardRole.SERVING))
        {
            for (DocumentDescription document : documents)
            {
                List<AppliedBatch.Rejection> rejections = shard.apply(List.of(DocumentUpdate.replace(document)))
                                                               .rejections();
                assertThat(rejections).extracting(AppliedBatch.Rejection::cause).isEmpty();
            }
            shard.commit(() -> COMMIT);
        }
    }

    private static class Settings implements EngineSettings
    {
        @Override
        public String tableName()
        {
            return "ks.documents";
        }

        @Override
        public long maxSegmentBytes()
        {
            return 1L << 30;
        }

        @Override
        public int deletesPercentAllowed()
        {
            return 20;
        }

        @Override
        public int purgeMergeThresholdPercent()
        {
            return 20;
        }

        @Override
        public long maxBufferedBytes()
        {
            return 64L << 20;
        }

        @Override
        public long maxReadBytes()
        {
            return 64L << 20;
        }

        @Override
        public void readInReducedMode()
        {
        }

        @Override
        public long maxPatternTerms()
        {
            return 10_000_000;
        }

        @Override
        public void patternTermsRead(long terms)
        {
        }
    }

    /**
     * The documents of format 1.0.
     */
    private void describe10()
    {
        DocumentSettings plain = DocumentSettings.builder().build();
        document("dedicated paths", plain, 200, EVERY_KIND);
        document("catch-all paths", plain, 0, EVERY_KIND);
        document("special names", plain, 200,
                 "{\"_id\":1,\"\":{\"x\":1,\"\":2},\"$vector\":[1],\"$vectorize\":\"t\",\"$lexical\":\"t\",\"a&b.c\":3," +
                 "\"0\":4,\"n\":{\"00\":5},\"" + Strings.repeat("p", 65) + "\":6,\"" + Strings.repeat("q", 65) +
                 "\":null}");
        document("root member without a name that is an array", plain, 200, "{\"\":[1]}");
        document("number that is not representable", plain, 200, "{\"a\":1e400,\"b\":[1e400]}");
        document("strings of 64 bytes", DocumentSettings.builder().maxExactBytes(64).build(), 1,
                 "{\"a\":\"" + Strings.repeat("x", 63) + "\u20ac\",\"b\":\"" + Strings.repeat("x", 65) + "\"}");
        document("one dedicated path", plain, 1, "{\"n\":null,\"a\":1,\"b\":2}");
        DocumentSettings edges = DocumentSettings.builder().maxExactBytes(EDGE_BYTES).build();
        document("edges at dedicated paths", edges, 200, EDGES);
        document("edges at catch-all paths", edges, 0, EDGES);
        document("cut at a path of more than 64 bytes",
                 DocumentSettings.builder().limits(DocumentLimits.builder().maxDepth(2).build()).build(), 200,
                 "{\"" + Strings.repeat("p", 65) + "\":{\"b\":{\"c\":1}}}");

        id("text key of 65 bytes", UTF8Type.instance, Strings.repeat("k", 65), "{\"_id\":0}");
        id("bigint key", LongType.instance, -9007199254740993L, "{}");
        id("float key", FloatType.instance, 0.1f, "{}");
        id("double key that is not a number", DoubleType.instance, Double.NaN, "{}");
        id("double key -0.0", DoubleType.instance, -0.0, "{}");
        id("boolean key", BooleanType.instance, true, "{}");
        id("timestamp key, text too large", TimestampType.instance, new Date(-5), "{\"a\":123456}");
        id("uuid key", UUIDType.instance, new UUID(1, 2), "{}");
        id("text key, not valid", UTF8Type.instance, "k", "{");
        id("text key that is not well-formed UTF-8", UTF8Type.instance, ByteBufferUtil.hexToBytes("61c080"), "{}");
        id("ascii key", AsciiType.instance, "k", "{}");
        id("varint key of 2^63", IntegerType.instance, BigInteger.TWO.pow(63), "{}");
        id("decimal key", DecimalType.instance, new BigDecimal("5.00"), "{}");
        id("decimal key with a fraction", DecimalType.instance, new BigDecimal("-0.50"), "{}");
        id("decimal key beyond a double", DecimalType.instance, new BigDecimal("1E+400"), "{}");
        // a bigint would have the bytes of the double -0.0
        id("decimal key of -2^63", DecimalType.instance, BigDecimal.valueOf(Long.MIN_VALUE), "{}");
        id("boolean key false", BooleanType.instance, false, "{}");
        id("text key of 64 bytes", UTF8Type.instance, Strings.repeat("k", 64), "{}");
        id("text key with a control character and a surrogate pair", UTF8Type.instance, "\u0000\ud83d\ude00", "{}");

        dataApiId("string", 1, "0123456789abcdefg");
        dataApiId("whole number", 2, "9.0");
        dataApiId("fraction", 2, "0.1");
        dataApiId("number beyond a long", 2, "1E+19");
        dataApiId("number that is not representable", 2, "1E+400");
        dataApiId("boolean", 3, "true");
        dataApiId("null", 4, "null");
        dataApiId("date", 5, "-5");
        dataApiId("unknown type", 6, "a");
        document("4 values, depth 3, 5 characters of path",
                 DocumentSettings.builder()
                                 .limits(DocumentLimits.builder().maxIndexedValues(4).maxDepth(3).maxPathLength(5)
                                                       .build())
                                 .build(),
                 200,
                 "{\"a\":{\"b\":{\"c\":1}},\"long66\":1,\"r\":[1,2,3],\"x\":1}");
        document("vector path", DocumentSettings.builder().vectorPaths(PathTree.of(List.of("v.w"))).build(),
                 DedicatedPaths.create(200, List.of()), "vector_paths=v.w", "{\"v\":{\"w\":[0.5,1]}}");
        document("vector path whose value is not visited",
                 DocumentSettings.builder().vectorPaths(PathTree.of(List.of("v"))).limits(indexedValues(1)).build(),
                 DedicatedPaths.create(200, List.of()), "vector_paths=v", "{\"a\":1,\"v\":[1]}");
        document("value path",
                 DocumentSettings.builder().valuePaths(List.of("m", "o.m")).vectorPaths(PathTree.of(List.of("m.v")))
                                 .build(),
                 DedicatedPaths.create(1, List.of()), "max_paths=1 value_paths=m,o.m vector_paths=m.v",
                 "{\"m\":{\"a\":\"red\",\"b\":\"" + Strings.repeat("a", 17) + "\",\"n\":5,\"z\":null," +
                 "\"l\":[1],\"v\":[0.5],\"x\":{\"$binary\":\"QQ==\"}},\"o\":{\"m\":{\"d\":{\"$date\":-1}}}}");
        document("value path over the limit of values",
                 DocumentSettings.builder().valuePaths(List.of("m")).limits(indexedValues(2)).build(),
                 DedicatedPaths.create(200, List.of()), "value_paths=m", "{\"m\":{\"a\":1,\"b\":2},\"z\":1}");
        document("declared path", DocumentSettings.builder().limits(indexedValues(2)).build(),
                 DedicatedPaths.create(200, List.of("z.y")), "declared=z.y", "{\"a\":1,\"z\":{\"x\":1,\"y\":2}}");
        document("restored paths, one marked both", plain,
                 DedicatedPaths.restore(1, List.of(new DedicatedPath("a", false, true))), "max_paths=1 both=a",
                 "{\"a\":[1],\"b\":2}");
        document("cut below a sort path only", sorted("a").limits(indexedValues(1)).build(), 200,
                 "{\"b\":0,\"a\":[1,2]}");

        List<String> kinds = List.of("missing", "null", "object", "binary", "true", "false", "date", "uuid",
                                     "unrepresentable", "negative", "zero", "small", "max", "min", "rounded up", "16",
                                     "17", "across", "array");
        List<SortPath> sortPaths = new ArrayList<>();
        for (String kind : kinds)
            sortPaths.add(new SortPath(SORT, kind));
        document("sort keys of every kind", DocumentSettings.builder().sortPaths(sortPaths).sortKeyBytes(16).build(),
                 200,
                 "{\"null\":null,\"object\":{},\"binary\":{\"$binary\":\"QQ==\"},\"true\":true,\"false\":false," +
                 "\"date\":{\"$date\":-1},\"uuid\":{\"$uuid\":\"01234567-89ab-cdef-0123-456789abcdef\"}," +
                 "\"unrepresentable\":1e400,\"negative\":-0.5,\"zero\":-0.0,\"small\":5," +
                 "\"max\":9223372036854775807,\"min\":-9223372036854775808,\"rounded up\":9007199254740995," +
                 "\"16\":\"0123456789abcdef\",\"17\":\"0123456789abcdefg\",\"across\":\"0123456789abcde\u00e9\"," +
                 "\"array\":[-0.5,-0.5,1,[1e400,\"x\",\"x\"],{\"$date\":-1},{\"$date\":-1},true,false,null,{}]}");

        DocumentSettings all = DocumentSettings.builder()
                                               .limits(DocumentLimits.builder().maxDocumentBytes(100).build())
                                               .sortPaths(List.of(new SortPath(SORT, "a.b"), new SortPath(SORT, "c")))
                                               .sortKeyBytes(16)
                                               .vectorIndexes(List.of(VECTOR))
                                               .build();
        PathIndexValues vector = PathIndexValues.builder()
                                                .vector(VECTOR, VECTOR_ID,
                                                        Encodings.vectorHash(new float[]{ 1.0f, -0.5f }))
                                                .build();
        PathIndexValues text = PathIndexValues.builder()
                                              .text(ANALYZER,
                                                    List.of(token("cat", 1), token("dog", 100)),
                                                    List.of(pathToken(0, "cat", 1), pathToken(1, "dog", 100)),
                                                    true)
                                              .build();
        StringBuilder members = new StringBuilder("{");
        for (int i = 0; i <= 101; i++)
            members.append("\"m").append(i).append("\":0,");
        document("more than 100 cuts, with those of a sort path and of an analyzer",
                 sorted("z").limits(indexedValues(1)).build(), 200, members + "\"z\":[1,2]}", false, text);

        add("path indexes", all, "{\"a\":{\"b\":[1,[\"x\",{\"$date\":2}]]},\"c\":9007199254740993}", false, vector);
        add("analyzer, without a vector", all, "{\"c\":\"0123456789abcdefg\"}", false, text);
        add("late, to recheck", all, "{}", true, PathIndexValues.NONE);
        add("vector with -0.0 and a component not exact in a float", all, "{}", false,
            PathIndexValues.builder()
                          .vector(VECTOR, VECTOR_ID + 1, Encodings.vectorHash(new float[]{ -0.0f, (float) 0.1 }))
                          .build());
        add("analyzer with a path at position 258", all, "{}", false,
            PathIndexValues.builder()
                          .text(ANALYZER, List.of(token("eel", 1)), List.of(pathToken(258, "eel", 1)), false)
                          .build());
        add("too large", all, "{\"a\":\"" + Strings.repeat("x", 100) + "\"}", false, vector);
        add("not valid, late", all, "{\"a\":}", true, vector);

        DocumentBuilder builder = new DocumentBuilder(all, DedicatedPaths.create(200, List.of()));
        add("tombstone", all, builder.tombstone(KEY, DELETION));
        add("tombstone, late", all, builder.tombstone(KEY, new DocumentStamp(DELETION.version, EPOCH, true)));
        add("rejected", all, builder.rejected(KEY, stamp(ByteBufferUtil.bytes("{}"), false)));
        add("rejected, late", all, builder.rejected(KEY, stamp(ByteBufferUtil.bytes("{}"), true)));
        ByteBuffer legacy = ByteBufferUtil.bytes("{}");
        DocumentVersion neverExpires = DocumentVersion.of(TIMESTAMP, Long.MAX_VALUE, 0, Long.MAX_VALUE, legacy);
        add("cell with an invalid deletion time", settingsLine(all, ""), "{}",
            builder.document(KEY, new DocumentStamp(neverExpires, EPOCH, false), legacy, true, PathIndexer.NONE));
        add("placeholder without a version", all,
            builder.placeholder(KEY, null, false, PathIndexValues.builder().noVector(VECTOR).build()));
        add("placeholder that keeps the version and the vector", all,
            builder.placeholder(KEY, stamp(ByteBufferUtil.bytes("{}"), false).version, false, vector));
        add("placeholder during a backfill", all, builder.placeholder(KEY, null, false, PathIndexValues.NONE));
        add("key of 1,024 bytes", all, builder.tombstone(DocumentBuilder.key(ByteBuffer.allocate(1024), 0),
                                                    DELETION));
        add("key of 1,025 bytes", all, builder.tombstone(DocumentBuilder.key(ByteBuffer.allocate(1025), 0),
                                                    DELETION));
    }

    /** The lines of the file but the comments. */
    private static List<String> golden(Path file) throws IOException
    {
        List<String> golden = new ArrayList<>();
        for (String line : Files.readAllLines(file, StandardCharsets.UTF_8))
        {
            if (!line.startsWith("#"))
                golden.add(line);
        }
        return golden;
    }

    private static DocumentStamp stamp(ByteBuffer value, boolean isLate)
    {
        return new DocumentStamp(DocumentVersion.of(TIMESTAMP, 1_700_000_100L, 100, 1_700_000_000L, value), EPOCH,
                                 isLate);
    }

    private static TextToken token(String text, int positionIncrement)
    {
        return new TextToken(Bytes.wrap(text.getBytes(StandardCharsets.UTF_8)), positionIncrement);
    }

    private static TextToken pathToken(int path, String text, int positionIncrement)
    {
        byte[] term = Encodings.pathTokenTerm(path, text.getBytes(StandardCharsets.UTF_8));
        return new TextToken(Bytes.wrap(term), positionIncrement);
    }

    private static DocumentLimits indexedValues(int limit)
    {
        return DocumentLimits.builder().maxIndexedValues(limit).build();
    }

    private static DocumentSettings.Builder sorted(String path)
    {
        return DocumentSettings.builder().sortPaths(List.of(new SortPath(SORT, path))).sortKeyBytes(16);
    }

    private void document(String title, DocumentSettings settings, int maxPaths, String json)
    {
        document(title, settings, maxPaths, json, false, PathIndexValues.NONE);
    }

    private void add(String title, DocumentSettings settings, String json, boolean isMarked, PathIndexValues values)
    {
        document(title, settings, 200, json, isMarked, values);
    }

    private void document(String title,
                          DocumentSettings settings,
                          int maxPaths,
                          String json,
                          boolean isMarked,
                          PathIndexValues values)
    {
        ByteBuffer bytes = ByteBufferUtil.bytes(json);
        DocumentBuilder builder = new DocumentBuilder(settings, DedicatedPaths.create(maxPaths, List.of()));
        add(title, settingsLine(settings, maxPaths == 200 ? "" : "max_paths=" + maxPaths), json,
            builder.document(KEY, stamp(bytes, isMarked), bytes, isMarked, (key, document) -> values));
    }

    private void document(String title, DocumentSettings settings, DedicatedPaths paths, String more, String json)
    {
        ByteBuffer bytes = ByteBufferUtil.bytes(json);
        add(title, settingsLine(settings, more), json,
            new DocumentBuilder(settings, paths).document(KEY, stamp(bytes, false), bytes, false, PathIndexer.NONE));
    }

    private <T> void id(String title, AbstractType<T> type, T key, String json)
    {
        id(title, type, type.decompose(key), json);
    }

    private void id(String title, AbstractType<?> type, ByteBuffer key, String json)
    {
        id(title, type, IdFormat.CQL, key, json);
    }

    private void dataApiId(String title, int type, String text)
    {
        id("Data API key: " + title, new TupleType(List.of(ByteType.instance, UTF8Type.instance)), IdFormat.DATA_API,
           TupleType.buildValue(ByteType.instance.decompose((byte) type), UTF8Type.instance.decompose(text)), "{}");
    }

    private void id(String title, AbstractType<?> type, IdFormat format, ByteBuffer key, String json)
    {
        DocumentSettings settings = DocumentSettings.builder()
                                                    .idType(type)
                                                    .idFormat(format)
                                                    .limits(DocumentLimits.builder().maxDocumentBytes(10).build())
                                                    .maxExactBytes(64)
                                                    .sortKeyBytes(16)
                                                    .build();
        ByteBuffer bytes = ByteBufferUtil.bytes(json);
        add(title, settingsLine(settings, "id=" + type.asCQL3Type() +
                                          (format == IdFormat.CQL ? "" : " id_format=data_api")), json,
            new DocumentBuilder(settings, DedicatedPaths.create(200, List.of()))
            .document(DocumentBuilder.key(key, -2), stamp(bytes, false), bytes, false, PathIndexer.NONE));
    }

    /**
     * @param more those that the settings do not show
     * @return the settings that are not the default, or {@code null}
     */
    private static String settingsLine(DocumentSettings settings, String more)
    {
        DocumentSettings defaults = DocumentSettings.builder().build();
        StringBuilder line = new StringBuilder("settings");
        addSetting(line, "max_exact_bytes", settings.maxExactBytes, defaults.maxExactBytes);
        addSetting(line, "sort_key_bytes", settings.sortKeyBytes, defaults.sortKeyBytes);
        addSetting(line, "max_document_bytes", settings.limits.maxDocumentBytes, defaults.limits.maxDocumentBytes);
        addSetting(line, "max_indexed_values", settings.limits.maxIndexedValues, defaults.limits.maxIndexedValues);
        addSetting(line, "max_depth", settings.limits.maxDepth, defaults.limits.maxDepth);
        addSetting(line, "max_path_length", settings.limits.maxPathLength, defaults.limits.maxPathLength);
        for (SortPath path : settings.sortPaths)
            line.append(" sort=").append(SORT).append(':').append(path.path());
        for (String nonce : settings.vectorIndexes)
            line.append(" vector_index=").append(nonce);
        if (!more.isEmpty())
            line.append(' ').append(more);
        return line.toString().equals("settings") ? null : line.toString();
    }

    private static void addSetting(StringBuilder line, String name, int value, int defaultValue)
    {
        if (value != defaultValue)
            line.append(' ').append(name).append('=').append(value);
    }

    private void add(String title, DocumentSettings settings, DocumentDescription document)
    {
        add(title, settingsLine(settings, ""), null, document);
    }

    private void add(String title, String settings, String json, DocumentDescription document)
    {
        documents.add(document);
        assertThat(titled.put(title, document)).as("title " + title).isNull();
        lines.add("");
        lines.add("== " + title);
        if (settings != null)
            lines.add(settings);
        if (json != null)
            lines.add("json " + json);
        lines.addAll(DescriptionPrinter.print(document));
    }
}
