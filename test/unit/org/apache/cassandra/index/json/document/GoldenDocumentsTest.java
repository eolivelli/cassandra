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
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Date;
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
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.TimestampType;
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
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Compares documents of every kind with the fields and the bytes in a file, which are the format of the index. The file
 * is changed by hand only: a failure shows what differs, and a difference is a change of the format.
 */
public class GoldenDocumentsTest
{
    private static final Path FILE = Paths.get("test/data/json-index/documents-1.0.txt");

    private static final String ANALYZER = "000102030405060708090a0b0c0d0e0f";
    private static final String VECTOR = "101112131415161718191a1b1c1d1e1f";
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

    private static final CommitData COMMIT = new CommitData(Map.of(), Set.of());

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private final List<String> lines = new ArrayList<>();
    private final List<DocumentDescription> documents = new ArrayList<>();

    @Test
    public void testDocuments() throws Exception
    {
        describeAll();
        assertThat(lines).isEqualTo(golden());
    }

    /**
     * All of them in one shard, where a field has the same type in every document.
     */
    @Test
    public void testLuceneAcceptsTheDocuments() throws Exception
    {
        describeAll();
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
    }

    private void describeAll()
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

        id("text key of 65 bytes", UTF8Type.instance, Strings.repeat("k", 65), "{\"_id\":0}");
        id("bigint key", LongType.instance, -9007199254740993L, "{}");
        id("float key", FloatType.instance, 0.1f, "{}");
        id("double key that is not a number", DoubleType.instance, Double.NaN, "{}");
        id("boolean key", BooleanType.instance, true, "{}");
        id("timestamp key, text too large", TimestampType.instance, new Date(-5), "{\"a\":123456}");
        id("uuid key", UUIDType.instance, new UUID(1, 2), "{}");
        id("text key, not valid", UTF8Type.instance, "k", "{");
        id("text key that is not well-formed UTF-8", UTF8Type.instance, ByteBufferUtil.hexToBytes("61c080"), "{}");
        id("ascii key", AsciiType.instance, "k", "{}");
        id("varint key of 2^63", IntegerType.instance, BigInteger.TWO.pow(63), "{}");
        id("decimal key", DecimalType.instance, new BigDecimal("5.00"), "{}");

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
        document("declared path", DocumentSettings.builder().limits(indexedValues(2)).build(),
                 DedicatedPaths.create(200, List.of("z.y")), "declared=z.y", "{\"a\":1,\"z\":{\"x\":1,\"y\":2}}");
        document("restored paths, one marked both", plain,
                 DedicatedPaths.restore(1, List.of(new DedicatedPath("a", false, true))), "max_paths=1 both=a",
                 "{\"a\":[1],\"b\":2}");
        document("cut below a sort path only", sorted("a").limits(indexedValues(1)).build(), 200,
                 "{\"b\":0,\"a\":[1,2]}");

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
        add("placeholder without a version", all, builder.placeholder(KEY, null, PathIndexValues.builder().noVector(VECTOR)
                                                                                           .build()));
        add("placeholder that keeps the version and the vector", all,
            builder.placeholder(KEY, stamp(ByteBufferUtil.bytes("{}"), false).version, vector));
        add("placeholder during a backfill", all, builder.placeholder(KEY, null, PathIndexValues.NONE));
        add("key of 1,025 bytes", all, builder.tombstone(DocumentBuilder.key(ByteBuffer.allocate(1025), 0),
                                                    DELETION));
    }

    /** The lines of the file but the comments. */
    private static List<String> golden() throws Exception
    {
        List<String> golden = new ArrayList<>();
        for (String line : Files.readAllLines(FILE, StandardCharsets.UTF_8))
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
            builder.document(KEY, stamp(bytes, isMarked), bytes, isMarked, document -> values));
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
        DocumentSettings settings = DocumentSettings.builder()
                                                    .idType(type)
                                                    .limits(DocumentLimits.builder().maxDocumentBytes(10).build())
                                                    .maxExactBytes(64)
                                                    .sortKeyBytes(16)
                                                    .build();
        ByteBuffer bytes = ByteBufferUtil.bytes(json);
        add(title, settingsLine(settings, "id=" + type.asCQL3Type()), json,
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
        lines.add("");
        lines.add("== " + title);
        if (settings != null)
            lines.add(settings);
        if (json != null)
            lines.add("json " + json);
        lines.addAll(DescriptionPrinter.print(document));
    }
}
