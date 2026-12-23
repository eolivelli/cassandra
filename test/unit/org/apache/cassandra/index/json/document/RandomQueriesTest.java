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
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import javax.annotation.Nullable;

import com.google.common.base.Strings;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.CommitData;
import org.apache.cassandra.index.json.engine.DocumentDescription;
import org.apache.cassandra.index.json.engine.DocumentUpdate;
import org.apache.cassandra.index.json.engine.EngineSettings;
import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.FieldType;
import org.apache.cassandra.index.json.engine.InMemoryMergeExecutor;
import org.apache.cassandra.index.json.engine.LuceneShards;
import org.apache.cassandra.index.json.engine.MergeGuard;
import org.apache.cassandra.index.json.engine.MergeTask;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.engine.SearchCursor;
import org.apache.cassandra.index.json.engine.SearchRequest;
import org.apache.cassandra.index.json.engine.ShardEngine;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.matcher.JsonMatcher;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.index.json.model.InvalidJsonException;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.PathTree;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.query.IdConditions;
import org.apache.cassandra.index.json.query.IdType;
import org.apache.cassandra.index.json.query.InvalidExpressionException;
import org.apache.cassandra.index.json.query.QueryExpression;
import org.apache.cassandra.index.json.query.QueryExpressionParser;
import org.apache.cassandra.index.json.query.ReplicaExpression;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The query of a filter selects every document whose JSON the filter accepts. Random shards of documents and random
 * filters, each seed named by a failure; the filters are written as JSON and parsed as a replica parses them. Which
 * documents a filter accepts is said by two evaluators that must agree: one written for these tests and the matcher.
 */
public class RandomQueriesTest
{
    private static final Logger logger = LoggerFactory.getLogger(RandomQueriesTest.class);

    private static final int INDEXES = 2_000;
    private static final int LUCENE_SHARDS = 100;
    private static final int DOCUMENTS = 20;
    private static final int FILTERS = 30;
    private static final int MAX_NUMBER_LENGTH = 100;
    private static final int[] MAX_EXACT_BYTES = { 8, 16, 64, 1_024 };
    private static final String NONCE = Strings.repeat("ab", 16);
    private static final String VECTOR_PATH = "v";
    private static final String LONG_NAME = Strings.repeat("p", 70);
    /** Two paths whose hashes start with the same 63 bits, so that their numbers and dates have the same points. */
    private static final String COLLIDING = "k73b1442626a11fce";
    private static final String COLLIDING_TOO = "ke699ff3d783e0ae0";
    private static final CommitData COMMIT = new CommitData(Map.of(), Set.of());

    private static final String[] NAMES = { "a", "b", "c", "0", "1", "00", "a.b", "", "x", VECTOR_PATH, LONG_NAME,
                                            COLLIDING, COLLIDING_TOO };
    private static final String[] PATHS = { "a", "b", "c", "a.b", "a.0", "a.1", "a.00", "b.c", "a&.b", "0", "1.x",
                                            ".x", "a.0.b", "a.b.c", "c.a.b.0", "x", VECTOR_PATH, "v.0", LONG_NAME,
                                            "a." + LONG_NAME, COLLIDING, COLLIDING_TOO };
    private static final String[] DEDICATED = { "a", "b", "c", "a.b", "b.c", "x", "a.b.c", LONG_NAME, COLLIDING };
    private static final String[] NUMBERS = { "0", "-0", "5", "5.0", "-1", "0.1", "-0.1", "1e2", "1.5",
                                              "9007199254740992", "9007199254740993", "-9007199254740993",
                                              "9223372036854775807", "9223372036854775806", "9223372036854775808",
                                              "9223372036854775296", "-9223372036854775808", "1e19", "-1e19",
                                              "2.5e-3" };
    private static final String[] DATES = { "{\"$date\":0}", "{\"$date\":5}", "{\"$date\":-5}",
                                            "{\"$date\":9223372036854775807}", "{\"$date\":-9223372036854775808}" };
    private static final String[] OTHERS = { "true", "false", "null" };
    private static final String[] CONTAINERS = { "[]", "{}", "[1]", "[5,\"x\"]", "[null]", "[[1]]", "{\"x\":1}",
                                                 "[1,[null]]", "{\"x\":{\"y\":[{}]}}", "[\"x\",5]" };
    private static final String[] DOCUMENT_ONLY = { "1e400", "{\"$binary\":\"QQ==\"}", "{\"$date\":1.5}",
                                                    "{\"$uuid\":\"x\"}" };
    private static final String[] NOT_VALID = { "{", "[1]", "5", "{\"a\":1}x", "{\"a\":01}" };
    /** The keys of a text type, with some of 1,024 bytes or more, whose term is a hash. */
    private static final String[] TEXT_KEYS = { "k0", "k1", "k2", "k3", "kk", "\u20ac", Strings.repeat("k", 1_024),
                                                Strings.repeat("k", 1_025), Strings.repeat("k", 1_100) };
    private static final long[] NUMBER_KEYS = { 0, 1, -1, 5, 9007199254740993L, -9007199254740993L, Long.MAX_VALUE,
                                                Long.MAX_VALUE - 1, Long.MIN_VALUE };
    /** The literals of the numeric keys: some are not keys, and the last ones are rounded. */
    private static final String[] NUMBER_KEY_LITERALS = { "0", "1", "-1", "5", "5.5", "-0.5", "9007199254740993",
                                                          "-9007199254740993", "9223372036854775807",
                                                          "9223372036854775806", "-9223372036854775808",
                                                          "9007199254740992", "9223372036854775808", "1e19" };

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void testQueriesSelectEveryAcceptedDocument() throws Exception
    {
        Coverage coverage = new Coverage();
        for (int seed = 0; seed < INDEXES; seed++)
        {
            Random random = new Random(seed);
            Index index = Index.random(random);
            for (int i = 0; i < FILTERS; i++)
            {
                String text = index.filter(random, 3);
                Parsed parsed = Parsed.of(text, index.keyType);
                if (parsed == null)
                    continue;
                coverage.filters++;
                // one prepared query for the shards of the index, in any order
                QueryBuilder.PreparedQuery prepared = index.builder.prepare(parsed.filter, parsed.ids);
                List<Shard> shards = new ArrayList<>(index.shards);
                Collections.shuffle(shards, random);
                for (Shard shard : shards)
                {
                    QueryDescription query = prepared.bind(shard.queryPaths);
                    assertThat(query).as("seed %d: %s", seed, text)
                                     .isEqualTo(index.builder.prepare(parsed.filter, parsed.ids)
                                                             .bind(shard.queryPaths));
                    for (Row row : shard.rows)
                        check(seed, text, parsed, query, row, coverage);
                }
            }
        }
        coverage.check();
    }

    /**
     * The same documents in a Lucene shard give the same matches, for the queries that the engine supports yet: half of
     * the filters are drawn among those.
     */
    @Test
    public void testLuceneGivesTheSameMatches() throws Exception
    {
        int filters = 0;
        int compared = 0;
        for (int seed = 0; seed < LUCENE_SHARDS; seed++)
        {
            Random random = new Random(seed);
            Index index = Index.random(random);
            Shard shard = index.shards.get(0);
            try (ShardEngine engine = luceneShard(seed))
            {
                for (Row row : shard.rows)
                    engine.apply(List.of(DocumentUpdate.replace(row.document)));
                engine.refresh();
                try (ShardReader reader = engine.acquireReader())
                {
                    for (int i = 0; i < FILTERS; i++)
                    {
                        String text = random.nextBoolean() ? index.filter(random, 3) : index.supportedFilter(random);
                        Parsed parsed = Parsed.of(text, index.keyType);
                        if (parsed == null)
                            continue;
                        filters++;
                        QueryDescription query = index.builder.prepare(parsed.filter, parsed.ids)
                                                              .bind(shard.queryPaths);
                        Set<Bytes> expected = new TreeSet<>();
                        for (Row row : shard.rows)
                        {
                            if (DescriptionMatcher.matches(query, row.document))
                                expected.add(row.document.key().key());
                        }
                        Set<Bytes> found = search(reader, query);
                        if (found == null)
                        {
                            assertThat(WaitingForTheEngine.shapes(query)).as("seed %d: %s", seed, text).isNotEmpty();
                            continue;
                        }
                        assertThat(found).as("seed %d: %s", seed, text).isEqualTo(expected);
                        compared++;
                    }
                }
            }
        }
        logger.info("Compared the matches of {} of {} filters with Lucene", compared, filters);
        assertThat(compared).as("filters compared with Lucene, of %d", filters).isGreaterThan(filters * 2 / 5);
    }

    /**
     * The shapes of query that the Lucene engine does not support yet. When it does, this test fails: the shape is then
     * to be removed from the list, so that the test above compares it.
     */
    @Test
    public void testShapesWaitingForTheEngine() throws Exception
    {
        try (ShardEngine engine = luceneShard(-1))
        {
            DocumentBuilder builder = new DocumentBuilder(DocumentSettings.builder().build(),
                                                          DedicatedPaths.create(10, List.of()));
            engine.apply(List.of(DocumentUpdate.replace(document(builder, "k", 1, "{\"a\":[1,\"x\"],\"b\":true}"))));
            engine.refresh();
            try (ShardReader reader = engine.acquireReader())
            {
                for (Map.Entry<String, QueryDescription> shape : WaitingForTheEngine.EXAMPLES.entrySet())
                {
                    assertThat(WaitingForTheEngine.shapes(shape.getValue())).containsExactly(shape.getKey());
                    assertThat(search(reader, shape.getValue())).as(shape.getKey()).isNull();
                }
            }
        }
    }

    private static void check(int seed, String text, Parsed parsed, QueryDescription query, Row row, Coverage coverage)
    {
        boolean selected = DescriptionMatcher.matches(query, row.document);
        String description = "seed " + seed + ": " + text + " on " + row.description;
        switch (row.kind)
        {
            case TOMBSTONE:
                assertThat(selected).as(description).isFalse();
                return;
            case RECHECKED:
                assertThat(selected).as(description).isEqualTo(parsed.filter.kind() != Filter.Kind.NOTHING);
                return;
            default:
                break;
        }
        boolean accepted = FilterSemantics.accepts(parsed.filter, parsed.ids, row.root, row.key);
        boolean matched = new JsonMatcher(parsed.ids).matches(row.key, utf8(row.json), () -> false);
        assertThat(matched).as("the matcher, " + description).isEqualTo(accepted);
        if (accepted)
        {
            coverage.accepted++;
            assertThat(selected).as(description).isTrue();
        }
        else if (selected)
        {
            coverage.candidates++;
        }
        if (DescriptionMatcher.has(row.document, Fields.CUTS))
            coverage.cut++;
    }

    @Nullable
    private static Set<Bytes> search(ShardReader reader, QueryDescription query) throws IOException
    {
        Set<Bytes> keys = new TreeSet<>();
        try (SearchCursor cursor = reader.search(SearchRequest.builder(query, TokenIntervals.ALL, 1_000).build()))
        {
            while (cursor.next())
                keys.add(cursor.key());
        }
        catch (UnsupportedOperationException e)
        {
            return null;
        }
        return keys;
    }

    private ShardEngine luceneShard(int seed) throws IOException
    {
        InMemoryMergeExecutor merges = new InMemoryMergeExecutor(new MergeGuard()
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
        ShardEngine.Factory shards = new LuceneShards(new LuceneSettings(), directory -> {}, merges);
        return shards.create(folder.getRoot().toPath().resolve("shard" + seed), COMMIT, ShardRole.SERVING);
    }

    static DocumentDescription document(DocumentBuilder builder, String key, long token, String json)
    {
        return document(builder, utf8(key), token, json, false);
    }

    private static DocumentDescription document(DocumentBuilder builder,
                                                ByteBuffer key,
                                                long token,
                                                String json,
                                                boolean mustRecheck)
    {
        ByteBuffer bytes = utf8(json);
        return builder.document(DocumentBuilder.key(key, token), stamp(bytes), bytes, mustRecheck, PathIndexer.NONE);
    }

    private static DocumentStamp stamp(@Nullable ByteBuffer value)
    {
        return new DocumentStamp(DocumentVersion.of(1, Long.MAX_VALUE, 0, Long.MAX_VALUE, value), 0, false);
    }

    private static ByteBuffer utf8(String text)
    {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    private enum RowKind
    {
        /** A document that queries select as its JSON says. */
        INDEXED,
        /** Selected by every query that can select something. */
        RECHECKED,
        /** Never selected. */
        TOMBSTONE
    }

    private static final class Row
    {
        private final RowKind kind;
        private final ByteBuffer key;
        private final String description;
        private final String json;
        private final DocumentDescription document;
        /** {@code null} when the JSON is not valid. */
        @Nullable
        private final ObjectValue root;

        private Row(RowKind kind, ByteBuffer key, String json, DocumentDescription document)
        {
            this.kind = kind;
            this.key = key;
            String hex = ByteBufferUtil.bytesToHex(key);
            this.description = json + " with the key " + (hex.length() > 40 ? hex.substring(0, 40) + "..." : hex);
            this.json = json;
            this.document = document;
            this.root = parse(json);
        }

        @Nullable
        private static ObjectValue parse(String json)
        {
            try
            {
                return DocumentParser.parse(utf8(json), MAX_NUMBER_LENGTH, DocumentParser.UNLIMITED_VALUES).root();
            }
            catch (InvalidJsonException e)
            {
                return null;
            }
        }
    }

    /**
     * The documents of one shard, with the set of dedicated paths that a query reads.
     */
    private static final class Shard
    {
        private final DedicatedPaths queryPaths;
        private final List<Row> rows = new ArrayList<>();

        private Shard(DedicatedPaths queryPaths)
        {
            this.queryPaths = queryPaths;
        }
    }

    /**
     * Shards of one index, which have the same settings and declared paths but not the same dedicated paths, and the
     * values their documents and filters are made of.
     */
    private static final class Index
    {
        private static final int SHARDS = 3;

        private final QueryBuilder builder;
        private final AbstractType<?> keyType;
        private final String[] strings;
        private final List<String> keyLiterals = new ArrayList<>();
        private final List<Shard> shards = new ArrayList<>();

        private Index(QueryBuilder builder, AbstractType<?> keyType, int maxExactBytes)
        {
            this.builder = builder;
            this.keyType = keyType;
            String prefix = Strings.repeat("s", maxExactBytes - 1);
            this.strings = new String[]{ "\"\"", "\"x\"", "\"y\"", "\"xy\"", "\"\u20ac\"", quote(prefix),
                                         quote(prefix + 'a'), quote(prefix + "ab"), quote(prefix + 'b'),
                                         quote(prefix + '\u20ac'),
                                         "{\"$uuid\":\"01234567-89AB-cdef-0123-456789abcdef\"}",
                                         "\"01234567-89ab-cdef-0123-456789abcdef\"",
                                         "{\"$objectId\":\"0123456789abcdef01234567\"}" };
        }

        private static Index random(Random random)
        {
            boolean isSmall = random.nextBoolean();
            DocumentLimits limits = isSmall ? DocumentLimits.builder()
                                                            .maxIndexedValues(3 + random.nextInt(30))
                                                            .maxDepth(1 + random.nextInt(5))
                                                            .maxPathLength(1 + random.nextInt(12))
                                                            .maxArrayLength(10)
                                                            .maxParsedValues(40 + random.nextInt(100))
                                                            .maxDocumentBytes(1_000)
                                                            .build()
                                            : DocumentLimits.builder().build();
            int maxExactBytes = MAX_EXACT_BYTES[random.nextInt(MAX_EXACT_BYTES.length)];
            AbstractType<?> keyType = random.nextInt(3) == 0 ? LongType.instance : UTF8Type.instance;
            DocumentSettings.Builder settings = DocumentSettings.builder()
                                                                .limits(limits)
                                                                .maxExactBytes(maxExactBytes)
                                                                .idType(keyType);
            if (random.nextInt(4) == 0)
                settings.vectorPaths(PathTree.of(List.of(VECTOR_PATH)));
            List<String> declared = random.nextInt(3) == 0 ? someOf(random, DEDICATED) : List.of();
            List<SortPath> sortPaths = new ArrayList<>();
            for (String path : declared)
            {
                if (random.nextBoolean())
                    sortPaths.add(new SortPath(NONCE, path));
            }
            settings.sortPaths(sortPaths);
            DocumentSettings built = settings.build();

            Index index = new Index(new QueryBuilder(built), keyType, maxExactBytes);
            for (int i = 0; i < SHARDS; i++)
                index.shards.add(index.shard(random, built, declared, isSmall));
            return index;
        }

        private Shard shard(Random random, DocumentSettings settings, List<String> declared, boolean isSmall)
        {
            // the paths of a shard that was full and received the documents before a merge, and those after it
            DedicatedPaths before;
            DedicatedPaths after;
            if (random.nextBoolean())
            {
                before = after = DedicatedPaths.create(random.nextInt(6), declared);
            }
            else
            {
                before = DedicatedPaths.create(0, declared);
                List<DedicatedPath> paths = new ArrayList<>();
                for (String path : declared)
                    paths.add(new DedicatedPath(path, true, false));
                for (String path : someOf(random, DEDICATED))
                {
                    if (!declared.contains(path))
                        paths.add(new DedicatedPath(path, false, true));
                }
                after = DedicatedPaths.restore(0, paths);
            }

            Shard shard = new Shard(after);
            DocumentBuilder first = new DocumentBuilder(settings, before);
            DocumentBuilder second = new DocumentBuilder(settings, after);
            Set<ByteBuffer> keys = new HashSet<>();
            for (int i = 0; i < DOCUMENTS + 3; i++)
            {
                ByteBuffer key = key(random, keys, i);
                DocumentBuilder builder = i < DOCUMENTS / 2 ? first : second;
                if (i == DOCUMENTS)
                {
                    shard.rows.add(new Row(RowKind.RECHECKED, key, "rejected",
                                           builder.rejected(DocumentBuilder.key(key, i), stamp(null))));
                }
                else if (i == DOCUMENTS + 1)
                {
                    DocumentDescription placeholder = builder.placeholder(DocumentBuilder.key(key, i), null,
                                                                          PathIndexValues.NONE);
                    shard.rows.add(new Row(RowKind.RECHECKED, key, "placeholder", placeholder));
                }
                else if (i == DOCUMENTS + 2)
                {
                    shard.rows.add(new Row(RowKind.TOMBSTONE, key, "tombstone",
                                           builder.tombstone(DocumentBuilder.key(key, i), stamp(null))));
                }
                else
                {
                    String json = randomDocument(random, isSmall);
                    DocumentDescription document = RandomQueriesTest.document(builder, key, i, json,
                                                                              random.nextInt(20) == 0);
                    // not valid JSON is never rechecked: no filter accepts it
                    RowKind kind = DescriptionMatcher.has(document, Fields.RECHECK) ? RowKind.RECHECKED
                                                                                    : RowKind.INDEXED;
                    shard.rows.add(new Row(kind, key, json, document));
                }
            }
            return shard;
        }

        /**
         * A key not in {@code keys}, and its literal, which filters take among those of the other keys.
         */
        private ByteBuffer key(Random random, Set<ByteBuffer> keys, int i)
        {
            while (true)
            {
                ByteBuffer key;
                String literal;
                if (keyType == LongType.instance)
                {
                    long value = random.nextInt(4) == 0 ? random.nextInt(1_000)
                                                        : NUMBER_KEYS[random.nextInt(NUMBER_KEYS.length)];
                    key = LongType.instance.decompose(value);
                    literal = Long.toString(value);
                }
                else
                {
                    String text = TEXT_KEYS[random.nextInt(TEXT_KEYS.length)] + (random.nextBoolean() ? "" : i);
                    key = utf8(text);
                    literal = quote(text);
                }
                if (keys.add(key))
                {
                    keyLiterals.add(literal);
                    return key;
                }
            }
        }

        private String keyLiteral(Random random)
        {
            if (random.nextInt(4) == 0)
            {
                if (keyType == LongType.instance)
                    return NUMBER_KEY_LITERALS[random.nextInt(NUMBER_KEY_LITERALS.length)];
                return random.nextBoolean() ? "\"\""
                                            : quote(TEXT_KEYS[random.nextInt(TEXT_KEYS.length)] + random.nextInt(30));
            }
            return keyLiterals.get(random.nextInt(keyLiterals.size()));
        }

        private static List<String> someOf(Random random, String[] values)
        {
            List<String> chosen = new ArrayList<>();
            for (String value : values)
            {
                if (random.nextInt(3) == 0)
                    chosen.add(value);
            }
            return chosen;
        }

        private String randomDocument(Random random, boolean isSmall)
        {
            int kind = random.nextInt(40);
            if (kind == 0)
                return NOT_VALID[random.nextInt(NOT_VALID.length)];
            if (kind == 1 && isSmall)
                return "{\"a\":\"" + Strings.repeat("x", 1_000) + "\"}";
            return object(random, 3);
        }

        private String object(Random random, int depth)
        {
            StringBuilder json = new StringBuilder("{");
            int members = random.nextInt(5);
            for (int i = 0; i < members; i++)
            {
                if (i > 0)
                    json.append(',');
                json.append(quote(NAMES[random.nextInt(NAMES.length)])).append(':').append(value(random, depth, true));
            }
            return json.append('}').toString();
        }

        private String value(Random random, int depth, boolean isDocument)
        {
            int kind = random.nextInt(depth > 0 ? 9 : 6);
            switch (kind)
            {
                case 0:
                    return NUMBERS[random.nextInt(NUMBERS.length)];
                case 1:
                    return strings[random.nextInt(strings.length)];
                case 2:
                    return DATES[random.nextInt(DATES.length)];
                case 3:
                    return OTHERS[random.nextInt(OTHERS.length)];
                case 4:
                    return isDocument ? DOCUMENT_ONLY[random.nextInt(DOCUMENT_ONLY.length)]
                                      : NUMBERS[random.nextInt(NUMBERS.length)];
                case 5:
                    return CONTAINERS[random.nextInt(CONTAINERS.length)];
                case 6:
                case 7:
                {
                    StringBuilder json = new StringBuilder("[");
                    int elements = random.nextInt(4);
                    for (int i = 0; i < elements; i++)
                    {
                        if (i > 0)
                            json.append(',');
                        json.append(value(random, depth - 1, isDocument));
                    }
                    return json.append(']').toString();
                }
                default:
                    return isDocument ? object(random, depth - 1) : "{\"x\":" + value(random, depth - 1, false) + '}';
            }
        }

        private String literal(Random random)
        {
            return value(random, 1, false);
        }

        private String ordered(Random random)
        {
            switch (random.nextInt(4))
            {
                case 0:
                    return NUMBERS[random.nextInt(NUMBERS.length)];
                case 1:
                    return strings[random.nextInt(strings.length)];
                case 2:
                    return DATES[random.nextInt(DATES.length)];
                default:
                    return random.nextBoolean() ? "true" : "false";
            }
        }

        private String list(Random random)
        {
            StringBuilder json = new StringBuilder("[");
            int values = 1 + random.nextInt(4);
            for (int i = 0; i < values; i++)
            {
                if (i > 0)
                    json.append(',');
                json.append(literal(random));
            }
            return json.append(']').toString();
        }

        private String filter(Random random, int depth)
        {
            int kind = random.nextInt(depth > 0 ? 8 : 5);
            if (kind < 5)
                return '{' + condition(random) + '}';
            if (kind == 5)
                return "{\"$not\":" + filter(random, depth - 1) + '}';
            StringBuilder json = new StringBuilder(kind == 6 ? "{\"$and\":[" : "{\"$or\":[");
            int members = 2 + random.nextInt(2);
            for (int i = 0; i < members; i++)
            {
                if (i > 0)
                    json.append(',');
                json.append(filter(random, depth - 1));
            }
            return json.append("]}").toString();
        }

        private String condition(Random random)
        {
            if (random.nextInt(10) == 0)
                return idCondition(random);
            String path = quote(PATHS[random.nextInt(PATHS.length)]);
            switch (random.nextInt(13))
            {
                case 0:
                    return path + ':' + literal(random);
                case 1:
                    return path + ":{\"$eq\":" + literal(random) + '}';
                case 2:
                    return path + ":{\"$ne\":" + literal(random) + '}';
                case 3:
                case 4:
                {
                    String[] operators = { "$gt", "$gte", "$lt", "$lte" };
                    return path + ":{\"" + operators[random.nextInt(4)] + "\":" + ordered(random) + '}';
                }
                case 5:
                    return path + ":{\"$in\":" + list(random) + '}';
                case 6:
                    return path + ":{\"$nin\":" + list(random) + '}';
                case 7:
                    return path + ":{\"$all\":" + list(random) + '}';
                case 8:
                    return path + ":{\"$exists\":" + random.nextBoolean() + '}';
                case 9:
                    return path + ":{\"$size\":" + (random.nextInt(10) == 0 ? "3000000000" : random.nextInt(4)) + '}';
                case 10:
                    // strings around the cap, whose terms other strings have too
                {
                    String string = strings[random.nextInt(strings.length)];
                    return path + (random.nextBoolean() ? ":{\"$ne\":" + string + '}' : ":{\"$nin\":[" + string + "]}");
                }
                default:
                    return path + ':' + ordered(random);
            }
        }

        private String idCondition(Random random)
        {
            String[] operators = { "$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$in", "$nin" };
            String operator = operators[random.nextInt(operators.length)];
            if (!operator.equals("$in") && !operator.equals("$nin"))
                return "\"_id\":{\"" + operator + "\":" + keyLiteral(random) + '}';
            StringBuilder list = new StringBuilder("[");
            int values = 1 + random.nextInt(3);
            for (int i = 0; i < values; i++)
                list.append(i > 0 ? "," : "").append(keyLiteral(random));
            return "\"_id\":{\"" + operator + "\":" + list + "]}";
        }

        /**
         * A filter whose query the Lucene engine supports today: on the keys, or with a query without documents.
         */
        private String supportedFilter(Random random)
        {
            switch (random.nextInt(6))
            {
                case 0:
                    return "{}";
                case 1:
                    return "{\"_id\":" + keyLiteral(random) + '}';
                case 2:
                    return "{\"$or\":[{\"_id\":" + keyLiteral(random) + "},{\"_id\":" + keyLiteral(random) + "}]}";
                case 3:
                    return "{\"$and\":[{\"_id\":" + keyLiteral(random) + "},{\"a\":{\"$size\":3000000000}}]}";
                case 4:
                    return "{\"$or\":[{\"_id\":" + keyLiteral(random) + "},{\"a\":{\"$gt\":{\"$date\":"
                           + Long.MAX_VALUE + "}}}]}";
                default:
                    return "{\"_id\":{\"$in\":[" + keyLiteral(random) + "]}}";
            }
        }
    }

    private static final class Parsed
    {
        private final Filter filter;
        private final IdConditions ids;

        private Parsed(Filter filter, IdConditions ids)
        {
            this.filter = filter;
            this.ids = ids;
        }

        /**
         * @return {@code null} when the filter is not valid, such as a literal of {@code _id} of another type
         */
        @Nullable
        private static Parsed of(String text, AbstractType<?> keyType)
        {
            try
            {
                ByteBuffer encoded = ReplicaExpression.encode(NONCE, List.of(), utf8("{\"filter\":" + text + '}'));
                QueryExpression expression = QueryExpressionParser.parseReplica(ReplicaExpression.decode(encoded),
                                                                                MAX_NUMBER_LENGTH);
                IdConditions ids = new IdConditions(expression, new IdType(keyType, MAX_NUMBER_LENGTH));
                return new Parsed(expression.filter(), ids);
            }
            catch (InvalidExpressionException e)
            {
                return null;
            }
        }
    }

    private static final class Coverage
    {
        private int filters;
        private int accepted;
        private int candidates;
        private int cut;

        private void check()
        {
            assertThat(filters).isGreaterThan(INDEXES * FILTERS * 9 / 10);
            assertThat(accepted).isGreaterThan(filters);
            assertThat(candidates).isGreaterThan(filters / 10);
            assertThat(cut).isGreaterThan(filters);
        }
    }

    private static String quote(String text)
    {
        return '"' + text + '"';
    }

    /**
     * What the Lucene engine throws {@link UnsupportedOperationException} for, until the translation of every query.
     */
    static final class WaitingForTheEngine
    {
        private static final FieldDescription STRINGS = FieldDescription.of("s:a", FieldType.KEYWORD);
        private static final FieldDescription NUMBERS = FieldDescription.of("d:a", FieldType.DOUBLE);
        private static final FieldDescription LENGTHS = FieldDescription.of("n:a", FieldType.INT);

        static final Map<String, QueryDescription> EXAMPLES = new TreeMap<>(Map.of(
        "terms of several values", QueryDescription.terms(Fields.EXISTS, List.of(Bytes.wrap((byte) 'a'),
                                                                                    Bytes.wrap((byte) 'b'))),
        "range of terms", QueryDescription.termRange(STRINGS, Bytes.wrap((byte) 'a'), true, null, false),
        "values of points", QueryDescription.longs(LENGTHS, List.of(2L)),
        "range of points", QueryDescription.longRange(LENGTHS, 0, 5),
        "doubles", QueryDescription.doubles(NUMBERS, List.of(1.0)),
        "range of doubles", QueryDescription.doubleRange(NUMBERS, 0, 5),
        "range of byte points", QueryDescription.pointRange(Fields.CATCH_ALL_POINTS, Bytes.wrap(new byte[16]),
                                                            Bytes.wrap(new byte[16])),
        "exclusion", QueryDescription.andNot(QueryDescription.marked(Fields.DOCUMENT),
                                             QueryDescription.marked(Fields.RECHECK))));

        private WaitingForTheEngine()
        {
        }

        /**
         * @return the shapes of the query that wait for the engine
         */
        static Set<String> shapes(QueryDescription query)
        {
            Set<String> shapes = new HashSet<>();
            query.accept(new QueryDescription.Visitor<Void, RuntimeException>()
            {
                @Override
                public Void visitEveryDocument()
                {
                    return null;
                }

                @Override
                public Void visitNoDocument()
                {
                    return null;
                }

                @Override
                public Void visitTerms(QueryDescription.Terms query)
                {
                    if (query.values().size() > 1)
                        shapes.add("terms of several values");
                    return null;
                }

                @Override
                public Void visitTermRange(QueryDescription.TermRange query)
                {
                    shapes.add("range of terms");
                    return null;
                }

                @Override
                public Void visitLongs(QueryDescription.Longs query)
                {
                    if (query.field().type() != FieldType.INDEXED_LONG_VALUE)
                        shapes.add("values of points");
                    return null;
                }

                @Override
                public Void visitLongRange(QueryDescription.LongRange query)
                {
                    if (query.field().type() != FieldType.INDEXED_LONG_VALUE)
                        shapes.add("range of points");
                    return null;
                }

                @Override
                public Void visitDoubles(QueryDescription.Doubles query)
                {
                    shapes.add("doubles");
                    return null;
                }

                @Override
                public Void visitDoubleRange(QueryDescription.DoubleRange query)
                {
                    shapes.add("range of doubles");
                    return null;
                }

                @Override
                public Void visitPointRange(QueryDescription.PointRange query)
                {
                    shapes.add("range of byte points");
                    return null;
                }

                @Override
                public Void visitAnd(QueryDescription.And query)
                {
                    for (QueryDescription member : query.members())
                        member.accept(this);
                    return null;
                }

                @Override
                public Void visitOr(QueryDescription.Or query)
                {
                    for (QueryDescription member : query.members())
                        member.accept(this);
                    return null;
                }

                @Override
                public Void visitAndNot(QueryDescription.AndNot query)
                {
                    shapes.add("exclusion");
                    query.included().accept(this);
                    query.excluded().accept(this);
                    return null;
                }
            });
            return shapes;
        }
    }

    private static final class LuceneSettings implements EngineSettings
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
}
