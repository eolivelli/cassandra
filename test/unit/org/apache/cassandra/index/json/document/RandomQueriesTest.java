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
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.google.common.base.Strings;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.CommitData;
import org.apache.cassandra.index.json.engine.DocumentDescription;
import org.apache.cassandra.index.json.engine.DocumentUpdate;
import org.apache.cassandra.index.json.engine.EngineSettings;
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
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.IndexedPaths;
import org.apache.cassandra.index.json.model.InvalidJsonException;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.PathTree;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.query.IdConditions;
import org.apache.cassandra.index.json.query.IdFormat;
import org.apache.cassandra.index.json.query.IdType;
import org.apache.cassandra.index.json.query.InvalidExpressionException;
import org.apache.cassandra.index.json.query.Operator;
import org.apache.cassandra.index.json.query.QueryExpression;
import org.apache.cassandra.index.json.query.QueryExpressionParser;
import org.apache.cassandra.index.json.query.ReplicaExpression;
import org.apache.cassandra.index.json.query.TextIndexes;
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
    private static final int INDEXES_WITH_LISTS = 1_000;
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
    /** Those of {@link #PATHS} that a document index accepts, and the parent of a vector. */
    private static final String[] VALUE_PATHS = { "a", "b", "c", "a.b", "b.c", "a&.b", ".x", "x", LONG_NAME };
    private static final String[] NUMBERS = { "0", "-0", "5", "5.0", "-1", "0.1", "-0.1", "1e2", "1.5",
                                              "9007199254740992", "9007199254740993", "-9007199254740993",
                                              "9223372036854775807", "9223372036854775806", "9223372036854775808",
                                              "9223372036854775296", "-9223372036854775808", "1e19", "-1e19",
                                              "2.5e-3" };
    private static final String[] DATES = { "{\"$date\":0}", "{\"$date\":5}", "{\"$date\":-5}",
                                            "{\"$date\":9223372036854775807}", "{\"$date\":-9223372036854775808}" };
    private static final String[] RANGES = { "$gt", "$gte", "$lt", "$lte" };
    private static final String[] OTHERS = { "true", "false", "null" };
    private static final String[] CONTAINERS = { "[]", "{}", "[1]", "[5,\"x\"]", "[null]", "[[1]]", "{\"x\":1}",
                                                 "[1,[null]]", "{\"x\":{\"y\":[{}]}}", "[\"x\",5]" };
    private static final String[] DOCUMENT_ONLY = { "1e400", "{\"$binary\":\"QQ==\"}", "{\"$date\":1.5}",
                                                    "{\"$uuid\":\"x\"}" };
    private static final String[] NOT_VALID = { "{", "[1]", "5", "{\"a\":1}x", "{\"a\":01}" };
    /** The keys of a text type, with some of 1,024 bytes or more, whose term is a hash. */
    private static final String[] TEXT_KEYS = { "k0", "k1", "k2", "k3", "kk", "\u20ac", Strings.repeat("k", 1_024),
                                                Strings.repeat("k", 1_025), Strings.repeat("k", 1_100) };
    private static final TupleType DATA_API_KEY = new TupleType(List.of(ByteType.instance, UTF8Type.instance));
    private static final String[] DATA_API_DATES = { "0", "5", "-5", "9223372036854775807", "not a date" };
    private static final AbstractType<?>[] KEY_TYPES = { LongType.instance, UTF8Type.instance, DATA_API_KEY };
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
        checkRandomQueries(INDEXES, false, coverage);
        coverage.check();
    }

    /**
     * An index with a list of indexed or of excluded paths answers as one of the documents without the other values.
     */
    @Test
    public void testQueriesOfProjectedDocuments() throws Exception
    {
        Coverage coverage = new Coverage();
        checkRandomQueries(INDEXES_WITH_LISTS, true, coverage);
        logger.info("{} filters accepted {} documents, with {} candidates; {} filters refused", coverage.filters,
                    coverage.accepted, coverage.candidates, coverage.refused);
        assertThat(coverage.filters).isGreaterThan(INDEXES_WITH_LISTS * FILTERS / 4);
        assertThat(coverage.refused).isGreaterThan(INDEXES_WITH_LISTS * FILTERS / 10);
        assertThat(coverage.accepted).isGreaterThan(coverage.filters);
        assertThat(coverage.candidates).isGreaterThan(coverage.filters / 10);
        assertThat(coverage.projected).isGreaterThan(INDEXES_WITH_LISTS);
        assertThat(coverage.members).isGreaterThan(20);
    }

    private static void checkRandomQueries(int indexes, boolean hasLists, Coverage coverage)
    {
        for (int seed = 0; seed < indexes; seed++)
        {
            Random random = new Random(seed);
            Index index = Index.random(random, hasLists);
            coverage.projected += index.projectedDocuments();
            for (int i = 0; i < FILTERS; i++)
            {
                String text = index.filter(random, 3);
                Parsed parsed = Parsed.of(text, index);
                if (parsed == null)
                {
                    coverage.refused++;
                    continue;
                }
                coverage.filters++;
                assertThat(index.projection.hasPathsOf(parsed.filter)).as("seed %d: %s", seed, text).isTrue();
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
                    QueryDescription undecided = prepared.bindUndecided(shard.queryPaths);
                    QueryDescription forMatcher = prepared.bindForMatcher(shard.queryPaths);
                    for (Row row : shard.rows)
                    {
                        check(seed, text, parsed, query, row, index.valuePaths, coverage);
                        checkUndecided(seed, text, parsed, query, undecided, row, index.maxExactBytes,
                                       index.valuePaths, coverage);
                        assertThat(DescriptionMatcher.matches(forMatcher, row.document))
                        .as("seed %d: %s on %s", seed, text, row.description)
                        .isEqualTo(DescriptionMatcher.matches(query, row.document));
                    }
                }
            }
        }
    }

    /**
     * The same documents in a Lucene shard give the same matches.
     */
    @Test
    public void testLuceneGivesTheSameMatches() throws Exception
    {
        int compared = 0;
        for (int seed = 0; seed < LUCENE_SHARDS; seed++)
        {
            Random random = new Random(seed);
            Index index = Index.random(random, false);
            Shard shard = index.shards.get(0);
            try (ShardEngine engine = luceneShard(folder.getRoot().toPath().resolve("shard" + seed)))
            {
                for (Row row : shard.rows)
                    engine.apply(List.of(DocumentUpdate.replace(row.document)));
                engine.refresh();
                try (ShardReader reader = engine.acquireReader())
                {
                    for (int i = 0; i < FILTERS; i++)
                    {
                        String text = index.filter(random, 3);
                        Parsed parsed = Parsed.of(text, index);
                        if (parsed == null)
                            continue;
                        QueryBuilder.PreparedQuery prepared = index.builder.prepare(parsed.filter, parsed.ids);
                        for (QueryDescription query : List.of(prepared.bind(shard.queryPaths),
                                                              prepared.bindUndecided(shard.queryPaths)))
                        {
                            Set<Bytes> expected = new TreeSet<>();
                            for (Row row : shard.rows)
                            {
                                if (DescriptionMatcher.matches(query, row.document))
                                    expected.add(row.document.key().key());
                            }
                            assertThat(search(reader, query)).as("seed %d: %s", seed, text).isEqualTo(expected);
                        }
                        Set<Bytes> candidates = searchForMatcher(reader, prepared.bindForMatcher(shard.queryPaths));
                        assertThat(candidates).as("seed %d: %s", seed, text)
                                              .containsAll(search(reader, prepared.bind(shard.queryPaths)));
                        compared++;
                    }
                }
            }
        }
        logger.info("Compared the matches of {} filters with Lucene", compared);
        // the filters a replica refuses are not compared
        assertThat(compared).as("filters compared with Lucene").isGreaterThan(LUCENE_SHARDS * FILTERS * 9 / 10);
    }

    /** Whether the filter is only a {@code $hasValue} with a number, at a value path. */
    private static boolean hasNumberOfMember(Filter filter, List<String> valuePaths)
    {
        if (!(filter instanceof Filter.Condition))
            return false;
        Filter.Condition condition = (Filter.Condition) filter;
        return condition.operator() == Operator.HAS_VALUE && valuePaths.contains(condition.path())
               && condition.literals().get(0).kind() == JsonValue.Kind.NUMBER;
    }

    private static void check(int seed, String text, Parsed parsed, QueryDescription query, Row row,
                              List<String> valuePaths, Coverage coverage)
    {
        boolean selected = DescriptionMatcher.matches(query, row.document);
        String description = "seed " + seed + ": " + text + " on " + row.description;
        if (selected)
        {
            // a sort looks at each match in one way or the other
            assertThat(DescriptionMatcher.matches(QueryBuilder.UNSORTED_DOCUMENTS, row.document)
                       != DescriptionMatcher.matches(QueryBuilder.SORTABLE_DOCUMENTS, row.document))
            .as(description).isTrue();
            assertThat(DescriptionMatcher.matches(QueryBuilder.DOCUMENTS_WITHOUT_ID, row.document)
                       != DescriptionMatcher.matches(QueryBuilder.DOCUMENTS_WITH_ID, row.document))
            .as(description).isTrue();
        }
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
            if (hasNumberOfMember(parsed.filter, valuePaths))
                coverage.members++;
            assertThat(selected).as(description).isTrue();
        }
        else if (selected)
        {
            coverage.candidates++;
        }
        if (DescriptionMatcher.has(row.document, Fields.CUTS))
            coverage.cut++;
    }

    /** The undecided documents are candidates, and the others are accepted. */
    private static void checkUndecided(int seed, String text, Parsed parsed, QueryDescription query,
                                       QueryDescription undecided, Row row, int maxExactBytes,
                                       List<String> valuePaths, Coverage coverage)
    {
        String description = "seed " + seed + ": " + text + " on " + row.description;
        boolean isCandidate = DescriptionMatcher.matches(query, row.document);
        boolean isUndecided = DescriptionMatcher.matches(undecided, row.document);
        if (!isCandidate || row.kind == RowKind.RECHECKED)
        {
            assertThat(isUndecided).as(description).isEqualTo(isCandidate);
            return;
        }
        if (isUndecided)
        {
            if (DescriptionMatcher.has(row.document, Fields.CUTS))
            {
                coverage.undecided++;
                return;
            }
            assertThat(FilterSemantics.hasLongString(parsed.filter, parsed.ids, row.root, row.key, maxExactBytes,
                                                     valuePaths))
            .as(description).isTrue();
            coverage.undecidedStrings++;
        }
        else
        {
            assertThat(FilterSemantics.accepts(parsed.filter, parsed.ids, row.root, row.key)).as(description).isTrue();
        }
    }

    static Set<Bytes> search(ShardReader reader, QueryDescription query) throws IOException
    {
        return search(reader, SearchRequest.builder(query, TokenIntervals.ALL, 1_000).build());
    }

    private static Set<Bytes> searchForMatcher(ShardReader reader, QueryDescription query) throws IOException
    {
        return search(reader, SearchRequest.builder(query, TokenIntervals.ALL, 1_000).mayLeaveMembersOut().build());
    }

    private static Set<Bytes> search(ShardReader reader, SearchRequest request) throws IOException
    {
        Set<Bytes> keys = new TreeSet<>();
        try (SearchCursor cursor = reader.search(request))
        {
            while (cursor.next())
                keys.add(cursor.key());
        }
        return keys;
    }

    static ShardEngine luceneShard(Path directory) throws IOException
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
        ShardEngine.Factory shards = new LuceneShards(new LuceneSettings(), path -> {}, merges);
        return shards.create(directory, COMMIT, ShardRole.SERVING);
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

        private Row(RowKind kind, ByteBuffer key, String json, DocumentDescription document, Projection projection)
        {
            this.kind = kind;
            this.key = key;
            String hex = ByteBufferUtil.bytesToHex(key);
            this.description = json + " with the key " + (hex.length() > 40 ? hex.substring(0, 40) + "..." : hex);
            this.json = json;
            this.document = document;
            ObjectValue whole = parse(json);
            this.root = whole == null ? null : parse(projection.of(json));
        }

        @Nullable
        private static ObjectValue parse(String json)
        {
            try
            {
                return DocumentParser.parse(utf8(json), MAX_NUMBER_LENGTH, DocumentParser.UNLIMITED_VALUES,
                                            IndexedPaths.EVERYTHING).root();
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

    private static IdFormat format(AbstractType<?> keyType)
    {
        return keyType == DATA_API_KEY ? IdFormat.DATA_API : IdFormat.CQL;
    }

    /**
     * Shards of one index, which have the same settings and declared paths but not the same dedicated paths, and the
     * values their documents and filters are made of.
     */
    private static final class Index
    {
        private static final int SHARDS = 3;

        private final QueryBuilder builder;
        private final Projection projection;
        private final AbstractType<?> keyType;
        private final int maxExactBytes;
        private final List<String> valuePaths;
        private final String[] strings;
        private final List<String> keyLiterals = new ArrayList<>();
        private final List<Shard> shards = new ArrayList<>();

        private Index(QueryBuilder builder,
                      Projection projection,
                      AbstractType<?> keyType,
                      int maxExactBytes,
                      List<String> valuePaths)
        {
            this.valuePaths = valuePaths;
            this.builder = builder;
            this.projection = projection;
            this.keyType = keyType;
            this.maxExactBytes = maxExactBytes;
            String prefix = Strings.repeat("s", maxExactBytes - 1);
            this.strings = new String[]{ "\"\"", "\"x\"", "\"y\"", "\"xy\"", "\"\u20ac\"", quote(prefix),
                                         quote(prefix + 'a'), quote(prefix + "ab"), quote(prefix + 'b'),
                                         quote(prefix + '\u20ac'),
                                         "{\"$uuid\":\"01234567-89AB-cdef-0123-456789abcdef\"}",
                                         "\"01234567-89ab-cdef-0123-456789abcdef\"",
                                         "{\"$objectId\":\"0123456789abcdef01234567\"}" };
        }

        private int projectedDocuments()
        {
            int projected = 0;
            for (Shard shard : shards)
            {
                for (Row row : shard.rows)
                {
                    if (row.root != null && !projection.of(row.json).equals(Projection.NONE.of(row.json)))
                        projected++;
                }
            }
            return projected;
        }

        private static Index random(Random random, boolean hasLists)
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
            AbstractType<?> keyType = KEY_TYPES[random.nextInt(KEY_TYPES.length)];
            DocumentSettings.Builder settings = DocumentSettings.builder()
                                                                .limits(limits)
                                                                .maxExactBytes(maxExactBytes)
                                                                .idType(keyType)
                                                                .idFormat(format(keyType));
            if (random.nextInt(4) == 0)
                settings.vectorPaths(PathTree.of(List.of(VECTOR_PATH)));
            Projection projection = hasLists ? Projection.random(random) : Projection.NONE;
            settings.indexedPaths(projection.indexedPaths());
            List<String> declared = random.nextInt(3) == 0 ? someOf(random, DEDICATED) : List.of();
            declared = declared.stream().filter(projection::hasPath).collect(Collectors.toList());
            List<SortPath> sortPaths = new ArrayList<>();
            for (String path : declared)
            {
                if (random.nextBoolean())
                    sortPaths.add(new SortPath(NONCE, path));
            }
            settings.sortPaths(sortPaths);
            List<String> valuePaths = random.nextBoolean() ? someOf(random, VALUE_PATHS) : List.of();
            valuePaths = valuePaths.stream().filter(projection::hasPath).collect(Collectors.toList());
            settings.valuePaths(valuePaths);
            DocumentSettings built = settings.build();

            Index index = new Index(new QueryBuilder(built), projection, keyType, maxExactBytes, valuePaths);
            projection.checkPaths();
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
                                           builder.rejected(DocumentBuilder.key(key, i), stamp(null)),
                                           projection));
                }
                else if (i == DOCUMENTS + 1)
                {
                    DocumentDescription placeholder = builder.placeholder(DocumentBuilder.key(key, i), null, false,
                                                                          PathIndexValues.NONE);
                    shard.rows.add(new Row(RowKind.RECHECKED, key, "placeholder", placeholder, projection));
                }
                else if (i == DOCUMENTS + 2)
                {
                    shard.rows.add(new Row(RowKind.TOMBSTONE, key, "tombstone",
                                           builder.tombstone(DocumentBuilder.key(key, i), stamp(null)),
                                           projection));
                }
                else
                {
                    String json = randomDocument(random, isSmall);
                    DocumentDescription document = RandomQueriesTest.document(builder, key, i, json,
                                                                              random.nextInt(20) == 0);
                    // not valid JSON is never rechecked: no filter accepts it
                    RowKind kind = DescriptionMatcher.has(document, Fields.RECHECK) ? RowKind.RECHECKED
                                                                                    : RowKind.INDEXED;
                    shard.rows.add(new Row(kind, key, json, document, projection));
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
                else if (keyType == DATA_API_KEY)
                {
                    int type = 1 + random.nextInt(6);
                    String text = dataApiText(random, type) + (type != 1 || random.nextBoolean() ? "" : i);
                    // enough keys for the numbers of the rows
                    if (keys.size() > 20)
                        text += type == 2 ? "e" + i : i;
                    key = TupleType.buildValue(ByteType.instance.decompose((byte) type), utf8(text));
                    literal = dataApiLiteral(type, text);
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

        /** Of a type of the Data API, or of the code 6 that it does not have. */
        private static String dataApiText(Random random, int type)
        {
            String[] texts = type == 1 ? TEXT_KEYS
                                       : type == 2 ? NUMBERS
                                                   : type == 3 ? new String[]{ "true", "false", "maybe" }
                                                               : DATA_API_DATES;
            return texts[random.nextInt(texts.length)];
        }

        private static String dataApiLiteral(int type, String text)
        {
            return "\"(" + type + ", '" + text + "')\"";
        }

        private String keyLiteral(Random random)
        {
            if (random.nextInt(4) == 0)
            {
                if (keyType == LongType.instance)
                    return NUMBER_KEY_LITERALS[random.nextInt(NUMBER_KEY_LITERALS.length)];
                if (keyType == DATA_API_KEY)
                {
                    int type = 1 + random.nextInt(5);
                    return dataApiLiteral(type, dataApiText(random, type));
                }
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
            return ordered(random, random.nextInt(4));
        }

        private String ordered(Random random, int type)
        {
            switch (type)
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
            switch (random.nextInt(20))
            {
                case 0:
                    return path + ':' + literal(random);
                case 1:
                    return path + ":{\"$eq\":" + literal(random) + '}';
                case 2:
                    return path + ":{\"$ne\":" + literal(random) + '}';
                case 3:
                case 4:
                    return path + ":{\"" + RANGES[random.nextInt(4)] + "\":" + ordered(random) + '}';
                case 13:
                case 14:
                {
                    // two bounds on one path, three times out of four of one type
                    int type = random.nextInt(4);
                    int other = random.nextInt(4) == 0 ? random.nextInt(4) : type;
                    String first = "{\"" + RANGES[random.nextInt(4)] + "\":" + ordered(random, type);
                    String second = '"' + RANGES[random.nextInt(4)] + "\":" + ordered(random, other) + '}';
                    // a name twice in one operand is an error
                    return random.nextBoolean() && !second.startsWith(first.substring(1, first.indexOf(':')))
                           ? path + ':' + first + ',' + second
                           : "\"$and\":[{" + path + ':' + first + "}},{" + path + ":{" + second + "}]";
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
                case 17:
                case 18:
                case 19:
                {
                    boolean isDeclared = !valuePaths.isEmpty() && random.nextBoolean();
                    String valuePath = isDeclared ? valuePaths.get(random.nextInt(valuePaths.size()))
                                                  : VALUE_PATHS[random.nextInt(VALUE_PATHS.length)];
                    String literal = isDeclared ? numberOfMember(random, valuePath) : null;
                    return quote(valuePath) + ":{\"$hasValue\":" + (literal == null ? literal(random) : literal) + '}';
                }
                case 15:
                case 16:
                    return path + ":{\"$wildcard\":" + quote(pattern(random)) + '}';
                default:
                    return path + ':' + ordered(random);
            }
        }

        /**
         * The number of a member of the object at the path in a document of a shard, with one more digit, or
         * {@code null} when none has one.
         */
        @Nullable
        private String numberOfMember(Random random, String path)
        {
            List<Row> rows = shards.get(random.nextInt(shards.size())).rows;
            int first = random.nextInt(rows.size());
            for (int i = 0; i < rows.size(); i++)
            {
                ObjectValue root = rows.get((first + i) % rows.size()).root;
                JsonValue object = root == null ? null : FilterSemantics.resolve(root, EscapedPaths.split(path));
                if (!(object instanceof ObjectValue) || object.size() == 0)
                    continue;
                JsonValue member = ((ObjectValue) object).value(random.nextInt(object.size()));
                if (!(member instanceof NumberValue) || ((NumberValue) member).canonical() == null)
                    continue;
                BigDecimal number = new BigDecimal(((NumberValue) member).text());
                return number.unscaledValue().multiply(BigInteger.TEN) + "e" + (-number.scale() - 1);
            }
            return null;
        }

        /**
         * A string of the documents, with wildcards in place of some characters or beside them.
         */
        private String pattern(Random random)
        {
            String string = strings[random.nextInt(strings.length)];
            // some are written as an object with their text
            string = string.substring(string.lastIndexOf(':') + 1).replace("\"", "").replace("}", "");
            int kind = random.nextInt(4);
            if (kind == 0)
                return string.substring(0, random.nextInt(string.length() + 1)) + '*';
            if (kind == 1)
                return '*' + string.substring(random.nextInt(string.length() + 1));
            StringBuilder pattern = new StringBuilder();
            for (int i = 0; i < string.length(); i++)
            {
                int choice = random.nextInt(string.length() + 3);
                if (choice == 0)
                    pattern.append('*');
                else if (choice == 1)
                    pattern.append('?');
                else
                    pattern.append(string.charAt(i));
                // an escaped character that no string has
                if (choice == 2 && random.nextInt(4) == 0)
                    pattern.append("\\\\*");
            }
            return pattern.toString();
        }

        private String idCondition(Random random)
        {
            String[] operators = { "$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$in", "$nin" };
            String operator = operators[random.nextInt(operators.length)];
            if (operator.startsWith("$g") && random.nextBoolean())
            {
                return "\"_id\":{\"" + operator + "\":" + keyLiteral(random) + ",\"" + RANGES[2 + random.nextInt(2)]
                       + "\":" + keyLiteral(random) + '}';
            }
            if (!operator.equals("$in") && !operator.equals("$nin"))
                return "\"_id\":{\"" + operator + "\":" + keyLiteral(random) + '}';
            StringBuilder list = new StringBuilder("[");
            int values = 1 + random.nextInt(3);
            for (int i = 0; i < values; i++)
                list.append(i > 0 ? "," : "").append(keyLiteral(random));
            return "\"_id\":{\"" + operator + "\":" + list + "]}";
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
        private static Parsed of(String text, Index index)
        {
            AbstractType<?> keyType = index.keyType;
            try
            {
                ByteBuffer encoded = ReplicaExpression.encode(NONCE, List.of(), utf8("{\"filter\":" + text + '}'));
                QueryExpression expression = QueryExpressionParser.parseReplica(ReplicaExpression.decode(encoded),
                                                                                MAX_NUMBER_LENGTH,
                                                                                index.projection.indexedPaths(),
                                                                                TextIndexes.NONE);
                IdType idType = new IdType(keyType, MAX_NUMBER_LENGTH, format(keyType));
                IdConditions ids = new IdConditions(expression, idType);
                return new Parsed(expression.filter(), ids);
            }
            catch (InvalidExpressionException e)
            {
                return null;
            }
        }
    }

    /**
     * What the lists mean, written without the tree of the index. An entry covers what is below it, so what a query can
     * name with a list of indexed paths is whole, and the answers are those of the document as it is written. With
     * excluded paths they are those of the document that the Data API indexes: it removes each member at a listed path,
     * the elements of an array being at the path of the array.
     */
    private static final class Projection
    {
        private static final Projection NONE = new Projection(false, List.of());
        private static final ObjectMapper MAPPER = JsonMapper.builder()
                                                             .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                                                             .build();

        private final boolean isAllow;
        private final List<List<String>> entries = new ArrayList<>();
        private final List<String> paths;

        private Projection(boolean isAllow, List<String> paths)
        {
            this.isAllow = isAllow;
            this.paths = paths;
            for (String path : paths)
                entries.add(EscapedPaths.split(path));
        }

        private static Projection random(Random random)
        {
            boolean isAllow = random.nextBoolean();
            List<String> paths = new ArrayList<>();
            int entries = isAllow ? 2 + random.nextInt(8) : random.nextInt(5);
            for (int i = 0; i < entries; i++)
                paths.add(PATHS[random.nextInt(PATHS.length)]);
            return new Projection(isAllow, paths);
        }

        private IndexedPaths indexedPaths()
        {
            return isAllow ? IndexedPaths.only(paths) : IndexedPaths.allBut(paths);
        }

        private boolean isListed(List<String> path)
        {
            return entries.stream().anyMatch(entry -> entry.size() <= path.size()
                                                      && entry.equals(path.subList(0, entry.size())));
        }

        private boolean hasPath(String escaped)
        {
            return isListed(EscapedPaths.split(escaped)) == isAllow;
        }

        /**
         * A query can name the paths that are in a list of indexed paths, and those of which no reading is in a list of
         * excluded paths.
         */
        private void checkPaths()
        {
            for (String path : PATHS)
            {
                List<String> segments = EscapedPaths.split(path);
                boolean isExpected = isAllow ? isListed(segments) : !hasListedReading(List.of(), segments);
                assertThat(!indexedPaths().find(segments).isEmpty()).as("%s of %s", path, paths).isEqualTo(isExpected);
            }
        }

        /**
         * @param read the names of the members on the way: an element of an array is at the path of the array
         */
        private boolean hasListedReading(List<String> read, List<String> rest)
        {
            if (rest.isEmpty())
                return isListed(read);
            List<String> next = rest.subList(1, rest.size());
            List<String> asMember = new ArrayList<>(read);
            asMember.add(rest.get(0));
            boolean canBePosition = !read.isEmpty() && EscapedPaths.arrayPosition(rest.get(0)) >= 0;
            return hasListedReading(asMember, next) || (canBePosition && hasListedReading(read, next));
        }

        private boolean hasPathsOf(Filter filter)
        {
            if (filter.kind() == Filter.Kind.CONDITION)
            {
                String path = ((Filter.Condition) filter).path();
                return path.equals("_id") || hasPath(path);
            }
            return !(filter instanceof Filter.Group)
                   || ((Filter.Group) filter).members().stream().allMatch(this::hasPathsOf);
        }

        private String of(String json)
        {
            try
            {
                JsonNode root = MAPPER.readTree(json);
                if (!isAllow)
                    exclude(root, List.of());
                return MAPPER.writeValueAsString(root);
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        private void exclude(JsonNode node, List<String> path)
        {
            if (node.isArray())
                node.forEach(element -> exclude(element, path));
            if (!node.isObject())
                return;
            for (Iterator<Map.Entry<String, JsonNode>> members = node.fields(); members.hasNext();)
            {
                Map.Entry<String, JsonNode> member = members.next();
                List<String> memberPath = new ArrayList<>(path);
                memberPath.add(member.getKey());
                if (isListed(memberPath))
                    members.remove();
                else
                    exclude(member.getValue(), memberPath);
            }
        }
    }

    private static final class Coverage
    {
        private int filters;
        private int accepted;
        private int candidates;
        private int cut;
        private int undecided;
        private int undecidedStrings;
        private int refused;
        private int projected;
        private int members;

        private void check()
        {
            assertThat(filters).isGreaterThan(INDEXES * FILTERS * 9 / 10);
            assertThat(accepted).isGreaterThan(filters);
            assertThat(candidates).isGreaterThan(filters / 10);
            assertThat(cut).isGreaterThan(filters);
            assertThat(undecided).isGreaterThan(filters / 10);
            assertThat(undecidedStrings).isGreaterThan(filters / 50);
            // few documents have a number in an object at a value path
            assertThat(members).isGreaterThan(50);
        }
    }

    private static String quote(String text)
    {
        return '"' + text + '"';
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
}
