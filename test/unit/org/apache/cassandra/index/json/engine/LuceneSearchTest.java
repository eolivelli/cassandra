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

package org.apache.cassandra.index.json.engine;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexOrDocValuesQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.Weight;

import static org.apache.cassandra.index.json.engine.QueryDescription.and;
import static org.apache.cassandra.index.json.engine.QueryDescription.andNot;
import static org.apache.cassandra.index.json.engine.QueryDescription.doubleRange;
import static org.apache.cassandra.index.json.engine.QueryDescription.doubles;
import static org.apache.cassandra.index.json.engine.QueryDescription.everyDocument;
import static org.apache.cassandra.index.json.engine.QueryDescription.longRange;
import static org.apache.cassandra.index.json.engine.QueryDescription.longs;
import static org.apache.cassandra.index.json.engine.QueryDescription.marked;
import static org.apache.cassandra.index.json.engine.QueryDescription.noDocument;
import static org.apache.cassandra.index.json.engine.QueryDescription.or;
import static org.apache.cassandra.index.json.engine.QueryDescription.pointRange;
import static org.apache.cassandra.index.json.engine.QueryDescription.term;
import static org.apache.cassandra.index.json.engine.QueryDescription.termRange;
import static org.apache.cassandra.index.json.engine.QueryDescription.terms;
import static org.apache.cassandra.index.json.engine.QueryDescription.wildcard;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.ANY;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.ANY_NUMBER;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.BOOLEAN;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.CUT;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.DOUBLE;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.ELEMENT;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.EXPIRATION;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.LENGTH;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.LONG;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.SORT_KEY;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.STRING;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.TEXT;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.VALID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The searches of the Lucene engine: the matches against those of {@link InMemoryShardEngine}, and the work a search
 * does to find them.
 */
public class LuceneSearchTest
{
    private static final String FIRST_SEED_PROPERTY = "cassandra.test.json_engine.first_seed";
    private static final String SEEDS_PROPERTY = "cassandra.test.json_engine.seeds";
    private static final String LARGE_SEEDS_PROPERTY = "cassandra.test.json_engine.large_seeds";
    private static final int SEEDS = 12;
    private static final int LARGE_SEEDS = 3;
    private static final int STEPS = 300;
    private static final int QUERIES_PER_CHECK = 25;

    private static final int WINDOW = 4;
    private static final FieldDescription OTHER_SORT_KEY = FieldDescription.of("o:1f:q", FieldType.SORT_KEY);
    private static final FieldDescription UNSORTED = FieldDescription.of("_unsorted", FieldType.MARK);
    private static final long BUDGET = 64L << 20;

    /** The reads that the shards told to have run in reduced mode. */
    private final AtomicInteger readsInReducedMode = new AtomicInteger();
    private volatile long readBytes = BUDGET;
    private volatile long bufferedBytes = 64L << 20;
    private final EngineSettings settings = new EngineSettings()
    {
        @Override
        public long maxSegmentBytes()
        {
            return 5L << 30;
        }

        @Override
        public int deletesPercentAllowed()
        {
            return 20;
        }

        @Override
        public int purgeMergeThresholdPercent()
        {
            return 10;
        }

        @Override
        public long maxBufferedBytes()
        {
            return bufferedBytes;
        }

        @Override
        public long maxReadBytes()
        {
            return readBytes;
        }

        @Override
        public void readInReducedMode()
        {
            readsInReducedMode.incrementAndGet();
        }

        @Override
        public String tableName()
        {
            return "keyspace.table";
        }
    };

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private volatile boolean mergesAllowed = true;
    private final MergeGuard guard = new MergeGuard()
    {
        @Override
        public boolean tryStart(MergeTask task)
        {
            return mergesAllowed;
        }

        @Override
        public void ended(MergeTask task)
        {
        }
    };

    private final List<AutoCloseable> opened = new ArrayList<>();
    private InMemoryMergeExecutor luceneMerges;
    private InMemoryMergeExecutor referenceMerges;
    private ShardEngine.Factory lucene;
    private ShardEngine.Factory reference;

    @Before
    public void createFactories() throws IOException
    {
        luceneMerges = new InMemoryMergeExecutor(guard);
        referenceMerges = new InMemoryMergeExecutor(guard);
        lucene = new LuceneShards(settings, directory -> {}, luceneMerges);
        reference = new InMemoryShards(settings, directory -> {}, referenceMerges);
    }

    @After
    public void closeAll() throws Exception
    {
        Collections.reverse(opened);
        for (AutoCloseable closeable : opened)
            closeable.close();
        assertThat(luceneMerges.shutdown(1, TimeUnit.MINUTES)).isTrue();
        assertThat(referenceMerges.shutdown(1, TimeUnit.MINUTES)).isTrue();
    }

    private Path directory(String name)
    {
        return folder.getRoot().toPath().resolve(name);
    }

    private <T extends AutoCloseable> T closeAtEnd(T closeable)
    {
        opened.add(closeable);
        return closeable;
    }

    private ShardEngine create(ShardEngine.Factory factory, String name) throws IOException
    {
        return closeAtEnd(factory.create(directory(name), ShardEngineTester.data("created"), ShardRole.SERVING));
    }

    private ShardEngine open(ShardEngine.Factory factory, String name) throws IOException
    {
        return closeAtEnd(factory.open(directory(name), ShardRole.SERVING));
    }

    private static Bytes bytes(String text)
    {
        return Bytes.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    private static Bytes point(long prefix, long value)
    {
        return Bytes.wrap(ByteBuffer.allocate(FieldType.POINT_LENGTH).putLong(prefix).putLong(value).array());
    }

    private static long property(String name, long defaultValue)
    {
        return Long.getLong(name, defaultValue); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
    }

    /**
     * @return each match as its token and its key
     */
    private static List<String> matches(ShardReader reader, SearchRequest request) throws IOException
    {
        return matches(reader, request, BUDGET);
    }

    /**
     * @return a search of a Lucene shard that keeps at most that many bytes
     */
    private static SearchCursor search(ShardReader reader, SearchRequest request, long budget) throws IOException
    {
        if (reader instanceof LuceneShardReader)
            return new LuceneSearch((LuceneShardReader) reader, request, budget);
        return reader.search(request);
    }

    private static List<String> matches(ShardReader reader, SearchRequest request, long budget) throws IOException
    {
        List<String> matches = new ArrayList<>();
        try (SearchCursor cursor = search(reader, request, budget))
        {
            while (cursor.next())
                matches.add(cursor.token() + " " + cursor.key());
            assertThat(cursor.isExhausted()).isTrue();
            if (cursor instanceof LuceneSearch)
            {
                assertThat(((LuceneSearch) cursor).memory().bytes()).isZero();
                assertWithinBudget(reader, request.query(), ((LuceneSearch) cursor).memory());
            }
        }
        return matches;
    }

    /**
     * @return the bytes that a search or a count of a query on a reader may keep beyond its budget: those of its
     * segments and those that the members open along one path of the query take
     */
    private static long leastBytes(ShardReader reader, QueryDescription query)
    {
        List<LeafReaderContext> leaves = ((LuceneShardReader) reader).leaves();
        int documents = 0;
        for (LeafReaderContext leaf : leaves)
            documents = Math.max(documents, leaf.reader().maxDoc());
        return leaves.size() * LuceneSearch.SEGMENT_BYTES
               + SegmentMatcher.pathBytes(new ShardQuery(query).depth(), documents);
    }

    /**
     * Checks that a search or a count did not hold more than its budget, when the budget holds the bytes that it
     * keeps whatever its budget. The matches of one token can pass the budget; those of these tests are few.
     */
    private static void assertWithinBudget(ShardReader reader, QueryDescription query, LuceneSearch.Memory memory)
    {
        if (memory.budget() >= leastBytes(reader, query))
            assertThat(memory.mostBytes()).as("the most bytes held, of a budget of %d", memory.budget())
                                          .isLessThanOrEqualTo(memory.budget());
    }

    private static List<String> matches(ShardReader reader, QueryDescription query) throws IOException
    {
        return matches(reader, SearchRequest.builder(query, TokenIntervals.ALL, WINDOW).build());
    }

    /**
     * Searches again from the stop token, until the intervals are exhausted.
     */
    private static List<String> matchesInSteps(ShardReader reader, SearchRequest request, long maxVisited, long budget)
    throws IOException
    {
        List<String> matches = new ArrayList<>();
        List<TokenIntervals.Interval> left = request.intervals().intervals();
        long lastStop = Long.MIN_VALUE;
        while (!left.isEmpty())
        {
            SearchRequest.Builder step = SearchRequest.builder(request.query(), TokenIntervals.of(left), WINDOW)
                                                      .maxVisited(maxVisited);
            if (request.withTombstones())
                step.withTombstones();
            try (SearchCursor cursor = search(reader, step.build(), budget))
            {
                while (cursor.next())
                    matches.add(cursor.token() + " " + cursor.key());
                if (cursor instanceof LuceneSearch)
                    assertWithinBudget(reader, request.query(), ((LuceneSearch) cursor).memory());
                if (cursor.isExhausted())
                    break;
                long stop = cursor.stopToken();
                assertThat(stop).isGreaterThan(lastStop);
                assertThat(cursor.visited()).isGreaterThanOrEqualTo(maxVisited);
                lastStop = stop;
                List<TokenIntervals.Interval> after = new ArrayList<>();
                for (TokenIntervals.Interval interval : left)
                {
                    if (interval.last() > stop)
                        after.add(new TokenIntervals.Interval(Math.max(interval.first(), stop + 1), interval.last()));
                }
                left = after;
            }
        }
        return matches;
    }

    /**
     * The data and the work of a random run.
     */
    private static final class Shape
    {
        /** The tokens are from {@code -tokens / 2}. */
        private final int tokens;
        private final int keysPerToken;
        private final boolean highKeys;
        private final List<Bytes> terms;
        /** Whether the first terms are much more frequent than the others. */
        private final boolean skewed;
        private final List<Long> longs;
        private final int initialDocuments;
        private final int steps;
        /** The most documents visited by a search in steps. */
        private final int stepVisits;

        private Shape(int tokens, int keysPerToken, boolean highKeys, List<Bytes> terms, boolean skewed,
                      List<Long> longs, int initialDocuments, int steps, int stepVisits)
        {
            this.tokens = tokens;
            this.keysPerToken = keysPerToken;
            this.highKeys = highKeys;
            this.terms = terms;
            this.skewed = skewed;
            this.longs = longs;
            this.initialDocuments = initialDocuments;
            this.steps = steps;
            this.stepVisits = stepVisits;
        }
    }

    private static Shape small()
    {
        return new Shape(60, 3, false, TERMS, false, LONGS, 0, STEPS, 8);
    }

    /**
     * Enough documents and terms for sets and ranges of more than the terms that are counted, for trees of points of
     * several leaves, and for doc values that verify.
     */
    private static Shape large()
    {
        List<Bytes> terms = new ArrayList<>();
        for (int i = 0; i < 1000; i++)
        {
            byte[] term = String.format("t%04d", i).getBytes(StandardCharsets.UTF_8);
            // some terms with the lowest and the highest bytes
            if (i % 7 == 0)
                term[0] = (byte) (i % 2 == 0 ? 0x00 : 0xff);
            else if (i % 11 == 0)
                term[0] = (byte) 0x80;
            terms.add(Bytes.wrap(term));
        }
        List<Long> longs = new ArrayList<>(LONGS);
        for (long value = 0; value < 3000; value++)
            longs.add(value);
        return new Shape(4000, 2, true, terms, true, longs, 5000, 60, 500);
    }

    /**
     * Random documents, updates and queries of every shape, applied to the Lucene engine and to the reference, with
     * refreshes, merges, commits, deletions and reopening in between: every search, count and search in steps gives
     * the same matches, and every estimate stays between 0 and the documents of the view.
     */
    @Test
    public void testRandomQueriesAgainstTheReference() throws Exception
    {
        long firstSeed = property(FIRST_SEED_PROPERTY, 0);
        long seeds = property(SEEDS_PROPERTY, SEEDS);
        Shape shape = small();
        for (long seed = firstSeed; seed < firstSeed + seeds; seed++)
            new RandomRun(seed, shape).run();
    }

    /**
     * The same with thousands of documents and terms; merges are refused in every other seed, and the disjunctions keep
     * few members open in every third one.
     */
    @Test
    public void testLargerRandomQueriesAgainstTheReference() throws Exception
    {
        long firstSeed = property(FIRST_SEED_PROPERTY, 0);
        long seeds = property(LARGE_SEEDS_PROPERTY, LARGE_SEEDS);
        Shape shape = large();
        for (long seed = firstSeed; seed < firstSeed + seeds; seed++)
            new RandomRun(seed, shape).run();
    }

    private final class RandomRun
    {
        private final long seed;
        private final Shape shape;
        private final Random random;
        private final String luceneName;
        private final String referenceName;
        /** The bytes that a search of the Lucene shard keeps. */
        private long budget = BUDGET;
        private ShardEngine luceneEngine;
        private ShardEngine referenceEngine;
        private long checks;
        private long wildcards;
        /** The wildcards that accept a term of the shape. */
        private long acceptingWildcards;

        private RandomRun(long seed, Shape shape)
        {
            this.seed = seed;
            this.shape = shape;
            this.random = new Random(seed);
            this.luceneName = "lucene" + seed + "-" + shape.tokens;
            this.referenceName = "reference" + seed + "-" + shape.tokens;
        }

        private void run() throws Exception
        {
            mergesAllowed = shape.initialDocuments == 0 || seed % 2 == 0;
            // most of these do not hold the members along one path of a query
            if (seed % 3 == 0)
                budget = random.nextInt(1 << 18);
            try
            {
                luceneEngine = create(lucene, luceneName);
                referenceEngine = create(reference, referenceName);
                for (int documents = 0; documents < shape.initialDocuments; documents += 1000)
                {
                    List<DocumentUpdate> updates = new ArrayList<>();
                    List<DocumentKey> keys = new ArrayList<>();
                    while (updates.size() < 1000)
                    {
                        DocumentKey key = randomKey();
                        if (!keys.contains(key))
                        {
                            keys.add(key);
                            updates.add(DocumentUpdate.replace(DocumentDescription.document(key, values())));
                        }
                    }
                    applyBoth(updates);
                    luceneEngine.refresh();
                    referenceEngine.refresh();
                }
                for (int step = 0; step < shape.steps; step++)
                {
                    int choice = random.nextInt(100);
                    if (choice < 70)
                        applyBoth(updates());
                    else if (choice < 82)
                        refreshAndCheck();
                    else if (choice < 87)
                        deleteMatching(query(2));
                    else if (choice < 90)
                        deleteTokens(intervals());
                    else if (choice < 94)
                        commit();
                    else if (choice < 97)
                        reopen();
                    else
                        expunge();
                }
                refreshAndCheck();
                assertThat(checks).isPositive();
                assertThat(wildcards).as(context()).isPositive();
                assertThat(acceptingWildcards).as(context()).isGreaterThan(wildcards / 2);
            }
            finally
            {
                mergesAllowed = true;
            }
        }

        private String context()
        {
            return "seed " + seed + " with " + shape.tokens + " tokens, keeping " + budget + " bytes";
        }

        private void applyBoth(List<DocumentUpdate> updates) throws IOException
        {
            assertThat(luceneEngine.apply(updates).rejections()).as(context()).isEmpty();
            assertThat(referenceEngine.apply(updates).rejections()).as(context()).isEmpty();
        }

        private void deleteMatching(QueryDescription query) throws IOException
        {
            luceneEngine.deleteMatching(query);
            referenceEngine.deleteMatching(query);
        }

        private void deleteTokens(TokenIntervals intervals) throws IOException
        {
            luceneEngine.deleteTokens(intervals);
            referenceEngine.deleteTokens(intervals);
        }

        private void commit() throws IOException
        {
            luceneEngine.commit(() -> ShardEngineTester.data("commit"));
            referenceEngine.commit(() -> ShardEngineTester.data("commit"));
        }

        /**
         * The changes since the last commit are lost.
         */
        private void reopen() throws IOException
        {
            if (random.nextBoolean())
                commit();
            luceneEngine.close();
            referenceEngine.close();
            luceneEngine = open(lucene, luceneName);
            referenceEngine = open(reference, referenceName);
        }

        private void expunge() throws IOException
        {
            // a merge that is refused stops it
            if (!mergesAllowed)
                return;
            luceneEngine.expungeDeletes(() -> false);
            referenceEngine.expungeDeletes(() -> false);
        }

        private void refreshAndCheck() throws IOException
        {
            luceneEngine.refresh();
            referenceEngine.refresh();
            assertThat(luceneEngine.failure()).as(context()).isNull();
            try (ShardReader luceneReader = luceneEngine.acquireReader();
                 ShardReader referenceReader = referenceEngine.acquireReader())
            {
                long documents = luceneReader.estimateMatches(everyDocument());
                for (int i = 0; i < QUERIES_PER_CHECK; i++)
                    check(luceneReader, referenceReader, documents);
            }
        }

        private void check(ShardReader luceneReader, ShardReader referenceReader, long documents) throws IOException
        {
            QueryDescription query = query(3);
            TokenIntervals intervals = random.nextInt(3) == 0 ? intervals() : TokenIntervals.ALL;
            SearchRequest.Builder builder = SearchRequest.builder(query, intervals, 1 + random.nextInt(WINDOW));
            if (random.nextInt(4) == 0)
                builder.withTombstones();
            SearchRequest request = builder.build();
            String description = context() + ", " + query + " in " + intervals
                                 + (request.withTombstones() ? " with tombstones" : "");

            List<String> expected = matches(referenceReader, request);
            assertThat(matches(luceneReader, request, budget)).as(description).isEqualTo(expected);
            assertThat(matchesInSteps(luceneReader, request, 1 + random.nextInt(shape.stepVisits), budget))
            .as(description).isEqualTo(expected);
            long count = referenceReader.count(query, intervals, () -> false);
            assertThat(luceneReader.count(query, intervals, () -> false)).as(description).isEqualTo(count);
            LuceneSearch.Memory memory = new LuceneSearch.Memory(budget);
            assertThat(LuceneSearch.count((LuceneShardReader) luceneReader, query, intervals, memory))
            .as(description).isEqualTo(count);
            assertThat(memory.bytes()).as(description).isZero();
            assertWithinBudget(luceneReader, query, memory);
            assertThat(luceneReader.estimateMatches(query)).as(description).isBetween(0L, documents);
            // it reads the shard many times
            if (checks % 4 == 0)
                checkBest(luceneReader, referenceReader, query, intervals, description);
            checks++;
        }

        /**
         * The best entries after a random position, and all of them in pages.
         */
        private void checkBest(ShardReader luceneReader, ShardReader referenceReader, QueryDescription query,
                               TokenIntervals intervals, String description) throws IOException
        {
            List<SortOrder.Field> fields = new ArrayList<>();
            List<FieldDescription> sorted = random.nextBoolean() ? List.of(SORT_KEY)
                                                                 : List.of(OTHER_SORT_KEY, SORT_KEY);
            for (FieldDescription field : sorted)
                fields.add(random.nextBoolean() ? SortOrder.Field.ascending(field) : SortOrder.Field.descending(field));
            SortOrder order = SortOrder.of(fields);
            List<SortPosition> all = best(referenceReader, query, intervals,
                                          new BestEntries(order, Integer.MAX_VALUE, Long.MAX_VALUE, null));

            SortPosition after = null;
            if (random.nextInt(4) != 0)
            {
                List<Bytes> sortKeys = new ArrayList<>();
                for (int i = 0; i < fields.size(); i++)
                    sortKeys.add(random.nextInt(4) == 0 ? bytes("t" + random.nextInt(100)) : randomTerm());
                DocumentKey key = randomKey();
                after = random.nextBoolean() ? new SortPosition(sortKeys, key.token(), key.key())
                                             : SortPosition.beforeToken(sortKeys, key.token());
            }
            int maxEntries = 1 + random.nextInt(random.nextBoolean() ? 5 : 100);
            List<SortPosition> expected = new ArrayList<>();
            for (SortPosition entry : all)
            {
                if (expected.size() < maxEntries && (after == null || order.compare(entry, after) > 0))
                    expected.add(entry);
            }
            assertThat(best(luceneReader, query, intervals,
                            new BestEntries(order, maxEntries, Long.MAX_VALUE, after)))
            .as("%s, the best %d by %s after %s", description, maxEntries, order, after).isEqualTo(expected);

            List<SortPosition> pages = new ArrayList<>();
            int page = 1 + all.size() / 4;
            // sometimes less than one entry, sometimes more than a page
            long maxBytes = random.nextInt(4) == 0 && all.size() < 100 ? 1
                                                                      : 1 + (long) (random.nextDouble() * page * 400);
            BestEntries best;
            do
            {
                best = new BestEntries(order, page, maxBytes, pages.isEmpty() ? null : pages.get(pages.size() - 1));
                pages.addAll(best(luceneReader, query, intervals, best));
            }
            while (!best.isExhausted());
            assertThat(pages).as("%s, by %s in pages of %d or %d bytes", description, order, page, maxBytes)
                             .isEqualTo(all);
        }

        private List<SortPosition> best(ShardReader reader, QueryDescription query, TokenIntervals intervals,
                                        BestEntries best) throws IOException
        {
            if (reader instanceof LuceneShardReader)
            {
                LuceneSearch.Memory memory = new LuceneSearch.Memory(budget);
                QueryDescription sorted = andNot(query, marked(UNSORTED));
                LuceneSearch.visit((LuceneShardReader) reader, sorted, intervals, memory, new LuceneSort(best, memory));
                assertThat(memory.bytes()).isZero();
                assertWithinBudget(reader, sorted, memory);
            }
            else
            {
                reader.findBest(query, marked(UNSORTED), intervals, best, () -> false);
            }
            return best.entries();
        }

        private TokenIntervals intervals()
        {
            List<TokenIntervals.Interval> intervals = new ArrayList<>();
            for (int i = random.nextInt(3); i >= 0; i--)
            {
                long first = random.nextInt(shape.tokens + 10) - shape.tokens / 2 - 5;
                intervals.add(new TokenIntervals.Interval(first, first + random.nextInt(shape.tokens / 3)));
            }
            return TokenIntervals.of(intervals);
        }

        private List<DocumentUpdate> updates()
        {
            List<DocumentUpdate> updates = new ArrayList<>();
            List<DocumentKey> keys = new ArrayList<>();
            for (int i = random.nextInt(5); i >= 0; i--)
            {
                DocumentKey key = randomKey();
                // one update of a key in a batch
                if (keys.contains(key))
                    continue;
                keys.add(key);
                int kind = random.nextInt(10);
                if (kind == 0)
                    updates.add(DocumentUpdate.remove(key));
                else if (kind == 1)
                    updates.add(DocumentUpdate.replace(DocumentDescription.tombstone(key, values())));
                else
                    updates.add(DocumentUpdate.replace(DocumentDescription.document(key, values())));
            }
            return updates;
        }

        /**
         * A few keys of each token: the token of a key is always the same.
         */
        private DocumentKey randomKey()
        {
            long token = random.nextInt(shape.tokens) - shape.tokens / 2;
            int which = random.nextInt(shape.keysPerToken);
            if (!shape.highKeys)
                return ShardEngineTester.key(token, "k" + token + "." + which);
            byte[] name = ("k" + token).getBytes(StandardCharsets.UTF_8);
            byte[] key = new byte[name.length + 1];
            System.arraycopy(name, 0, key, 0, name.length);
            key[name.length] = (byte) (0xff - which);
            byte[] term = new byte[key.length + 1];
            System.arraycopy(key, 0, term, 1, key.length);
            return DocumentKey.of(Bytes.wrap(term), Bytes.wrap(key), token);
        }

        private <T> T pick(List<T> values)
        {
            return values.get(random.nextInt(values.size()));
        }

        private Bytes randomTerm()
        {
            if (!shape.skewed)
                return pick(shape.terms);
            double draw = random.nextDouble();
            return shape.terms.get((int) (draw * draw * draw * shape.terms.size()));
        }

        private List<FieldValue> values()
        {
            List<FieldValue> values = new ArrayList<>();
            for (int i = random.nextInt(4); i > 0; i--)
                values.add(FieldValue.ofBytes(ANY, randomTerm()));
            if (random.nextBoolean())
                values.add(FieldValue.ofBytes(STRING, randomTerm()));
            for (int i = random.nextInt(3); i > 0; i--)
                values.add(FieldValue.ofBytes(ELEMENT, randomTerm()));
            if (random.nextInt(3) == 0)
                values.add(FieldValue.ofBytes(CUT, randomTerm()));
            if (random.nextBoolean())
                values.add(FieldValue.ofBoolean(BOOLEAN, random.nextBoolean()));
            boolean hasSortKey = random.nextInt(6) != 0;
            boolean hasOtherSortKey = random.nextInt(6) != 0;
            if (hasSortKey)
                values.add(FieldValue.ofBytes(SORT_KEY, randomTerm()));
            if (hasOtherSortKey)
                values.add(FieldValue.ofBytes(OTHER_SORT_KEY, randomTerm()));
            // some have the sort keys too
            if (!hasSortKey || !hasOtherSortKey || random.nextInt(8) == 0)
                values.add(FieldValue.mark(UNSORTED));
            for (int i = random.nextInt(3); i > 0; i--)
                values.add(FieldValue.ofLong(LONG, pick(shape.longs)));
            if (random.nextBoolean())
                values.add(FieldValue.ofLong(LENGTH, pick(INTS)));
            for (int i = random.nextInt(3); i > 0; i--)
                values.add(FieldValue.ofDouble(DOUBLE, pick(DOUBLES)));
            if (random.nextBoolean())
                values.add(FieldValue.ofLong(EXPIRATION, pick(shape.longs)));
            for (int i = random.nextInt(3); i > 0; i--)
                values.add(FieldValue.ofBytes(ANY_NUMBER, pick(POINTS)));
            if (random.nextBoolean())
                values.add(FieldValue.mark(VALID));
            if (random.nextInt(3) == 0)
            {
                List<TextToken> tokens = new ArrayList<>();
                for (int i = random.nextInt(3); i >= 0; i--)
                    tokens.add(new TextToken(randomTerm(), 1));
                values.add(FieldValue.ofTokens(TEXT, tokens));
            }
            return values;
        }

        private List<Bytes> someTerms()
        {
            List<Bytes> terms = new ArrayList<>();
            // above the terms counted for a cost, and above those that Lucene turns into a disjunction
            int size = random.nextInt(10) == 0 ? 300 : 1 + random.nextInt(4);
            for (int i = 0; i < size; i++)
                terms.add(random.nextInt(4) == 0 ? bytes("absent" + i) : randomTerm());
            return terms;
        }

        private QueryDescription query(int depth)
        {
            int choice = random.nextInt(depth > 0 ? 20 : 15);
            switch (choice)
            {
                case 0:
                    return random.nextInt(4) == 0 ? noDocument() : everyDocument();
                case 1:
                case 2:
                    return terms(pick(List.of(ANY, STRING, ELEMENT, CUT, SORT_KEY, TEXT)), someTerms());
                case 3:
                    return terms(BOOLEAN, random.nextBoolean() ? List.of(pick(BOOLEANS))
                                                              : List.of(pick(BOOLEANS), pick(BOOLEANS)));
                case 4:
                {
                    Bytes lower = random.nextInt(4) == 0 ? null : randomTerm();
                    Bytes upper = random.nextInt(4) == 0 ? null : randomTerm();
                    FieldDescription field = pick(List.of(ANY, STRING, ELEMENT, CUT, SORT_KEY, TEXT, BOOLEAN));
                    if (field == BOOLEAN)
                    {
                        lower = lower == null ? null : pick(BOOLEANS);
                        upper = upper == null ? null : pick(BOOLEANS);
                    }
                    return termRange(field, lower, random.nextBoolean(), upper, random.nextBoolean());
                }
                case 5:
                    if (random.nextInt(3) == 0)
                        return randomWildcard();
                    return random.nextBoolean() ? marked(VALID)
                                                : term(FieldDescription.KEY, randomKey().term());
                case 6:
                {
                    FieldDescription field = pick(List.of(LONG, EXPIRATION, LENGTH, FieldDescription.TOKEN));
                    List<Long> values = new ArrayList<>();
                    int size = random.nextInt(10) == 0 ? 300 : 1 + random.nextInt(3);
                    for (int i = 0; i < size; i++)
                        values.add(longValue(field));
                    return longs(field, values);
                }
                case 7:
                {
                    FieldDescription field = pick(List.of(LONG, EXPIRATION, LENGTH, FieldDescription.TOKEN));
                    return longRange(field, longValue(field), longValue(field));
                }
                case 8:
                {
                    List<Double> values = new ArrayList<>();
                    for (int i = random.nextInt(3); i >= 0; i--)
                        values.add(pick(DOUBLES));
                    return doubles(DOUBLE, values);
                }
                case 9:
                    return doubleRange(DOUBLE, pick(DOUBLES), pick(DOUBLES));
                case 10:
                    return pointRange(ANY_NUMBER, pick(POINTS), pick(POINTS));
                case 11:
                case 12:
                case 13:
                case 14:
                    return term(pick(List.of(ANY, STRING, ELEMENT)), randomTerm());
                case 15:
                case 16:
                case 17:
                {
                    if (choice == 15 && random.nextInt(3) == 0)
                        return random.nextInt(3) == 0 ? andNot(everyDocument(), wideDisjunction()) : wideDisjunction();
                    List<QueryDescription> members = new ArrayList<>();
                    for (int i = random.nextInt(4); i >= 0; i--)
                        members.add(query(depth - 1));
                    return choice == 15 ? or(members) : and(members);
                }
                default:
                    return andNot(random.nextInt(3) == 0 ? everyDocument() : query(depth - 1), query(depth - 1));
            }
        }

        /**
         * A pattern made of what follows a prefix in a term, whose strings may be cut.
         */
        private QueryDescription randomWildcard()
        {
            WildcardPattern.Builder pattern = WildcardPattern.builder();
            byte[] term = randomTerm().array();
            Bytes prefix = Bytes.wrap(Arrays.copyOf(term, random.nextInt(Math.min(2, term.length) + 1)));
            for (int i = prefix.length(); i < term.length; i++)
            {
                byte literal = term[i];
                int choice = random.nextInt(4);
                if (choice == 0)
                    pattern.anyCharacter();
                else
                    pattern.literal(literal);
                if (choice == 1)
                    pattern.anyString();
            }
            QueryDescription wildcard = wildcard(pick(List.of(ANY, STRING, ELEMENT)), prefix, pattern.build(),
                                                 1 + random.nextInt(8), random.nextBoolean());
            wildcards++;
            for (Bytes candidate : shape.terms)
            {
                if (((QueryDescription.Wildcard) wildcard).accepts(candidate.array(), 0, candidate.length()))
                {
                    acceptingWildcards++;
                    break;
                }
            }
            return wildcard;
        }

        /**
         * A disjunction of up to 300 members that share their documents.
         */
        private QueryDescription wideDisjunction()
        {
            List<QueryDescription> members = new ArrayList<>();
            for (int i = 1 + random.nextInt(300); i >= 0; i--)
            {
                switch (random.nextInt(5))
                {
                    case 0:
                        members.add(marked(VALID));
                        break;
                    case 1:
                        members.add(and(List.of(term(ANY, randomTerm()), marked(VALID))));
                        break;
                    case 2:
                        members.add(or(List.of(term(STRING, randomTerm()), term(ELEMENT, randomTerm()))));
                        break;
                    default:
                        members.add(term(pick(List.of(ANY, STRING, ELEMENT)), randomTerm()));
                }
            }
            return or(members);
        }

        private long longValue(FieldDescription field)
        {
            if (field == LENGTH)
                return pick(INTS);
            if (field == FieldDescription.TOKEN)
                return random.nextInt(shape.tokens + 10) - shape.tokens / 2 - 5;
            return pick(shape.longs);
        }
    }

    private static final List<Bytes> TERMS = List.of(bytes("a"), bytes("b"), bytes("c"), bytes("d"), bytes("e"),
                                                     Bytes.wrap((byte) 0x80), Bytes.wrap((byte) 0x7f, (byte) 0x80));
    private static final List<Bytes> BOOLEANS = List.of(FieldValue.ZERO, FieldValue.ONE, bytes("x"));
    private static final List<Long> LONGS = List.of(Long.MIN_VALUE, -3L, -1L, 0L, 1L, 2L, 1L << 60, Long.MAX_VALUE);
    private static final List<Long> INTS = List.of((long) Integer.MIN_VALUE, -1L, 0L, 1L, 2L, 5L,
                                                   (long) Integer.MAX_VALUE);
    private static final List<Double> DOUBLES = List.of(Double.NEGATIVE_INFINITY, -Double.MAX_VALUE, -1.5, -0d, 0d,
                                                        Double.MIN_VALUE, 1.5, Double.POSITIVE_INFINITY);
    private static final List<Bytes> POINTS = List.of(point(-1, 0), point(0, -1), point(0, 0), point(0, 1),
                                                      point(1, 5), point(Long.MIN_VALUE, Long.MAX_VALUE));

    private static void apply(ShardEngine engine, List<DocumentUpdate> updates) throws IOException
    {
        assertThat(engine.apply(updates).rejections()).isEmpty();
    }

    private static DocumentUpdate replace(long token, FieldValue... values)
    {
        return DocumentUpdate.replace(DocumentDescription.document(ShardEngineTester.key(token), List.of(values)));
    }

    /**
     * Each of the empty queries counts as a clause for Lucene, and they are more than it allows.
     */
    @Test
    public void testEmptyQueriesBeyondTheLimitOfLucene() throws Exception
    {
        ShardEngine engine = create(lucene, "shard");
        apply(engine, List.of(replace(1, FieldValue.ofBytes(ANY, bytes("a"))), replace(2)));
        engine.refresh();
        List<QueryDescription> empty = Collections.nCopies(QueryDescription.MAX_CLAUSES, noDocument());
        QueryDescription query = or(List.of(or(empty), noDocument(), term(ANY, bytes("a"))));
        QueryDescription conjunction = and(List.of(andNot(everyDocument(), or(empty)), query));
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(matches(reader, query)).containsExactly("1 " + ShardEngineTester.key(1).key());
            assertThat(matches(reader, conjunction)).containsExactly("1 " + ShardEngineTester.key(1).key());
            assertThat(reader.count(conjunction, TokenIntervals.ALL, () -> false)).isEqualTo(1);
            assertThat(reader.estimateMatches(conjunction)).isEqualTo(1);
        }
        engine.deleteMatching(conjunction);
        engine.refresh();
        assertThat(engine.failure()).isNull();
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(matches(reader, everyDocument())).containsExactly("2 " + ShardEngineTester.key(2).key());
        }
    }

    /**
     * The largest queries of filters: a disjunction of 100 sets of 1,000 values on paths with a dedicated field and the
     * catch-all one, of every type, and a disjunction of 100 conjunctions of 1,000 terms.
     */
    @Test
    public void testLargestQueries() throws Exception
    {
        ShardEngine engine = create(lucene, "shard");
        ShardEngine expected = create(reference, "reference");
        List<DocumentUpdate> updates = new ArrayList<>();
        for (int token = 0; token < 200; token++)
        {
            List<FieldValue> values = new ArrayList<>();
            values.add(FieldValue.ofBytes(ANY, bytes("v" + token * 7)));
            values.add(FieldValue.ofBytes(STRING, bytes("v" + token * 11)));
            values.add(FieldValue.ofLong(LONG, token * 13L));
            values.add(FieldValue.ofDouble(DOUBLE, token * 17.5));
            values.add(FieldValue.ofBoolean(BOOLEAN, token % 3 == 0));
            values.add(FieldValue.ofLong(LENGTH, token * 19L));
            for (int element = 0; element < (token == 42 ? 1000 : 3); element++)
                values.add(FieldValue.ofBytes(ELEMENT, bytes("e" + (token + element))));
            updates.add(DocumentUpdate.replace(DocumentDescription.document(ShardEngineTester.key(token), values)));
        }
        apply(engine, updates.subList(0, 100));
        engine.refresh();
        apply(engine, updates.subList(100, 200));
        engine.refresh();
        apply(expected, updates);
        expected.refresh();

        List<QueryDescription> sets = new ArrayList<>();
        for (int member = 0; member < 100; member++)
        {
            List<Bytes> catchAll = new ArrayList<>();
            List<Bytes> strings = new ArrayList<>();
            List<Long> longs = new ArrayList<>();
            List<Double> doubles = new ArrayList<>();
            for (int value = 0; value < 1000; value++)
            {
                int number = 1_000_000 * (member + 1) + value + (value == member ? -1_000_000 * (member + 1) : 0);
                catchAll.add(bytes("v" + number));
                strings.add(bytes("v" + (number + 1)));
                longs.add((long) number + 2);
                doubles.add(number + 0.5);
            }
            QueryDescription dedicated;
            switch (member % 5)
            {
                case 0:
                    dedicated = terms(STRING, strings);
                    break;
                case 1:
                    dedicated = longs(LONG, longs);
                    break;
                case 2:
                    dedicated = doubles(DOUBLE, doubles);
                    break;
                case 3:
                    dedicated = longs(LENGTH, longs.subList(0, 1));
                    break;
                default:
                    dedicated = terms(BOOLEAN, List.of(FieldValue.ONE, bytes("other")));
            }
            sets.add(or(List.of(dedicated, terms(ANY, catchAll))));
        }
        QueryDescription disjunction = or(sets);

        List<QueryDescription> conjunctions = new ArrayList<>();
        for (int member = 0; member < 100; member++)
        {
            List<QueryDescription> all = new ArrayList<>();
            for (int value = 0; value < 1000; value++)
                all.add(term(ELEMENT, bytes("e" + (member == 7 ? 42 + value : 1_000_000 * member + value))));
            conjunctions.add(and(all));
        }
        QueryDescription allOf = or(conjunctions);

        try (ShardReader reader = engine.acquireReader(); ShardReader expectedReader = expected.acquireReader())
        {
            for (QueryDescription query : List.of(disjunction, allOf))
            {
                List<String> matches = matches(expectedReader, query);
                assertThat(matches).isNotEmpty();
                assertThat(matches(reader, query)).isEqualTo(matches);
                assertThat(reader.count(query, TokenIntervals.ALL, () -> false)).isEqualTo(matches.size());
            }
        }
        for (QueryDescription query : List.of(disjunction, allOf))
        {
            engine.deleteMatching(query);
            expected.deleteMatching(query);
        }
        engine.refresh();
        expected.refresh();
        assertThat(engine.failure()).isNull();
        try (ShardReader reader = engine.acquireReader(); ShardReader expectedReader = expected.acquireReader())
        {
            assertThat(matches(reader, everyDocument())).isEqualTo(matches(expectedReader, everyDocument()))
                                                        .hasSizeLessThan(200);
        }
    }

    /**
     * Documents with a term in common, and each one a term of its own.
     */
    private ShardEngine broadAndSelective(int documents) throws IOException
    {
        ShardEngine engine = create(lucene, "shard");
        List<DocumentUpdate> updates = new ArrayList<>();
        for (int token = 0; token < documents; token++)
        {
            String own = String.format("%05d", token);
            updates.add(replace(token,
                                FieldValue.ofBytes(ANY, bytes("broad")),
                                FieldValue.ofBytes(ANY, bytes("a" + own)),
                                FieldValue.ofBytes(STRING, bytes("s" + own)),
                                FieldValue.ofBytes(ELEMENT, bytes("common")),
                                FieldValue.ofBytes(ELEMENT, bytes("e" + own)),
                                FieldValue.ofLong(LONG, token),
                                FieldValue.mark(VALID)));
        }
        apply(engine, updates);
        engine.refresh();
        return engine;
    }

    private static long visited(ShardReader reader, QueryDescription query, int expectedMatches) throws IOException
    {
        try (SearchCursor cursor = reader.search(SearchRequest.builder(query, TokenIntervals.ALL, WINDOW).build()))
        {
            int matches = 0;
            while (cursor.next())
                matches++;
            assertThat(matches).as(query.toString()).isEqualTo(expectedMatches);
            return cursor.visited();
        }
    }

    /**
     * A selective range or set of terms leads a conjunction with a broad term, though Lucene gives it a cost of about
     * the size of its field.
     */
    /**
     * A segment that has no sort key before the entries found is not read, nor one that has none after the position
     * where the search starts.
     */
    @Test
    public void testSegmentsWithoutBetterEntriesAreNotRead() throws Exception
    {
        mergesAllowed = false;
        ShardEngine engine = create(lucene, "shard");
        for (String values : List.of("de", "fg", "bc"))
        {
            for (int i = 0; i < 20; i++)
                engine.apply(List.of(DocumentUpdate.replace(DocumentDescription.document(
                    ShardEngineTester.key(i, values + i),
                    List.of(FieldValue.ofBytes(SORT_KEY, bytes(values.substring(i % 2, i % 2 + 1))))))));
            engine.refresh();
        }
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(((LuceneShardReader) reader).leaves()).hasSize(3);
            // after the d of the first segment nothing is in the second, and the third is better
            assertThat(visitedToSort(reader, false, null)).isEqualTo(40);
            // the g of the second segment are better than the e of the first, and nothing is in the third
            assertThat(visitedToSort(reader, true, null)).isEqualTo(40);
            assertThat(visitedToSort(reader, false, "e")).isEqualTo(20);
            assertThat(visitedToSort(reader, true, "a")).isZero();
            assertThat(visitedToSort(reader, false, "z")).isZero();
        }
        finally
        {
            mergesAllowed = true;
        }
    }

    private static long visitedToSort(ShardReader reader, boolean descending, String after) throws IOException
    {
        SortOrder order = SortOrder.of(List.of(descending ? SortOrder.Field.descending(SORT_KEY)
                                                          : SortOrder.Field.ascending(SORT_KEY)));
        BestEntries best = new BestEntries(order, 5, Long.MAX_VALUE,
                                           after == null ? null
                                                         : SortPosition.beforeToken(List.of(bytes(after)), 0));
        return reader.findBest(everyDocument(), noDocument(), TokenIntervals.ALL, best, () -> false);
    }

    /**
     * The limits of the entries are theirs: many large ones do not close the members of the filter after each use.
     */
    @Test
    public void testEntriesOfASortDoNotReduceTheFilter() throws Exception
    {
        ShardEngine engine = create(lucene, "shard");
        String padding = "x".repeat(20_000);
        List<DocumentUpdate> updates = new ArrayList<>();
        for (int i = 0; i < 300; i++)
        {
            DocumentKey key = DocumentKey.withHashedTerm(bytes("h" + i), bytes(i + padding), i);
            updates.add(DocumentUpdate.replace(DocumentDescription.document(
                key, List.of(FieldValue.ofBytes(SORT_KEY, bytes("m" + i)), FieldValue.ofBytes(STRING, bytes("x")),
                             FieldValue.ofBytes(ANY, bytes("y"))))));
        }
        engine.apply(updates);
        engine.refresh();
        QueryDescription query = and(List.of(term(STRING, bytes("x")), term(ANY, bytes("y"))));
        try (ShardReader reader = engine.acquireReader())
        {
            LuceneSearch.Memory memory = new LuceneSearch.Memory(1L << 20);
            BestEntries best = new BestEntries(SortOrder.of(List.of(SortOrder.Field.ascending(SORT_KEY))), 300,
                                               2L << 20, null);
            LuceneSearch.visit((LuceneShardReader) reader, query, TokenIntervals.ALL, memory,
                               new LuceneSort(best, memory));
            assertThat(best.entries()).hasSize((int) ((2L << 20) / best.entries().get(0).bytes()));
            assertThat(memory.closings()).isZero();
            assertThat(memory.mostBytes()).isLessThan(memory.budget());

            // the stop signal is asked among the candidates too
            AtomicInteger questions = new AtomicInteger();
            assertThatThrownBy(() -> reader.findBest(query, noDocument(), TokenIntervals.ALL, best,
                                                     () -> questions.incrementAndGet() > 8))
            .isInstanceOf(OperationStoppedException.class);
        }
    }

    @Test
    public void testSelectiveClausesLead() throws Exception
    {
        ShardEngine engine = broadAndSelective(2000);
        QueryDescription broad = term(ANY, bytes("broad"));
        List<Bytes> elements = new ArrayList<>();
        for (int token = 100; token < 110; token++)
            elements.add(bytes(String.format("e%05d", token)));
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(visited(reader, and(List.of(broad, termRange(STRING, bytes("s00100"), true, bytes("s00109"),
                                                                    true))), 10)).isEqualTo(10);
            assertThat(visited(reader, and(List.of(broad, termRange(ANY, bytes("a00100"), true, bytes("a00109"),
                                                                    true))), 10)).isEqualTo(10);
            assertThat(visited(reader, and(List.of(broad, terms(ELEMENT, elements))), 10)).isEqualTo(10);
            assertThat(visited(reader, and(List.of(broad, longRange(LONG, 100, 109))), 10)).isEqualTo(10);
            assertThat(visited(reader, broad, 2000)).isEqualTo(2000);
        }
    }

    /**
     * The search ends at its limit of visited documents inside a scan that finds no match.
     */
    @Test
    public void testLimitOfVisitedDocumentsInsideAScan() throws Exception
    {
        ShardEngine engine = broadAndSelective(2000);
        apply(engine, List.of(replace(5000)));
        engine.refresh();
        QueryDescription negation = andNot(everyDocument(), term(ANY, bytes("broad")));
        try (ShardReader reader = engine.acquireReader())
        {
            SearchRequest request = SearchRequest.builder(negation, TokenIntervals.ALL, WINDOW).maxVisited(10).build();
            try (SearchCursor cursor = reader.search(request))
            {
                assertThat(cursor.next()).isFalse();
                assertThat(cursor.isExhausted()).isFalse();
                assertThat(cursor.visited()).isEqualTo(10);
                assertThat(cursor.stopToken()).isEqualTo(9);
            }
            assertThat(visited(reader, negation, 1)).isEqualTo(2001);
        }
    }

    private static final class CountingSignal implements BooleanSupplier
    {
        private final AtomicLong questions = new AtomicLong();

        @Override
        public boolean getAsBoolean()
        {
            questions.incrementAndGet();
            return false;
        }
    }

    /**
     * Before its first candidate, a search asks the stop signal while it enumerates terms or points.
     */
    @Test
    public void testStopSignalInsideEnumerations() throws Exception
    {
        ShardEngine engine = broadAndSelective(20_000);
        QueryDescription termRange = termRange(STRING, bytes("s00001"), true, null, false);
        QueryDescription pointRange = longRange(LONG, 0, 10_000);
        QueryDescription wildcard = wildcard(STRING, Bytes.wrap(),
                                             WildcardPattern.builder().anyString().literal((byte) '5').build(), 100,
                                             false);
        try (ShardReader reader = engine.acquireReader())
        {
            for (QueryDescription query : List.of(termRange, pointRange, wildcard))
            {
                CountingSignal signal = new CountingSignal();
                try (SearchCursor cursor = reader.search(SearchRequest.builder(query, TokenIntervals.ALL, WINDOW)
                                                                      .stopped(signal).build()))
                {
                    assertThat(cursor.next()).isTrue();
                    // the first window, which aims at half the matches it may hold
                    assertThat(cursor.visited()).isEqualTo(WINDOW / 2);
                }
                assertThat(signal.questions.get()).as(query.toString()).isGreaterThan(30);

                AtomicLong questions = new AtomicLong();
                BooleanSupplier stopped = () -> questions.incrementAndGet() > 10;
                try (SearchCursor cursor = reader.search(SearchRequest.builder(query, TokenIntervals.ALL, WINDOW)
                                                                      .stopped(stopped).build()))
                {
                    assertThatThrownBy(cursor::next).isInstanceOf(OperationStoppedException.class);
                }
                assertThat(questions.get()).isEqualTo(11);
            }
        }
        assertThat(engine.failure()).isNull();
    }

    /**
     * A wildcard reads the terms that begin with its prefix and its literal start, and no other term of the field: the
     * stop signal, asked every 16 terms, tells how many were read.
     */
    @Test
    public void testWildcardsReadOnlyTheTermsOfTheirRange() throws Exception
    {
        ShardEngine engine = create(lucene, "shard");
        List<DocumentUpdate> updates = new ArrayList<>();
        for (int token = 0; token < 10_000; token++)
        {
            String own = String.format("%05d", token);
            List<FieldValue> values = new ArrayList<>(List.of(FieldValue.ofBytes(STRING, bytes(own)),
                                                              FieldValue.ofBytes(ANY, bytes("o" + own)),
                                                              FieldValue.ofBytes(ANY, bytes("q" + own))));
            // the path between two others
            if (token < 100)
                values.add(FieldValue.ofBytes(ANY, bytes("p" + own)));
            updates.add(replace(token, values.toArray(new FieldValue[0])));
        }
        apply(engine, updates);
        engine.refresh();
        WildcardPattern noStart = WildcardPattern.builder().anyString().literal((byte) '5').build();
        WildcardPattern start = WildcardPattern.builder().literal(bytes("001").array()).anyString().literal((byte) '5')
                                               .build();
        try (ShardReader reader = engine.acquireReader())
        {
            for (QueryDescription query : List.of(wildcard(ANY, bytes("p"), noStart, 100, false),
                                                  wildcard(ANY, bytes("q"), start, 100, false),
                                                  wildcard(STRING, Bytes.wrap(), start, 100, false)))
            {
                CountingSignal signal = new CountingSignal();
                SearchRequest request = SearchRequest.builder(query, TokenIntervals.ALL, 100).stopped(signal).build();
                assertThat(matches(reader, request)).hasSize(10);
                // those of 100 terms, read once for the cost and once for the documents, and the others of the search
                assertThat(signal.questions.get()).as(query.toString()).isBetween(2 * 100 / 16L, 60L);
            }
        }
    }

    /**
     * The stop signal is asked inside the documents of one term and inside the points of one cell, which can be all
     * those of a segment.
     */
    @Test
    public void testStopSignalInsideLongListsOfDocuments() throws Exception
    {
        ShardEngine engine = create(lucene, "shard");
        int documents = 70_000;
        List<DocumentUpdate> updates = new ArrayList<>();
        for (int token = 0; token < documents; token++)
            updates.add(replace(token, FieldValue.ofBytes(ANY, bytes("broad")), FieldValue.ofLong(LONG, 7)));
        apply(engine, updates);
        engine.refresh();
        int checked = 0;
        try (ShardReader reader = engine.acquireReader())
        {
            for (LeafReaderContext segment : ((LuceneShardReader) reader).leaves())
            {
                if (segment.reader().maxDoc() <= 1 << 16)
                    continue;
                checked++;
                CountingSignal signal = new CountingSignal();
                LeafReader stoppable = new StoppableReader(segment.reader(), signal);
                TermsEnum terms = stoppable.terms(ANY.name()).iterator();
                assertThat(terms.seekExact(LuceneDocuments.ref(bytes("broad")))).isTrue();
                PostingsEnum postings = terms.postings(null, PostingsEnum.NONE);
                long before = signal.questions.get();
                while (postings.nextDoc() != DocIdSetIterator.NO_MORE_DOCS)
                {
                }
                // the last call finds no document
                assertThat(signal.questions.get() - before).isEqualTo((segment.reader().maxDoc() + 1) >> 16);

                PointValues.PointTree tree = stoppable.getPointValues(LONG.name()).getPointTree();
                AtomicLong visited = new AtomicLong();
                before = signal.questions.get();
                tree.visitDocIDs(new PointValues.IntersectVisitor()
                {
                    @Override
                    public void visit(int document)
                    {
                        visited.incrementAndGet();
                    }

                    @Override
                    public void visit(int document, byte[] point)
                    {
                        visited.incrementAndGet();
                    }

                    @Override
                    public PointValues.Relation compare(byte[] min, byte[] max)
                    {
                        return PointValues.Relation.CELL_INSIDE_QUERY;
                    }
                });
                assertThat(visited.get()).isEqualTo(segment.reader().maxDoc());
                assertThat(signal.questions.get() - before).isGreaterThanOrEqualTo(1 + (visited.get() >> 16));
            }
        }
        assertThat(checked).isPositive();
    }

    /**
     * Up to 256 terms or values, the estimate of a set or a range counts each one; beyond, it is scaled from 256 of
     * them, but for a range on a field without values per document, which counts all the documents with the field.
     */
    @Test
    public void testEstimatesOfManyTermsAndPoints() throws Exception
    {
        ShardEngine engine = broadAndSelective(1000);
        List<Bytes> strings = new ArrayList<>();
        List<Bytes> catchAll = new ArrayList<>();
        List<Long> values = new ArrayList<>();
        for (int token = 0; token < 300; token++)
        {
            strings.add(bytes(String.format("s%05d", token)));
            catchAll.add(bytes(String.format("a%05d", token)));
            values.add((long) token);
        }
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(reader.estimateMatches(termRange(STRING, bytes("s00000"), true, bytes("s00255"), true)))
            .isEqualTo(256);
            assertThat(reader.estimateMatches(termRange(STRING, bytes("s00000"), true, bytes("s00256"), true)))
            .isEqualTo(257);
            assertThat(reader.estimateMatches(termRange(STRING, bytes("s00000"), false, bytes("s00299"), false)))
            .isEqualTo(298);
            assertThat(reader.estimateMatches(termRange(STRING, null, false, null, false))).isEqualTo(1000);
            assertThat(reader.estimateMatches(termRange(ANY, bytes("a00000"), true, bytes("a00255"), true)))
            .isEqualTo(256);
            assertThat(reader.estimateMatches(termRange(ANY, bytes("a00000"), true, bytes("a00256"), true)))
            .isEqualTo(1000);
            assertThat(reader.estimateMatches(terms(STRING, strings.subList(0, 256)))).isEqualTo(256);
            assertThat(reader.estimateMatches(terms(STRING, strings))).isEqualTo(300);
            assertThat(reader.estimateMatches(terms(ANY, catchAll))).isEqualTo(300);
            assertThat(reader.estimateMatches(longs(LONG, values.subList(0, 1)))).isEqualTo(1);
            assertThat(reader.estimateMatches(longs(LONG, values.subList(0, 256)))).isEqualTo(256);
            assertThat(reader.estimateMatches(longs(LONG, values))).isEqualTo(300);
            assertThat(reader.estimateMatches(longRange(LONG, Long.MIN_VALUE, Long.MAX_VALUE))).isEqualTo(1000);
            assertThat(reader.estimateMatches(longRange(LONG, 2000, 3000))).isZero();
            assertThat(reader.estimateMatches(longRange(LONG, 3, 2))).isZero();
            assertThat(reader.estimateMatches(longRange(LONG, 0, 499))).isBetween(1L, 1000L);
        }
    }

    /**
     * A set of more than 256 values, or a range of more than 256 terms, that has few documents leads a conjunction with
     * a broad term, and is estimated within a factor of two.
     */
    @Test
    public void testSetsAndRangesBeyondTheCountedTerms() throws Exception
    {
        ShardEngine engine = broadAndSelective(20_000);
        QueryDescription broad = term(ANY, bytes("broad"));
        List<Bytes> elements = new ArrayList<>();
        List<Bytes> catchAll = new ArrayList<>();
        for (int value = 0; value < 300; value++)
        {
            // 297 of them are there
            int token = value < 297 ? 31 * value : 30_000 + value;
            elements.add(bytes(String.format("e%05d", token)));
            catchAll.add(bytes(String.format("a%05d", token)));
        }
        List<Long> longs = new ArrayList<>();
        for (long value = 0; value < 997; value++)
            longs.add(20 * value);
        QueryDescription range = termRange(STRING, bytes("s01000"), true, bytes("s01999"), true);
        try (ShardReader reader = engine.acquireReader())
        {
            for (QueryDescription set : List.of(terms(ELEMENT, elements), terms(ANY, catchAll)))
            {
                assertThat(visited(reader, and(List.of(broad, set)), 297)).as(set.toString())
                                                                          .isLessThanOrEqualTo(2 * 297);
                assertThat(reader.estimateMatches(set)).isBetween(297L / 2, 2 * 297L);
            }
            assertThat(visited(reader, and(List.of(broad, longs(LONG, longs))), 997)).isLessThanOrEqualTo(2 * 997);
            assertThat(reader.estimateMatches(longs(LONG, longs))).isBetween(997L / 2, 2 * 997L);
            assertThat(visited(reader, and(List.of(broad, range)), 1000)).isLessThanOrEqualTo(2 * 1000);
            assertThat(reader.estimateMatches(range)).isBetween(1000L / 2, 2 * 1000L);
            // without values per document, a range beyond the terms that are counted is all the field
            assertThat(reader.estimateMatches(termRange(ANY, bytes("a01000"), true, bytes("a01999"), true)))
            .isEqualTo(20_000);
        }
    }

    /**
     * A wildcard costs, and is estimated at, the documents of the terms that begin with its literal start, so one with
     * a selective start leads a conjunction with a broad term, and one without a start does not.
     */
    @Test
    public void testWildcardsLeadByTheirLiteralStart() throws Exception
    {
        ShardEngine engine = broadAndSelective(20_000);
        QueryDescription broad = term(ANY, bytes("broad"));
        QueryDescription selective = term(ANY, bytes("a00125"));
        WildcardPattern start = WildcardPattern.builder().literal(bytes("s001").array()).anyString()
                                               .literal((byte) '5').build();
        WildcardPattern noStart = WildcardPattern.builder().anyString().literal(bytes("0125").array()).build();
        try (ShardReader reader = engine.acquireReader())
        {
            QueryDescription query = wildcard(STRING, Bytes.wrap(), start, 100, false);
            assertThat(reader.estimateMatches(query)).isEqualTo(100);
            assertThat(visited(reader, and(List.of(broad, query)), 10)).isLessThanOrEqualTo(20);
            query = wildcard(STRING, Bytes.wrap(), noStart, 100, false);
            assertThat(reader.estimateMatches(query)).isEqualTo(20_000);
            assertThat(visited(reader, query, 2)).isLessThanOrEqualTo(4);
            assertThat(visited(reader, and(List.of(selective, query)), 1)).isLessThanOrEqualTo(2);
            assertThat(visited(reader, and(List.of(broad, andNot(everyDocument(), query))), 19_998))
            .isLessThanOrEqualTo(20_000);
        }
    }

    /**
     * The exclusion of a negation inside a conjunction verifies the candidates of the other clause: the documents of
     * the negation are not scanned.
     */
    @Test
    public void testNegationInsideAConjunction() throws Exception
    {
        ShardEngine engine = broadAndSelective(2000);
        QueryDescription selective = termRange(STRING, bytes("s00100"), true, bytes("s00109"), true);
        QueryDescription negation = andNot(marked(VALID), term(ELEMENT, bytes("e00105")));
        QueryDescription query = or(List.of(and(List.of(selective, negation)), marked(ShardEngineTester.RECHECK)));
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(visited(reader, query, 9)).isEqualTo(10);
            assertThat(visited(reader, and(List.of(negation, selective)), 9)).isEqualTo(10);
        }
    }

    /**
     * The largest query of a filter, on 40 segments whose tokens interleave, where three documents of each segment have
     * every value of the query, so that all its leaves are opened in each segment, in several windows: a search or a
     * count never holds more than its budget, and returns what it holds; an estimate stays within its bound on the
     * work.
     */
    @Test
    public void testLargestFilterOnManySegments() throws Exception
    {
        mergesAllowed = false;
        ShardEngine engine = create(lucene, "shard");
        int segments = 40;
        for (int segment = 0; segment < segments; segment++)
        {
            List<DocumentUpdate> updates = new ArrayList<>();
            for (int i = 0; i < 10; i++)
            {
                boolean all = i % 4 == 0;
                List<FieldValue> values = new ArrayList<>();
                values.add(FieldValue.mark(VALID));
                // three documents of a segment have every value of the filter, the others none
                for (int value = 0; value < (all ? 1000 : 3); value++)
                {
                    String text = (all ? "v" : "x") + value;
                    values.add(FieldValue.ofBytes(ELEMENT, bytes(text)));
                    values.add(FieldValue.ofDouble(DOUBLE, all ? value : 5000 + value));
                    values.add(FieldValue.ofBytes(ANY, bytes(text)));
                }
                updates.add(replace((long) segments * i + segment, values.toArray(new FieldValue[0])));
            }
            apply(engine, updates);
            engine.refresh();
        }
        assertThat(engine.statistics().segments()).isEqualTo(segments);
        QueryDescription query = largestFilter();
        assertThat(leaves(query)).isGreaterThan(26_501);
        // a conjunction of the filter, which verifies three documents of each segment
        QueryDescription conjunction = ((QueryDescription.Or) ((QueryDescription.Or) query).members().get(0))
                                        .members().get(7);
        try (ShardReader reader = engine.acquireReader())
        {
            for (long budget : new long[]{ BUDGET, 16L << 20 })
            {
                for (QueryDescription searched : List.of(query, conjunction))
                    assertSearchOfManySegments(reader, searched, budget, segments, searched == conjunction);
            }

            for (QueryDescription counted : List.of(query, conjunction))
            {
                LuceneSearch.Memory memory = new LuceneSearch.Memory(16L << 20);
                assertThat(LuceneSearch.count((LuceneShardReader) reader, counted, TokenIntervals.ALL, memory))
                .isEqualTo(3 * segments);
                assertThat(memory.bytes()).isZero();
                assertThat(memory.held()).isZero();
                assertThat(memory.mostBytes()).isPositive().isLessThanOrEqualTo(memory.budget());
            }

            LuceneEstimates.Work work = new LuceneEstimates.Work();
            assertThat(LuceneEstimates.estimate(((LuceneShardReader) reader).leaves(), query, work))
            .isBetween(1L, 10L * segments);
            // the work of one more query on a field, in each sampled segment
            assertThat(work.done()).isLessThanOrEqualTo(LuceneEstimates.MAX_WORK
                                                        + (long) LuceneEstimates.MAX_SEGMENTS
                                                          * CountedTermsQuery.MAX_COUNTED_TERMS);
        }
    }

    private static void assertSearchOfManySegments(ShardReader reader, QueryDescription searched, long budget,
                                                   int segments, boolean conjunction) throws IOException
    {
        LuceneSearch.Memory memory;
        int windows;
        try (LuceneSearch cursor = new LuceneSearch((LuceneShardReader) reader,
                                                    SearchRequest.builder(searched, TokenIntervals.ALL, 100)
                                                                 .build(),
                                                    budget))
        {
            memory = cursor.memory();
            int matches = 0;
            while (cursor.next())
                matches++;
            assertThat(matches).isEqualTo(3 * segments);
            windows = cursor.windows();
        }
        assertThat(windows).isGreaterThan(1);
        assertThat(memory.bytes()).isZero();
        assertThat(memory.held()).isZero();
        assertThat(memory.weights()).isZero();
        // the plans and matchers of the conjunction count about 30 MB in each segment: the segments do not fit together
        assertThat(memory.mostBytes()).as("budget %d", budget).isPositive().isLessThanOrEqualTo(budget);
        if (conjunction && budget == BUDGET)
        {
            // those of one segment fit alone: the search releases the other segments rather than close its members
            // after each use
            assertThat(memory.closings()).isZero();
        }
        // the 3,000 leaves of a conjunction are opened at least once in each segment
        if (conjunction)
            assertThat(memory.total()).isGreaterThanOrEqualTo(segments * 3000L);
    }

    /**
     * A segment whose leaves alone take more than the budget: its documents have 999 of the 1,000 values of a
     * conjunction, so that each candidate opens most of its members. A search and a count close the members after each
     * use, never hold more than the budget, and find the documents that have them all.
     */
    @Test
    public void testSegmentLargerThanTheBudget() throws Exception
    {
        mergesAllowed = false;
        ShardEngine engine = create(lucene, "shard");
        List<DocumentUpdate> updates = new ArrayList<>();
        for (int i = 0; i < 100; i++)
        {
            List<FieldValue> values = new ArrayList<>();
            for (int value = 0; value < 1000; value++)
            {
                // one document in 10 has every value
                if (i % 10 == 0 || value != i)
                    values.add(FieldValue.ofBytes(ANY, bytes("v" + value)));
            }
            updates.add(replace(i, values.toArray(new FieldValue[0])));
        }
        apply(engine, updates);
        engine.refresh();
        List<QueryDescription> members = new ArrayList<>();
        for (int value = 0; value < 1000; value++)
            members.add(term(ANY, bytes("v" + value)));
        QueryDescription query = and(members);
        long budget = 1L << 20;
        try (ShardReader reader = engine.acquireReader())
        {
            List<String> expected = matches(reader, SearchRequest.builder(query, TokenIntervals.ALL, 7).build());
            assertThat(expected).hasSize(10);
            try (LuceneSearch cursor = new LuceneSearch((LuceneShardReader) reader,
                                                        SearchRequest.builder(query, TokenIntervals.ALL, 7).build(),
                                                        budget))
            {
                List<String> found = new ArrayList<>();
                while (cursor.next())
                    found.add(cursor.token() + " " + cursor.key());
                assertThat(found).isEqualTo(expected);
                LuceneSearch.Memory memory = cursor.memory();
                // 1,000 leaves of more than 3 KiB each
                assertThat(memory.total()).isGreaterThan(1000);
                assertThat(memory.most()).isLessThan(1000);
                assertThat(memory.mostBytes()).isPositive().isLessThanOrEqualTo(budget);
            }
            LuceneSearch.Memory memory = new LuceneSearch.Memory(budget);
            assertThat(LuceneSearch.count((LuceneShardReader) reader, query, TokenIntervals.ALL, memory))
            .isEqualTo(10);
            assertThat(memory.bytes()).isZero();
            assertThat(memory.most()).isLessThan(1000);
            assertThat(memory.mostBytes()).isPositive().isLessThanOrEqualTo(budget);
        }
    }

    /**
     * A disjunction of 1,000 conjunctions, read to the end in windows of 500 matches on 40 segments whose matchers do
     * not fit in the budget together: the segments read their matches ahead before they drop their matchers, twice as
     * many each time, so that they are opened again a few times, not in each window.
     */
    @Test
    public void testSegmentsReadAheadBeyondTheBudget() throws Exception
    {
        mergesAllowed = false;
        ShardEngine engine = create(lucene, "shard");
        int segments = 40;
        int perSegment = 1000;
        for (int segment = 0; segment < segments; segment++)
        {
            List<DocumentUpdate> updates = new ArrayList<>();
            for (int i = 0; i < perSegment; i++)
                updates.add(replace((long) segments * i + segment, FieldValue.ofBytes(ANY, bytes("t" + i)),
                                    FieldValue.mark(VALID)));
            apply(engine, updates);
            engine.refresh();
        }
        assertThat(engine.statistics().segments()).isEqualTo(segments);
        List<QueryDescription> members = new ArrayList<>();
        for (int i = 0; i < 1000; i++)
            members.add(and(List.of(term(ANY, bytes("t" + i)), marked(VALID))));
        QueryDescription query = or(members);
        int leaves = leaves(query);
        try (ShardReader reader = engine.acquireReader())
        {
            for (long budget : new long[]{ BUDGET, 16L << 20 })
            {
                try (LuceneSearch cursor = new LuceneSearch((LuceneShardReader) reader,
                                                            SearchRequest.builder(query, TokenIntervals.ALL, 500)
                                                                         .build(),
                                                            budget))
                {
                    LuceneSearch.Memory memory = cursor.memory();
                    long previous = Long.MIN_VALUE;
                    int matches = 0;
                    while (cursor.next())
                    {
                        assertThat(cursor.token()).isGreaterThan(previous);
                        previous = cursor.token();
                        matches++;
                    }
                    assertThat(matches).isEqualTo(segments * perSegment);
                    // the matchers of all the segments would take about 300 MB
                    assertThat(memory.mostBytes()).as("budget %d", budget).isLessThanOrEqualTo(budget);
                    // reopened in each of the 160 windows, they would be opened more than 10 million times
                    assertThat(memory.total()).as("budget %d", budget)
                                              .isGreaterThanOrEqualTo((long) segments * leaves)
                                              .isLessThanOrEqualTo(8L * segments * leaves);
                }
            }
        }
    }

    /**
     * Searches on many segments whose tokens interleave, with budgets from none to more than enough and windows of
     * a few matches, find the same matches in the same order, also when they stop after a few visits.
     */
    @Test
    public void testBudgetsDoNotChangeTheMatches() throws Exception
    {
        mergesAllowed = false;
        ShardEngine engine = create(lucene, "shard");
        int segments = 12;
        Random random = new Random(7);
        for (int segment = 0; segment < segments; segment++)
        {
            List<DocumentUpdate> updates = new ArrayList<>();
            for (int i = 0; i < 300; i++)
            {
                // a few tokens have documents in several segments
                long token = random.nextInt(4) == 0 ? i : (long) segments * i + segment;
                DocumentKey key = ShardEngineTester.key(token, "k" + segment + "-" + i);
                updates.add(ShardEngineTester.replace(key, FieldValue.ofBytes(ANY, bytes("t" + random.nextInt(50))),
                                                      FieldValue.mark(VALID)));
            }
            apply(engine, updates);
            engine.refresh();
        }
        List<QueryDescription> members = new ArrayList<>();
        for (int i = 0; i < 30; i++)
            members.add(and(List.of(term(ANY, bytes("t" + i)), marked(VALID))));
        List<QueryDescription> queries = List.of(or(members), terms(ANY, List.of(bytes("t1"), bytes("t2"))));
        try (ShardReader reader = engine.acquireReader())
        {
            for (QueryDescription query : queries)
            {
                for (int window : new int[]{ 1, 7, 100 })
                {
                    SearchRequest request = SearchRequest.builder(query, TokenIntervals.ALL, window).build();
                    List<String> expected = matches(reader, request, Long.MAX_VALUE);
                    assertThat(expected).isNotEmpty();
                    for (long budget : new long[]{ 0, 1 << 10, 200 << 10, 1 << 20, BUDGET })
                    {
                        // so that the matches check that the search does not hold more than the budget
                        if (budget >= 1 << 20)
                            assertThat(budget).isGreaterThanOrEqualTo(leastBytes(reader, query));
                        String description = query + " in windows of " + window + " with " + budget + " bytes";
                        assertThat(matches(reader, request, budget)).as(description).isEqualTo(expected);
                        assertThat(matchesInSteps(reader, request, 1 + random.nextInt(200), budget))
                        .as(description).isEqualTo(expected);
                    }
                }
            }
        }
    }

    /**
     * Conjunctions of disjunctions whose costing plans more queries on fields than the budget holds, on one segment:
     * 8 disjunctions of 1,000 conjunctions of three members, 24,000 queries on fields that would count more than 20 MB,
     * and, at a budget of 1 MiB, disjunctions of disjunctions of 1,200 queries on fields in all. Past the budget, a
     * costed member keeps only its cost, and is planned again at each use.
     */
    @Test
    public void testCostingStaysWithinTheBudget() throws Exception
    {
        int terms = 1000;
        ShardEngine engine = everyTermInEachDocument(terms);
        List<QueryDescription> disjunctions = new ArrayList<>();
        for (int disjunction = 0; disjunction < 8; disjunction++)
        {
            List<QueryDescription> conjunctions = new ArrayList<>();
            for (int term = 0; term < terms; term++)
            {
                Bytes other = bytes("t" + (term + disjunction + 1) % terms);
                conjunctions.add(and(List.of(term(ANY, bytes("t" + term)), marked(VALID), term(ANY, other))));
            }
            disjunctions.add(or(conjunctions));
        }
        Map<QueryDescription, Long> budgets = new LinkedHashMap<>();
        budgets.put(and(disjunctions), 16L << 20);
        budgets.put(nestedDisjunctions(), 1L << 20);
        try (ShardReader reader = engine.acquireReader())
        {
            for (Map.Entry<QueryDescription, Long> entry : budgets.entrySet())
            {
                QueryDescription query = entry.getKey();
                long budget = entry.getValue();
                assertThat(budget).isGreaterThanOrEqualTo(leastBytes(reader, query));
                try (LuceneSearch cursor = new LuceneSearch((LuceneShardReader) reader,
                                                            SearchRequest.builder(query, TokenIntervals.ALL, 100)
                                                                         .build(),
                                                            budget))
                {
                    int matches = 0;
                    while (cursor.next())
                        matches++;
                    assertThat(matches).isEqualTo(20);
                    assertThat(cursor.memory().mostBytes()).as("budget %d", budget).isLessThanOrEqualTo(budget);
                    assertThat(cursor.memory().mostWeights()).isLessThan(leaves(query));
                }
                LuceneSearch.Memory memory = new LuceneSearch.Memory(budget);
                assertThat(LuceneSearch.count((LuceneShardReader) reader, query, TokenIntervals.ALL, memory))
                .isEqualTo(20);
                assertThat(memory.mostBytes()).as("budget %d", budget).isLessThanOrEqualTo(budget);
            }
        }
    }

    /**
     * A filter whose plan fits the budget in one segment but not in all of them at once: the other segments release
     * their plans before the members of the segment searched are closed, so the search does not run in reduced mode,
     * as the count, which plans one segment at a time, does not.
     */
    @Test
    public void testOtherSegmentsAreReleasedBeforeMembersAreClosed() throws Exception
    {
        mergesAllowed = false;
        ShardEngine engine = create(lucene, "shard");
        int segments = 40;
        int perSegment = 5000;
        long id = 0;
        for (int segment = 0; segment < segments; segment++)
        {
            List<DocumentUpdate> updates = new ArrayList<>();
            for (int i = 0; i < perSegment; i++, id++)
                updates.add(replace(id, FieldValue.mark(VALID), FieldValue.ofBytes(ANY, bytes("p" + id % 1000)),
                                    FieldValue.ofBytes(ANY, bytes("q" + id % 100))));
            apply(engine, updates);
            engine.refresh();
        }
        List<QueryDescription> conjunctions = new ArrayList<>();
        for (int i = 0; i < 300; i++)
            conjunctions.add(and(List.of(term(ANY, bytes("p" + i)), term(ANY, bytes("q" + i * 7 % 100)))));
        QueryDescription query = or(conjunctions);
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(((LuceneShardReader) reader).leaves()).hasSize(segments);
            LuceneSearch.Memory alone = new LuceneSearch.Memory(BUDGET);
            long count = LuceneSearch.count((LuceneShardReader) reader, query, TokenIntervals.ALL, alone);
            assertThat(count).isPositive();
            // one segment fits with room to spare, the plans of all of them do not
            long budget = Math.max(alone.mostBytes() * 7 / 5, leastBytes(reader, query));
            LuceneSearch.Memory counted = new LuceneSearch.Memory(budget);
            assertThat(LuceneSearch.count((LuceneShardReader) reader, query, TokenIntervals.ALL, counted))
            .isEqualTo(count);
            assertThat(counted.closings()).isZero();
            for (int window : new int[]{ 100, 1000 })
            {
                readsInReducedMode.set(0);
                SearchRequest request = SearchRequest.builder(query, TokenIntervals.ALL, window).build();
                long found = 0;
                try (LuceneSearch cursor = new LuceneSearch((LuceneShardReader) reader, request, budget))
                {
                    while (cursor.next())
                        found++;
                    LuceneSearch.Memory memory = cursor.memory();
                    assertThat(memory.closings()).as("window %d", window).isZero();
                    assertThat(memory.plans()).as("segments planned again").isGreaterThan(segments);
                    assertThat(memory.mostBytes()).isLessThanOrEqualTo(budget);
                }
                assertThat(found).isEqualTo(count);
                assertThat(readsInReducedMode).hasValue(0);
            }
        }
    }

    /**
     * A search and a count in reduced mode, which close their members after each use and open them again, ask the
     * stop signal before each query on a field they plan, cost or open, and every 64 candidates. Past their deadline
     * they stop: before planning a segment when it has passed before they start, after at most one more matcher or 64
     * candidates when it passes during the read; they release what they hold, the reader is left as it was, and a read
     * that closed members before it stopped is still told as a read in reduced mode. Without a deadline they read the
     * same matches within the budget.
     */
    @Test
    public void testReadsInReducedModeStopAtTheirDeadline() throws Exception
    {
        ShardEngine engine = everyTermInEachDocument(600);
        QueryDescription query = nestedDisjunctions();
        long budget = 1L << 20;
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(budget).isGreaterThanOrEqualTo(leastBytes(reader, query));
            DirectoryReader directory = ((LuceneShardReader) reader).reader();
            int references = directory.getRefCount();
            long countQuestions = 0;
            for (boolean counted : new boolean[]{ false, true })
            {
                readsInReducedMode.set(0);
                Deadline none = new Deadline(Long.MAX_VALUE);
                assertThat(read(reader, query, counted, none, budget)).isEqualTo(20);
                assertThat(none.memory.closings()).as("members closed after use").isPositive();
                assertThat(none.memory.mostBytes()).isLessThanOrEqualTo(budget);
                assertThat(none.mostOpenedBetweenQuestions).as("matchers opened between two questions")
                                                           .isEqualTo(1);
                assertThat(none.mostVisitedBetweenQuestions).as("candidates between two questions")
                                                            .isLessThanOrEqualTo(LuceneSearch.CANDIDATES_BETWEEN_CHECKS);
                assertThat(readsInReducedMode).hasValue(counted ? 0 : 1);
                if (counted)
                    countQuestions = none.clock;

                Deadline past = new Deadline(0);
                assertThatThrownBy(() -> read(reader, query, counted, past, budget))
                .isInstanceOf(OperationStoppedException.class);
                assertThat(past.clock).isEqualTo(1);
                assertThat(past.memory.plans()).as("segments planned").isZero();
                assertThat(past.memory.total()).as("matchers opened").isZero();
                assertReleased(past.memory);
                assertThat(readsInReducedMode).hasValue(counted ? 0 : 1);

                // a clock that each question advances by one, with a deadline in the middle of the read
                long deadline = none.clock / 2;
                Deadline half = new Deadline(deadline);
                assertThatThrownBy(() -> read(reader, query, counted, half, budget))
                .isInstanceOf(OperationStoppedException.class);
                assertThat(half.clock).isEqualTo(deadline + 1);
                assertThat(half.memory.closings()).isPositive();
                assertThat(half.mostOpenedBetweenQuestions).isEqualTo(1);
                assertReleased(half.memory);
                assertThat(directory.getRefCount()).isEqualTo(references);
                // a search that stopped after closing members is a read in reduced mode
                assertThat(readsInReducedMode).hasValue(counted ? 0 : 2);
            }

            // the same through the reader, which tells the settings of a count that stopped in reduced mode
            readBytes = budget;
            readsInReducedMode.set(0);
            AtomicLong questions = new AtomicLong();
            long stopAt = countQuestions / 2;
            BooleanSupplier stopped = () -> questions.incrementAndGet() > stopAt;
            assertThatThrownBy(() -> reader.count(query, TokenIntervals.ALL, stopped))
            .isInstanceOf(OperationStoppedException.class);
            assertThat(readsInReducedMode).hasValue(1);
            readBytes = BUDGET;
            assertThat(LuceneSearch.count((LuceneShardReader) reader, query, TokenIntervals.ALL,
                                          new LuceneSearch.Memory(budget)))
            .isEqualTo(20);
        }
        assertThat(engine.failure()).isNull();
    }

    private static void assertReleased(LuceneSearch.Memory memory)
    {
        assertThat(memory.held()).as("matchers held").isZero();
        assertThat(memory.weights()).as("weights held").isZero();
        assertThat(memory.bytes()).as("bytes held").isZero();
    }

    /**
     * Reads all the matches of a query within a budget, as a search or as a count, with a deadline as stop signal.
     */
    private static long read(ShardReader reader, QueryDescription query, boolean counted, Deadline deadline,
                             long budget) throws IOException
    {
        if (counted)
        {
            deadline.memory = new LuceneSearch.Memory(budget, deadline);
            return LuceneSearch.count((LuceneShardReader) reader, query, TokenIntervals.ALL, deadline.memory);
        }
        SearchRequest request = SearchRequest.builder(query, TokenIntervals.ALL, 100).stopped(deadline).build();
        long matches = 0;
        try (LuceneSearch cursor = new LuceneSearch((LuceneShardReader) reader, request, budget))
        {
            deadline.memory = cursor.memory();
            deadline.cursor = cursor;
            while (cursor.next())
                matches++;
        }
        return matches;
    }

    /**
     * A stop signal that answers true past a deadline on a clock that each question advances by one, and keeps the
     * most matchers that the read opened, and the most candidates that a search visited, between two questions.
     */
    private static final class Deadline implements BooleanSupplier
    {
        private final long deadline;
        private LuceneSearch.Memory memory;
        @Nullable
        private LuceneSearch cursor;
        private long clock;
        private long openedAtLastQuestion;
        private long mostOpenedBetweenQuestions;
        private long visitedAtLastQuestion;
        private long mostVisitedBetweenQuestions;

        private Deadline(long deadline)
        {
            this.deadline = deadline;
        }

        @Override
        public boolean getAsBoolean()
        {
            long opened = memory.total();
            mostOpenedBetweenQuestions = Math.max(mostOpenedBetweenQuestions, opened - openedAtLastQuestion);
            openedAtLastQuestion = opened;
            if (cursor != null)
            {
                long visited = cursor.visited();
                mostVisitedBetweenQuestions = Math.max(mostVisitedBetweenQuestions, visited - visitedAtLastQuestion);
                visitedAtLastQuestion = visited;
            }
            return ++clock > deadline;
        }
    }

    /**
     * One segment of 20 documents, each with the terms {@code t0} to {@code t<terms - 1>} and {@link #VALID}.
     */
    private ShardEngine everyTermInEachDocument(int terms) throws IOException
    {
        mergesAllowed = false;
        ShardEngine engine = create(lucene, "shard");
        List<DocumentUpdate> updates = new ArrayList<>();
        for (int i = 0; i < 20; i++)
        {
            List<FieldValue> values = new ArrayList<>();
            values.add(FieldValue.mark(VALID));
            for (int term = 0; term < terms; term++)
                values.add(FieldValue.ofBytes(ANY, bytes("t" + term)));
            updates.add(replace(i, values.toArray(new FieldValue[0])));
        }
        apply(engine, updates);
        engine.refresh();
        return engine;
    }

    /**
     * A conjunction of two disjunctions of 10 disjunctions of 30 conjunctions of a term of {@code t0} to {@code t599}
     * and {@link #VALID}, whose costing does not fit 1 MiB.
     */
    private static QueryDescription nestedDisjunctions()
    {
        List<QueryDescription> nested = new ArrayList<>();
        for (int half = 0; half < 2; half++)
        {
            List<QueryDescription> groups = new ArrayList<>();
            for (int group = 0; group < 10; group++)
            {
                List<QueryDescription> conjunctions = new ArrayList<>();
                for (int term = 0; term < 30; term++)
                    conjunctions.add(and(List.of(term(ANY, bytes("t" + (half * 300 + group * 30 + term))),
                                                 marked(VALID))));
                groups.add(or(conjunctions));
            }
            nested.add(or(groups));
        }
        return and(nested);
    }

    /**
     * A set of keyword values that verifies the candidates of a rare term, in a field with far more distinct values
     * than documents: the search keeps what the set needs, not a bit per value of the field, also when its budget makes
     * it open the set again for each candidate, which the shard reader tells the settings of the table.
     */
    @Test
    public void testSetsInDocValuesKeepTheBytesOfTheSet() throws Exception
    {
        mergesAllowed = false;
        // so that the documents are written to one segment
        bufferedBytes = 1L << 30;
        ShardEngine engine = create(lucene, "shard");
        int documents = 20_000;
        int perDocument = 100;
        List<DocumentUpdate> updates = new ArrayList<>();
        for (int i = 0; i < documents; i++)
        {
            List<FieldValue> values = new ArrayList<>();
            for (int value = 0; value < perDocument; value++)
                values.add(FieldValue.ofBytes(STRING, bytes("id" + (i * perDocument + value))));
            if (i % 1000 == 0)
                values.add(FieldValue.ofBytes(ANY, bytes("rare")));
            updates.add(replace(i, values.toArray(new FieldValue[0])));
        }
        apply(engine, updates);
        engine.refresh();
        assertThat(engine.statistics().segments()).isOne();
        // the values of one rare document in two, and others
        List<Bytes> set = new ArrayList<>();
        for (int i = 0; i < 900; i++)
            set.add(bytes("id" + (i * 397L % ((long) documents * perDocument))));
        for (int i = 0; i < documents; i += 2000)
            set.add(bytes("id" + ((long) i * perDocument + 3)));
        QueryDescription values = terms(STRING, set);
        QueryDescription query = and(List.of(term(ANY, bytes("rare")), values));
        long valueBits = (long) documents * perDocument / 8;
        try (ShardReader reader = engine.acquireReader())
        {
            // the doc-values side of the set keeps the ordinals of its terms
            Query translated = LuceneQueries.field(values);
            assertThat(translated).isInstanceOf(IndexOrDocValuesQuery.class);
            Query verifier = ((IndexOrDocValuesQuery) translated).getRandomAccessQuery();
            assertThat(verifier).isInstanceOf(DocValuesSetQuery.class);
            IndexSearcher searcher = new IndexSearcher(((LuceneShardReader) reader).reader());
            Weight weight = searcher.createWeight(searcher.rewrite(verifier), ScoreMode.COMPLETE_NO_SCORES, 1);
            Scorer scorer = weight.scorerSupplier(((LuceneShardReader) reader).leaves().get(0)).get(Long.MAX_VALUE);
            assertThat(scorer).isInstanceOf(DocValuesSetQuery.SetScorer.class);
            int setSize = ((QueryDescription.Terms) values).values().size();
            assertThat(((DocValuesSetQuery.SetScorer) scorer).bytes()).isEqualTo(16 + 8L * setSize)
                                                                     .isLessThan(valueBits);

            SearchRequest request = SearchRequest.builder(query, TokenIntervals.ALL, 1000).build();
            List<String> expected = matches(reader, request, Long.MAX_VALUE);
            assertThat(expected).hasSizeGreaterThanOrEqualTo(documents / 2000);
            try (LuceneSearch cursor = new LuceneSearch((LuceneShardReader) reader, request, Long.MAX_VALUE))
            {
                while (cursor.next())
                {
                }
                // the 20 candidates of the rare term are verified in doc values
                assertThat(cursor.visited()).isEqualTo(documents / 1000);
                assertThat(cursor.memory().mostBytes()).isLessThan(valueBits);
            }

            long budget = leastBytes(reader, query);
            assertThat(budget).isLessThan(valueBits);
            readsInReducedMode.set(0);
            readBytes = budget;
            List<String> found = new ArrayList<>();
            try (SearchCursor cursor = reader.search(request))
            {
                while (cursor.next())
                    found.add(cursor.token() + " " + cursor.key());
                LuceneSearch.Memory memory = ((LuceneSearch) cursor).memory();
                assertThat(memory.total()).isGreaterThan(documents / 1000);
                assertThat(memory.closings()).isPositive();
                assertThat(memory.mostBytes()).isLessThanOrEqualTo(budget);
            }
            assertThat(found).isEqualTo(expected);
            assertThat(readsInReducedMode).hasValue(1);
            assertThat(reader.count(query, TokenIntervals.ALL, () -> false)).isEqualTo(expected.size());
            assertThat(readsInReducedMode).hasValue(2);

            readBytes = BUDGET;
            assertThat(matches(reader, request, BUDGET)).isEqualTo(expected);
            assertThat(reader.count(query, TokenIntervals.ALL, () -> false)).isEqualTo(expected.size());
            assertThat(readsInReducedMode).hasValue(2);
        }
    }

    /**
     * The first result of the largest query of a filter, on 40 segments whose documents have few of its values,
     * makes the weights of few of its leaves: a conjunction costs its members until one is cheap, and its other
     * members are planned when they verify a candidate.
     */
    @Test
    public void testFirstResultOfTheLargestFilterMakesFewWeights() throws Exception
    {
        mergesAllowed = false;
        ShardEngine engine = create(lucene, "shard");
        int segments = 40;
        Random random = new Random(1);
        for (int segment = 0; segment < segments; segment++)
        {
            List<DocumentUpdate> updates = new ArrayList<>();
            for (int i = 0; i < 200; i++)
            {
                List<FieldValue> values = new ArrayList<>();
                values.add(FieldValue.mark(VALID));
                for (int j = 0; j < 3; j++)
                {
                    int value = random.nextInt(1000);
                    values.add(FieldValue.ofBytes(ELEMENT, bytes("v" + value)));
                    values.add(FieldValue.ofBytes(ANY, bytes("v" + value)));
                }
                updates.add(replace(segments * i + segment, values.toArray(new FieldValue[0])));
            }
            apply(engine, updates);
            engine.refresh();
        }
        assertThat(engine.statistics().segments()).isEqualTo(segments);
        QueryDescription query = largestFilter();
        try (ShardReader reader = engine.acquireReader();
             SearchCursor cursor = reader.search(SearchRequest.builder(query, TokenIntervals.ALL, 100).build()))
        {
            LuceneSearch.Memory memory = ((LuceneSearch) cursor).memory();
            assertThat(cursor.next()).isTrue();
            // of more than a million: the sets, and a few members of each conjunction, in each segment
            assertThat(memory.mostWeights()).isLessThanOrEqualTo(segments * 200);
        }
    }

    /**
     * Reading everything in requests of few visits costs about the same on many segments as on one: each request
     * visits about the documents it may.
     */
    @Test
    public void testReadingEverythingInRequestsOfFewVisits() throws Exception
    {
        mergesAllowed = false;
        ShardEngine engine = create(lucene, "shard");
        int segments = 20;
        int perSegment = 20_000;
        for (int segment = 0; segment < segments; segment++)
        {
            List<DocumentUpdate> updates = new ArrayList<>();
            for (int i = 0; i < perSegment; i++)
            {
                // one document in 100 matches
                FieldValue skipped = FieldValue.ofBytes(STRING, bytes(i % 100 == 0 ? "kept" : "skipped"));
                updates.add(replace((long) segments * i + segment, FieldValue.ofBytes(ANY, bytes("broad")), skipped));
            }
            apply(engine, updates);
            engine.refresh();
        }
        assertThat(engine.statistics().segments()).isEqualTo(segments);
        QueryDescription query = andNot(term(ANY, bytes("broad")), term(STRING, bytes("skipped")));
        long maxVisited = (long) segments * perSegment / 40;
        try (ShardReader reader = engine.acquireReader())
        {
            List<TokenIntervals.Interval> left = TokenIntervals.ALL.intervals();
            int requests = 0;
            int matches = 0;
            while (!left.isEmpty())
            {
                requests++;
                SearchRequest request = SearchRequest.builder(query, TokenIntervals.of(left), 1000)
                                                     .maxVisited(maxVisited)
                                                     .build();
                try (SearchCursor cursor = reader.search(request))
                {
                    while (cursor.next())
                        matches++;
                    assertThat(cursor.visited()).isLessThanOrEqualTo(2 * maxVisited);
                    if (cursor.isExhausted())
                        break;
                    long stop = cursor.stopToken();
                    List<TokenIntervals.Interval> after = new ArrayList<>();
                    for (TokenIntervals.Interval interval : left)
                    {
                        if (interval.last() > stop)
                            after.add(new TokenIntervals.Interval(Math.max(interval.first(), stop + 1),
                                                                  interval.last()));
                    }
                    left = after;
                }
            }
            assertThat(matches).isEqualTo(segments * perSegment / 100);
            assertThat(requests).isLessThanOrEqualTo(40 + segments);
        }
    }

    /**
     * A search that reads a set of 1,000 terms, or a disjunction of them, in many windows plans each segment and opens
     * its matchers once.
     */
    @Test
    public void testSegmentsArePlannedOncePerSearch() throws Exception
    {
        mergesAllowed = false;
        ShardEngine engine = create(lucene, "shard");
        int segments = 5;
        for (int segment = 0; segment < segments; segment++)
        {
            List<DocumentUpdate> updates = new ArrayList<>();
            for (int i = 0; i < 2000; i++)
                updates.add(replace((long) segments * i + segment, FieldValue.ofBytes(ANY, bytes("t" + i % 1000))));
            apply(engine, updates);
            engine.refresh();
        }
        assertThat(engine.statistics().segments()).isEqualTo(segments);
        List<Bytes> terms = new ArrayList<>();
        List<QueryDescription> disjunction = new ArrayList<>();
        for (int i = 0; i < 1000; i++)
        {
            terms.add(bytes("t" + i));
            disjunction.add(term(ANY, bytes("t" + i)));
        }
        try (ShardReader reader = engine.acquireReader())
        {
            for (QueryDescription query : List.of(terms(ANY, terms), or(disjunction)))
            {
                try (SearchCursor cursor = reader.search(SearchRequest.builder(query, TokenIntervals.ALL, 500)
                                                                      .build()))
                {
                    LuceneSearch.Memory memory = ((LuceneSearch) cursor).memory();
                    int matches = 0;
                    while (cursor.next())
                        matches++;
                    assertThat(matches).isEqualTo(segments * 2000);
                    assertThat(memory.plans()).isEqualTo(segments);
                    assertThat(memory.total()).isEqualTo(segments);
                }
            }
        }
    }

    /**
     * A stop, or a failure to read, at any point of a search or a count of a disjunction of 100 conjunctions is what
     * the caller gets, and every matcher is released, also with no budget.
     */
    @Test
    public void testStopsAndFailuresReleaseEverything() throws Exception
    {
        mergesAllowed = false;
        ShardEngine engine = create(lucene, "shard");
        for (int segment = 0; segment < 3; segment++)
        {
            List<DocumentUpdate> updates = new ArrayList<>();
            for (int i = 0; i < 100; i++)
                updates.add(replace(3L * i + segment, FieldValue.ofBytes(ANY, bytes("t" + i)), FieldValue.mark(VALID)));
            apply(engine, updates);
            engine.refresh();
        }
        List<QueryDescription> members = new ArrayList<>();
        for (int i = 0; i < 100; i++)
            members.add(and(List.of(term(ANY, bytes("t" + i)), marked(VALID))));
        QueryDescription query = or(members);
        try (ShardReader reader = engine.acquireReader())
        {
            long[] questions = new long[1];
            BooleanSupplier counting = () -> {
                questions[0]++;
                return false;
            };
            assertThat(LuceneSearch.count((LuceneShardReader) reader, query, TokenIntervals.ALL,
                                          new LuceneSearch.Memory(BUDGET, counting)))
            .isEqualTo(300);
            long total = questions[0];
            assertThat(total).isPositive();
            for (long at = 1; at <= Math.min(total, 2000); at++)
            {
                for (boolean failure : new boolean[]{ false, true })
                {
                    IOException injected = new IOException("injected");
                    long stopAt = at;
                    long[] asked = new long[1];
                    BooleanSupplier stopped = () -> {
                        if (++asked[0] < stopAt)
                            return false;
                        if (failure)
                            throwUnchecked(injected);
                        return true;
                    };
                    Class<? extends Throwable> expected = failure ? IOException.class
                                                                  : OperationStoppedException.class;
                    SearchRequest request = SearchRequest.builder(query, TokenIntervals.ALL, 7)
                                                         .stopped(stopped)
                                                         .build();
                    long budget = at % 3 == 0 ? 0 : BUDGET;
                    LuceneSearch.Memory memory;
                    try (LuceneSearch cursor = new LuceneSearch((LuceneShardReader) reader, request, budget))
                    {
                        memory = cursor.memory();
                        Throwable thrown = catchThrowable(() -> {
                            while (cursor.next())
                            {
                            }
                        });
                        assertThat(thrown).as("search stopped at %d", stopAt).isInstanceOf(expected);
                        if (failure)
                            assertThat(thrown).isSameAs(injected);
                        assertThat(memory.held()).isZero();
                    }
                    assertThat(memory.bytes()).isZero();
                    assertWithinBudget(reader, query, memory);
                    asked[0] = 0;
                    LuceneSearch.Memory counted = new LuceneSearch.Memory(budget, stopped);
                    Throwable thrown = catchThrowable(() -> LuceneSearch.count((LuceneShardReader) reader, query,
                                                                               TokenIntervals.ALL, counted));
                    assertThat(thrown).as("count stopped at %d", stopAt).isInstanceOf(expected);
                    assertThat(counted.held()).isZero();
                    assertThat(counted.bytes()).isZero();
                    assertWithinBudget(reader, query, counted);
                }
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static <E extends Throwable> void throwUnchecked(Throwable throwable) throws E
    {
        throw (E) throwable;
    }

    /**
     * The query that the largest filter gives on a path with a dedicated field and the catch-all one: seven sets of
     * 1,000 values and nine conjunctions of 1,000 members, each one a disjunction of the dedicated fields and the
     * catch-all field, as the documents to check again.
     */
    private static QueryDescription largestFilter()
    {
        List<Bytes> strings = new ArrayList<>();
        List<Double> numbers = new ArrayList<>();
        List<Bytes> catchAll = new ArrayList<>();
        for (int value = 0; value < 1000; value++)
        {
            strings.add(bytes("v" + value));
            numbers.add((double) value);
            catchAll.add(bytes("v" + value));
            catchAll.add(bytes("w" + value));
        }
        QueryDescription cut = terms(CUT, List.of(bytes("c1"), bytes("c2"), bytes("c3"), bytes("c4")));
        List<QueryDescription> members = new ArrayList<>();
        for (int i = 0; i < 7; i++)
            members.add(or(List.of(terms(ANY, catchAll), terms(ELEMENT, strings), doubles(DOUBLE, numbers), cut)));
        for (int i = 0; i < 9; i++)
        {
            List<QueryDescription> all = new ArrayList<>();
            for (int value = 0; value < 1000; value++)
                all.add(or(List.of(terms(ANY, List.of(bytes("v" + value), bytes("w" + value))),
                                   term(ELEMENT, bytes("v" + value)),
                                   doubles(DOUBLE, List.of((double) value)))));
            members.add(or(List.of(and(all), cut)));
        }
        return or(List.of(or(members), marked(ShardEngineTester.RECHECK)));
    }

    private static int leaves(QueryDescription query)
    {
        if (query instanceof QueryDescription.And)
            return leaves(((QueryDescription.And) query).members());
        if (query instanceof QueryDescription.Or)
            return leaves(((QueryDescription.Or) query).members());
        if (query instanceof QueryDescription.AndNot)
            return leaves(((QueryDescription.AndNot) query).included())
                   + leaves(((QueryDescription.AndNot) query).excluded());
        return 1;
    }

    private static int leaves(List<QueryDescription> members)
    {
        int leaves = 0;
        for (QueryDescription member : members)
            leaves += leaves(member);
        return leaves;
    }

    /**
     * Queries on fields are estimated in the largest segments only, and scaled to the documents of all of them.
     */
    @Test
    public void testEstimatesFromTheLargestSegments() throws Exception
    {
        mergesAllowed = false;
        ShardEngine engine = create(lucene, "shard");
        int token = 0;
        for (int segment = 0; segment < LuceneEstimates.MAX_SEGMENTS + 2; segment++)
        {
            List<DocumentUpdate> updates = new ArrayList<>();
            int size = segment == 0 ? 10 : 100;
            for (int i = 0; i < size; i++)
            {
                FieldValue where = FieldValue.ofBytes(ANY, bytes(segment == 0 ? "small" : "large"));
                updates.add(replace(token++, where, FieldValue.ofBytes(ANY, bytes("everywhere"))));
            }
            apply(engine, updates);
            engine.refresh();
        }
        assertThat(engine.statistics().segments()).isEqualTo(LuceneEstimates.MAX_SEGMENTS + 2);
        try (ShardReader reader = engine.acquireReader())
        {
            assertThat(reader.estimateMatches(everyDocument())).isEqualTo(910);
            assertThat(reader.estimateMatches(term(ANY, bytes("everywhere")))).isEqualTo(910);
            assertThat(reader.estimateMatches(term(ANY, bytes("small")))).isZero();
            assertThat(reader.estimateMatches(term(ANY, bytes("large")))).isEqualTo(910);
            assertThat(matches(reader, term(ANY, bytes("small")))).hasSize(10);
        }
    }
}
