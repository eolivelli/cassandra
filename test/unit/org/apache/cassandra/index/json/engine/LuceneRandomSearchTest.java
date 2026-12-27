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
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.Test;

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

/**
 * Random searches of the Lucene engine, against those of {@link InMemoryShardEngine}.
 */
public class LuceneRandomSearchTest extends LuceneSearchTester
{
    private static final String FIRST_SEED_PROPERTY = "cassandra.test.json_engine.first_seed";
    private static final String SEEDS_PROPERTY = "cassandra.test.json_engine.seeds";
    private static final String LARGE_SEEDS_PROPERTY = "cassandra.test.json_engine.large_seeds";
    private static final int SEEDS = 12;
    private static final int LARGE_SEEDS = 3;
    private static final int STEPS = 300;
    private static final int QUERIES_PER_CHECK = 25;

    /** A sort key with many documents for each of its values. */
    private static final FieldDescription FEW_SORT_KEY = FieldDescription.of("o:1f:few", FieldType.SORT_KEY);
    private static final List<Bytes> FEW_TERMS = List.of(bytes("t10"), bytes("t20"), bytes("t30"));

    private static long property(String name, long defaultValue)
    {
        return Long.getLong(name, defaultValue); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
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
        if (seeds == SEEDS)
        {
            assertThat(leftOut).isGreaterThan(50);
            assertThat(refused).isBetween(50L, withMarks / 2);
        }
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

    /** The searches whose query had marks, those that failed for their terms and those with more matches than it. */
    private long withMarks;
    private long refused;
    private long leftOut;

    private final class RandomRun
    {
        private final long seed;
        private final Shape shape;
        private final Random random;
        /** For the sort key with few values. */
        private final Random fewRandom;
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
            this.fewRandom = new Random(~seed);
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
            checkMembersLeftOut(luceneReader, referenceReader, request);
            long count = referenceReader.count(query, intervals, () -> false);
            assertThat(luceneReader.count(query, intervals, () -> false)).as(description).isEqualTo(count);
            long max = Math.max(1, count + checks % 3 - 1);
            AtomicLong visited = new AtomicLong();
            assertThat(luceneReader.count(query, intervals, max, visited::addAndGet, () -> false))
            .as(description).isEqualTo(Math.min(count, max));
            assertThat(visited.get()).as(description).isGreaterThanOrEqualTo(Math.min(count, max));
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
         * With members that may be left out and few terms to read, the matches are at least those of the query and at
         * most those of the query without these members, or the search fails for its terms.
         */
        private void checkMembersLeftOut(ShardReader luceneReader, ShardReader referenceReader, SearchRequest request)
        throws IOException
        {
            QueryDescription query = and(List.of(randomWildcard(), request.query()));
            QueryDescription marked = withMarks(query, false);
            String description = context() + " query=" + marked + " intervals=" + request.intervals();
            withMarks++;
            SearchRequest.Builder exact = SearchRequest.builder(query, request.intervals(), WINDOW);
            SearchRequest.Builder most = SearchRequest.builder(withMarks(query, true), request.intervals(), WINDOW);
            SearchRequest.Builder left = SearchRequest.builder(marked, request.intervals(), request.maxWindowMatches())
                                                      .mayLeaveMembersOut();
            if (request.withTombstones())
            {
                exact.withTombstones();
                most.withTombstones();
                left.withTombstones();
            }
            PatternTerms patterns = new PatternTerms(random.nextInt(2 * shape.terms.size()), 1 + random.nextInt(3));
            List<String> matches = new ArrayList<>();
            LuceneShardReader reader = (LuceneShardReader) luceneReader;
            try (LuceneSearch cursor = new LuceneSearch(reader, left.build(), budget, patterns))
            {
                while (cursor.next())
                    matches.add(cursor.token() + " " + cursor.key());
            }
            catch (TooManyTermsException e)
            {
                refused++;
                return;
            }
            List<String> expected = matches(referenceReader, exact.build());
            assertThat(matches).as(description).containsAll(expected);
            assertThat(matches(referenceReader, most.build())).as(description).containsAll(matches);
            if (matches.size() > expected.size())
                leftOut++;
        }

        /**
         * @param leaveOut whether to leave out the members that may be, rather than to mark them
         */
        private QueryDescription withMarks(QueryDescription query, boolean leaveOut)
        {
            if (query instanceof QueryDescription.Or)
            {
                List<QueryDescription> members = new ArrayList<>();
                for (QueryDescription member : ((QueryDescription.Or) query).members())
                    members.add(withMarks(member, leaveOut));
                return or(members);
            }
            if (!(query instanceof QueryDescription.And))
                return query;
            List<QueryDescription> members = new ArrayList<>();
            BitSet marks = new BitSet();
            for (QueryDescription member : ((QueryDescription.And) query).members())
            {
                boolean isMarked = hasWildcard(member);
                if (isMarked && leaveOut)
                    continue;
                marks.set(members.size(), isMarked);
                members.add(withMarks(member, leaveOut));
            }
            if (marks.cardinality() == members.size())
                members.add(everyDocument());
            return and(members, marks);
        }

        private boolean hasWildcard(QueryDescription query)
        {
            if (query instanceof QueryDescription.AndNot)
                return hasWildcard(((QueryDescription.AndNot) query).included())
                       || hasWildcard(((QueryDescription.AndNot) query).excluded());
            List<QueryDescription> members = query instanceof QueryDescription.And
                                             ? ((QueryDescription.And) query).members()
                                             : query instanceof QueryDescription.Or
                                               ? ((QueryDescription.Or) query).members()
                                               : List.of();
            for (QueryDescription member : members)
            {
                if (hasWildcard(member))
                    return true;
            }
            return query instanceof QueryDescription.Wildcard;
        }

        /**
         * The best entries after a random position, and all of them in pages.
         */
        private void checkBest(ShardReader luceneReader, ShardReader referenceReader, QueryDescription query,
                               TokenIntervals intervals, String description) throws IOException
        {
            List<SortOrder.Field> fields = new ArrayList<>();
            List<FieldDescription> sorted = new ArrayList<>(random.nextBoolean() ? List.of(SORT_KEY)
                                                                                 : List.of(OTHER_SORT_KEY, SORT_KEY));
            for (FieldDescription field : sorted)
                fields.add(random.nextBoolean() ? SortOrder.Field.ascending(field) : SortOrder.Field.descending(field));
            if (fewRandom.nextBoolean())
            {
                sorted.add(0, FEW_SORT_KEY);
                fields.add(0, fewRandom.nextBoolean() ? SortOrder.Field.ascending(FEW_SORT_KEY)
                                                      : SortOrder.Field.descending(FEW_SORT_KEY));
            }
            SortOrder order = SortOrder.of(fields);
            List<SortPosition> all = best(referenceReader, query, intervals,
                                          new BestEntries(order, Integer.MAX_VALUE, Long.MAX_VALUE, null));

            SortPosition after = null;
            if (random.nextInt(4) != 0)
            {
                List<Bytes> sortKeys = new ArrayList<>();
                for (FieldDescription field : sorted)
                {
                    if (field == FEW_SORT_KEY)
                        sortKeys.add(fewTerm());
                    else
                        sortKeys.add(random.nextInt(4) == 0 ? bytes("t" + random.nextInt(100)) : randomTerm());
                }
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
            QueryDescription sorted = andNot(query, marked(UNSORTED));
            QueryDescription sortable = andNot(everyDocument(), marked(UNSORTED));
            if (reader instanceof LuceneShardReader)
            {
                LuceneSearch.Memory memory = new LuceneSearch.Memory(budget);
                LuceneSearch.visit((LuceneShardReader) reader, sorted, intervals, memory,
                                   new LuceneSort(best, sortable, memory, pick(List.of(LuceneSort.Way.values()))));
                assertThat(memory.bytes()).isZero();
                assertWithinBudget(reader, sorted, memory);
            }
            else
            {
                reader.findBest(sorted, sortable, intervals, best, () -> false);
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

        private Bytes fewTerm()
        {
            return FEW_TERMS.get(fewRandom.nextInt(FEW_TERMS.size()));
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
            boolean isUnsorted = !hasSortKey || !hasOtherSortKey || random.nextInt(8) == 0;
            if (fewRandom.nextInt(12) != 0)
                values.add(FieldValue.ofBytes(FEW_SORT_KEY, fewTerm()));
            else
                isUnsorted = true;
            if (isUnsorted)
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
}
