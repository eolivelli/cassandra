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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import org.junit.Test;

import static org.apache.cassandra.index.json.engine.QueryDescription.and;
import static org.apache.cassandra.index.json.engine.QueryDescription.andNot;
import static org.apache.cassandra.index.json.engine.QueryDescription.everyDocument;
import static org.apache.cassandra.index.json.engine.QueryDescription.marked;
import static org.apache.cassandra.index.json.engine.QueryDescription.pointRange;
import static org.apache.cassandra.index.json.engine.QueryDescription.term;
import static org.apache.cassandra.index.json.engine.QueryDescription.termRange;
import static org.apache.cassandra.index.json.engine.QueryDescription.wildcard;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.ANY;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.ANY_NUMBER;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.ELEMENT;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.RECHECK;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.SORT_KEY;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.STRING;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The work that a sort of the Lucene engine does to find its entries.
 */
public class LuceneSortTest extends LuceneSearchTester
{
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
            // the documents of the e only
            assertThat(visitedToSort(reader, false, "e")).isEqualTo(10);
            assertThat(visitedToSort(reader, true, "a")).isZero();
            assertThat(visitedToSort(reader, false, "z")).isZero();
        }
        finally
        {
            mergesAllowed = true;
        }
    }

    /**
     * A selective range or set of terms leads a conjunction with a broad term, though Lucene gives it a cost of about
     * the size of its field.
     */
    private static long visitedToSort(ShardReader reader, boolean descending, String after) throws IOException
    {
        SortOrder order = SortOrder.of(List.of(descending ? SortOrder.Field.descending(SORT_KEY)
                                                          : SortOrder.Field.ascending(SORT_KEY)));
        BestEntries best = new BestEntries(order, 5, Long.MAX_VALUE,
                                           after == null ? null
                                                         : SortPosition.beforeToken(List.of(bytes(after)), 0));
        return reader.findBest(everyDocument(), everyDocument(), TokenIntervals.ALL, best, () -> false);
    }

    private static final FieldDescription THIRD_SORT_KEY = FieldDescription.of("o:1f:r", FieldType.SORT_KEY);
    private static final int SIZE = 20_000;

    /**
     * A segment with one document per token.
     */
    private ShardEngine sorted(DocumentUpdate... others) throws IOException
    {
        ShardEngine engine = create(lucene, "shard");
        List<DocumentUpdate> updates = new ArrayList<>();
        for (int i = 0; i < SIZE; i++)
        {
            int rank = i * 7919 % SIZE;
            List<FieldValue> values = new ArrayList<>();
            values.add(FieldValue.ofBytes(SORT_KEY, bytes("v" + i % 5)));
            values.add(FieldValue.ofBytes(OTHER_SORT_KEY, bytes(String.format("%05d", rank))));
            values.add(FieldValue.ofBytes(THIRD_SORT_KEY, bytes("w" + i / 5 % 5)));
            values.add(FieldValue.ofBytes(STRING, bytes(i % 2 == 0 ? "even" : "odd")));
            // in the documents that are last by the second sort key only
            values.add(FieldValue.ofBytes(ANY, bytes(rank >= SIZE / 2 ? "high" : "low")));
            values.add(FieldValue.ofBytes(ANY, bytes(String.format("x%05d", i * 31 % SIZE))));
            values.add(FieldValue.ofBytes(ANY_NUMBER, point(0, i * 31 % SIZE)));
            values.add(FieldValue.ofBytes(ELEMENT, bytes("e" + i % 1000)));
            updates.add(replace(i, values.toArray(new FieldValue[0])));
        }
        updates.addAll(List.of(others));
        engine.apply(updates);
        engine.refresh();
        return engine;
    }

    private static final SortOrder.Field FEW = SortOrder.Field.descending(SORT_KEY);
    private static final SortOrder.Field UNIQUE = SortOrder.Field.ascending(OTHER_SORT_KEY);

    /**
     * The documents examined for 20 entries of a segment of 20,000, by a walk, a walk that is given up and a scan.
     */
    @Test
    public void testDocumentsExaminedByASort() throws Exception
    {
        ShardEngine engine = sorted();
        try (LuceneShardReader reader = (LuceneShardReader) engine.acquireReader())
        {
            assertThat(reader.leaves()).hasSize(1);
            assertThat(examined(reader, everyDocument(), FEW)).isLessThan(100);
            assertThat(examined(reader, everyDocument(), UNIQUE)).isLessThan(100);
            assertThat(examined(reader, term(STRING, bytes("odd")), UNIQUE)).isLessThan(200);
            // the first sort key has 4,000 documents per value
            assertThat(examined(reader, everyDocument(), FEW, UNIQUE)).isLessThan(1000);
            assertThat(examined(reader, everyDocument(), UNIQUE, FEW)).isLessThan(100);
            // 800 documents have the first values of the two sort keys, and are read by their terms of the third one
            assertThat(examined(reader, everyDocument(), FEW, SortOrder.Field.descending(THIRD_SORT_KEY), UNIQUE))
            .isLessThan(1500);
            // 20 documents match: a scan of these
            assertThat(examined(reader, term(ELEMENT, bytes("e7")), UNIQUE)).isEqualTo(20);
            // the first half by the sort key does not match: the walk is given up, then the matches are scanned
            assertThat(examined(reader, term(ANY, bytes("high")), UNIQUE)).isBetween(SIZE / 2L, SIZE / 2L + 1000);
            // a part of the tokens, whose documents are next to each other in the documents of a value
            TokenIntervals part = TokenIntervals.of(5000, 5999);
            assertThat(examined(reader, everyDocument(), part, 20, new CountingSignal(), FEW)).isLessThan(100);
        }
    }

    /**
     * The documents that lack a sort key are found once for a segment, and once more for each view of it those that a
     * sort has to look at: neither tombstones, nor documents that are not to be sorted, nor replaced ones.
     */
    @Test
    public void testDocumentsWithoutSortKeyAreKept() throws Exception
    {
        int others = 1000;
        List<DocumentUpdate> withoutSortKey = new ArrayList<>();
        withoutSortKey.add(DocumentUpdate.replace(DocumentDescription.tombstone(ShardEngineTester.key(1, "t"),
                                                                                List.of())));
        for (int i = 1; i <= others; i++)
            withoutSortKey.add(replace(-i, FieldValue.mark(RECHECK)));
        ShardEngine engine = sorted(withoutSortKey.toArray(new DocumentUpdate[0]));
        QueryDescription sortable = andNot(everyDocument(), marked(RECHECK));
        try (LuceneShardReader old = (LuceneShardReader) engine.acquireReader())
        {
            assertThat(old.leaves()).hasSize(1);
            assertThat(old.withoutSortKey().segments()).isZero();
            for (int i = 0; i < 2; i++)
            {
                assertThat(examinedOf(old, sortable, sortable)).isLessThan(100);
                assertThat(old.withoutSortKey().segments()).isEqualTo(1);
                assertThat(old.withoutSortKey().views()).isEqualTo(1);
            }
            assertThatThrownBy(() -> examinedOf(old, everyDocument(), everyDocument()))
            .isInstanceOf(MissingSortKeyException.class);
            // one that does not match is examined
            QueryDescription odd = term(STRING, bytes("odd"));
            assertThat(examinedOf(old, odd, everyDocument()) - examinedOf(old, odd, sortable)).isEqualTo(others);

            // the segment stays, with all of these replaced in the next view
            withoutSortKey.clear();
            for (int i = 1; i <= others; i++)
                withoutSortKey.add(replace(-i, FieldValue.ofBytes(OTHER_SORT_KEY, bytes("9" + i))));
            engine.apply(withoutSortKey);
            engine.refresh();
            try (LuceneShardReader reader = (LuceneShardReader) engine.acquireReader())
            {
                assertThat(reader.leaves()).hasSize(2);
                assertThat(examinedOf(reader, everyDocument(), everyDocument())).isLessThan(200);
                assertThat(reader.withoutSortKey().segments()).isEqualTo(1);
                assertThat(reader.withoutSortKey().views()).isEqualTo(2);
            }
            // which are in the earlier one still
            assertThatThrownBy(() -> examinedOf(old, everyDocument(), everyDocument()))
            .isInstanceOf(MissingSortKeyException.class);
            engine.deleteAll();
            engine.refresh();
        }
        try (LuceneShardReader reader = (LuceneShardReader) engine.acquireReader())
        {
            assertThat(reader.withoutSortKey().segments()).isZero();
            assertThat(reader.withoutSortKey().views()).isZero();
        }
    }

    private static long examinedOf(LuceneShardReader reader, QueryDescription query, QueryDescription sortable)
    throws IOException
    {
        BestEntries best = new BestEntries(SortOrder.of(List.of(UNIQUE)), 20, Long.MAX_VALUE, null);
        long examined = reader.findBest(query, sortable, TokenIntervals.ALL, best, () -> false);
        assertThat(best.entries()).hasSize(20);
        return examined;
    }

    private static long examined(LuceneShardReader reader, QueryDescription query, SortOrder.Field... fields)
    throws IOException
    {
        return examined(reader, query, TokenIntervals.ALL, 20, new CountingSignal(), fields);
    }

    private static long examined(LuceneShardReader reader, QueryDescription query, TokenIntervals tokens,
                                 int maxEntries, CountingSignal signal, SortOrder.Field... fields) throws IOException
    {
        SortOrder order = SortOrder.of(List.of(fields));
        BestEntries best = new BestEntries(order, maxEntries, Long.MAX_VALUE, null);
        long examined = reader.findBest(query, everyDocument(), tokens, best, signal);
        assertThat(best.entries()).hasSize(maxEntries).isEqualTo(scanned(reader, query, tokens, order, maxEntries));
        return examined;
    }

    private static List<SortPosition> scanned(LuceneShardReader reader, QueryDescription query, TokenIntervals tokens,
                                              SortOrder order, int maxEntries) throws IOException
    {
        BestEntries scanned = new BestEntries(order, maxEntries, Long.MAX_VALUE, null);
        LuceneSearch.Memory memory = new LuceneSearch.Memory(BUDGET);
        LuceneSearch.visit(reader, query, tokens, memory, new LuceneSort(scanned, everyDocument(), memory, LuceneSort.Way.SCAN));
        return scanned.entries();
    }

    /**
     * A sort by a key with few values and another one gives the entries of a scan, from every position.
     */
    @Test
    public void testPagesOfASortWithTies() throws Exception
    {
        ShardEngine engine = sorted();
        List<QueryDescription> queries = List.of(everyDocument(), term(STRING, bytes("odd")),
                                                 term(ANY, bytes("high")),
                                                 termRange(ANY, bytes("x00000"), true, bytes("x02000"), false),
                                                 term(ELEMENT, bytes("e7")));
        try (LuceneShardReader reader = (LuceneShardReader) engine.acquireReader())
        {
            for (QueryDescription query : queries)
            {
                for (FieldDescription second : List.of(OTHER_SORT_KEY, THIRD_SORT_KEY))
                {
                    for (int directions = 0; directions < 4; directions++)
                    {
                        SortOrder order = SortOrder.of(List.of(field(SORT_KEY, (directions & 1) != 0),
                                                               field(second, (directions & 2) != 0)));
                        List<SortPosition> all = scanned(reader, query, TokenIntervals.ALL, order, SIZE);
                        for (int maxEntries : new int[]{ 1, 20, 1000 })
                        {
                            for (int from : new int[]{ 0, 1, all.size() / 5 - 1, all.size() / 3, all.size() - 10 })
                            {
                                BestEntries best = new BestEntries(order, maxEntries, Long.MAX_VALUE,
                                                                   from == 0 ? null : all.get(from - 1));
                                reader.findBest(query, everyDocument(), TokenIntervals.ALL, best, () -> false);
                                assertThat(best.entries())
                                .as("%d of %s by %s from %d", maxEntries, query, order, from)
                                .isEqualTo(all.subList(from, Math.min(all.size(), from + maxEntries)));
                            }
                        }
                    }
                }
            }
        }
    }

    private static SortOrder.Field field(FieldDescription field, boolean descending)
    {
        return descending ? SortOrder.Field.descending(field) : SortOrder.Field.ascending(field);
    }

    /**
     * A tie group with thousands of documents neither ends a walk nor is read whole: 32 entries of two segments of
     * 64,000 documents, by keys with 10 and 7 values.
     */
    @Test
    public void testATieGroupDoesNotEndAWalk() throws Exception
    {
        mergesAllowed = false;
        int size = 64_000;
        ShardEngine engine = create(lucene, "shard");
        for (int segment = 0; segment < 2; segment++)
        {
            List<DocumentUpdate> updates = new ArrayList<>();
            for (int i = segment * size; i < (segment + 1) * size; i++)
            {
                Bytes unique = bytes(String.format("%06d", i * 7919L % (2 * size)));
                updates.add(replace(i, FieldValue.ofBytes(SORT_KEY, bytes("v" + i % 10)),
                                    FieldValue.ofBytes(THIRD_SORT_KEY, bytes("w" + i % 7)),
                                    FieldValue.ofBytes(OTHER_SORT_KEY, unique),
                                    FieldValue.ofBytes(STRING, bytes(i / 70 % 2 == 0 ? "even" : "odd"))));
            }
            apply(engine, updates);
            engine.refresh();
        }
        SortOrder.Field sevenValues = SortOrder.Field.descending(THIRD_SORT_KEY);
        QueryDescription half = term(STRING, bytes("odd"));
        try (LuceneShardReader reader = (LuceneShardReader) engine.acquireReader())
        {
            assertThat(reader.leaves()).hasSize(2);
            assertThat(examined(reader, everyDocument(), TokenIntervals.ALL, 32, new CountingSignal(), FEW, UNIQUE))
            .isLessThan(2000);
            assertThat(examined(reader, half, TokenIntervals.ALL, 32, new CountingSignal(), sevenValues, UNIQUE))
            .isLessThan(2000);
        }
        finally
        {
            mergesAllowed = true;
        }
    }

    /**
     * When many entries are wanted from a tie group, the terms of the next sort key would be more work than its
     * documents.
     */
    @Test
    public void testATieGroupIsReadWholeWhenThatCostsLess() throws Exception
    {
        ShardEngine engine = sorted();
        QueryDescription query = term(STRING, bytes("odd"));
        SortOrder order = SortOrder.of(List.of(FEW, UNIQUE));
        try (LuceneShardReader reader = (LuceneShardReader) engine.acquireReader())
        {
            assertThat(examined(reader, query, TokenIntervals.ALL, 500, new CountingSignal(), FEW, UNIQUE))
            .isBetween(4000L, 4100L);

            LuceneSearch.Memory memory = new LuceneSearch.Memory(BUDGET);
            BestEntries best = new BestEntries(order, 500, Long.MAX_VALUE, null);
            assertThat(LuceneSearch.visit(reader, query, TokenIntervals.ALL, memory,
                                          new LuceneSort(best, everyDocument(), memory, LuceneSort.Way.WALK)))
            .isGreaterThan(4500);
        }
    }

    /**
     * A walk reads the terms or the points of a filter once, though it opens the filter for each batch of documents.
     * The signal is asked every 16 terms.
     */
    @Test
    public void testAWalkBuildsTheDocumentsOfAFilterOnce() throws Exception
    {
        ShardEngine engine = sorted();
        try (LuceneShardReader reader = (LuceneShardReader) engine.acquireReader())
        {
            CountingSignal signal = new CountingSignal();
            QueryDescription numbers = pointRange(ANY_NUMBER, point(0, 0), point(0, 9_999));
            assertThat(examined(reader, numbers, TokenIntervals.ALL, 1000, signal, FEW)).isLessThan(4100);
            assertThat(signal.questions.get()).isLessThan(200);

            signal = new CountingSignal();
            QueryDescription strings = termRange(ANY, bytes("x00000"), true, bytes("x10000"), false);
            assertThat(examined(reader, strings, TokenIntervals.ALL, 1000, signal, FEW)).isLessThan(4100);
            assertThat(signal.questions.get()).isBetween(10_000 / 16L, 2 * 10_000 / 16L);

            // few terms, found among all those of the range
            signal = new CountingSignal();
            WildcardPattern pattern = WildcardPattern.builder().anyString().literal(bytes("7777").array()).build();
            examined(reader, wildcard(ANY, bytes("x"), pattern, 1000, false), TokenIntervals.ALL, 2, signal, FEW);
            // the second time as the documents of these terms
            assertThat(signal.questions.get()).isLessThan(3 * SIZE / 16L);
        }
    }

    /**
     * When the documents of a filter do not fit in the memory of the read, each batch builds them again, which ends
     * the walk.
     */
    @Test
    public void testAWalkThatBuildsTheDocumentsOfAFilterAgainIsGivenUp() throws Exception
    {
        ShardEngine engine = sorted();
        QueryDescription strings = termRange(ANY, bytes("x00000"), true, bytes("x10000"), false);
        SortOrder order = SortOrder.of(List.of(FEW));
        try (LuceneShardReader reader = (LuceneShardReader) engine.acquireReader())
        {
            CountingSignal signal = new CountingSignal();
            LuceneSearch.Memory memory = new LuceneSearch.Memory(1, signal);
            BestEntries best = new BestEntries(order, 1000, Long.MAX_VALUE, null);
            long examined = LuceneSearch.visit(reader, strings, TokenIntervals.ALL, memory,
                                               new LuceneSort(best, everyDocument(), memory));
            assertThat(best.entries()).isEqualTo(scanned(reader, strings, TokenIntervals.ALL, order, 1000));
            // two batches and the scan
            assertThat(examined).isBetween(SIZE / 2L, SIZE / 2L + 32 + 64);
            assertThat(signal.questions.get()).isLessThan(4 * 10_000 / 16);
            assertThat(memory.bytes()).isZero();
        }
    }

    /**
     * Entries that another shard finds meanwhile end the read of a segment, or leave out its documents, also when there
     * was none before it.
     */
    @Test
    public void testEntriesFoundMeanwhileAreUsedInsideASegment() throws Exception
    {
        ShardEngine engine = sorted();
        SortOrder order = SortOrder.of(List.of(UNIQUE));
        try (LuceneShardReader reader = (LuceneShardReader) engine.acquireReader())
        {
            for (LuceneSort.Way way : List.of(LuceneSort.Way.WALK, LuceneSort.Way.SCAN))
            {
                // as many as the documents of the segment, so that these alone do not make a bound
                BestEntries best = new BestEntries(order, SIZE + 1, Long.MAX_VALUE, null);
                AtomicInteger questions = new AtomicInteger();
                BooleanSupplier signal = () -> {
                    if (questions.incrementAndGet() == 8)
                    {
                        for (int i = 0; i <= SIZE; i++)
                            best.add(new SortPosition(List.of(bytes("!")), i, bytes("key" + i)));
                    }
                    return false;
                };
                LuceneSearch.Memory memory = new LuceneSearch.Memory(BUDGET, signal);
                LuceneSort sort = new LuceneSort(best, everyDocument(), memory, way);
                List<Boolean> lastIsWanted = new ArrayList<>();
                long examined = LuceneSearch.visit(reader, everyDocument(), TokenIntervals.ALL, memory, segment -> {
                    sort.visit(segment);
                    if (way == LuceneSort.Way.SCAN)
                        lastIsWanted.add(sort.isWanted(SIZE - 1));
                });
                assertThat(questions.get()).isGreaterThan(8);
                if (way == LuceneSort.Way.SCAN)
                    assertThat(lastIsWanted).containsExactly(false);
                else
                    assertThat(examined).isLessThan(SIZE / 4);
            }
        }
    }

    /**
     * A walk that reaches the last term examines nothing else: the documents without a sort key come first, and a
     * tombstone is not one of them.
     */
    @Test
    public void testATombstoneIsNotExaminedByAWalk() throws Exception
    {
        ShardEngine engine = sorted(DocumentUpdate.replace(
            DocumentDescription.tombstone(ShardEngineTester.key(SIZE), List.of())));
        try (LuceneShardReader reader = (LuceneShardReader) engine.acquireReader())
        {
            assertThat(reader.leaves()).hasSize(1);
            SortPosition after = SortPosition.beforeToken(List.of(bytes(String.valueOf(SIZE - 11))), 0);
            BestEntries best = new BestEntries(SortOrder.of(List.of(UNIQUE)), 20, Long.MAX_VALUE, after);
            assertThat(reader.findBest(everyDocument(), everyDocument(), TokenIntervals.ALL, best, () -> false))
            .isEqualTo(11);
            assertThat(best.entries()).hasSize(11);
            assertThat(best.isExhausted()).isTrue();
        }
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
                               new LuceneSort(best, everyDocument(), memory));
            assertThat(best.entries()).hasSize((int) ((2L << 20) / best.entries().get(0).bytes()));
            assertThat(memory.closings()).isZero();
            assertThat(memory.mostBytes()).isLessThan(memory.budget());

            // the stop signal is asked among the candidates too
            AtomicInteger questions = new AtomicInteger();
            assertThatThrownBy(() -> reader.findBest(query, everyDocument(), TokenIntervals.ALL, best,
                                                     () -> questions.incrementAndGet() > 8))
            .isInstanceOf(OperationStoppedException.class);
        }
    }
}
