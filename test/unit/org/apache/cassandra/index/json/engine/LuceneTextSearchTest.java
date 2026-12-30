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
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import org.assertj.core.data.Percentage;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.apache.cassandra.index.json.engine.QueryDescription.and;
import static org.apache.cassandra.index.json.engine.QueryDescription.andNot;
import static org.apache.cassandra.index.json.engine.QueryDescription.everyDocument;
import static org.apache.cassandra.index.json.engine.QueryDescription.noDocument;
import static org.apache.cassandra.index.json.engine.QueryDescription.or;
import static org.apache.cassandra.index.json.engine.QueryDescription.term;
import static org.apache.cassandra.index.json.engine.ReferenceScores.word;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.STRING;
import static org.apache.cassandra.index.json.engine.ShardEngineTester.TEXT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The searches by score of several shards, against {@link ReferenceScores}.
 */
public class LuceneTextSearchTest extends LuceneSearchTester
{
    private static final String[] WORDS = { "a", "b", "c", "d", "e", "f", "g", "h" };

    private ReferenceScores scores = new ReferenceScores();
    private final Map<DocumentKey, Written> current = new HashMap<>();
    /** The documents written since the last refresh of each shard. */
    private final Map<Integer, List<Written>> pending = new HashMap<>();
    private final List<List<Written>> segments = new ArrayList<>();
    private final List<ShardEngine> engines = new ArrayList<>();

    @Before
    public void refuseMerges()
    {
        mergesAllowed = false;
    }

    @After
    public void allowMerges()
    {
        mergesAllowed = true;
    }

    private static final class Written
    {
        private final List<String> words;
        private final String kind;

        private Written(List<String> words, String kind)
        {
            this.words = words;
            this.kind = kind;
        }
    }

    private static DocumentUpdate update(DocumentKey key, Written document)
    {
        List<TextToken> tokens = new ArrayList<>();
        for (String word : document.words)
            tokens.add(new TextToken(bytes(word), 1));
        List<FieldValue> values = new ArrayList<>(List.of(FieldValue.ofBytes(STRING, bytes(document.kind))));
        if (!tokens.isEmpty())
            values.add(FieldValue.ofTokens(TEXT, tokens));
        return ShardEngineTester.replace(key, values.toArray(new FieldValue[0]));
    }

    private void write(int shard, DocumentKey key, Written document) throws IOException
    {
        engines.get(shard).apply(List.of(update(key, document)));
        scores.add(document.words);
        current.put(key, document);
        pending.computeIfAbsent(shard, s -> new ArrayList<>()).add(document);
    }

    private void refresh(int shard) throws IOException
    {
        engines.get(shard).refresh();
        List<Written> segment = pending.remove(shard);
        if (segment != null)
            segments.add(segment);
    }

    /** Lucene drops a segment without live documents, and what it counted. */
    private void dropEmptySegments()
    {
        Set<Written> live = Collections.newSetFromMap(new IdentityHashMap<>());
        live.addAll(current.values());
        segments.removeIf(segment -> {
            if (!Collections.disjoint(live, segment))
                return false;
            segment.forEach(document -> scores.remove(document.words));
            return true;
        });
    }

    private List<SortPosition> expected(List<RankedText.Word> words, Set<String> kinds, TokenIntervals tokens, int max)
    {
        List<SortPosition> entries = new ArrayList<>();
        current.forEach((key, document) -> {
            float score = scores.score(words, document.words);
            if (score > 0 && kinds.contains(document.kind) && tokens.contains(key.token()))
                entries.add(SortPosition.ofScore(score, key.token(), key.key()));
        });
        entries.sort(SortOrder.byScore());
        return entries.subList(0, Math.min(max, entries.size()));
    }

    private List<SortPosition> search(List<RankedText.Word> words, QueryDescription query, TokenIntervals tokens,
                                      int max) throws IOException
    {
        TextStatistics statistics = new TextStatistics(new RankedText(TEXT, words));
        BestEntries best = new BestEntries(SortOrder.byScore(), max, Long.MAX_VALUE, null);
        List<ShardReader> readers = new ArrayList<>();
        try
        {
            for (ShardEngine engine : engines)
            {
                readers.add(engine.acquireReader());
                readers.get(readers.size() - 1).addStatistics(statistics, () -> false);
            }
            for (ShardReader reader : readers)
                reader.findBest(query, statistics, tokens, best, () -> false);
        }
        finally
        {
            for (ShardReader reader : readers)
                reader.close();
        }
        return best.entries();
    }

    private static List<String> described(List<SortPosition> entries)
    {
        List<String> described = new ArrayList<>();
        for (SortPosition entry : entries)
            described.add(entry.score() + " at " + entry.token() + ' ' + entry.key());
        return described;
    }

    @Test
    public void testScoresOfRandomTexts() throws Exception
    {
        for (int seed = 0; seed < 60; seed++)
            checkRandomTexts(seed, new Random(seed));
    }

    private void checkRandomTexts(int seed, Random random) throws IOException
    {
        scores = new ReferenceScores();
        current.clear();
        engines.clear();
        segments.clear();
        int shards = 1 + random.nextInt(3);
        for (int i = 0; i < shards; i++)
            engines.add(create(lucene, "shard" + seed + '-' + i));
        int documents = 1 + random.nextInt(400);
        for (int i = 0; i < documents; i++)
        {
            // several documents share a token; a few are written again
            int id = random.nextInt(documents);
            DocumentKey key = ShardEngineTester.key(id / 3, "k" + id);
            List<String> words = new ArrayList<>();
            for (int j = random.nextInt(8); j > 0; j--)
                words.add(WORDS[(int) (WORDS.length * random.nextDouble() * random.nextDouble())]);
            int shard = id / 3 % shards;
            if (random.nextInt(15) == 0 && current.remove(key) != null)
                engines.get(shard).apply(List.of(DocumentUpdate.remove(key)));
            else
                write(shard, key, new Written(words, "k" + random.nextInt(3)));
            if (random.nextInt(60) == 0)
                refresh(shard);
        }
        for (int i = 0; i < shards; i++)
            refresh(i);
        dropEmptySegments();
        for (int i = 0; i < 25; i++)
        {
            Map<Set<Bytes>, RankedText.Word> words = new LinkedHashMap<>();
            for (int j = random.nextInt(4); j >= 0; j--)
            {
                RankedText.Word word = random.nextInt(4) == 0
                                       ? word(1, WORDS[random.nextInt(WORDS.length)], "a", "missing")
                                       : word(1 + random.nextInt(2), WORDS[random.nextInt(WORDS.length)]);
                words.put(word.alternatives, word);
            }
            List<RankedText.Word> text = List.copyOf(words.values());
            Set<String> kinds = Set.of("k0", "k1", "k2");
            QueryDescription query = everyDocument();
            switch (random.nextInt(4))
            {
                case 0:
                    kinds = Set.of("k0");
                    query = term(STRING, bytes("k0"));
                    break;
                case 1:
                    kinds = Set.of("k1", "k2");
                    query = andNot(everyDocument(), term(STRING, bytes("k0")));
                    break;
                case 2:
                    kinds = Set.of("k0", "k1");
                    query = or(List.of(term(STRING, bytes("k0")), term(STRING, bytes("k1"))));
                    break;
                default:
            }
            TokenIntervals tokens = random.nextInt(3) > 0
                                    ? TokenIntervals.ALL
                                    : TokenIntervals.of(List.of(new TokenIntervals.Interval(0, documents / 12),
                                                                new TokenIntervals.Interval(documents / 6,
                                                                                            documents / 4 + 1)));
            int max = 1 + random.nextInt(random.nextBoolean() ? 10 : 500);
            assertThat(described(search(text, query, tokens, max)))
            .as("seed %d, text %d, the first %d", seed, i, max)
            .isEqualTo(described(expected(text, kinds, tokens, max)));
        }
    }

    /**
     * Equal scores over shards and segments, and in documents with one token: by token, then key.
     */
    @Test
    public void testEqualScores() throws Exception
    {
        engines.add(create(lucene, "one"));
        engines.add(create(lucene, "two"));
        List<String> text = List.of("a", "b");
        for (int i = 0; i < 40; i++)
        {
            for (String key : List.of("z", "x", "y"))
                write(i % 2, ShardEngineTester.key(39 - i, key + i), new Written(text, "k"));
            if (i % 9 == 0)
                engines.get(i % 2).refresh();
        }
        for (ShardEngine engine : engines)
            engine.refresh();
        for (int max : new int[]{ 1, 2, 3, 4, 7, 50, 200 })
        {
            List<SortPosition> found = search(List.of(word(1, "a")), everyDocument(), TokenIntervals.ALL, max);
            assertThat(found).hasSize(Math.min(max, 120));
            for (int i = 0; i < found.size(); i++)
            {
                int token = i / 3;
                assertThat(found.get(i).token()).isEqualTo(token);
                assertThat(found.get(i).key()).isEqualTo(bytes("xyz".charAt(i % 3) + String.valueOf(39 - token)));
            }
        }
    }

    /**
     * Once there are enough entries, the documents that cannot be among them are not examined.
     */
    @Test
    public void testWeakDocumentsAreNotExamined() throws Exception
    {
        engines.add(create(lucene, "shard"));
        List<DocumentUpdate> updates = new ArrayList<>();
        int documents = 50_000;
        for (int i = 0; i < documents; i++)
        {
            List<String> words = i % 5_000 == 17 ? List.of("a", "a", "a", "rare") : List.of("a", "b", "c", "d", "e");
            updates.add(update(ShardEngineTester.key(i, "k" + i), new Written(words, "k")));
        }
        ShardEngine engine = engines.get(0);
        engine.apply(updates);
        engine.refresh();
        // one word: also those before the last of the ten found
        assertThat(examined(engine, 10, word(1, "a"))).isLessThan(documents / 5);
        // two words: those after the five found
        assertThat(examined(engine, 5, word(1, "a"), word(1, "rare"))).isLessThan(documents / 2);
    }

    /**
     * With many words every document with one of them is scored, with the same result.
     */
    @Test
    public void testManyWords() throws Exception
    {
        engines.add(create(lucene, "shard"));
        Random random = new Random(1);
        List<RankedText.Word> words = new ArrayList<>();
        for (int i = 0; i <= LuceneTextSearch.MAX_WORDS_TO_SKIP_BY; i++)
            words.add(word(1, "w" + i));
        int documents = 3_000;
        for (int i = 0; i < documents; i++)
        {
            List<String> text = new ArrayList<>(List.of("w0"));
            // the best ones come first
            for (int j = i < 10 ? 35 : 2; j > 0; j--)
                text.add("w" + (1 + random.nextInt(LuceneTextSearch.MAX_WORDS_TO_SKIP_BY)));
            write(0, ShardEngineTester.key(i, "k" + i), new Written(text, "k"));
        }
        engines.get(0).refresh();
        for (int count : new int[]{ LuceneTextSearch.MAX_WORDS_TO_SKIP_BY, LuceneTextSearch.MAX_WORDS_TO_SKIP_BY + 1 })
        {
            List<RankedText.Word> text = words.subList(0, count);
            List<SortPosition> found = search(text, everyDocument(), TokenIntervals.ALL, 5);
            List<SortPosition> expected = expected(text, Set.of("k"), TokenIntervals.ALL, 5);
            assertThat(found).extracting(SortPosition::token).isEqualTo(tokens(expected));
            for (int i = 0; i < 5; i++)
                assertThat(found.get(i).score()).isCloseTo(expected.get(i).score(), Percentage.withPercentage(0.001));
            long examined = examined(text);
            if (count > LuceneTextSearch.MAX_WORDS_TO_SKIP_BY)
                assertThat(examined).isEqualTo(documents);
            else
                assertThat(examined).isLessThan(documents / 2);
        }
    }

    private static List<Long> tokens(List<SortPosition> entries)
    {
        List<Long> tokens = new ArrayList<>();
        for (SortPosition entry : entries)
            tokens.add(entry.token());
        return tokens;
    }

    private long examined(List<RankedText.Word> words) throws IOException
    {
        try (ShardReader reader = engines.get(0).acquireReader())
        {
            TextStatistics statistics = new TextStatistics(new RankedText(TEXT, words));
            reader.addStatistics(statistics, () -> false);
            return reader.findBest(everyDocument(), statistics, TokenIntervals.ALL,
                                   new BestEntries(SortOrder.byScore(), 5, Long.MAX_VALUE, null), () -> false);
        }
    }

    /** What the words take counts against the bytes of the search, whose filter then gives its own back. */
    @Test
    public void testMemoryOfTheWords() throws Exception
    {
        engines.add(create(lucene, "shard"));
        for (int i = 0; i < 200; i++)
            write(0, ShardEngineTester.key(i, "k" + i), new Written(List.of("a", "b"), "k" + i % 3));
        engines.get(0).refresh();
        QueryDescription filter = or(List.of(and(List.of(term(STRING, bytes("k0")), term(TEXT, bytes("a")))),
                                             and(List.of(term(STRING, bytes("k1")), term(TEXT, bytes("b"))))));
        readBytes = 100 * LuceneTextSearch.TERM_BYTES;
        readsInReducedMode.set(0);
        assertThat(search(List.of(word(1, "a")), filter, TokenIntervals.ALL, 500)).hasSize(134);
        assertThat(readsInReducedMode).hasValue(0);
        List<RankedText.Word> words = new ArrayList<>(List.of(word(1, "a")));
        for (int i = 0; i < 100; i++)
            words.add(word(1, "missing" + i));
        assertThat(search(words, filter, TokenIntervals.ALL, 500)).hasSize(134);
        assertThat(readsInReducedMode).hasValue(1);
    }

    private static long examined(ShardEngine engine, int max, RankedText.Word... words) throws IOException
    {
        try (ShardReader reader = engine.acquireReader())
        {
            TextStatistics statistics = new TextStatistics(new RankedText(TEXT, List.of(words)));
            reader.addStatistics(statistics, () -> false);
            BestEntries best = new BestEntries(SortOrder.byScore(), max, Long.MAX_VALUE, null);
            long examined = reader.findBest(everyDocument(), statistics, TokenIntervals.ALL, best, () -> false);
            assertThat(best.entries()).hasSize(max);
            for (int i = 0; i < max; i++)
                assertThat(best.entries().get(i).token()).isEqualTo(i * 5_000 + 17);
            return examined;
        }
    }

    /**
     * A search ends soon after it is told to, whatever it reads.
     */
    /** A shard that fails after some of its segments adds nothing. */
    @Test
    public void testStatisticsOfAWholeShard() throws Exception
    {
        engines.add(create(lucene, "shard"));
        for (int i = 0; i < 3; i++)
        {
            write(0, ShardEngineTester.key(i, "k" + i), new Written(List.of("a", "b"), "k"));
            engines.get(0).refresh();
        }
        try (ShardReader reader = engines.get(0).acquireReader())
        {
            RankedText text = new RankedText(TEXT, List.of(word(1, "a"), word(1, "b")));
            AtomicInteger asked = new AtomicInteger();
            reader.addStatistics(new TextStatistics(text), () -> asked.incrementAndGet() < 0);
            int checks = asked.get();
            assertThat(checks).isGreaterThanOrEqualTo(3);
            for (int last = 1; last <= checks; last++)
            {
                TextStatistics statistics = new TextStatistics(text);
                int stopAt = last;
                asked.set(0);
                assertThatThrownBy(() -> reader.addStatistics(statistics, () -> asked.incrementAndGet() == stopAt))
                .isInstanceOf(OperationStoppedException.class);
                assertThat(statistics).usingRecursiveComparison().isEqualTo(new TextStatistics(text));
                reader.addStatistics(statistics, () -> false);
                assertThat(statistics.documents()).isEqualTo(3);
                assertThat(statistics.frequency(text.words().get(0).alternatives.iterator().next()).documents)
                .isEqualTo(3);
            }
        }
    }

    @Test
    public void testStoppedSearch() throws Exception
    {
        engines.add(create(lucene, "shard"));
        for (int i = 0; i < 2_000; i++)
            write(0, ShardEngineTester.key(i, "k" + i), new Written(List.of("a"), "k"));
        engines.get(0).refresh();
        try (ShardReader reader = engines.get(0).acquireReader())
        {
            TextStatistics statistics = new TextStatistics(new RankedText(TEXT, List.of(word(1, "a"))));
            assertThatThrownBy(() -> reader.addStatistics(statistics, () -> true))
            .isInstanceOf(OperationStoppedException.class);
            reader.addStatistics(statistics, () -> false);
            BestEntries best = new BestEntries(SortOrder.byScore(), 5_000, Long.MAX_VALUE, null);
            AtomicInteger asked = new AtomicInteger();
            assertThatThrownBy(() -> reader.findBest(everyDocument(), statistics, TokenIntervals.ALL, best,
                                                     () -> asked.incrementAndGet() > 10))
            .isInstanceOf(OperationStoppedException.class);
            assertThat(best.entries().size()).isLessThan(1_000);
        }
    }

    @Test
    public void testNothingToFind() throws Exception
    {
        engines.add(create(lucene, "shard"));
        assertThat(search(List.of(word(1, "a")), everyDocument(), TokenIntervals.ALL, 10)).isEmpty();
        write(0, ShardEngineTester.key(1, "k"), new Written(List.of(), "k"));
        engines.get(0).refresh();
        assertThat(search(List.of(word(1, "a")), everyDocument(), TokenIntervals.ALL, 10)).isEmpty();
        write(0, ShardEngineTester.key(2, "k"), new Written(List.of("a"), "k"));
        engines.get(0).refresh();
        assertThat(search(List.of(), everyDocument(), TokenIntervals.ALL, 10)).isEmpty();
        assertThat(search(List.of(word(1, "b")), everyDocument(), TokenIntervals.ALL, 10)).isEmpty();
        assertThat(search(List.of(word(1, "a")), noDocument(), TokenIntervals.ALL, 10)).isEmpty();
        assertThat(search(List.of(word(1, "a"), word(3, "b")), everyDocument(), TokenIntervals.ALL, 10)).hasSize(1);
    }
}
