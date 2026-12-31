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
package org.apache.cassandra.index.json.read;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import com.codahale.metrics.Meter;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import com.datastax.driver.core.exceptions.ReadFailureException;
import com.google.common.collect.Iterables;
import com.google.common.collect.Iterators;
import com.google.common.primitives.Ints;
import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.document.DocumentBuilder;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.DocumentUpdate;
import org.apache.cassandra.index.json.engine.EngineProbe;
import org.apache.cassandra.index.json.engine.LuceneShards;
import org.apache.cassandra.index.json.engine.RankedText;
import org.apache.cassandra.index.json.engine.ReferenceScores;
import org.apache.cassandra.index.json.engine.ShardEngine;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.SortPosition;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.lifecycle.LiveShards;
import org.apache.cassandra.index.json.shard.DirectoryView;
import org.apache.cassandra.index.json.shard.DirectoryViews;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.shard.NodeShards;
import org.apache.cassandra.index.json.shard.ShardCommitData;
import org.apache.cassandra.index.json.space.SearchSpace;
import org.apache.cassandra.index.json.write.RefreshScheduler;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.Ref;

import static org.apache.cassandra.index.json.engine.ReferenceScores.word;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Statements with a sort by the score of a text, on the several shards of one node.
 */
public class TextSortTest extends CQLTester
{
    private static final long INTERVAL_MS = TimeUnit.HOURS.toMillis(1);
    private static final String LIST = "title, tags.*";
    private static final String[] WORDS = { "red", "blue", "hat", "shoe", "nice", "old", "new", "wool" };
    /** The time of the last tick that the test made. */
    private static long lastTick;

    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private int maxLimit;
    private int maxSortWords;
    private int maxRecheckRows;
    private JsonIndex index;

    /** The words of the rows, those of {@link #LIST}, in lower case. */
    private final Map<Integer, List<String>> rows = new TreeMap<>();
    private final Map<Integer, Integer> ages = new HashMap<>();
    private final ReferenceScores scores = new ReferenceScores();

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization(() -> {
            Config config = DatabaseDescriptor.loadConfig();
            // refreshes only when a test asks for one
            config.json_index.refresh_interval_ms = (int) INTERVAL_MS;
            config.json_index.refresh_max_interval_ms = (int) INTERVAL_MS;
            return config;
        });
        CQLTester.setUpClass();
        requireNetwork();
    }

    @Before
    public void createTableAndIndexes() throws Throwable
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = settings().allow_create;
        maxLimit = settings().search_max_limit;
        maxSortWords = settings().search_max_sort_words;
        maxRecheckRows = settings().max_recheck_rows;
        settings().allow_create = true;
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text, c int)");
        createJsonIndex("docs", "'sort_paths': 'age', 'max_document_bytes': '2000', 'max_analyzed_tokens': '100'");
        createJsonIndex("words", "'path': '" + LIST + "', 'index_analyzer': 'standard'");
        createJsonIndex("lexical", "'path': '$lexical', 'index_analyzer': 'english'");
        index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(name("docs"));
        assertThat(index.lifecycle().shards().shards().size()).isGreaterThan(1);
    }

    @After
    public void restore()
    {
        settings().allow_create = allowCreate;
        settings().skip_validation = false;
        settings().search_max_limit = maxLimit;
        settings().search_max_sort_words = maxSortWords;
        settings().max_recheck_rows = maxRecheckRows;
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        assertThat(NodeSearches.node().size()).isZero();
        assertThat(SearchSpace.node().reserved()).isZero();
        assertThat(SortStatements.node().running()).isZero();
        assertThat(RunningQueries.node().running()).isEmpty();
    }

    private static JsonIndexOptions settings()
    {
        return DatabaseDescriptor.getRawConfig().json_index;
    }

    private String name(String index)
    {
        return currentTable() + '_' + index;
    }

    private void createJsonIndex(String name, String options)
    {
        createIndexAsync("CREATE CUSTOM INDEX " + name(name) + " ON %s (doc) USING 'JsonIndex' WITH OPTIONS = {" +
                         options + '}');
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> getCurrentColumnFamilyStore().indexManager.isIndexQueryable(name(name)));
    }

    /** Waits until the indexer threads have applied what the shards have queued, then refreshes every shard. */
    private void refresh() throws Exception
    {
        for (ShardQueue queue : index.lifecycle().shards().queues().queues())
            assertThat(queue.barrier().await(1, TimeUnit.MINUTES)).isTrue();
        lastTick = Math.max(nanoTime(), lastTick) + TimeUnit.MILLISECONDS.toNanos(INTERVAL_MS);
        RefreshScheduler.node().tick(lastTick).get(1, TimeUnit.MINUTES);
    }

    /**
     * @param title the first of the words, and the tags the others, in arrays
     */
    private void write(int k, int age, String title, String... tags)
    {
        StringBuilder document = new StringBuilder("{\"title\": \"" + title + "\", \"age\": " + age +
                                                   ", \"other\": \"red\"");
        if (tags.length > 0)
            document.append(", \"tags\": [\"").append(String.join("\", 5, \"", tags)).append("\"]");
        writeDocument(k, document.append('}').toString());
        List<String> words = new ArrayList<>(split(title));
        for (String tag : tags)
            words.addAll(split(tag));
        rows.put(k, words);
        ages.put(k, age);
        scores.add(words);
    }

    private void writeDocument(int k, String document)
    {
        executeNet("INSERT INTO %s (k, doc, c) VALUES (?, ?, 1)", k, document);
    }

    private static List<String> split(String text)
    {
        return text.isEmpty() ? List.of() : Arrays.asList(text.toLowerCase().split(" "));
    }

    private void writeRandomRows(Random random, int first, int last)
    {
        for (int k = first; k < last; k++)
        {
            String[] tags = new String[random.nextInt(4)];
            for (int i = 0; i < tags.length; i++)
                tags[i] = randomText(random, 1 + random.nextInt(3));
            write(k, random.nextInt(10), randomText(random, random.nextInt(4)), tags);
        }
    }

    private static String randomText(Random random, int words)
    {
        List<String> text = new ArrayList<>();
        for (int i = 0; i < words; i++)
            text.add(WORDS[(int) (WORDS.length * random.nextDouble() * random.nextDouble())]);
        return String.join(" ", text);
    }

    private static long token(int k)
    {
        return DatabaseDescriptor.getPartitioner().getToken(Int32Type.instance.decompose(k)).getLongValue();
    }

    private static String sort(String text)
    {
        return "{\"sort\": {\"" + LIST + "\": \"" + text + "\"}}";
    }

    private static String sort(String filter, String text)
    {
        return "{\"filter\": " + filter + ", \"sort\": {\"" + LIST + "\": \"" + text + "\"}}";
    }

    private String select(String columns, String expression, String rest)
    {
        return "SELECT " + columns + " FROM %s WHERE expr(" + name("docs") + ", '" + expression + "')" + rest;
    }

    private ResultSet search(String expression, int limit)
    {
        return executeNet(select("k, json_index_score(doc) AS score", expression, " LIMIT " + limit));
    }

    private static Map<Integer, Float> read(ResultSet result)
    {
        Map<Integer, Float> found = new LinkedHashMap<>();
        for (Row row : result)
            assertThat(found.put(row.getInt("k"), row.getFloat("score"))).isNull();
        return found;
    }

    private List<Integer> keys(String expression, int limit)
    {
        return List.copyOf(read(search(expression, limit)).keySet());
    }

    /**
     * @return the rows with a word of the text and their scores, in order
     */
    private Map<Integer, Float> expected(String text, Predicate<Integer> filter, int limit)
    {
        Map<String, Integer> counts = new LinkedHashMap<>();
        for (String word : split(text))
            counts.merge(word, 1, Integer::sum);
        List<RankedText.Word> words = new ArrayList<>();
        counts.forEach((word, count) -> words.add(word(count, word)));
        Map<Integer, Float> found = new HashMap<>();
        rows.forEach((k, document) -> {
            float score = scores.score(words, document);
            if (score > 0 && filter.test(k))
                found.put(k, score);
        });
        List<Integer> keys = new ArrayList<>(found.keySet());
        keys.sort(Comparator.<Integer, Float>comparing(found::get).reversed().thenComparing(TextSortTest::token));
        Map<Integer, Float> expected = new LinkedHashMap<>();
        for (int k : keys.subList(0, Math.min(limit, keys.size())))
            expected.put(k, found.get(k));
        return expected;
    }

    private static List<String> warnings(ResultSet result)
    {
        return result.getExecutionInfo().getWarnings();
    }

    private void assertFound(String expression, int limit, Map<Integer, Float> expected)
    {
        ResultSet result = search(expression, limit);
        assertThat(warnings(result)).as(expression).isEmpty();
        // the order of the maps too
        assertThat(new ArrayList<>(read(result).entrySet())).as(expression)
                                                            .isEqualTo(new ArrayList<>(expected.entrySet()));
    }

    private void assertRefused(String expression, String rest, String message)
    {
        assertThatThrownBy(() -> executeNet(select("k", expression, rest))).as(expression)
                                                                           .isInstanceOf(InvalidQueryException.class)
                                                                           .hasMessageContaining(message);
    }

    /**
     * Every word counts, in whatever path or element it is, a repeated one twice. The statistics are those of all the
     * shards and segments.
     */
    @Test
    public void testScoresAndOrder() throws Exception
    {
        Random random = new Random(1);
        writeRandomRows(random, 0, 60);
        refresh();
        writeRandomRows(random, 60, 100);
        refresh();
        for (String text : List.of("red", "wool", "Red HAT", "hat hat red", "nice old new wool", "missing",
                                   "missing shoe"))
        {
            for (int limit : new int[]{ 1, 7, 50, 1000 })
                assertFound(sort(text), limit, expected(text, k -> true, limit));
        }
        assertThat(expected("hat hat red", k -> true, 1000)).isNotEqualTo(expected("hat red", k -> true, 1000));
        // the text of the other paths of the document is not searched
        assertThat(keys(sort("red"), 1000).size()).isLessThan(rows.size());
    }

    @Test
    public void testFilterWithASort() throws Exception
    {
        writeRandomRows(new Random(2), 0, 150);
        refresh();
        for (int limit : new int[]{ 5, 1000 })
        {
            assertFound(sort("{\"age\": {\"$gte\": 5}}", "red hat"), limit,
                        expected("red hat", k -> ages.get(k) >= 5, limit));
            assertFound(sort("{\"$not\": {\"age\": 3}}", "red hat"), limit,
                        expected("red hat", k -> ages.get(k) != 3, limit));
            assertFound(sort("{\"_id\": {\"$lt\": 50}}", "red hat"), limit,
                        expected("red hat", k -> k < 50, limit));
            // all the words, where the sort asks for one
            assertFound(sort("{\"" + LIST + "\": {\"$match\": \"hat red\"}}", "red hat"), limit,
                        expected("red hat", k -> rows.get(k).containsAll(List.of("red", "hat")), limit));
            assertFound(sort("{\"_id\": {\"$in\": [3, 4, 5, 6, 7]}}", "red blue"), limit,
                        expected("red blue", k -> k >= 3 && k <= 7, limit));
        }
        assertThat(keys(sort("{\"age\": 77}", "red"), 10)).isEmpty();
    }

    @Test
    public void testEqualScores() throws Exception
    {
        for (int k = 0; k < 60; k++)
        {
            write(k, 0, "red hat");
            if (k % 13 == 0)
                refresh();
        }
        refresh();
        List<Integer> byToken = new ArrayList<>(rows.keySet());
        byToken.sort(Comparator.comparing(TextSortTest::token));
        for (int limit : new int[]{ 1, 10, 59, 60, 100 })
            assertThat(keys(sort("red"), limit)).isEqualTo(byToken.subList(0, Math.min(60, limit)));
    }

    /** The analyzer of the query drops its words, and that of the documents makes others of theirs. */
    @Test
    public void testAnalyzers() throws Exception
    {
        writeDocument(1, "{\"$lexical\": \"The foxes are running\"}");
        writeDocument(2, "{\"$lexical\": \"the dog\"}");
        refresh();
        assertThat(keys("{\"sort\": {\"$lexical\": \"the FOX and the cat\"}}", 10)).containsExactly(1);
        for (String text : List.of("the", "", " and the ", "?!"))
        {
            ResultSet result = search("{\"sort\": {\"$lexical\": \"" + text + "\"}}", 10);
            assertThat(read(result)).isEmpty();
            assertThat(warnings(result)).isEmpty();
        }
    }

    /**
     * A row written since the last refresh has the score that its document has in the index, as long as it has one of
     * the words.
     */
    @Test
    public void testRowsWrittenSinceTheRefresh() throws Exception
    {
        for (int k = 0; k < 20; k++)
            write(k, 0, "red" + " hat".repeat(k + 1));
        for (int maxRecheckRows : new int[]{ 1000, 0 })
        {
            refresh();
            settings().max_recheck_rows = maxRecheckRows;
            Map<Integer, Float> before = read(search(sort("red"), 100));
            int gone = maxRecheckRows == 0 ? 4 : 0;
            assertThat(before).containsKeys(gone, gone + 1, gone + 2, gone + 3, 19 - gone);
            writeDocument(gone, "{\"title\": \"blue\"}");
            executeNet("DELETE FROM %s WHERE k = ?", gone + 1);
            writeDocument(gone + 2, "{\"title\": \"blue red blue\"}");
            writeDocument(gone + 3, "{\"title\": \"red\"}");
            executeNet("DELETE doc FROM %s WHERE k = ?", 19 - gone);
            Map<Integer, Float> after = new LinkedHashMap<>(before);
            after.keySet().removeAll(Set.of(gone, gone + 1, 19 - gone));
            ResultSet result = search(sort("red"), 100);
            assertThat(read(result)).isEqualTo(after);
            assertThat(warnings(result)).isEmpty();
            // the replica reads the rows, as many as it may
            assertThat(answer(request(sort("red"), TokenIntervals.ALL, FBUtilities.nowInSeconds())))
            .isEqualTo(maxRecheckRows == 0 ? before : after);
            for (int limit = 1; limit < 5; limit++)
                assertThat(keys(sort("red"), limit)).isEqualTo(List.copyOf(after.keySet()).subList(0, limit));
        }
    }

    /**
     * When the best entries of the index do not match any more a replica is asked for more of them from the start, up
     * to the most that a search may give; the answer then says that it can miss rows.
     */
    @Test
    public void testTooFewEntries() throws Exception
    {
        for (int k = 0; k < 60; k++)
            write(k, 0, "red" + " hat".repeat(k % 30 + 1));
        refresh();
        List<Integer> before = keys(sort("red"), 100);
        // the coordinator is the one that finds the old entries
        settings().max_recheck_rows = 0;
        for (int k : before.subList(0, 45))
            executeNet("DELETE FROM %s WHERE k = ?", k);
        Meter incomplete = index.reads().metrics().incompleteAnswers;
        long answers = incomplete.getCount();
        ResultSet result = search(sort("red"), 5);
        assertThat(warnings(result)).isEmpty();
        assertThat(incomplete.getCount()).isEqualTo(answers);
        assertThat(read(result).keySet()).containsExactlyElementsOf(before.subList(45, 50));

        settings().search_max_limit = 48;
        result = search(sort("red"), 5);
        assertThat(read(result).keySet()).containsExactlyElementsOf(before.subList(45, 48));
        assertThat(warnings(result))
        .containsExactly("The answer of the JSON index " + name("docs") + " can miss rows with a lower score: a " +
                         "replica gives 48 of them at most, search_max_limit, and too few match");
        assertThat(incomplete.getCount()).isEqualTo(answers + 1);
    }

    /**
     * With long keys few entries fit in what so many are expected to take: they are asked for again with all the bytes
     * that a statement may take, and a page that needs more is refused, as in a sort by path.
     */
    @Test
    public void testLongKeys() throws Throwable
    {
        createTable("CREATE TABLE %s (k text PRIMARY KEY, doc text)");
        createJsonIndex("docs", "'sort_paths': 'age'");
        createJsonIndex("words", "'path': '" + LIST + "', 'index_analyzer': 'standard'");
        index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(name("docs"));
        String pad = "k".repeat(8000);
        int count = Ints.checkedCast(SearchSpace.node().maxPerStatement() / pad.length());
        for (int i = 0; i < count; i++)
            executeNet("INSERT INTO %s (k, doc) VALUES (?, '{\"title\": \"red\", \"age\": 1}')", pad + i);
        refresh();
        int some = count / 8;
        ResultSet result = search(sort("red"), some);
        assertThat(result.all()).hasSize(some);
        assertThat(warnings(result)).noneMatch(warning -> warning.contains("JSON index"));
        for (String expression : List.of(sort("red"), "{\"sort\": {\"age\": 1}}"))
        {
            SimpleStatement statement = new SimpleStatement(formatQuery(select("k", expression, " LIMIT " + count)));
            statement.setFetchSize(count);
            assertThatThrownBy(() -> sessionNet().execute(statement))
            .as(expression).isInstanceOf(InvalidQueryException.class)
            .hasMessageContaining("is too expensive: a page of its sort needs more than json_index.search_merge_space");
        }
    }

    /** The first request of a small page takes little of the memory of a replica, whatever is free. */
    @Test
    public void testBytesOfARequest() throws Exception
    {
        for (int k = 0; k < 20; k++)
            write(k, 0, "red");
        refresh();
        List<SortRequest> requests = new ArrayList<>();
        ReplicaRequests.Searches searches = new ReplicaRequests.Searches()
        {
            @Override
            public void search(SortRequest request, long deadline, NodeSearches.Reply reply)
            {
                requests.add(request);
                NodeSearches.node().search(request, deadline, reply);
            }

            @Override
            public void cancel(TimeUUID id)
            {
                NodeSearches.node().cancel(id);
            }
        };
        TableMetadata table = currentTableMetadata();
        JsonExpression expression =
            (JsonExpression) index.reads().customExpressionFor(table, ByteBufferUtil.bytes(sort("red")));
        PartitionRangeReadCommand range =
            PartitionRangeReadCommand.create(table, FBUtilities.nowInSeconds(), ColumnFilter.all(table),
                                             RowFilter.builder(false).add(expression).build(),
                                             DataLimits.cqlLimits(5), DataRange.allData(table.partitioner));
        SortedQuery query = new SortedQuery(range, expression, () -> index.lifecycle().view().documentSettings(table),
                                            () -> searches);
        try (PartitionIterator rows = query.execute(ConsistencyLevel.ONE, ClientState.forInternalCalls(),
                                                    Dispatcher.RequestTime.forImmediateExecution()))
        {
            assertThat(Iterators.size(rows)).isEqualTo(5);
        }
        assertThat(requests).hasSize(1);
        assertThat(requests.get(0).maxBytes).isEqualTo(requests.get(0).maxEntries * 1024L);
        assertThat(requests.get(0).maxBytes).isLessThan(SearchSpace.node().maxPerStatement() / 10);
    }

    /** Then another replica can have the room. */
    @Test
    public void testNodeWithoutRoomForTheEntries() throws Exception
    {
        for (int k = 0; k < 1000; k++)
            write(k, 0, "red");
        refresh();
        SearchSpace space = SearchSpace.node();
        long held = space.reserveUpTo(1, 1L << 40);
        try
        {
            space.release(100_000);
            held -= 100_000;
            SortRequest first = request(sort("red"), null, 1000, 1 << 20);
            SortAnswer answer = outcome(first, space).answer;
            assertThat(answer.entries).hasSizeBetween(100, 999);
            assertThat(answer.notes).isEqualTo(Map.of(SortAnswer.Note.ENTRIES_THAT_FIT, (long) answer.entries.size()));
            Outcome refused = outcome(request(sort("red"), answer.bound, 1000, 1 << 20), space);
            assertThat(refused.answer).isNull();
            assertThat(refused.failure).isEqualTo(RequestFailureReason.INDEX_OVERLOADED);
            // the node has all the bytes that this request allows
            answer = outcome(request(sort("red"), answer.bound, 1000, 80_000), space).answer;
            assertThat(answer.notes).containsOnlyKeys(SortAnswer.Note.ENTRIES_THAT_FIT);
        }
        finally
        {
            space.release(held);
        }
    }

    /** The statistics lack those of a shard that cannot be read, when the request has none of its tokens. */
    @Test
    public void testShardOfOtherTokensThatCannotBeRead() throws Exception
    {
        writeRandomRows(new Random(5), 0, 200);
        refresh();
        long now = FBUtilities.nowInSeconds();
        IndexShard broken = index.lifecycle().shards().shards().get(0);
        Map<Integer, Float> all = answer(request(sort("red hat"), TokenIntervals.ALL, now));
        Map<Integer, Float> found = new LinkedHashMap<>();
        for (IndexShard shard : index.lifecycle().shards().shards())
        {
            if (shard != broken)
                found.putAll(answer(request(sort("red hat"), tokensOf(shard), now)));
        }
        assertThat(found).isNotEmpty().hasSizeLessThan(all.size());
        assertThat(all).containsAllEntriesOf(found);

        EngineProbe.fail(broken.engineBehindTheQueue());
        Map<Integer, Float> without = new LinkedHashMap<>();
        for (IndexShard shard : index.lifecycle().shards().shards())
        {
            if (shard != broken)
                without.putAll(answer(request(sort("red hat"), tokensOf(shard), now)));
        }
        assertThat(without).containsOnlyKeys(found.keySet()).isNotEqualTo(found);
        assertThat(outcome(request(sort("red hat"), tokensOf(broken), now), SearchSpace.node()).failure)
        .isEqualTo(RequestFailureReason.INDEX_NOT_AVAILABLE);
    }

    /** Runs a step of a search between two of its tasks, then checks that it gives what it gave without the step. */
    private void assertSameAnswer(Step beforeEachTask) throws Exception
    {
        SortRequest request = request(sort("red hat"), TokenIntervals.ALL, FBUtilities.nowInSeconds());
        List<SortAnswer.Entry> expected = outcome(request, SearchSpace.node()).answer.entries;
        assertThat(expected).isNotEmpty();
        Deque<Runnable> started = new ArrayDeque<>();
        Outcome outcome = startSearch(started);
        int tasks = 0;
        while (!started.isEmpty())
        {
            beforeEachTask.run();
            started.poll().run();
            tasks++;
        }
        assertThat(tasks).isGreaterThan(index.lifecycle().shards().shards().size());
        assertThat(outcome.failure).isNull();
        assertThat(outcome.answer.bound).isNull();
        assertThat(positions(outcome.answer.entries)).isEqualTo(positions(expected)).doesNotHaveDuplicates();
        assertNoViewIsHeld();
    }

    private interface Step
    {
        void run() throws Exception;
    }

    private static List<SortPosition> positions(List<SortAnswer.Entry> entries)
    {
        List<SortPosition> positions = new ArrayList<>();
        for (SortAnswer.Entry entry : entries)
            positions.add(entry.position);
        return positions;
    }

    /** Runs the preparation of a search and its first task, which takes the views. */
    private Outcome startSearch(Deque<Runnable> started)
    {
        Outcome outcome = new Outcome();
        searches(started).search(request(sort("red hat"), TokenIntervals.ALL, FBUtilities.nowInSeconds()),
                                 Long.MAX_VALUE, outcome);
        started.poll().run();
        started.poll().run();
        assertThat(started).isNotEmpty();
        return outcome;
    }

    private static void finish(Deque<Runnable> started)
    {
        while (!started.isEmpty())
            started.poll().run();
    }

    /** Only the last view of each data directory is left, which has the reader that the engine keeps too. */
    private void assertNoViewIsHeld()
    {
        for (IndexShard shard : index.lifecycle().shards().shards())
            assertThat(EngineProbe.openViews(shard.engineBehindTheQueue())).isEqualTo(1);
    }

    /** All the tasks of a search read the documents of its start, with the statistics of that time. */
    @Test
    public void testRefreshBetweenTheTasks() throws Exception
    {
        Random random = new Random(6);
        writeRandomRows(random, 0, 100);
        refresh();
        int[] next = { 100 };
        assertSameAnswer(() -> {
            for (int i = 0; i < 5; i++)
            {
                writeDocument(random.nextInt(100), "{\"title\": \"red red hat\"}");
                executeNet("DELETE FROM %s WHERE k = ?", random.nextInt(100));
                writeDocument(next[0]++, "{\"title\": \"hat\"}");
            }
            refresh();
        });
    }

    /** A search goes on in the shard that was split after its first task. */
    @Test
    public void testSplitBetweenTheTasks() throws Exception
    {
        writeRandomRows(new Random(7), 0, 100);
        refresh();
        LiveShards live = index.lifecycle().shards();
        DirectoryViews views = Iterables.getOnlyElement(live.views());
        IndexShard parent = live.shards().get(0);
        flush();
        List<IndexShard> halves = split(parent);
        try
        {
            AtomicInteger tasks = new AtomicInteger();
            assertSameAnswer(() -> {
                // before it, the preparation and the task that takes the views
                if (tasks.getAndIncrement() == 0)
                    views.replace(List.of(parent), halves);
            });
            Ref<DirectoryView> view = views.acquire();
            assertThat(view.get().reader(parent)).isNull();
            for (IndexShard half : halves)
                assertThat(view.get().reader(half).documents()).isPositive();
            view.release();
        }
        finally
        {
            views.replace(halves, List.of(parent));
            for (IndexShard half : halves)
                half.close();
        }
        for (IndexShard half : halves)
            assertThat(EngineProbe.openViews(half.engine())).isZero();
    }

    private List<IndexShard> split(IndexShard parent) throws IOException
    {
        LiveShards live = index.lifecycle().shards();
        ShardCommitData commit = parent.lastCommit();
        TokenIntervals tokens = tokensOf(parent);
        long middle;
        try (ShardReader reader = parent.engine().acquireReader())
        {
            middle = reader.medianToken(tokens).getAsLong();
        }
        Token cut = new Murmur3Partitioner.LongToken(middle);
        List<Range<Token>> slices = List.of(new Range<>(commit.slice().left, cut),
                                            new Range<>(cut, commit.slice().right));
        List<ShardEngine.Part> parts = new ArrayList<>();
        for (int i = 0; i < 2; i++)
        {
            long id = 1000 + i;
            ShardCommitData first = new ShardCommitData(commit.nonce(), commit.format(), commit.generation(),
                                                        commit.pathIndexes(), commit.valuePaths(), id, List.of(),
                                                        commit.state(), slices.get(i), commit.splitFactor(),
                                                        parent.dedicatedPaths().paths(), commit.bootCounter(),
                                                        commit.journalSequence());
            List<TokenIntervals.Interval> kept = new ArrayList<>();
            for (TokenIntervals part : ReadRanges.sliceParts(slices.get(i)))
                kept.addAll(part.intervals());
            parts.add(new ShardEngine.Part(live.indexDirectories().get(0).resolve("split-" + i),
                                           TokenIntervals.of(kept),
                                           first.toCommitData(DatabaseDescriptor.getPartitioner(), Set.of())));
        }
        for (ShardEngine part : parent.engine().split(parts))
            part.close();
        ShardEngine.Factory factory = new LuceneShards(live.settings(), path -> {}, NodeShards.node().merges());
        List<IndexShard> halves = new ArrayList<>();
        for (ShardEngine.Part part : parts)
            halves.add(IndexShard.open(factory, part.directory(), DatabaseDescriptor.getPartitioner(), 1000));
        return halves;
    }

    /** However the index of a search that runs changes or ends, its views are released with it. */
    @Test
    public void testViewsOfASearchThatEnds() throws Exception
    {
        writeRandomRows(new Random(8), 0, 100);
        refresh();
        int found = outcome(request(sort("red hat"), TokenIntervals.ALL, FBUtilities.nowInSeconds()),
                            SearchSpace.node()).answer.entries.size();

        Deque<Runnable> started = new ArrayDeque<>();
        Outcome outcome = startSearch(started);
        executeNet("TRUNCATE %s");
        finish(started);
        assertThat(outcome.answer.entries).hasSize(found);
        assertNoViewIsHeld();
        assertThat(answer(request(sort("red hat"), TokenIntervals.ALL, FBUtilities.nowInSeconds()))).isEmpty();

        rows.clear();
        writeRandomRows(new Random(9), 0, 100);
        refresh();
        outcome = startSearch(started);
        index.lifecycle().disableReads();
        finish(started);
        assertThat(outcome.failure).isEqualTo(RequestFailureReason.INDEX_NOT_AVAILABLE);
        assertNoViewIsHeld();
        index.lifecycle().enableReads();

        // a task that fails
        outcome = startSearch(started);
        IndexShard broken = Iterables.getLast(index.lifecycle().shards().shards());
        EngineProbe.fail(broken.engineBehindTheQueue());
        finish(started);
        assertThat(outcome.failure).isEqualTo(RequestFailureReason.INDEX_NOT_AVAILABLE);
        assertNoViewIsHeld();
    }

    /** A shard that serves and is in no view, as after a change of the shards that stopped halfway. */
    @Test
    public void testShardThatStaysOutOfTheViews() throws Exception
    {
        writeRandomRows(new Random(11), 0, 100);
        refresh();
        LiveShards live = index.lifecycle().shards();
        DirectoryViews views = Iterables.getOnlyElement(live.views());
        IndexShard shard = live.shards().get(0);
        SortRequest request = request(sort("red hat"), TokenIntervals.ALL, FBUtilities.nowInSeconds());
        views.replace(List.of(shard), List.of());
        try
        {
            // the deadline of the search is far: it fails long before, for another replica to be asked
            assertThat(outcome(request, SearchSpace.node()).failure)
            .isEqualTo(RequestFailureReason.INDEX_NOT_AVAILABLE);
        }
        finally
        {
            views.replace(List.of(), List.of(shard));
        }
        assertNoViewIsHeld();
        assertThat(answer(request)).isNotEmpty();
    }

    /** The files are deleted at once, and the search that has their views can end. */
    @Test
    public void testDropBetweenTheTasks() throws Exception
    {
        writeRandomRows(new Random(10), 0, 100);
        refresh();
        LiveShards live = index.lifecycle().shards();
        Deque<Runnable> started = new ArrayDeque<>();
        startSearch(started);
        executeNet("DROP TABLE %s");
        index.lifecycle().closing().get(1, TimeUnit.MINUTES);
        for (DirectoryViews directory : live.views())
            assertThat(directory.acquire()).isNull();
        for (IndexShard shard : live.shards())
            assertThat(EngineProbe.openViews(shard.engineBehindTheQueue())).isEqualTo(1);
        for (Path directory : live.indexDirectories())
            assertThat(directory).doesNotExist();
        finish(started);
        for (IndexShard shard : live.shards())
            assertThat(EngineProbe.openViews(shard.engineBehindTheQueue())).isZero();
    }

    private static TokenIntervals tokensOf(IndexShard shard)
    {
        List<TokenIntervals.Interval> intervals = new ArrayList<>();
        for (TokenIntervals part : ReadRanges.sliceParts(shard.lastCommit().slice()))
            intervals.addAll(part.intervals());
        return TokenIntervals.of(intervals);
    }

    /** The tokens of a shard with too many placeholders are left to another replica, and only these. */
    @Test
    public void testShardWithTooManyPlaceholders() throws Exception
    {
        for (int k = 0; k < 60; k++)
            write(k, 0, "red");
        refresh();
        IndexShard left = index.lifecycle().shards().shards().get(0);
        TokenIntervals tokens = tokensOf(left);
        List<Integer> ofShard = new ArrayList<>();
        for (int k = 0; k < 60; k++)
        {
            if (tokens.contains(token(k)))
                ofShard.add(k);
        }
        assertThat(ofShard).hasSizeBetween(5, 55);
        replaceByPlaceholders(ofShard.get(0), ofShard.get(1), ofShard.get(2));
        settings().max_recheck_rows = 2;
        SortAnswer answer = outcome(request(sort("red"), TokenIntervals.ALL, FBUtilities.nowInSeconds()),
                                    SearchSpace.node()).answer;
        assertThat(answer.excluded).hasSize(1);
        assertThat(answer.excluded.get(0).tokens).isEqualTo(tokens);
        assertThat(answer.excluded.get(0).reason).isEqualTo(SortAnswer.Reason.NOT_INDEXED);
        assertThat(answer.entries).hasSize(60 - ofShard.size())
                                  .noneMatch(entry -> tokens.contains(entry.position.token()));
        assertThat(answer.notes).isEmpty();
    }

    /** Only a request that continues another one says how many documents only their rows can decide on. */
    @Test
    public void testUndecidedDocuments() throws Exception
    {
        String start = "s".repeat(1100);
        for (int k = 0; k < 5; k++)
            writeDocument(k, "{\"title\": \"red\", \"s\": \"" + start + k + "\"}");
        writeDocument(5, "{\"title\": \"red\"}");
        refresh();
        String expression = sort("{\"s\": \"" + start + "0\"}", "red");
        SortAnswer first = outcome(request(expression, null, 1, 1 << 20), SearchSpace.node()).answer;
        assertThat(first.entries).hasSize(1);
        assertThat(first.notes).isEmpty();
        SortAnswer second = outcome(request(expression, first.bound, 10, 1 << 20), SearchSpace.node()).answer;
        assertThat(second.entries).hasSize(5);
        assertThat(second.notes).isEqualTo(Map.of(SortAnswer.Note.UNDECIDED_DOCUMENTS, 5L));
        assertThat(keys(expression, 10)).containsExactly(0);
    }

    /** The replica reads rows up to a number of bytes too. */
    @Test
    public void testBytesOfTheRowsReadAgain() throws Exception
    {
        for (int k = 0; k < 10; k++)
            write(k, 0, "red");
        refresh();
        for (int k = 0; k < 10; k++)
            writeDocument(k, "{\"title\": \"blue\"}");
        DataStorageSpec.LongBytesBound bytes = settings().max_recheck_bytes;
        try
        {
            for (int rows : new int[]{ 1, 3, 10 })
            {
                settings().max_recheck_bytes =
                    new DataStorageSpec.LongBytesBound((rows - 1) * "{\"title\": \"blue\"}".length() + 1);
                assertThat(answer(request(sort("red"), TokenIntervals.ALL, FBUtilities.nowInSeconds())))
                .hasSize(10 - rows);
            }
        }
        finally
        {
            settings().max_recheck_bytes = bytes;
        }
        assertThat(keys(sort("red"), 10)).isEmpty();
    }

    @Test
    public void testDocumentsWithACutText() throws Exception
    {
        String filler = " x".repeat(99);
        write(1, 0, "red" + filler + " blue");
        write(2, 0, "red blue");
        write(3, 0, "hat");
        refresh();
        ResultSet result = search(sort("red"), 10);
        assertThat(read(result).keySet()).containsExactly(2, 1);
        assertThat(warnings(result))
        .containsExactly("The answer of the JSON index " + name("docs") + " has 1 rows with the score of a part of " +
                         "their text: the rest, after max_analyzed_tokens, is not indexed");
        // the row is not in the answer
        assertThat(warnings(search(sort("red"), 1))).isEmpty();
        // a word after the cut is found by a filter only
        result = search(sort("blue"), 10);
        assertThat(read(result).keySet()).containsExactly(2);
        assertThat(warnings(result)).isEmpty();
        assertThat(keys(sort("{\"" + LIST + "\": {\"$match\": \"blue\"}}", "red"), 10)).containsExactly(2, 1);
    }

    @Test
    public void testDocumentsWithoutIndexedText() throws Exception
    {
        for (int k = 0; k < 20; k++)
            write(k, k, "red hat");
        settings().skip_validation = true;
        writeDocument(20, "{\"title\": \"red\", \"pad\": \"" + "x".repeat(3000) + "\"}");
        refresh();
        replaceByPlaceholders(3, 4);
        ResultSet result = search(sort("red"), 100);
        assertThat(read(result)).hasSize(18).doesNotContainKeys(3, 4, 20);
        String start = "The answer of the JSON index " + name("docs") + " can miss up to ";
        assertThat(warnings(result)).containsExactly(start + "3 rows: their documents have no indexed text");
        // without the document that the filter does not match
        assertThat(warnings(search(sort("{\"_id\": 5}", "red"), 10)))
        .containsExactly(start + "2 rows: their documents have no indexed text");

        // another replica can have them
        settings().max_recheck_rows = 1;
        replaceByPlaceholders(3, 4, 5, 6, 7, 8, 9);
        assertThatThrownBy(() -> search(sort("red"), 100)).isInstanceOfSatisfying(
            ReadFailureException.class,
            e -> assertThat(e.getFailuresMap().values())
                 .containsOnly(RequestFailureReason.INDEX_NOT_AVAILABLE.codeForNativeProtocol()));
    }

    /** As a start of the node does with the documents of writes that it may have lost. */
    private void replaceByPlaceholders(int... keys) throws Exception
    {
        for (IndexShard shard : index.lifecycle().shards().shards())
        {
            DocumentBuilder builder = new DocumentBuilder(index.lifecycle().shards().documentSettings(),
                                                          shard.dedicatedPaths());
            for (int k : keys)
            {
                if (!ReadRanges.intersect(shard.lastCommit().slice(), TokenIntervals.of(token(k), token(k))))
                    continue;
                DocumentKey key = DocumentBuilder.key(Int32Type.instance.decompose(k), token(k));
                shard.engineBehindTheQueue()
                     .apply(List.of(DocumentUpdate.replace(builder.placeholder(key, null, false,
                                                                               builder.withoutVectors()))));
            }
        }
        for (ShardQueue queue : index.lifecycle().shards().queues().queues())
            queue.refresh();
    }

    @Test
    public void testOnePage() throws Exception
    {
        for (int k = 0; k < 30; k++)
            write(k, 0, "red" + " hat".repeat(k % 7));
        refresh();
        List<Integer> all = keys(sort("red"), 25);
        assertThat(all).hasSize(25);
        for (int pageSize : new int[]{ 1, 10, 25, 5000 })
        {
            SimpleStatement statement = new SimpleStatement(formatQuery(select("k", sort("red"), " LIMIT 25")));
            statement.setFetchSize(pageSize);
            ResultSet page = sessionNet().execute(statement);
            assertThat(page.getAvailableWithoutFetching()).isEqualTo(25);
            assertThat(page.getExecutionInfo().getPagingState()).isNull();
        }
        SimpleStatement paged = new SimpleStatement(formatQuery(select("k", "{\"sort\": {\"age\": 1}}", " LIMIT 25")));
        paged.setFetchSize(5);
        byte[] state = sessionNet().execute(paged).getExecutionInfo().getPagingStateUnsafe();
        SimpleStatement statement = new SimpleStatement(formatQuery(select("k", sort("red"), " LIMIT 25")));
        statement.setFetchSize(5);
        statement.setPagingStateUnsafe(state);
        assertThatThrownBy(() -> sessionNet().execute(statement)).isInstanceOf(InvalidQueryException.class)
                                                                 .hasMessageContaining("no paging state");
    }

    @Test
    public void testScoreWithOtherColumns() throws Exception
    {
        write(1, 7, "red hat");
        refresh();
        float score = expected("red", k -> true, 1).get(1);
        Row row = executeNet(select("json_index_score(doc) AS score, doc, c, k, json_index_score(doc) AS again",
                                    sort("red"), " LIMIT 1")).one();
        assertThat(row.getFloat("score")).isEqualTo(score);
        assertThat(row.getFloat("again")).isEqualTo(score);
        assertThat(row.getString("doc")).contains("red hat");
        assertThat(row.getInt("c")).isEqualTo(1);
        row = executeNet(select("*", sort("red"), " LIMIT 1")).one();
        assertThat(row.getColumnDefinitions().size()).isEqualTo(3);
        for (String expression : List.of("{}", "{\"sort\": {\"age\": 1}}"))
            assertThatThrownBy(() -> search(expression, 1))
            .isInstanceOf(InvalidQueryException.class)
            .hasMessageContaining("json_index_score needs an expression of an index on its column that sorts the rows");
    }

    @Test
    public void testRefusedStatements()
    {
        assertRefused(sort("red"), "", "needs a LIMIT");
        settings().search_max_limit = 20;
        assertRefused(sort("red"), " LIMIT 21", "more than search_max_limit (20)");
        settings().search_max_limit = maxLimit;
        assertRefused("{\"sort\": {\"title\": \"red\"}}", " LIMIT 5",
                      "The score is that of a whole path index, 'title, tags.*', not of one of its paths");
        assertRefused("{\"sort\": {\"age\": \"red\"}}", " LIMIT 5", "No path index with an analyzer has this path");
        assertRefused("{\"sort\": {\"" + LIST + "\": \"red\", \"age\": 1}}", " LIMIT 5",
                      "A sort by the score of a text has no other key");
        for (String page : List.of("\"after\": [1, 1]", "\"skip\": 0"))
            assertRefused("{\"sort\": {\"" + LIST + "\": \"red\"}, " + page + '}', " LIMIT 5",
                          "Not accepted with a sort by the score of a text, which has one page");
        assertThatThrownBy(() -> executeNet("SELECT k FROM %s WHERE k = 1 AND expr(" + name("docs") + ", '" +
                                            sort("red") + "') LIMIT 5")).isInstanceOf(InvalidQueryException.class);
    }

    /** The setting of the coordinator counts, whatever that of the replica is. */
    @Test
    public void testMaxWords() throws Exception
    {
        write(1, 0, "red");
        write(2, 0, "blue");
        refresh();
        assertThat(maxSortWords).isEqualTo(64);
        for (int max : new int[]{ 64, 512, 3 })
        {
            settings().search_max_sort_words = max;
            assertThat(keys(sort("red ".repeat(max)), 5)).containsExactly(1);
            assertRefused(sort("red ".repeat(max + 1)), " LIMIT 5",
                          "Text of more than " + max + " tokens, the limit json_index.search_max_sort_words");
        }
        // a filter has a limit of its own
        assertThat(keys(sort("{\"" + LIST + "\": {\"$match\": \"" + "red ".repeat(512) + "\"}}", "red"), 5))
        .containsExactly(1);

        settings().search_max_sort_words = 512;
        SortRequest request = request(sort("red ".repeat(512)), TokenIntervals.ALL, FBUtilities.nowInSeconds());
        settings().search_max_sort_words = 1;
        assertThat(answer(request)).containsOnlyKeys(1);
    }

    /** As many words as a text can have, each of them in many documents: more than the search skips documents by. */
    @Test
    public void testLongText() throws Exception
    {
        settings().search_max_sort_words = 512;
        for (int k = 0; k < 40; k++)
        {
            StringBuilder title = new StringBuilder();
            for (int i = 0; i < 30; i++)
                title.append('w').append((k * 17 + i * 11) % 512).append(i < 29 ? " " : "");
            write(k, 0, title.toString());
        }
        refresh();
        StringBuilder text = new StringBuilder("w0");
        for (int i = 1; i < 512; i++)
            text.append(" w").append(i);
        Map<Integer, Float> found = read(search(sort(text.toString()), 100));
        Map<Integer, Float> expected = expected(text.toString(), k -> true, 100);
        assertThat(found).containsOnlyKeys(expected.keySet());
        // sums of many terms, in another order
        found.forEach((k, score) -> assertThat(score).isCloseTo(expected.get(k), within(1e-4f)));
    }

    private static org.assertj.core.data.Offset<Float> within(float value)
    {
        return org.assertj.core.data.Offset.offset(value);
    }

    /**
     * After updates and deletions: the rows are those that have a word now, in the order of the scores of the index.
     */
    @Test
    public void testRandomRowsAndTexts() throws Exception
    {
        for (int seed = 0; seed < 12; seed++)
        {
            Random random = new Random(seed);
            executeNet("TRUNCATE %s");
            rows.clear();
            writeRandomRows(random, 0, 100);
            refresh();
            for (int round = 0; round < 3; round++)
            {
                for (int i = 0; i < 15; i++)
                {
                    int k = random.nextInt(110);
                    if (random.nextInt(3) == 0)
                    {
                        executeNet("DELETE FROM %s WHERE k = ?", k);
                        rows.remove(k);
                    }
                    else
                    {
                        writeRandomRows(random, k, k + 1);
                    }
                }
                refresh();
                for (int i = 0; i < 6; i++)
                    checkRandomText(random, "seed " + seed + " round " + round);
            }
        }
    }

    private void checkRandomText(Random random, String description)
    {
        String text = randomText(random, 1 + random.nextInt(3));
        int age = random.nextInt(10);
        boolean isFiltered = random.nextBoolean();
        Set<Integer> expected = new TreeSet<>();
        rows.forEach((k, words) -> {
            if (!Collections.disjoint(words, split(text)) && (!isFiltered || ages.get(k) <= age))
                expected.add(k);
        });
        String expression = isFiltered ? sort("{\"age\": {\"$lte\": " + age + "}}", text) : sort(text);
        Map<Integer, Float> all = read(search(expression, 1000));
        assertThat(all.keySet()).as(description).containsExactlyInAnyOrderElementsOf(expected);
        List<Integer> order = new ArrayList<>(all.keySet());
        order.sort(Comparator.<Integer, Float>comparing(all::get).reversed().thenComparing(TextSortTest::token));
        assertThat(all.keySet()).as(description).containsExactlyElementsOf(order);
        int limit = 1 + random.nextInt(12);
        assertThat(keys(expression, limit)).as(description).isEqualTo(order.subList(0, Math.min(limit, order.size())));
    }

    // one replica

    private static final class Outcome implements NodeSearches.Reply
    {
        private SortAnswer answer;
        private RequestFailureReason failure;

        @Override
        public void answer(SortAnswer answer)
        {
            this.answer = answer;
        }

        @Override
        public void failure(RequestFailureReason reason)
        {
            this.failure = reason;
        }
    }

    private SortRequest request(String expression, TokenIntervals tokens, long nowInSec)
    {
        ByteBuffer value = index.reads()
                                .customExpressionFor(currentTableMetadata(), ByteBufferUtil.bytes(expression))
                                .getValue();
        return new SortRequest(TimeUUID.Generator.nextTimeUUID(), currentTableMetadata().id, value, tokens, null, null,
                               1000, 1 << 20, false, nowInSec, 0);
    }

    private SortRequest request(String expression, SortPosition continueAfter, int maxEntries, long maxBytes)
    {
        ByteBuffer value = index.reads()
                                .customExpressionFor(currentTableMetadata(), ByteBufferUtil.bytes(expression))
                                .getValue();
        return new SortRequest(TimeUUID.Generator.nextTimeUUID(), currentTableMetadata().id, value, TokenIntervals.ALL,
                               null, continueAfter, maxEntries, maxBytes, false, FBUtilities.nowInSeconds(), 0);
    }

    private Outcome outcome(SortRequest request, SearchSpace space)
    {
        Deque<Runnable> started = new ArrayDeque<>();
        Outcome outcome = new Outcome();
        searches(started, space).search(request, Long.MAX_VALUE, outcome);
        while (!started.isEmpty())
            started.poll().run();
        return outcome;
    }

    private Map<Integer, Float> answer(SortRequest request)
    {
        Outcome outcome = outcome(request, SearchSpace.node());
        assertThat(outcome.failure).isNull();
        assertThat(outcome.answer.bound).isNull();
        Map<Integer, Float> found = new LinkedHashMap<>();
        for (SortAnswer.Entry entry : outcome.answer.entries)
            found.put(Int32Type.instance.compose(ByteBuffer.wrap(entry.position.key().array())),
                      entry.position.score());
        return found;
    }

    private NodeSearches searches(Deque<Runnable> started)
    {
        return searches(started, SearchSpace.node());
    }

    private NodeSearches searches(Deque<Runnable> started, SearchSpace space)
    {
        return new NodeSearches(new SearchExecutor(started::add, 4, 8),
                                table -> table == getCurrentColumnFamilyStore() ? index.reads() : null,
                                space, keyspace -> false, approxTime::now);
    }

    /** A document has the same score whichever tokens a request asks for, also those of one shard only. */
    @Test
    public void testStatisticsAreThoseOfTheNode() throws Exception
    {
        writeRandomRows(new Random(3), 0, 100);
        refresh();
        long now = FBUtilities.nowInSeconds();
        Map<Integer, Float> all = answer(request(sort("red hat"), TokenIntervals.ALL, now));
        assertThat(all).isEqualTo(expected("red hat", k -> true, 1000));
        for (long middle : new long[]{ Long.MIN_VALUE / 2, 0, Long.MAX_VALUE / 2 })
        {
            TokenIntervals tokens = TokenIntervals.of(Long.MIN_VALUE, middle);
            Map<Integer, Float> expected = new LinkedHashMap<>(all);
            expected.keySet().removeIf(k -> token(k) > middle);
            assertThat(answer(request(sort("red hat"), tokens, now))).isEqualTo(expected);
        }
    }

    @Test
    public void testExpiredRows() throws Exception
    {
        write(1, 0, "red");
        write(2, 0, "red");
        executeNet("INSERT INTO %s (k, doc) VALUES (2, '{\"title\": \"red\"}') USING TTL 1000");
        refresh();
        long now = FBUtilities.nowInSeconds();
        assertThat(answer(request(sort("red"), TokenIntervals.ALL, now))).containsOnlyKeys(1, 2);
        assertThat(answer(request(sort("red"), TokenIntervals.ALL, now + 2000))).containsOnlyKeys(1);
    }

    /** At any of its steps; it gives back what it holds. */
    @Test
    public void testSearchThatIsCancelledOrTooLate() throws Exception
    {
        writeRandomRows(new Random(4), 0, 50);
        refresh();
        int steps = 0;
        boolean hasEnded = false;
        while (!hasEnded)
        {
            Deque<Runnable> started = new ArrayDeque<>();
            Outcome outcome = new Outcome();
            NodeSearches searches = searches(started);
            SortRequest request = request(sort("red"), TokenIntervals.ALL, FBUtilities.nowInSeconds());
            searches.search(request, Long.MAX_VALUE, outcome);
            for (int i = 0; i < steps && !started.isEmpty(); i++)
                started.poll().run();
            hasEnded = started.isEmpty();
            searches.cancel(request.id);
            while (!started.isEmpty())
                started.poll().run();
            assertThat(outcome.failure).isNull();
            assertThat(outcome.answer != null).isEqualTo(hasEnded);
            assertThat(searches.size()).isZero();
            assertThat(SearchSpace.node().reserved()).isZero();
            assertThat(RunningQueries.node().running()).isEmpty();
            steps++;
        }
        // its preparation, the statistics of the shards and their searches
        assertThat(steps).isGreaterThan(2 * index.lifecycle().shards().shards().size());

        Deque<Runnable> started = new ArrayDeque<>();
        Outcome outcome = new Outcome();
        searches(started).search(request(sort("red"), TokenIntervals.ALL, FBUtilities.nowInSeconds()),
                                 approxTime.now(), outcome);
        while (!started.isEmpty())
            started.poll().run();
        assertThat(outcome.answer).isNull();
    }
}
