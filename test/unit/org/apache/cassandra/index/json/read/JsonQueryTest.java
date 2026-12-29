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

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.exceptions.ReadTimeoutException;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.BootStrapper;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexBuildInProgressException;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.document.DocumentBuilder;
import org.apache.cassandra.index.json.document.Fields;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.EngineProbe;
import org.apache.cassandra.index.json.engine.ShardEngine;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.StoredDocument;
import org.apache.cassandra.index.json.lifecycle.IndexOptions;
import org.apache.cassandra.index.json.lifecycle.LiveShards;
import org.apache.cassandra.index.json.lifecycle.TableIndexes;
import org.apache.cassandra.index.json.matcher.JsonMatcher;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.space.SearchSpace;
import org.apache.cassandra.index.json.write.RefreshScheduler;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.metrics.ClientRequestsMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.paxos.Paxos;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Queries through CQL on the document index of a table, whose shards are in two data directories. Each result is
 * compared with the matcher applied to every row of the table, in the order of the ring.
 * <p>
 * The timer of the refreshes ticks once an hour here: the test makes the ticks.
 */
public class JsonQueryTest extends CQLTester
{
    private static final long INTERVAL_MS = TimeUnit.HOURS.toMillis(1);
    private static final int ROWS = 500;
    /** Longer than the exact bytes of a string, 1024 by default. */
    private static final String LONG_PREFIX = "p".repeat(1030);

    /** The filters of each kind; the matcher accepts some rows but not all for each. */
    private static final String[] FILTERS = { "{}",
                                              "{\"filter\": {\"name\": \"n1\"}}",
                                              "{\"filter\": {\"age\": {\"$gte\": 10, \"$lt\": 20}}}",
                                              "{\"filter\": {\"name\": {\"$in\": [\"n1\", \"n3\"]}}}",
                                              "{\"filter\": {\"name\": {\"$nin\": [\"n1\", \"n3\"]}}}",
                                              "{\"filter\": {\"name\": {\"$ne\": \"n2\"}}}",
                                              "{\"filter\": {\"age\": {\"$exists\": false}}}",
                                              "{\"filter\": {\"age\": {\"$exists\": true}}}",
                                              "{\"filter\": {\"age\": {\"$ne\": 10}}}",
                                              "{\"filter\": {\"age\": {\"$nin\": [10, 11]}}}",
                                              "{\"filter\": {\"tags\": \"t2\"}}",
                                              "{\"filter\": {\"tags\": {\"$all\": [\"t0\", \"t1\"]}}}",
                                              "{\"filter\": {\"tags\": {\"$size\": 3}}}",
                                              "{\"filter\": {\"$not\": {\"tags\": {\"$size\": 2}}}}",
                                              "{\"filter\": {\"$not\": {\"tags\": {\"$all\": [\"t0\", \"t1\"]}}}}",
                                              "{\"filter\": {\"address.city\": \"Rome\", \"flag\": true}}",
                                              "{\"filter\": {\"address\": {\"city\": \"Paris\", \"zip\": 1003}}}",
                                              "{\"filter\": {\"$or\": [{\"name\": \"n0\"}, {\"age\": {\"$lte\": 3}}]}}",
                                              "{\"filter\": {\"$not\": {\"address.city\": \"Rome\"}}}",
                                              "{\"filter\": {\"nested.0.a\": 1}}",
                                              "{\"filter\": {\"nothing\": null}}",
                                              "{\"filter\": {\"num\": 1}}",
                                              "{\"filter\": {\"num\": 1.0}}",
                                              "{\"filter\": {\"big\": 9007199254740993}}",
                                              "{\"filter\": {\"big\": {\"$lt\": 9007199254740993}}}",
                                              "{\"filter\": {\"long\": \"" + LONG_PREFIX + "1\"}}",
                                              "{\"filter\": {\"long\": {\"$gt\": \"" + LONG_PREFIX + "0\"}}}",
                                              "{\"filter\": {\"name\": {\"$wildcard\": \"n1*\"}}}",
                                              "{\"filter\": {\"name\": {\"$wildcard\": \"?2\"}}}",
                                              "{\"filter\": {\"$not\": {\"name\": {\"$wildcard\": \"*1\"}}}}",
                                              "{\"filter\": {\"tags\": {\"$wildcard\": \"*2\"}, \"flag\": true}}",
                                              "{\"filter\": {\"long\": {\"$wildcard\": \"p*1\"}}}",
                                              "{\"filter\": {\"address\": {\"$hasValue\": \"Rome\"}}}",
                                              "{\"filter\": {\"$not\": {\"address\": {\"$hasValue\": 1006}}}}",
                                              "{\"filter\": {\"_id\": 7}}",
                                              "{\"filter\": {\"_id\": {\"$in\": [3, 4, 5000]}}}",
                                              "{\"filter\": {\"_id\": {\"$gt\": 30}, \"name\": \"n2\"}}" };

    /** The filters that the matcher accepts for no row. */
    private static final String[] MATCHING_NOTHING = { "{\"filter\": {\"name\": \"none\"}}",
                                                       "{\"filter\": {\"age\": {\"$gt\": 10, \"$lt\": 5}}}",
                                                       "{\"filter\": {\"absent\": null}}" };

    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private String indexName;
    private JsonIndex index;
    /** The time of the last tick that the test made. */
    private static long lastTick;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization(() -> {
            Config config = DatabaseDescriptor.loadConfig();
            String first = config.data_file_directories[0];
            config.data_file_directories = new String[]{ first, first + "-second" };
            config.json_index.refresh_interval_ms = (int) INTERVAL_MS;
            config.json_index.refresh_max_interval_ms = (int) INTERVAL_MS;
            return config;
        });
        prePrepareServer();
        prepareServer();
        // the disks of a table are split by the tokens of the node
        TokenMetadata tokens = StorageService.instance.getTokenMetadata();
        tokens.clearUnsafe();
        tokens.updateNormalTokens(BootStrapper.getRandomTokens(tokens, 16), FBUtilities.getBroadcastAddressAndPort());
        requireNetwork();
    }

    @Before
    public void allowCreate()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = settings().allow_create;
        settings().allow_create = true;
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        settings().allow_create = allowCreate;
    }

    private static JsonIndexOptions settings()
    {
        return DatabaseDescriptor.getRawConfig().json_index;
    }

    /** Creates the table and its document index, and waits until the index is built. */
    private void createTableAndIndex() throws Exception
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text, other int)");
        createIndexOnDocuments();
    }

    private void createIndexOnDocuments() throws Exception
    {
        createIndexOnDocuments("");
    }

    private void createIndexOnDocuments(String options) throws Exception
    {
        indexName = createIndexAsync("CREATE CUSTOM INDEX ON %s (doc) USING 'JsonIndex' " + options);
        index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(indexName);
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        awaitStatus(Index.Status.BUILD_SUCCEEDED);
    }

    private void awaitStatus(Index.Status status)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> status() == status);
    }

    private Index.Status status()
    {
        return IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(), KEYSPACE,
                                                          indexName);
    }

    private LiveShards live()
    {
        LiveShards shards = index.lifecycle().shards();
        assertThat(shards).isNotNull();
        return shards;
    }

    /** Waits until the indexer threads have applied what the shards have queued, then refreshes every shard. */
    private void refresh() throws Exception
    {
        for (ShardQueue queue : live().queues().queues())
            assertThat(queue.barrier().await(1, TimeUnit.MINUTES)).isTrue();
        long interval = TimeUnit.MILLISECONDS.toNanos(INTERVAL_MS);
        lastTick = Math.max(nanoTime(), lastTick) + interval;
        RefreshScheduler.node().tick(lastTick).get(1, TimeUnit.MINUTES);
    }

    private static String document(int k)
    {
        StringBuilder json = new StringBuilder("{\"name\": \"n").append(k % 5).append('"');
        if (k % 7 != 0)
            json.append(", \"age\": ").append(k);
        json.append(", \"tags\": [\"t").append(k % 3).append("\", \"t").append(k % 4).append('"');
        if (k % 5 == 0)
            json.append(", \"t5\"");
        json.append(']');
        json.append(", \"address\": {\"city\": \"").append(k % 2 == 0 ? "Rome" : "Paris")
            .append("\", \"zip\": ").append(1000 + k).append('}');
        json.append(", \"flag\": ").append(k % 3 == 0);
        json.append(", \"nested\": [{\"a\": ").append(k % 2).append("}]");
        if (k % 11 == 0)
            json.append(", \"nothing\": null");
        json.append(", \"num\": ").append(k % 4 == 0 ? "1" : k % 4 == 1 ? "1.0" : "2");
        if (k % 3 == 0)
            json.append(", \"big\": ").append(k % 2 == 0 ? "9007199254740993" : "9007199254740992");
        json.append(", \"long\": \"").append(LONG_PREFIX).append(k % 3).append('"');
        return json.append('}').toString();
    }

    private void writeRows() throws Throwable
    {
        for (int k = 0; k < ROWS; k++)
            execute("INSERT INTO %s (k, doc, other) VALUES (?, ?, ?)", k, document(k), k % 2);
    }

    private String select(String columns)
    {
        return "SELECT " + columns + " FROM %s WHERE expr(" + indexName + ", ?)";
    }

    private List<Integer> query(String filter) throws Throwable
    {
        return keys(execute(select("k"), filter));
    }

    private static List<Integer> keys(UntypedResultSet rows)
    {
        List<Integer> keys = new ArrayList<>();
        for (UntypedResultSet.Row row : rows)
            keys.add(row.getInt("k"));
        return keys;
    }

    private static List<Integer> keys(ResultSet rows)
    {
        List<Integer> keys = new ArrayList<>();
        for (com.datastax.driver.core.Row row : rows)
            keys.add(row.getInt("k"));
        return keys;
    }

    /**
     * @return the keys of the rows of the table whose documents the matcher accepts, in the order of the ring
     */
    private List<Integer> expected(String filter, Predicate<UntypedResultSet.Row> also) throws Throwable
    {
        ByteBuffer text = ByteBuffer.wrap(filter.getBytes(StandardCharsets.UTF_8));
        JsonExpression expression = (JsonExpression) index.customExpressionFor(currentTableMetadata(), text);
        JsonMatcher matcher = new JsonMatcher(expression.ids());
        List<DecoratedKey> matching = new ArrayList<>();
        for (UntypedResultSet.Row row : execute("SELECT * FROM %s"))
        {
            DecoratedKey key = currentTableMetadata().partitioner.decorateKey(row.getBytes("k"));
            ByteBuffer document = row.has("doc") ? row.getBytes("doc") : null;
            if (also.test(row) && matcher.matches(key.getKey(), document, () -> false))
                matching.add(key);
        }
        matching.sort(Comparator.naturalOrder());
        List<Integer> keys = new ArrayList<>();
        for (DecoratedKey key : matching)
            keys.add(Int32Type.instance.compose(key.getKey()));
        return keys;
    }

    private List<Integer> expected(String filter) throws Throwable
    {
        return expected(filter, row -> true);
    }

    /**
     * A page or a limit of groups needs one row more than its groups, to know that the last one has ended.
     */
    @Test
    public void testGroupsPastThePage() throws Throwable
    {
        createTableAndIndex();
        writeRows();
        refresh();
        String filter = "{\"filter\": {\"name\": \"n1\"}}";
        List<Integer> expected = expected(filter);
        assertThat(expected).hasSize(ROWS / 5);
        String groups = "SELECT k, count(other) FROM %s WHERE expr(" + indexName + ", '" + filter + "') GROUP BY k";
        // the first request asks for more than a page, so only small pages need another one for the group after them
        for (int page : new int[]{ 1, 2, 10 })
        {
            assertThat(keys(executeNetWithPaging(groups, page))).as("pages of " + page).isEqualTo(expected);
            assertThat(keys(executeNetWithPaging(groups + " LIMIT 25", page))).as("pages of " + page)
                                                                             .isEqualTo(expected.subList(0, 25));
        }
        assertThat(keys(executeNet(groups + " LIMIT 25"))).isEqualTo(expected.subList(0, 25));
        assertThat(SearchSpace.node().reserved()).isZero();
    }

    /**
     * Keys that share a token, with rows that do not match or are gone between them, in requests that end at a limit
     * on the rows, on the documents visited or on the candidates rejected: every row comes once.
     */
    @Test
    public void testLimitsAmongKeysOfOneToken() throws Throwable
    {
        createTable("CREATE TABLE %s (k blob PRIMARY KEY, doc text)");
        createIndexOnDocuments();
        List<ByteBuffer> keys = new ArrayList<>();
        for (int i = 0; i < 40; i++)
        {
            ByteBuffer key = ByteBufferUtil.bytes("key" + i);
            keys.add(key);
            for (byte b = 1; b <= 5 && i % 4 == 0; b++)
                keys.add(Util.generateMurmurCollision(key, b));
        }
        List<ByteBuffer> matching = new ArrayList<>();
        for (ByteBuffer key : keys)
            execute("INSERT INTO %s (k, doc) VALUES (?, '{\"a\": 1}')", key);
        refresh();
        // the shards do not show these writes yet, so the reads reject some candidates
        for (int i = 0; i < keys.size(); i++)
        {
            if (i % 7 == 3)
                execute("INSERT INTO %s (k, doc) VALUES (?, '{\"a\": 2}')", keys.get(i));
            else if (i % 11 == 5)
                execute("DELETE FROM %s WHERE k = ?", keys.get(i));
            else
                matching.add(keys.get(i));
        }
        String query = "SELECT k FROM %s WHERE expr(" + indexName + ", '{\"filter\": {\"a\": 1}}')";
        long maxVisited = settings().max_docs_visited;
        int maxRejected = settings().max_rejected_candidates;
        try
        {
            for (long visited : new long[]{ 1, 3, maxVisited })
            {
                for (int rejected : new int[]{ 1, 2, maxRejected })
                {
                    settings().max_docs_visited = visited;
                    settings().max_rejected_candidates = rejected;
                    for (int page : new int[]{ 1, 2, 3, 7, 5000 })
                    {
                        List<ByteBuffer> read = new ArrayList<>();
                        for (com.datastax.driver.core.Row row : executeNetWithPaging(query, page))
                            read.add(row.getBytes("k"));
                        assertThat(read).as("visited %d, rejected %d, page %d", visited, rejected, page)
                                        .containsExactlyInAnyOrderElementsOf(matching);
                    }
                }
            }
        }
        finally
        {
            settings().max_docs_visited = maxVisited;
            settings().max_rejected_candidates = maxRejected;
        }
        assertThat(SearchSpace.node().reserved()).isZero();
    }

    /**
     * When other queries hold the space of the node, a query waits for a while and is refused.
     */
    @Test
    public void testReadRefusedWhenTheSearchSpaceIsFull() throws Throwable
    {
        createTableAndIndex();
        writeRows();
        refresh();
        String query = "SELECT k FROM %s WHERE expr(" + indexName + ", '{}')";
        long all = settings().search_space.toBytes();
        SearchSpace.node().reserveAnyway(all);
        try
        {
            long start = nanoTime();
            assertThatThrownBy(() -> executeNet(query)).hasStackTraceContaining("search_space");
            assertThat(TimeUnit.NANOSECONDS.toMillis(nanoTime() - start))
            .isGreaterThanOrEqualTo(settings().search_queue_timeout.toMilliseconds());
        }
        finally
        {
            SearchSpace.node().release(all);
        }
        assertThat(executeNet(query).all()).hasSize(ROWS);
        assertThat(SearchSpace.node().reserved()).isZero();
    }

    /**
     * The coordinator refuses a write, plain or conditional with both Paxos variants, when more than half of the
     * replicas of its key in its datacenter are over {@code admission_high_mark}: here its own shard, the only replica.
     * Under the mark, and once the pressure falls, the next write passes.
     */
    @Test
    public void testWritesRefusedOverTheAdmissionMark() throws Throwable
    {
        createTableAndIndex();
        int mark = settings().admission_high_mark;
        Config.PaxosVariant variant = DatabaseDescriptor.getPaxosVariant();
        try
        {
            pressure(mark - 1);
            executeNet("INSERT INTO %s (k, doc) VALUES (1, '{}')");
            pressure(mark);
            assertThatThrownBy(() -> executeNet("INSERT INTO %s (k, doc) VALUES (2, '{}')"))
            .isInstanceOf(com.datastax.driver.core.exceptions.OverloadedException.class)
            .hasMessageContaining("is overloaded, misses writes, has failed or is down on more than half of " +
                                  "the replicas");
            int key = 10;
            for (Config.PaxosVariant paxos : List.of(Config.PaxosVariant.v1, Config.PaxosVariant.v2))
            {
                Paxos.setPaxosVariant(paxos);
                String insert = "INSERT INTO %s (k, doc) VALUES (" + key++ + ", '{}') IF NOT EXISTS";
                pressure(mark);
                assertThatThrownBy(() -> executeNet(insert))
                .isInstanceOf(com.datastax.driver.core.exceptions.OverloadedException.class);
                pressure(0);
                assertThat(executeNet(insert).wasApplied()).isTrue();
            }
            executeNet("INSERT INTO %s (k, doc) VALUES (2, '{}')");
            assertRows(execute("SELECT k FROM %s WHERE k IN (1, 2, 10, 11)"), row(1), row(2), row(10), row(11));

            // the switch of the validation is one of the admission too
            pressure(mark);
            settings().skip_validation = true;
            executeNet("INSERT INTO %s (k, doc) VALUES (3, '{}')");
            assertThat(executeNet("INSERT INTO %s (k, doc) VALUES (4, '{}') IF NOT EXISTS").wasApplied()).isTrue();
            settings().skip_validation = false;
            assertThatThrownBy(() -> executeNet("INSERT INTO %s (k, doc) VALUES (5, '{}')"))
            .isInstanceOf(com.datastax.driver.core.exceptions.OverloadedException.class);
        }
        finally
        {
            settings().skip_validation = false;
            pressure(0);
            Paxos.setPaxosVariant(variant);
        }
    }

    /** Makes every shard of the table report at least this pressure. */
    private void pressure(int percent)
    {
        for (ShardQueue queue : live().queues().queues())
            queue.setPressureFloor(percent);
    }

    @Test
    public void testFilterOfEachKind() throws Throwable
    {
        createTableAndIndex();
        writeRows();
        // the rows are visible after the next refresh
        assertThat(query("{}")).isEmpty();
        refresh();
        for (String filter : FILTERS)
        {
            List<Integer> expected = expected(filter);
            assertThat(expected).as(filter).isNotEmpty().hasSizeLessThan(ROWS + 1);
            assertThat(query(filter)).as(filter).isEqualTo(expected);
            assertThat(keys(executeNet(select("k"), filter))).as(filter).isEqualTo(expected);
        }
        for (String filter : MATCHING_NOTHING)
        {
            assertThat(expected(filter)).as(filter).isEmpty();
            assertThat(query(filter)).as(filter).isEmpty();
        }

        // the results come from both data directories: the first shard is in the first, the last in the second
        List<IndexShard> shards = live().shards();
        assertThat(live().indexDirectories()).hasSize(2);
        Set<IndexShard> withResults = new HashSet<>();
        for (int k : query("{}"))
        {
            DecoratedKey key = currentTableMetadata().partitioner.decorateKey(Int32Type.instance.decompose(k));
            for (IndexShard shard : shards)
            {
                if (shard.lastCommit().slice().contains(key.getToken()))
                    withResults.add(shard);
            }
        }
        assertThat(withResults).contains(shards.get(0), shards.get(shards.size() - 1));

        // a row written after the refresh waits for the next one
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", ROWS, "{\"name\": \"late\"}");
        String late = "{\"filter\": {\"name\": \"late\"}}";
        assertThat(query(late)).isEmpty();
        refresh();
        assertThat(query(late)).containsExactly(ROWS);
    }

    @Test
    public void testPaging() throws Throwable
    {
        createTableAndIndex();
        writeRows();
        refresh();
        for (String filter : new String[]{ "{}", "{\"filter\": {\"name\": {\"$ne\": \"n2\"}}}" })
        {
            List<Integer> expected = expected(filter);
            for (int pageSize = 3; pageSize <= 7; pageSize++)
            {
                List<Integer> paged = keys(executeNetWithPaging(select("k"), pageSize, filter));
                assertThat(paged).as("%s by %d", filter, pageSize).isEqualTo(expected);
            }
        }
    }

    @Test
    public void testLimits() throws Throwable
    {
        createTableAndIndex();
        writeRows();
        refresh();
        String filter = "{\"filter\": {\"tags\": \"t1\"}}";
        List<Integer> expected = expected(filter);
        assertThat(keys(execute(select("k") + " LIMIT 1", filter))).isEqualTo(expected.subList(0, 1));
        assertThat(keys(execute(select("k") + " LIMIT 5", filter))).isEqualTo(expected.subList(0, 5));
        assertThat(keys(executeNet(select("k") + " LIMIT 5", filter))).isEqualTo(expected.subList(0, 5));

        // with a restriction on another column, applied after the index and before the limit
        List<Integer> filtered = expected(filter, row -> row.getInt("other") == 1);
        assertThat(filtered.size()).isGreaterThan(3).isLessThan(expected.size());
        String both = "SELECT k FROM %s WHERE other = 1 AND expr(" + indexName + ", ?)";
        assertThat(keys(execute(both + " LIMIT 3 ALLOW FILTERING", filter))).isEqualTo(filtered.subList(0, 3));
        assertThat(keys(execute(both + " ALLOW FILTERING", filter))).isEqualTo(filtered);
    }

    @Test
    public void testChangedRows() throws Throwable
    {
        createTableAndIndex();
        for (int k = 0; k < 6; k++)
            execute("INSERT INTO %s (k, doc) VALUES (?, '{\"a\": 1}')", k);
        execute("INSERT INTO %s (k, doc) VALUES (6, '{\"a\": 2}')");
        execute("INSERT INTO %s (k, doc) VALUES (7, '{\"a\": 1}') USING TTL 100");
        refresh();
        String filter = "{\"filter\": {\"a\": 1}}";
        assertThat(query(filter)).containsExactlyInAnyOrder(0, 1, 2, 3, 4, 5, 7);

        // a row that stops matching disappears at once, one that starts matching appears after the refresh
        execute("UPDATE %s SET doc = '{\"a\": 2}' WHERE k = 0");
        execute("UPDATE %s SET doc = '{\"a\": 1}' WHERE k = 6");
        assertThat(query(filter)).containsExactlyInAnyOrder(1, 2, 3, 4, 5, 7);
        refresh();
        assertThat(query(filter)).containsExactlyInAnyOrder(1, 2, 3, 4, 5, 6, 7);

        // deleted rows and documents are gone at once
        execute("DELETE FROM %s WHERE k = 1");
        execute("DELETE doc FROM %s WHERE k = 2");
        assertThat(query(filter)).containsExactlyInAnyOrder(3, 4, 5, 6, 7);

        // a document whose time to live has passed at the time of the read
        SelectStatement select = (SelectStatement) parseStatement("SELECT k FROM %s WHERE expr(" + indexName +
                                                                  ", '" + filter + "')");
        ResultMessage.Rows later = select.executeInternal(QueryState.forInternalCalls(), QueryOptions.DEFAULT,
                                                          FBUtilities.nowInSeconds() + 200,
                                                          Dispatcher.RequestTime.forImmediateExecution());
        assertThat(keys(UntypedResultSet.create(later.result))).containsExactlyInAnyOrder(3, 4, 5, 6);
    }

    /**
     * The shards follow the version rules of the table; whatever a shard holds for a key, its row decides.
     */
    @Test
    public void testVersionsOfTheRows() throws Throwable
    {
        createTableAndIndex();
        // a tie: two values of one timestamp, of which the table keeps the greater; the shard holds a placeholder
        // until the refresh entry of the tie is applied
        execute("INSERT INTO %s (k, doc) VALUES (1, '{\"a\": 1}') USING TIMESTAMP 10");
        execute("INSERT INTO %s (k, doc) VALUES (1, '{\"a\": 2}') USING TIMESTAMP 10");
        // a tombstone document: a deletion newer than the write that follows it
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE k = 2");
        execute("INSERT INTO %s (k, doc) VALUES (2, '{\"a\": 1}') USING TIMESTAMP 15");
        // a write older than the document stored
        execute("INSERT INTO %s (k, doc) VALUES (3, '{\"a\": 1}') USING TIMESTAMP 30");
        execute("INSERT INTO %s (k, doc) VALUES (3, '{\"a\": 2}') USING TIMESTAMP 25");
        // a rejected document, written while validation was off
        boolean skipValidation = settings().skip_validation;
        settings().skip_validation = true;
        try
        {
            execute("INSERT INTO %s (k, doc) VALUES (4, 'not json')");
        }
        finally
        {
            settings().skip_validation = skipValidation;
        }
        execute("INSERT INTO %s (k, doc) VALUES (5, '{\"a\": 1}')");
        refresh();

        assertThat(query("{\"filter\": {\"a\": 1}}")).containsExactlyInAnyOrder(3, 5);
        assertThat(query("{\"filter\": {\"a\": 2}}")).containsExactly(1);
        assertThat(query("{}")).containsExactlyInAnyOrder(1, 3, 5);
        for (String filter : new String[]{ "{}", "{\"filter\": {\"a\": 1}}", "{\"filter\": {\"a\": 2}}",
                                           "{\"filter\": {\"a\": {\"$exists\": false}}}" })
        {
            assertThat(query(filter)).as(filter).isEqualTo(expected(filter));
            assertThat(keys(executeNet(select("k"), filter))).as(filter).isEqualTo(expected(filter));
        }
    }

    /**
     * Two writes of a row at the same timestamp, which only the base table can order: once the refresh entry of the
     * tie is applied, the shard stores the document that the table keeps, with its version, and the query returns the
     * row as the table returns it.
     */
    @Test
    public void testTiedWritesAreIndexedAsTheTableKeepsThem() throws Throwable
    {
        createTableAndIndex();
        String first = "{\"a\": 1}";
        String second = "{\"a\": 2}";
        execute("INSERT INTO %s (k, doc) VALUES (1, ?) USING TIMESTAMP 10", first);
        execute("INSERT INTO %s (k, doc) VALUES (1, ?) USING TIMESTAMP 10", second);
        // the table keeps the greater value
        assertRows(execute("SELECT doc FROM %s WHERE k = 1"), row(second));
        // the first barrier passes once the tie has queued its refresh entry, the second once that is applied
        refresh();
        refresh();

        DecoratedKey key = currentTableMetadata().partitioner.decorateKey(Int32Type.instance.decompose(1));
        DocumentKey documentKey = DocumentBuilder.key(key.getKey(), key.getToken().getLongValue());
        int stored = 0;
        for (IndexShard shard : live().shards())
        {
            if (!shard.lastCommit().slice().contains(key.getToken()))
                continue;
            try (ShardReader reader = shard.engine().acquireReader())
            {
                StoredDocument document = reader.lookup(documentKey);
                assertThat(document).isNotNull();
                assertThat(document.hasValue(Fields.VERSION)).isTrue();
                DocumentVersion version = DocumentVersion.decode(document.bytesValue(Fields.VERSION).array());
                assertThat(version.timestamp()).isEqualTo(10);
                DocumentVersion kept = DocumentVersion.of(10, Long.MAX_VALUE, 0, Long.MAX_VALUE,
                                                          ByteBufferUtil.bytes(second));
                assertThat(version.hasSameValue(kept)).isTrue();
                stored++;
            }
        }
        assertThat(stored).isEqualTo(1);
        assertThat(query("{\"filter\": {\"a\": 2}}")).containsExactly(1);
        assertThat(query("{\"filter\": {\"a\": 1}}")).isEmpty();
    }

    @Test
    public void testPointRead() throws Throwable
    {
        createTableAndIndex();
        execute("INSERT INTO %s (k, doc) VALUES (1, '{\"a\": 1}')");
        // before any refresh: the expression evaluates the row
        String point = "SELECT k FROM %s WHERE k = ? AND expr(" + indexName + ", ?)";
        assertRows(execute(point, 1, "{\"filter\": {\"a\": 1}}"), row(1));
        assertEmpty(execute(point, 1, "{\"filter\": {\"a\": 2}}"));
        assertEmpty(execute(point, 2, "{}"));
        assertThat(keys(executeNet(point, 1, "{\"filter\": {\"a\": 1}}"))).containsExactly(1);

        // _id beside the key of the statement: the rows of other keys are not returned
        String[] accepting = { "{\"filter\": {\"_id\": 1}}",
                               "{\"filter\": {\"_id\": {\"$in\": [2, 1]}}}",
                               "{\"filter\": {\"_id\": 1, \"a\": 1}}",
                               "{\"filter\": {\"$and\": [{\"a\": 1}, {\"_id\": {\"$in\": [1, 1.0]}}]}}" };
        String[] rejecting = { "{\"filter\": {\"_id\": 2}}",
                               "{\"filter\": {\"_id\": {\"$in\": [2, 3]}}}",
                               "{\"filter\": {\"_id\": 1, \"a\": 2}}",
                               "{\"filter\": {\"$and\": [{\"_id\": 1}, {\"_id\": 2}]}}" };
        for (String filter : accepting)
        {
            assertRows(execute(point, 1, filter), row(1));
            assertThat(keys(executeNet(point, 1, filter))).as(filter).containsExactly(1);
            assertThat(keys(executeNet(serial(point, 1, filter)))).as(filter).containsExactly(1);
        }
        for (String filter : rejecting)
        {
            assertEmpty(execute(point, 1, filter));
            assertThat(keys(executeNet(point, 1, filter))).as(filter).isEmpty();
            assertThat(keys(executeNet(serial(point, 1, filter)))).as(filter).isEmpty();
        }
        // the expression of the statement as a literal
        assertRows(execute("SELECT k FROM %s WHERE k = 1 AND expr(" + indexName + ", '{\"filter\": {\"_id\": 1}}')"),
                   row(1));
        // none of these reads used the index, which no refresh has shown the row yet, nor does an _id-only filter
        assertThat(query("{\"filter\": {\"_id\": 1}}")).containsExactly(1);
        assertThat(query("{\"filter\": {\"a\": 1}}")).isEmpty();
    }

    @Test
    public void testReadsOfTheKeysOfIds() throws Throwable
    {
        createTableAndIndex();
        writeRows();
        // no refresh: the keys are read without the index
        assertThat(query("{}")).isEmpty();
        String[] filters = { "{\"filter\": {\"_id\": 7}}",
                             "{\"filter\": {\"_id\": {\"$in\": [30, 3, 5000, 3.0, 17]}}}",
                             "{\"filter\": {\"_id\": {\"$in\": [3, 4, 6, 8, 10]}, \"name\": \"n3\"}}",
                             "{\"filter\": {\"$and\": [{\"_id\": {\"$in\": [1, 2, 3]}}, " +
                             "{\"_id\": {\"$in\": [3, 2]}}]}}" };
        for (String filter : filters)
        {
            List<Integer> expected = expected(filter);
            assertThat(expected).as(filter).isNotEmpty();
            assertThat(query(filter)).as(filter).isEqualTo(expected);
            assertThat(keys(executeNet(select("k"), filter))).as(filter).isEqualTo(expected);
        }

        // no key, also when the rest of the filter matches nothing: nothing is read
        for (String filter : new String[]{ "{\"filter\": {\"_id\": {\"$in\": []}}}",
                                           "{\"filter\": {\"$and\": [{\"_id\": 1}, {\"_id\": 2}]}}",
                                           "{\"filter\": {\"name\": {\"$in\": []}}}" })
        {
            long reads = localReads();
            assertThat(query(filter)).as(filter).isEmpty();
            assertThat(keys(executeNet(select("k"), filter))).as(filter).isEmpty();
            assertThat(keys(executeNet(serial(select("k"), filter)))).as(filter).isEmpty();
            assertThat(localReads()).as(filter).isEqualTo(reads);
        }

        // the keys of the statement: _id beside another key reads nothing
        String in = "{\"filter\": {\"_id\": {\"$in\": [2, 3, 4]}}}";
        long reads = localReads();
        assertThat(keys(execute("SELECT k FROM %s WHERE k = 1 AND expr(" + indexName + ", ?)", in))).isEmpty();
        assertThat(localReads()).isEqualTo(reads);
        assertThat(keys(execute("SELECT k FROM %s WHERE k IN (1, 3, 4) AND expr(" + indexName + ", ?)", in)))
        .isEqualTo(expected(in, row -> row.getInt("k") != 2));
        String afterTwo = "SELECT k FROM %s WHERE token(k) > token(2) AND expr(" + indexName + ", ?)";
        long two = tokenOf(2);
        assertThat(keys(execute(afterTwo, in))).isEqualTo(expected(in, row -> tokenOf(row.getInt("k")) > two));

        // the keys are read without the index, which a hint cannot force
        assertThatThrownBy(() -> execute(select("k") + " WITH included_indexes = {" + indexName + '}',
                                         "{\"filter\": {\"_id\": 7}}"))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining(IndexHints.NON_INCLUDABLE_INDEXES_ERROR);

        // at SERIAL one key only
        assertThat(keys(executeNet(serial(select("k"), "{\"filter\": {\"_id\": 7}}")))).containsExactly(7);
        assertThatThrownBy(() -> executeNet(serial(select("k"), in)))
        .isInstanceOf(com.datastax.driver.core.exceptions.InvalidQueryException.class)
        .hasMessageContaining("may only be requested for one partition at a time");

        // the guardrail on the keys of a select counts the keys
        int warn = Guardrails.instance.getPartitionKeysInSelectWarnThreshold();
        int fail = Guardrails.instance.getPartitionKeysInSelectFailThreshold();
        try
        {
            Guardrails.instance.setPartitionKeysInSelectThreshold(-1, 2);
            assertThatThrownBy(() -> executeNet(select("k"), in))
            .hasMessageContaining("number of partition keys 3 exceeds fail threshold of 2");
            assertThat(keys(executeNet(select("k"), "{\"filter\": {\"_id\": {\"$in\": [2, 3]}}}"))).hasSize(2);
        }
        finally
        {
            Guardrails.instance.setPartitionKeysInSelectThreshold(warn, fail);
        }

        // paged, in windows of fetch_window keys
        StringBuilder many = new StringBuilder("{\"filter\": {\"_id\": {\"$in\": [");
        for (int k = 0; k < 60; k++)
            many.append(k * 3).append(k < 59 ? ", " : "]}, \"name\": {\"$ne\": \"n2\"}}}");
        String paged = many.toString();
        List<Integer> expected = expected(paged);
        int window = settings().fetch_window;
        try
        {
            for (int fetchWindow : new int[]{ 1, 7, 128 })
            {
                settings().fetch_window = fetchWindow;
                assertThat(index.partitionKeysReadWindow()).isEqualTo(fetchWindow);
                for (int pageSize : new int[]{ 1, 5, 100 })
                {
                    assertThat(keys(executeNetWithPaging(select("k"), pageSize, paged)))
                    .as("window " + fetchWindow + ", page " + pageSize).isEqualTo(expected);
                }
                assertThat(keys(execute(select("k") + " LIMIT 4", paged))).isEqualTo(expected.subList(0, 4));
            }
        }
        finally
        {
            settings().fetch_window = window;
        }
    }

    private long localReads()
    {
        TableMetrics metrics = getCurrentColumnFamilyStore().metric;
        return metrics.readLatency.tableOrKeyspaceMetric().latency.getCount()
               + metrics.rangeLatency.tableOrKeyspaceMetric().latency.getCount();
    }

    private long tokenOf(int k)
    {
        return (Long) currentTableMetadata().partitioner.getToken(Int32Type.instance.decompose(k)).getTokenValue();
    }

    private Statement serial(String query, Object... values)
    {
        return new SimpleStatement(formatQuery(query), values).setConsistencyLevel(ConsistencyLevel.SERIAL);
    }

    private Statement at(ConsistencyLevel level, String query, Object... values)
    {
        return new SimpleStatement(formatQuery(query), values).setConsistencyLevel(level);
    }

    /**
     * The statements on the row path that an expression refuses, and the bound of the aggregates of its range reads.
     */
    @Test
    public void testRulesOfStatements() throws Throwable
    {
        createTableAndIndex();
        writeRows();
        refresh();
        String filter = "{\"filter\": {\"name\": \"n3\"}}";
        String ids = "{\"filter\": {\"_id\": {\"$in\": [3, 8, 13]}}}";
        int matching = expected(filter).size();
        int maxRows = settings().count_max_rows;
        try
        {
            settings().count_max_rows = matching;
            assertRows(execute(select("count(*)"), filter), row((long) matching));
            settings().count_max_rows = matching - 1;
            assertThatThrownBy(() -> execute(select("count(*)"), filter))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage("The aggregates read more than " + (matching - 1) + " rows that match the expression of the " +
                        "JSON index " + indexName + " (count_max_rows). Restrict the filter; in place of " +
                        "count(*), json_index_count counts any number of rows, approximately; a GROUP BY without " +
                        "OFFSET can also read smaller pages, since the bound holds for each page");
            assertThat(keys(execute(select("k"), filter))).hasSize(matching);
            // reads by key are not bounded
            settings().count_max_rows = 2;
            assertRows(execute(select("count(*)"), ids), row(3L));
        }
        finally
        {
            settings().count_max_rows = maxRows;
        }

        assertThatThrownBy(() -> execute(select("DISTINCT k"), filter))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("SELECT DISTINCT is not supported with an expression of the index " + indexName);

        // another column at a level above one replica, a point read too
        String other = "SELECT k FROM %s WHERE other = 1 AND expr(" + indexName + ", ?) ALLOW FILTERING";
        List<Integer> expected = expected(filter, row -> row.getInt("other") == 1);
        assertThat(keys(executeNet(at(ConsistencyLevel.ONE, other, filter)))).isEqualTo(expected);
        assertThat(keys(executeNet(at(ConsistencyLevel.LOCAL_ONE, other, filter)))).isEqualTo(expected);
        for (String values : new String[]{ filter, ids })
        {
            assertThatThrownBy(() -> executeNet(at(ConsistencyLevel.QUORUM, other, values)))
            .hasMessageContaining("An expression of the index " + indexName + " beside a restriction on another " +
                                  "column is supported at ONE and LOCAL_ONE only, not at QUORUM");
        }
        assertThat(keys(executeNet(at(ConsistencyLevel.QUORUM, select("k"), filter)))).isEqualTo(expected(filter));

        // at NODE_LOCAL, the keys of _id only
        SelectStatement statement = (SelectStatement) QueryProcessor.getStatement(formatQuery(select("k")),
                                                                                 ClientState.forInternalCalls());
        org.apache.cassandra.db.ConsistencyLevel nodeLocal = org.apache.cassandra.db.ConsistencyLevel.NODE_LOCAL;
        assertThatThrownBy(() -> statement.getQuery(QueryOptions.forInternalCalls(nodeLocal, List.of(text(filter))),
                                                    FBUtilities.nowInSeconds()))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("is supported at NODE_LOCAL only in a read of partitions by key");
        assertThat(statement.getQuery(QueryOptions.forInternalCalls(nodeLocal, List.of(text(ids))),
                                      FBUtilities.nowInSeconds()))
        .isInstanceOf(SinglePartitionReadCommand.Group.class);
    }

    /** The index cannot select the rows of the other branch of an {@code OR}. */
    @Test
    public void testExpressionUnderAnOr() throws Throwable
    {
        createTableAndIndex();
        writeRows();
        refresh();
        String filter = "{\"filter\": {\"name\": \"n1\"}}";
        String ids = "{\"filter\": {\"_id\": {\"$in\": [3, 8, 13]}}}";
        String expr = "expr(" + indexName + ", ?)";
        String message = "An expression of the index " + indexName + " cannot be under an OR";
        for (String where : new String[]{ expr + " OR other = 1",
                                          "other = 1 OR " + expr,
                                          "k = 1 AND (" + expr + " OR other = 1)",
                                          "other = 1 AND (" + expr + " OR other = 0)",
                                          "other = 0 OR (other = 1 AND " + expr + ")" })
        {
            String statement = "SELECT k FROM %s WHERE " + where + " ALLOW FILTERING";
            for (String values : new String[]{ "{}", filter, ids })
            {
                for (ConsistencyLevel level : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.QUORUM })
                {
                    assertThatThrownBy(() -> executeNet(at(level, statement, values))).as(where).hasMessage(message);
                    String literal = statement.replace("?", "'" + values + "'");
                    assertThatThrownBy(() -> executeNet(at(level, literal))).as(where).hasMessage(message);
                }
            }
        }
        // the OR of the filter, and an OR beside the expression
        String or = "{\"filter\": {\"$or\": [{\"name\": \"n1\"}, {\"name\": \"n2\"}]}}";
        assertThat(keys(executeNet(at(ConsistencyLevel.QUORUM, select("k"), or)))).isEqualTo(expected(or));
        String beside = "SELECT k FROM %s WHERE " + expr + " AND (other = 1 OR other = 0) ALLOW FILTERING";
        assertThat(keys(executeNet(at(ConsistencyLevel.ONE, beside, filter))))
        .isEqualTo(expected(filter, row -> row.getInt("other") == 1 || row.getInt("other") == 0));
    }

    private static ByteBuffer text(String filter)
    {
        return ByteBuffer.wrap(filter.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    public void testRefusedStatementsAndDrop() throws Throwable
    {
        createTableAndIndex();
        writeRows();
        refresh();
        assertThatThrownBy(() -> query("{\"filter\": {\"a\": {\"$near\": 1}}}"))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageStartingWith("The expression of the JSON index " + indexName + ": ");
        assertThatThrownBy(() -> query("{\"filter\": {\"a\": 1, \"a\": 2}}"))
        .isInstanceOf(InvalidRequestException.class);

        // a path index, as the schema of another node adds it
        injectPathIndex("p", "a");
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE expr(p, '{}')"))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("is a path index");

        assertThat(query("{}")).hasSize(ROWS);
        List<ShardEngine> engines = new ArrayList<>();
        for (IndexShard shard : live().shards())
            engines.add(shard.engineBehindTheQueue());
        assertThatThrownBy(() -> dropIndex("DROP INDEX %s." + indexName))
        .hasStackTraceContaining("cannot be dropped before the path indexes of its table");
        dropIndex("DROP INDEX %s.p");
        dropIndex("DROP INDEX %s." + indexName);
        index.lifecycle().closing().get(1, TimeUnit.MINUTES);
        assertThatThrownBy(() -> query("{}")).isInstanceOf(InvalidRequestException.class);
        // no read kept a reader of a shard
        for (ShardEngine engine : engines)
            assertThat(EngineProbe.openViews(engine)).isZero();
    }

    /** The filters on the sort paths have their answers, and a path that is not declared cannot be one of a sort. */
    @Test
    public void testTableWithSortPaths() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text, other int)");
        indexName = createIndexAsync("CREATE CUSTOM INDEX ON %s (doc) USING 'JsonIndex' " +
                                     "WITH OPTIONS = {'sort_paths': 'age, address.zip'}");
        index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(indexName);
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        awaitStatus(Index.Status.BUILD_SUCCEEDED);
        writeRows();
        refresh();

        assertThatThrownBy(() -> query("{\"sort\": {\"name\": 1}}"))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("Not a sort path of the table, at path 'sort.name'");
        String filter = "{\"filter\": {\"age\": {\"$gt\": 5}, \"address.zip\": {\"$lt\": 1020}}}";
        assertThat(query(filter)).isNotEmpty().isEqualTo(expected(filter));
    }

    private void injectPathIndex(String name, String path)
    {
        Map<String, String> options = new HashMap<>();
        options.put("class_name", "JsonIndex");
        options.put("path", path);
        options.put("sortable", "true");
        TableMetadata table = currentTableMetadata();
        Map<String, String> completed = IndexOptions.complete(options, TableIndexes.of(table).documentLimits(),
                                                              Integer.MAX_VALUE);
        completed.put("target", "doc");
        IndexMetadata index = IndexMetadata.fromSchemaMetadata(name, IndexMetadata.Kind.CUSTOM, completed);
        TableMetadata withIndex = table.unbuild().indexes(table.indexes.with(index)).build();
        // as a schema that comes from another node, without its validation
        Schema.instance.transform(schema -> {
            KeyspaceMetadata keyspace = schema.getNullable(withIndex.keyspace);
            return schema.withAddedOrUpdated(keyspace.withSwapped(keyspace.tables.withSwapped(withIndex)));
        }, false);
    }

    @Test
    public void testTableWithRowsBeforeTheIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text, other int)");
        List<Integer> expected = new ArrayList<>();
        for (int key = 0; key < 1000; key++)
        {
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, "{\"a\": " + key % 2 + '}');
            if (key % 2 == 1)
                expected.add(key);
            // two sstables, and rows of the memtable
            if (key == 400 || key == 800)
                flush();
        }
        // a write that does not end holds the build
        try (OpOrder.Group ignored = Keyspace.writeOrder.start())
        {
            indexName = createIndexAsync("CREATE CUSTOM INDEX ON %s (doc) USING 'JsonIndex'");
            index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(indexName);
            awaitStatus(Index.Status.FULL_REBUILD_STARTED);
            assertThatThrownBy(() -> query("{}")).isInstanceOf(IndexBuildInProgressException.class);
        }
        awaitStatus(Index.Status.BUILD_SUCCEEDED);
        assertThat(query("{\"filter\": {\"a\": 1}}")).containsExactlyInAnyOrderElementsOf(expected);
    }

    @Test
    public void testTimeout() throws Throwable
    {
        createTableAndIndex();
        writeRows();
        refresh();
        String filter = "{\"filter\": {\"name\": \"n1\"}}";
        List<Integer> expected = expected(filter);
        // the timeout of the read has passed when the search asks
        index.reads().useClock(() -> approxTime.now() + TimeUnit.DAYS.toNanos(1));
        try
        {
            assertThatThrownBy(() -> executeNet(select("k"), filter)).isInstanceOf(ReadTimeoutException.class);
        }
        finally
        {
            index.reads().useClock(approxTime::now);
        }
        assertThat(keys(executeNet(select("k"), filter))).isEqualTo(expected);
    }

    /**
     * A read whose patterns have more strings to read in a shard than allowed fails, unless its other conditions leave
     * so few rows that the matcher reads them all; a count and a sort never leave the pattern to the matcher.
     */
    @Test
    public void testPatternsWithTooManyStrings() throws Throwable
    {
        createTableAndIndex();
        int rows = 3000 * live().queues().queues().size();
        for (int k = 0; k < rows; k++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", k,
                    "{\"s\": \"s" + (k % 2 == 0 ? "a" : "b") + k + "e\", \"t\": \"t" + k + "\"}");
        refresh();
        String infix = "{\"s\": {\"$wildcard\": \"*5e\"}}";
        String one = "{\"s\": {\"$wildcard\": \"*5e\"}, \"t\": \"t15\"}";
        String many = "{\"s\": {\"$wildcard\": \"*5e\"}, \"t\": {\"$gte\": \"t\"}}";
        String prefix = "{\"s\": {\"$wildcard\": \"sa*\"}}";
        long maxTerms = settings().max_pattern_terms;
        try
        {
            assertThat(executeNet(select("k", infix)).all()).hasSize(rows / 10);
            assertThat(executeNet(select("json_index_count(doc)", infix)).one().getLong(0)).isEqualTo(rows / 10);

            settings().max_pattern_terms = 1000;
            assertThat(executeNet(select("k", one)).one().getInt(0)).isEqualTo(15);
            // a range of the index, which has no such limit
            assertThat(executeNet(select("k", prefix)).all()).hasSize(rows / 2);
            for (String filter : List.of(infix, many, "{\"$not\": " + infix + '}'))
                assertTooManyStrings(select("k", filter));
            for (String filter : List.of(infix, one, many))
                assertTooManyStrings(select("json_index_count(doc)", filter));
            String sorted = "SELECT k FROM %s WHERE expr(" + indexName + ", '{\"filter\": " + one +
                            ", \"sort\": {\"_id\": 1}}') LIMIT 10";
            assertTooManyStrings(sorted);
        }
        finally
        {
            settings().max_pattern_terms = maxTerms;
        }
        assertThat(live().patternTermsRead()).isGreaterThan(2L * rows);
        assertThat(executeNet(select("k", infix)).all()).hasSize(rows / 10);
    }

    /**
     * A string longer than its term is counted without its row when its beginning matches a pattern open at the end.
     */
    @Test
    public void testCountOfLongStrings() throws Throwable
    {
        createTableAndIndex();
        String tail = "p".repeat(1024);
        for (int k = 0; k < 100; k++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", k, "{\"s\": \"l" + k + " 5e " + tail + k % 2 + "\"}");
        refresh();
        int maxRows = settings().max_recheck_rows;
        settings().max_recheck_rows = 5;
        try
        {
            for (String pattern : List.of("*5e*", "l*", "l?*5e*"))
            {
                String filter = "{\"s\": {\"$wildcard\": \"" + pattern + "\"}}";
                ResultSet count = executeNet(select("json_index_count(doc)", filter));
                assertThat(count.one().getLong(0)).as(pattern).isEqualTo(100);
                assertThat(count.getExecutionInfo().getWarnings()).as(pattern).isEmpty();
            }
            // only the row has the end
            ResultSet count = executeNet(select("json_index_count(doc)", "{\"s\": {\"$wildcard\": \"*1\"}}"));
            assertThat(count.getExecutionInfo().getWarnings()).isNotEmpty();
        }
        finally
        {
            settings().max_recheck_rows = maxRows;
        }
    }

    /**
     * The rows of the strings that the index does not have in full are read for a sort too, up to a limit, though no
     * replica has old rows.
     */
    @Test
    public void testSortOfLongStrings() throws Throwable
    {
        createTableAndIndex();
        String head = "p".repeat(1100);
        for (int k = 0; k < 400; k++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", k, "{\"s\": \"" + head + k + "\"}");
        refresh();
        int maxLimit = settings().search_max_limit;
        int maxRejected = settings().max_rejected_candidates;
        settings().search_max_limit = 10;
        try
        {
            for (String filter : List.of("{\"s\": \"" + head + "nobody\"}", "{\"s\": {\"$wildcard\": \"*zzz\"}}"))
            {
                String sorted = "SELECT k FROM %s WHERE expr(" + indexName + ", '{\"filter\": " + filter +
                                ", \"sort\": {\"_id\": 1}}') LIMIT 10";
                settings().max_rejected_candidates = 400;
                assertThat(executeNet(sorted).all()).isEmpty();
                settings().max_rejected_candidates = 100;
                assertThatThrownBy(() -> executeNet(ProtocolVersion.V4, sorted))
                .isInstanceOf(InvalidQueryException.class)
                .hasMessage("The query of the JSON index " + indexName + " is too expensive: its filter matches or " +
                            "not by values that the index does not have in full, such as long strings, and a page of " +
                            "its sort may read json_index.max_rejected_candidates (100 on the coordinator) rows for " +
                            "them: add a selective condition that the index can decide")
                .satisfies(e -> assertReasonNames(e, "json_index.max_rejected_candidates"));
            }
        }
        finally
        {
            settings().search_max_limit = maxLimit;
            settings().max_rejected_candidates = maxRejected;
        }
    }

    /**
     * The pages of sorts whose filter only the rows decide for most documents, some of them written since the last
     * refresh, have every matching row once and in order, with ties and without.
     */
    @Test
    public void testPagesOfSortsOfLongStrings() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text, other int)");
        createIndexOnDocuments("WITH OPTIONS = {'sort_paths': 'n'}");
        Random random = new Random(7);
        String head = "p".repeat(1100);
        Set<Integer> matching = new HashSet<>();
        for (int k = 0; k < 600; k++)
        {
            boolean matches = random.nextInt(12) == 0;
            if (matches)
                matching.add(k);
            writeForSort(k, random.nextInt(4) > 0 ? head : "q", matches);
        }
        refresh();
        for (int k = 0; k < 60; k += 3)
        {
            // one that starts to match is found only after a refresh
            boolean matches = matching.contains(k) && random.nextBoolean();
            if (!matches)
                matching.remove(k);
            writeForSort(k, head, matches);
        }
        IPartitioner partitioner = currentTableMetadata().partitioner;
        Comparator<Integer> byToken = Comparator.comparing(k -> partitioner.getToken(Int32Type.instance.decompose(k)));
        Comparator<Integer> byN = Comparator.comparing(k -> k % 3);
        Map<String, Comparator<Integer>> orders = Map.of("{\"_id\": 1}", Comparator.naturalOrder(),
                                                         "{\"_id\": -1}", Comparator.reverseOrder(),
                                                         "{\"n\": 1}", byN.thenComparing(byToken),
                                                         "{\"n\": -1}", byN.reversed().thenComparing(byToken));
        int maxLimit = settings().search_max_limit;
        settings().search_max_limit = 60;
        try
        {
            for (Map.Entry<String, Comparator<Integer>> order : orders.entrySet())
            {
                List<Integer> sorted = new ArrayList<>(matching);
                sorted.sort(order.getValue());
                for (int pageSize : new int[]{ 1, 3, 7, 20, 50 })
                {
                    for (int skip : new int[]{ 0, 9 })
                    {
                        String query = "SELECT k FROM %s WHERE expr(" + indexName + ", '{\"filter\": {\"s\": " +
                                       "{\"$wildcard\": \"*zz\"}}, \"sort\": " + order.getKey() + ", \"skip\": " +
                                       skip + "}') LIMIT 50";
                        List<Integer> keys = new ArrayList<>();
                        executeNetWithPaging(query, pageSize).forEach(row -> keys.add(row.getInt(0)));
                        assertThat(keys).as("%s, pages of %s, skip %s", order.getKey(), pageSize, skip)
                                        .isEqualTo(sorted.subList(skip, Math.min(sorted.size(), skip + 50)));
                    }
                }
            }
        }
        finally
        {
            settings().search_max_limit = maxLimit;
        }
    }

    private void writeForSort(int k, String head, boolean matches) throws Throwable
    {
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", k,
                "{\"n\": " + k % 3 + ", \"s\": \"" + head + k + (matches ? "zz" : "yy") + "\"}");
    }

    /**
     * The clients tell why a query is too expensive by the name of the setting: each cause has its own, and names none
     * of the others.
     */
    static void assertReasonNames(Throwable error, String setting)
    {
        String message = error.getMessage();
        String reason = message.substring(message.indexOf(" is too expensive: "));
        Matcher names = Pattern.compile("json_index\\.\\w+").matcher(reason);
        Set<String> found = new HashSet<>();
        while (names.find())
            found.add(names.group());
        assertThat(found).as(reason).containsExactly(setting);
        for (String other : List.of("max_pattern_terms", "search_merge_space", "max_rejected_candidates"))
            assertThat(reason.contains(other)).as("%s in: %s", other, reason).isEqualTo(setting.endsWith('.' + other));
    }

    /** The clients look for the first two parts of the message. */
    private void assertTooManyStrings(String query)
    {
        ClientRequestsMetrics metrics = ClientRequestsMetricsProvider.instance.metrics(KEYSPACE);
        for (ProtocolVersion version : List.of(ProtocolVersion.V4, ProtocolVersion.V5))
        {
            long failures = metrics.rangeMetrics.failures.getCount();
            long invalid = metrics.allRequestsMetrics.invalid.getCount();
            assertThatThrownBy(() -> executeNet(version, query))
            .as(query)
            .isInstanceOf(InvalidQueryException.class)
            .hasMessageStartingWith("The query of the JSON index ")
            .hasMessageContaining(" is too expensive: ")
            .hasMessage("The query of the JSON index " + indexName + " is too expensive: its patterns " +
                        "read more strings in a shard than json_index.max_pattern_terms allows (1000 on the " +
                        "coordinator, a replica can have less): start the pattern with the first characters of the " +
                        "strings, or add a selective condition")
            .satisfies(e -> assertReasonNames(e, "json_index.max_pattern_terms"));
            assertThat(metrics.rangeMetrics.failures.getCount()).isEqualTo(failures);
            assertThat(metrics.allRequestsMetrics.invalid.getCount()).isEqualTo(invalid + 1);
        }
    }

    private String select(String columns, String filter)
    {
        return "SELECT " + columns + " FROM %s WHERE expr(" + indexName + ", '{\"filter\": " + filter + "}')";
    }

    /**
     * What verifies no row needs the terms of the members of a value path, which the coordinator knows from the schema.
     */
    @Test
    public void testHasValueWithoutTheRows() throws Throwable
    {
        for (String options : new String[]{ "'sort_paths': 'n'", "'sort_paths': 'n', 'value_paths': 'm'" })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text, other int)");
            indexName = createIndexAsync("CREATE CUSTOM INDEX ON %s (doc) USING 'JsonIndex' WITH OPTIONS = {" +
                                         options + '}');
            index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(indexName);
            index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
            awaitStatus(Index.Status.BUILD_SUCCEEDED);
            for (int k = 0; k < 20; k++)
                execute("INSERT INTO %s (k, doc) VALUES (?, ?)", k,
                        "{\"n\": " + -k + ", \"m\": {\"k" + k + "\": " + k % 5 + ", \"other\": [3]}}");
            refresh();
            String filter = "{\"$or\": [{\"m\": {\"$hasValue\": 3}}, {\"n\": 1}]}";
            assertThat(keys(executeNet(select("k", filter)))).containsExactlyInAnyOrder(3, 8, 13, 18);
            String count = select("json_index_count(doc)", filter);
            String sorted = "SELECT k FROM %s WHERE expr(" + indexName + ", '{\"filter\": " + filter +
                            ", \"sort\": {\"n\": 1}}') LIMIT 3";
            if (options.contains("value_paths"))
            {
                assertThat(executeNet(count).one().getLong(0)).isEqualTo(4);
                assertThat(executeNet(sorted).all()).extracting(row -> row.getInt(0)).containsExactly(18, 13, 8);
                continue;
            }
            for (String query : List.of(count, sorted))
                assertThatThrownBy(() -> executeNet(query))
                .isInstanceOf(InvalidQueryException.class)
                .hasMessageContaining("$hasValue on the path 'm', with a sort or in json_index_count, needs the path " +
                                      "in the option value_paths of the index");
        }
    }
}
