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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import javax.annotation.Nullable;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.exceptions.ExpectedReadFailure;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.SortPosition;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.space.SearchSpace;
import org.apache.cassandra.index.json.write.RefreshScheduler;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.pager.QueryPager;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Statements with a sort, executed by a driver on one node.
 */
public class SortedQueryTest extends CQLTester
{
    private static final int ROWS = 100;
    private static final long INTERVAL_MS = TimeUnit.HOURS.toMillis(1);
    private static final Comparator<Integer> TOKEN = Comparator.comparing(SortedQueryTest::token);
    /** Missing first, then the numbers. */
    private static final Comparator<Integer> AGE =
        Comparator.comparing(SortedQueryTest::age, Comparator.nullsFirst(Comparator.naturalOrder()));
    private static final long SPACE = 4 << 20;
    /** The time of the last tick that the test made. */
    private static long lastTick;

    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private boolean skipValidation;
    private int maxLimit;
    private int fetchWindow;
    private JsonIndex index;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization(() -> {
            Config config = DatabaseDescriptor.loadConfig();
            // refreshes only when a test asks for one
            config.json_index.refresh_interval_ms = (int) INTERVAL_MS;
            config.json_index.refresh_max_interval_ms = (int) INTERVAL_MS;
            config.json_index.search_merge_space = new DataStorageSpec.LongBytesBound(SPACE);
            return config;
        });
        CQLTester.setUpClass();
        requireNetwork();
    }

    @Before
    public void createTableAndIndex() throws Throwable
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = settings().allow_create;
        skipValidation = settings().skip_validation;
        maxLimit = settings().search_max_limit;
        fetchWindow = settings().fetch_window;
        settings().allow_create = true;
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text, c int)");
        addIndex();
        for (int k = 0; k < ROWS; k++)
            write(k, age(k));
        refresh();
    }

    @After
    public void restore()
    {
        settings().allow_create = allowCreate;
        settings().skip_validation = skipValidation;
        settings().search_max_limit = maxLimit;
        settings().fetch_window = fetchWindow;
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        assertThat(NodeSearches.node().size()).isZero();
        assertThat(SearchSpace.node().reserved()).isZero();
        assertThat(SortStatements.node().running()).isZero();
    }

    private static JsonIndexOptions settings()
    {
        return DatabaseDescriptor.getRawConfig().json_index;
    }

    private String indexName()
    {
        return currentTable() + "_doc";
    }

    private void addIndex() throws Exception
    {
        createIndexAsync("CREATE CUSTOM INDEX " + indexName() + " ON %s (doc) USING 'JsonIndex' " +
                         "WITH OPTIONS = {'sort_paths': 'age,a,s', 'max_document_bytes': '1000'}");
        index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(indexName());
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(),
                                                                          KEYSPACE, indexName())
                               == Index.Status.BUILD_SUCCEEDED);
    }

    /** Waits until the indexer threads have applied what the shards have queued, then refreshes every shard. */
    private void refresh() throws Exception
    {
        for (ShardQueue queue : index.lifecycle().shards().queues().queues())
            assertThat(queue.barrier().await(1, TimeUnit.MINUTES)).isTrue();
        lastTick = Math.max(nanoTime(), lastTick) + TimeUnit.MILLISECONDS.toNanos(INTERVAL_MS);
        RefreshScheduler.node().tick(lastTick).get(1, TimeUnit.MINUTES);
    }

    private void write(int k, @Nullable Integer age) throws Throwable
    {
        execute("INSERT INTO %s (k, doc, c) VALUES (?, ?, 1)", k,
                "{\"even\": " + (k % 2 == 0) + (age == null ? "" : ", \"age\": " + age) + '}');
    }

    @Nullable
    private static Integer age(int k)
    {
        return k % 7 == 0 ? null : k % 10;
    }

    private static long token(int k)
    {
        return DatabaseDescriptor.getPartitioner().getToken(Int32Type.instance.decompose(k)).getLongValue();
    }

    private static List<Integer> allRows(Comparator<Integer> order)
    {
        List<Integer> rows = new ArrayList<>();
        for (int k = 0; k < ROWS; k++)
            rows.add(k);
        rows.sort(order.thenComparing(TOKEN));
        return rows;
    }

    private String select(String columns, String expression, String rest)
    {
        return "SELECT " + columns + " FROM %s WHERE expr(" + indexName() + ", '" + expression + "')" + rest;
    }

    private List<Integer> keys(String expression, String rest)
    {
        return keys(executeNet(select("k", expression, rest)));
    }

    private static List<Integer> keys(ResultSet result)
    {
        List<Integer> keys = new ArrayList<>();
        for (Row row : result)
            keys.add(row.getInt("k"));
        return keys;
    }

    /** One page, without those that the driver would read after it. */
    private ResultSet page(ProtocolVersion version, String query, int pageSize, @Nullable byte[] state)
    {
        SimpleStatement statement = new SimpleStatement(formatQuery(query));
        statement.setFetchSize(pageSize);
        if (state != null)
            statement.setPagingStateUnsafe(state);
        return sessionNet(version).execute(statement);
    }

    private static List<Integer> keysOfPage(ResultSet page)
    {
        List<Integer> keys = new ArrayList<>();
        while (page.getAvailableWithoutFetching() > 0)
            keys.add(page.one().getInt("k"));
        return keys;
    }

    @Nullable
    private static byte[] state(ResultSet page)
    {
        // that of the server, without the check of the statement that the driver adds to its own
        return page.getExecutionInfo().getPagingStateUnsafe();
    }

    private void assertRefused(String query, String message)
    {
        assertThatThrownBy(() -> executeNet(query)).hasMessageContaining(message);
    }

    // order

    @Test
    public void testOrder()
    {
        assertThat(keys("{\"sort\": {\"age\": 1}}", " LIMIT 100")).isEqualTo(allRows(AGE));
        assertThat(keys("{\"sort\": {\"age\": -1}}", " LIMIT 100")).isEqualTo(allRows(AGE.reversed()));
        assertThat(keys("{\"sort\": {\"age\": 1}}", " LIMIT 13")).isEqualTo(allRows(AGE).subList(0, 13));
        assertThat(keys("{\"sort\": {\"_id\": -1}}", " LIMIT 5")).containsExactly(99, 98, 97, 96, 95);
        assertThat(keys("{\"sort\": [{\"age\": -1}, {\"_id\": 1}]}", " LIMIT 3")).containsExactly(9, 19, 29);
    }

    @Test
    public void testFilter()
    {
        List<Integer> even = allRows(AGE);
        even.removeIf(k -> k % 2 != 0);
        assertThat(keys("{\"filter\": {\"even\": true}, \"sort\": {\"age\": 1}}", " LIMIT 100")).isEqualTo(even);
        assertThat(keys("{\"filter\": {\"_id\": {\"$in\": [3, 1, 2]}}, \"sort\": {\"age\": -1}}", " LIMIT 10"))
        .containsExactly(3, 2, 1);
        assertThat(keys("{\"filter\": {\"even\": 1}, \"sort\": {\"age\": 1}}", " LIMIT 100")).isEmpty();
    }

    @Test
    public void testColumns()
    {
        Row row = executeNet(select("c, doc", "{\"sort\": {\"_id\": 1}}", " LIMIT 1")).one();
        assertThat(row.getInt("c")).isEqualTo(1);
        assertThat(row.getString("doc")).isEqualTo("{\"even\": true}");
        // the document is read for the order, and not returned
        assertThat(executeNet(select("c", "{\"sort\": {\"age\": 1}}", " LIMIT 100")).all()).hasSize(100)
            .allSatisfy(r -> assertThat(r.getColumnDefinitions().size()).isEqualTo(1));
    }

    /** With one replica every level but the serial ones reads the same rows. */
    @Test
    public void testConsistencyLevels()
    {
        for (ConsistencyLevel level : List.of(ConsistencyLevel.ONE, ConsistencyLevel.LOCAL_ONE, ConsistencyLevel.QUORUM,
                                              ConsistencyLevel.LOCAL_QUORUM, ConsistencyLevel.ALL))
        {
            SimpleStatement statement =
                new SimpleStatement(formatQuery(select("k", "{\"sort\": {\"_id\": 1}}", " LIMIT 3")));
            statement.setConsistencyLevel(level);
            assertThat(keys(sessionNet().execute(statement))).as(level.name()).containsExactly(0, 1, 2);
        }
    }

    // pages

    @Test
    public void testPagesOfTheDriver()
    {
        List<Integer> all = allRows(AGE);
        for (int pageSize : new int[]{ 1, 7, 33, 99, 100, 101 })
            assertThat(keys(executeNetWithPaging(select("k", "{\"sort\": {\"age\": 1}}", " LIMIT 100"), pageSize)))
                .as("pages of %s", pageSize).isEqualTo(all);
        assertThat(keys(executeNetWithPaging(select("k", "{\"sort\": {\"age\": 1}}", " LIMIT 25"), 10)))
            .isEqualTo(all.subList(0, 25));
        assertThat(keys(executeNetWithPaging(select("k", "{\"sort\": {\"age\": 1}, \"skip\": 5}", " LIMIT 25"), 10)))
            .isEqualTo(all.subList(5, 30));
        // more pages than one read of the rows, and than the first request of the search
        settings().fetch_window = 4;
        assertThat(keys(executeNetWithPaging(select("k", "{\"sort\": {\"age\": 1}}", " LIMIT 1000"), 60)))
            .isEqualTo(all);
    }

    @Test
    public void testPagingState()
    {
        List<Integer> all = allRows(AGE.reversed());
        String query = select("k", "{\"sort\": {\"age\": -1}}", " LIMIT 15");
        ResultSet first = page(ProtocolVersion.V4, query, 10, null);
        assertThat(keysOfPage(first)).isEqualTo(all.subList(0, 10));
        // in another protocol version; what is left of the limit
        ResultSet second = page(ProtocolVersion.V5, query, 10, state(first));
        assertThat(keysOfPage(second)).isEqualTo(all.subList(10, 15));
        assertThat(state(second)).isNull();
        // a page that ends with the last row
        String few = select("k", "{\"filter\": {\"_id\": {\"$lt\": 4}}, \"sort\": {\"_id\": 1}}", " LIMIT 15");
        ResultSet page = page(ProtocolVersion.V5, few, 4, null);
        assertThat(keysOfPage(page)).containsExactly(0, 1, 2, 3);
        assertThat(state(page)).isNull();
    }

    /** The cursor of the expression is where the first page starts, and the state replaces it. */
    @Test
    public void testCursor()
    {
        List<Integer> all = allRows(AGE);
        int last = all.get(29);
        String cursor = "{\"sort\": {\"age\": 1}, \"after\": [" + age(last) + ", " + last + "]}";
        assertThat(keys(cursor, " LIMIT 10")).isEqualTo(all.subList(30, 40));
        assertThat(keys(executeNetWithPaging(select("k", cursor, " LIMIT 40"), 9))).isEqualTo(all.subList(30, 70));
        assertThat(keys("{\"sort\": {\"age\": 1}, \"after\": [{\"$missing\": true}, " + all.get(3) + "]}", " LIMIT 5"))
            .isEqualTo(all.subList(4, 9));
        assertRefused(select("k", "{\"sort\": {\"age\": 1}, \"after\": [1, {\"$hash\": \"" + "0".repeat(32) +
                                  "\", \"$token\": \"5\"}]}", " LIMIT 5"), "does not support $hash");
    }

    @Test
    public void testStateOfAnotherStatement() throws Exception
    {
        String query = select("k", "{\"sort\": {\"age\": 1}}", " LIMIT 50");
        byte[] state = state(page(ProtocolVersion.V5, query, 10, null));
        byte[] unsorted = state(page(ProtocolVersion.V5, "SELECT k FROM %s", 10, null));
        String message = "The paging state is not one of this sort";
        assertThatThrownBy(() -> page(ProtocolVersion.V5, query, 10, unsorted)).hasMessageContaining(message);
        for (String other : List.of("{\"sort\": [{\"age\": 1}, {\"_id\": 1}]}", "{\"sort\": {\"age\": -1}}",
                                    "{\"sort\": {\"_id\": 1}}", "{\"sort\": {\"a\": 1}}",
                                    "{\"filter\": {\"even\": true}, \"sort\": {\"age\": 1}}",
                                    "{\"sort\": {\"age\": 1}, \"skip\": 1}"))
            assertThatThrownBy(() -> page(ProtocolVersion.V5, select("k", other, " LIMIT 50"), 10, state)).as(other)
                .hasMessageContaining(message);
        // the index is created again
        dropIndex("DROP INDEX %s." + indexName());
        addIndex();
        assertThatThrownBy(() -> page(ProtocolVersion.V5, query, 10, state)).hasMessageContaining(message);
    }

    // rows written since the last refresh

    @Test
    public void testRowsWrittenSinceTheRefresh() throws Throwable
    {
        String byAge = "{\"filter\": {\"age\": {\"$gte\": 100}}, \"sort\": {\"age\": 1}}";
        for (int k = 0; k < 6; k++)
            write(k, 100 + k);
        refresh();
        assertThat(keys(byAge, " LIMIT 10")).containsExactly(0, 1, 2, 3, 4, 5);

        // moved, deleted, not matching any more, and new
        write(0, 104);
        write(5, 99 + 1);
        execute("DELETE FROM %s WHERE k = 1");
        write(2, 1);
        write(ROWS, 100);
        List<Integer> tied = new ArrayList<>(List.of(0, 4));
        tied.sort(TOKEN);
        List<Integer> expected = List.of(5, 3, tied.get(0), tied.get(1));
        assertThat(keys(byAge, " LIMIT 10")).isEqualTo(expected);
        assertThat(keys(executeNetWithPaging(select("k", byAge, " LIMIT 10"), 10))).isEqualTo(expected);

        refresh();
        assertThat(keys(byAge, " LIMIT 10")).hasSize(5).contains(ROWS);
    }

    /** The skip counts the rows of now, not the entries of the index. */
    @Test
    public void testSkip() throws Throwable
    {
        List<Integer> all = allRows(AGE);
        assertThat(keys("{\"sort\": {\"age\": 1}, \"skip\": 40}", " LIMIT 20")).isEqualTo(all.subList(40, 60));
        assertThat(keys("{\"sort\": {\"age\": 1}, \"skip\": 95}", " LIMIT 20")).isEqualTo(all.subList(95, 100));
        assertThat(keys("{\"sort\": {\"age\": 1}, \"skip\": 100}", " LIMIT 20")).isEmpty();
        execute("DELETE FROM %s WHERE k = ?", all.remove(2));
        execute("DELETE FROM %s WHERE k = ?", all.remove(5));
        String skipped = "{\"sort\": {\"age\": 1}, \"skip\": 10}";
        assertThat(keys(skipped, " LIMIT 20")).isEqualTo(all.subList(10, 30));
        assertThat(keys(executeNetWithPaging(select("k", skipped, " LIMIT 20"), 7))).isEqualTo(all.subList(10, 30));
    }

    /** The index does not know their values: the rows say where they are and whether they match. */
    @Test
    public void testLargeDocuments() throws Throwable
    {
        settings().skip_validation = true;
        for (int k : new int[]{ 3, 58 })
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", k,
                    "{\"pad\": \"" + "x".repeat(1000) + "\", \"age\": " + age(k) + '}');
        refresh();
        assertThat(keys("{\"sort\": {\"age\": 1}}", " LIMIT 100")).isEqualTo(allRows(AGE));
        assertThat(keys(executeNetWithPaging(select("k", "{\"sort\": {\"age\": 1}}", " LIMIT 100"), 9)))
            .isEqualTo(allRows(AGE));
        assertThat(keys("{\"filter\": {\"age\": 8}, \"sort\": {\"_id\": 1}}", " LIMIT 100"))
            .containsExactly(8, 18, 38, 48, 58, 68, 78, 88);
    }

    // limits of the coordinator

    /** The rows passed over do not count. */
    @Test
    public void testLargeResult() throws Throwable
    {
        settings().skip_validation = true;
        String pad = "x".repeat((int) SPACE / 60);
        for (int k = 0; k < ROWS; k++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", k, "{\"pad\": \"" + pad + "\", \"age\": " + age(k) + '}');
        refresh();
        assertThat(keys("{\"sort\": {\"_id\": 1}, \"skip\": 85}", " LIMIT 10")).startsWith(85, 86, 87).hasSize(10);
        SimpleStatement all = new SimpleStatement(formatQuery(select("k", "{\"sort\": {\"_id\": 1}}", " LIMIT 100")));
        for (ProtocolVersion version : List.of(ProtocolVersion.V4, ProtocolVersion.V5))
            assertThatThrownBy(() -> sessionNet(version).execute(all))
            .isInstanceOf(InvalidQueryException.class)
            .hasMessage("The query of the JSON index " + indexName() + " is too expensive: a page of its sort needs " +
                        "more than json_index.search_merge_space (" + SPACE + " bytes on the coordinator): use a " +
                        "lower LIMIT or skip, or a smaller page")
            .hasMessageStartingWith("The query of the JSON index ")
            .hasMessageContaining(" is too expensive: ")
            .satisfies(e -> JsonQueryTest.assertReasonNames(e, "json_index.search_merge_space"));
        // in pages it fits
        assertThat(keys(executeNetWithPaging(select("k", "{\"sort\": {\"_id\": 1}}", " LIMIT 100"), 20))).hasSize(100);
    }

    @Test
    public void testTooManyStatements()
    {
        Integer max = settings().search_max_statements;
        settings().search_max_statements = 0;
        try
        {
            assertThatThrownBy(() -> executeNet(select("k", "{\"sort\": {\"_id\": 1}}", " LIMIT 1")))
            .hasStackTraceContaining("search_max_statements (0)");
        }
        finally
        {
            settings().search_max_statements = max;
        }
        assertThat(keys("{\"sort\": {\"_id\": 1}}", " LIMIT 1")).containsExactly(0);
    }

    /** What the searches of a statement answer, in place of the shards; nothing after the last one. */
    private final class FakeSearches implements ReplicaRequests.Searches
    {
        final List<Consumer<NodeSearches.Reply>> answers = new ArrayList<>();
        final List<SortRequest> requests = new ArrayList<>();
        final List<TimeUUID> cancelled = new ArrayList<>();

        @Override
        public void search(SortRequest request, long deadline, NodeSearches.Reply reply)
        {
            requests.add(request);
            if (requests.size() <= answers.size())
                answers.get(requests.size() - 1).accept(reply);
        }

        @Override
        public void cancel(TimeUUID id)
        {
            cancelled.add(id);
        }

        void answer(@Nullable SortPosition bound, SortAnswer.Report... excluded)
        {
            answers.add(reply -> reply.answer(SortReplicasTest.answer(List.of(), bound, List.of(excluded), List.of())));
        }

        SortedQuery query()
        {
            TableMetadata table = currentTableMetadata();
            JsonExpression expression = (JsonExpression) index.reads().customExpressionFor(
                table, ByteBufferUtil.bytes("{\"sort\": {\"age\": 1}}"));
            RowFilter filter = RowFilter.builder(false).add(expression).build();
            return new SortedQuery(PartitionRangeReadCommand.create(table, FBUtilities.nowInSeconds(),
                                                                    ColumnFilter.all(table), filter,
                                                                    DataLimits.cqlLimits(10),
                                                                    DataRange.allData(table.partitioner)),
                                   expression, () -> index.lifecycle().view().documentSettings(table), () -> this);
        }

        void execute()
        {
            query().execute(org.apache.cassandra.db.ConsistencyLevel.ONE, ClientState.forInternalCalls(),
                            Dispatcher.RequestTime.forImmediateExecution()).close();
        }

        void assertRefused(String reason)
        {
            assertThatThrownBy(this::execute).isInstanceOf(InvalidRequestException.class)
                                             .hasMessageContaining(" is too expensive: ")
                                             .hasMessageContaining(reason);
        }

        void assertFailure(RequestFailureReason reason)
        {
            ClientWarn.instance.captureWarnings();
            try
            {
                assertThatThrownBy(this::execute)
                .isInstanceOfSatisfying(org.apache.cassandra.exceptions.ReadFailureException.class,
                                        e -> assertThat(e.failureReasonByEndpoint.values()).containsExactly(reason));
                assertThat(ClientWarn.instance.getWarnings())
                .containsExactly("The read of the JSON index " + index.getIndexMetadata().name + " failed: " + reason);
            }
            finally
            {
                ClientWarn.instance.resetWarnings();
            }
        }
    }

    /** The rows of these ranges would be missing without a sign. */
    @Test
    public void testRangesNotSearched()
    {
        for (SortAnswer.Reason reason : List.of(SortAnswer.Reason.NOT_INDEXED, SortAnswer.Reason.NOT_OWNED))
        {
            FakeSearches searches = new FakeSearches();
            searches.answer(null, new SortAnswer.Report(TokenIntervals.of(1, 5), reason, SortAnswer.Scope.ALL_QUERIES));
            searches.assertFailure(RequestFailureReason.INDEX_NOT_AVAILABLE);
        }
    }

    @Test
    public void testSearchThatDoesNotAdvance()
    {
        SortPosition bound = new SortPosition(List.of(Bytes.wrap((byte) 1)), 5, Bytes.wrap((byte) 1));
        FakeSearches searches = new FakeSearches();
        searches.answer(bound);
        searches.answer(bound);
        searches.assertFailure(RequestFailureReason.INDEX_NOT_AVAILABLE);
        assertThat(searches.requests).hasSize(2);
    }

    @Test
    public void testSearchThatFails()
    {
        FakeSearches searches = new FakeSearches();
        searches.answers.add(reply -> reply.failure(RequestFailureReason.INDEX_OVERLOADED));
        searches.assertFailure(RequestFailureReason.INDEX_OVERLOADED);
        assertThat(searches.cancelled).isEmpty();
    }

    @Test
    public void testSearchWithoutAnAnswerIsCancelled()
    {
        long timeout = DatabaseDescriptor.getRangeRpcTimeout(TimeUnit.MILLISECONDS);
        DatabaseDescriptor.setRangeRpcTimeout(200);
        try
        {
            FakeSearches searches = new FakeSearches();
            assertThatThrownBy(searches::execute)
            .isInstanceOf(org.apache.cassandra.exceptions.ReadTimeoutException.class);
            assertThat(searches.cancelled).containsExactly(searches.requests.get(0).id);
        }
        finally
        {
            DatabaseDescriptor.setRangeRpcTimeout(timeout);
        }
    }

    /** Answers of ten entries each whose rows are gone. */
    private FakeSearches oldRows(int sortKeyBytes, long undecided)
    {
        settings().search_max_limit = 10;
        List<Integer> deleted = new ArrayList<>();
        for (int k = 1000; k < 1200; k++)
            deleted.add(k);
        deleted.sort(TOKEN);
        FakeSearches searches = new FakeSearches();
        for (int from = 0; from < deleted.size(); from += 10)
        {
            List<SortAnswer.Entry> entries = new ArrayList<>();
            for (int k : deleted.subList(from, from + 10))
                entries.add(new SortAnswer.Entry(new SortPosition(List.of(Bytes.wrap(new byte[sortKeyBytes])), token(k),
                                                                  Bytes.wrap(Int32Type.instance.decompose(k).array())),
                                                 false));
            SortAnswer answer = new SortAnswer(entries, entries.get(9).position, List.of(), List.of(),
                                               Map.of(SortAnswer.Note.UNDECIDED_DOCUMENTS, undecided),
                                               SortAnswer.Counters.NONE);
            searches.answers.add(reply -> reply.answer(answer));
        }
        return searches;
    }

    /** @return the only line that says why a read was refused */
    private static String logOf(Runnable read)
    {
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        Logger logger = (Logger) LoggerFactory.getLogger(ExpectedReadFailure.class);
        logger.addAppender(appender);
        try
        {
            read.run();
        }
        finally
        {
            logger.detachAppender(appender);
        }
        assertThat(appender.list).hasSize(1);
        return appender.list.get(0).getFormattedMessage();
    }

    /** The query is not at fault: the replica searched has rows that the ones read do not have any more. */
    @Test
    public void testReplicaWithOldRows()
    {
        FakeSearches searches = oldRows(1, 0);
        assertThat(logOf(() -> searches.assertFailure(RequestFailureReason.INDEX_NOT_AVAILABLE)))
            .contains(KEYSPACE + '.' + currentTable(), "its JSON index " + indexName(), "more than 110 rows for 10",
                      "searched on [" + FBUtilities.getBroadcastAddressAndPort() + ']');
        // no other one is asked, and it is not asked again from the start
        assertThat(searches.requests).hasSizeLessThan(searches.answers.size());
        assertThat(searches.requests.stream().filter(request -> request.continueAfter == null)).hasSize(1);
    }

    /** The two causes cannot be told apart: the client gets the one of its query, the log names the replicas. */
    @Test
    public void testReplicaWithOldRowsAndTooManyUndecidedDocuments()
    {
        int maxRejected = settings().max_rejected_candidates;
        settings().max_rejected_candidates = 20;
        try
        {
            FakeSearches searches = oldRows(1, 21);
            assertThat(logOf(() -> searches.assertRefused("max_rejected_candidates (20 on the coordinator)")))
                .contains(KEYSPACE + '.' + currentTable(), "its JSON index " + indexName(),
                          "searched on [" + FBUtilities.getBroadcastAddressAndPort() + ']', "Old versions of rows");
        }
        finally
        {
            settings().max_rejected_candidates = maxRejected;
        }
    }

    /** They do not take the memory of the page: a lower LIMIT would not help. */
    @Test
    public void testReplicaWithOldRowsOfLargeSortKeys()
    {
        // those of the rows read are more than the space
        oldRows(45_000, 0).assertFailure(RequestFailureReason.INDEX_NOT_AVAILABLE);
    }

    /** A node that joins during the page can take rows that the search did not see: the page is read again. */
    @Test
    public void testRingThatChangesDuringThePage() throws Exception
    {
        InetAddressAndPort other = InetAddressAndPort.getByName("127.0.0.9");
        TokenMetadata ring = StorageService.instance.getTokenMetadata();
        FakeSearches searches = new FakeSearches();
        searches.answers.add(reply -> {
            ring.updateNormalToken(new Murmur3Partitioner.LongToken(77), other);
            ring.removeEndpoint(other);
            reply.answer(SortReplicasTest.answer(List.of(), null, List.of(), List.of()));
        });
        searches.answer(null);
        searches.execute();
        assertThat(searches.requests).hasSize(2);
    }

    /** So is one that failed, since the replica asked may have given its tokens to the node that joined. */
    @Test
    public void testRingThatChangesDuringAPageThatFails() throws Exception
    {
        InetAddressAndPort other = InetAddressAndPort.getByName("127.0.0.9");
        TokenMetadata ring = StorageService.instance.getTokenMetadata();
        Consumer<NodeSearches.Reply> changed = reply -> {
            ring.updateNormalToken(new Murmur3Partitioner.LongToken(77), other);
            ring.removeEndpoint(other);
            SortAnswer.Report report = new SortAnswer.Report(TokenIntervals.of(1, 5), SortAnswer.Reason.NOT_OWNED,
                                                             SortAnswer.Scope.ALL_QUERIES);
            reply.answer(SortReplicasTest.answer(List.of(), null, List.of(report), List.of()));
        };
        FakeSearches searches = new FakeSearches();
        searches.answers.add(changed);
        searches.answer(null);
        ClientWarn.instance.captureWarnings();
        try
        {
            searches.execute();
            assertThat(ClientWarn.instance.getWarnings()).isNull();
        }
        finally
        {
            ClientWarn.instance.resetWarnings();
        }
        assertThat(searches.requests).hasSize(2);

        // the ring does not change during the second one, whose failure is the only one that the client is told of
        FakeSearches failing = new FakeSearches();
        failing.answers.add(changed);
        failing.answers.add(reply -> reply.failure(RequestFailureReason.INDEX_NOT_AVAILABLE));
        failing.assertFailure(RequestFailureReason.INDEX_NOT_AVAILABLE);
        assertThat(failing.requests).hasSize(2);
    }

    private static void setReplicationFactor(int factor)
    {
        schemaChange(String.format("ALTER KEYSPACE %s WITH replication = "
                                   + "{'class': 'SimpleStrategy', 'replication_factor': %d}", KEYSPACE, factor));
    }

    /** One replica of two, once a node has joined, may not have every row. */
    @Test
    public void testLevelRefusedAfterARingChange() throws Exception
    {
        InetAddressAndPort other = InetAddressAndPort.getByName("127.0.0.9");
        TokenMetadata ring = StorageService.instance.getTokenMetadata();
        setReplicationFactor(3);
        try
        {
            FakeSearches searches = new FakeSearches();
            searches.answers.add(reply -> {
                ring.updateNormalToken(new Murmur3Partitioner.LongToken(77), other);
                reply.answer(SortReplicasTest.answer(List.of(), null, List.of(), List.of()));
            });
            assertThatThrownBy(searches::execute).isInstanceOf(InvalidRequestException.class)
                                                 .hasMessageContaining("have several replicas, not at ONE");
            assertThat(searches.requests).hasSize(1);
        }
        finally
        {
            ring.removeEndpoint(other);
            setReplicationFactor(1);
        }
    }

    @Test
    public void testReplicaThatAwaitsHints()
    {
        SortAnswer.Report report = new SortAnswer.Report(TokenIntervals.of(1, 5), SortAnswer.Reason.AWAITS_HINTS,
                                                         SortAnswer.Scope.ALL_QUERIES);
        FakeSearches searches = new FakeSearches();
        searches.answer(null, report);
        searches.answers.add(reply -> reply.answer(new SortAnswer(List.of(), null, List.of(), List.of(report),
                                                                  Map.of(), SortAnswer.Counters.NONE)));
        ClientWarn.instance.captureWarnings();
        try
        {
            searches.execute();
            assertThat(ClientWarn.instance.getWarnings())
            .containsExactly("The answer of the JSON index " + index.getIndexMetadata().name + " can miss rows " +
                             "written while a replica was down, until its hints are delivered");
        }
        finally
        {
            ClientWarn.instance.resetWarnings();
        }
        assertThat(searches.requests).extracting(request -> request.acceptIncomplete).containsExactly(false, true);
    }

    /** Nobody else has the tokens: the replica is asked for them again, and the client is told. */
    @Test
    public void testIncompleteRanges()
    {
        SortAnswer.Report report = new SortAnswer.Report(TokenIntervals.of(1, 5), SortAnswer.Reason.INCOMPLETE,
                                                         SortAnswer.Scope.ALL_QUERIES);
        FakeSearches searches = new FakeSearches();
        searches.answer(null, report);
        SortAnswer.Report unplaced = new SortAnswer.Report(TokenIntervals.of(2, 3), SortAnswer.Reason.INCOMPLETE,
                                                           SortAnswer.Scope.SORTS_BY_PATH);
        SortAnswer accepted = new SortAnswer(List.of(), null, List.of(), List.of(report, unplaced),
                                             Map.of(SortAnswer.Note.UNSORTED_DOCUMENTS_LEFT_OUT, 7L),
                                             SortAnswer.Counters.NONE);
        long answers = index.reads().metrics().incompleteAnswers.getCount();
        searches.answers.add(reply -> reply.answer(accepted));
        ClientWarn.instance.captureWarnings();
        try
        {
            searches.execute();
            String start = "The answer of the JSON index " + index.getIndexMetadata().name + " can miss ";
            assertThat(ClientWarn.instance.getWarnings())
            .containsExactly(start + "rows received by an import or a repair until they are indexed",
                             start + "up to 7 rows whose documents the sort cannot place");
            assertThat(index.reads().metrics().incompleteAnswers.getCount()).isEqualTo(answers + 1);
        }
        finally
        {
            ClientWarn.instance.resetWarnings();
        }
        assertThat(searches.requests).extracting(request -> request.acceptIncomplete).containsExactly(false, true);
        assertThat(searches.requests.get(1).tokens).isEqualTo(TokenIntervals.of(1, 5));
    }

    @Test
    public void testPageOfASizeInBytes()
    {
        QueryPager pager = new FakeSearches().query().getPager(null, org.apache.cassandra.transport.ProtocolVersion.V5);
        assertThatThrownBy(() -> pager.fetchPage(PageSize.inBytes(1000), org.apache.cassandra.db.ConsistencyLevel.ONE,
                                                 ClientState.forInternalCalls(),
                                                 Dispatcher.RequestTime.forImmediateExecution()))
        .isInstanceOf(InvalidRequestException.class).hasMessageContaining("pages of a size in bytes");
    }

    // refused statements

    @Test
    public void testLimits()
    {
        String sort = "{\"sort\": {\"age\": 1}}";
        assertRefused(select("k", sort, ""), "needs a LIMIT");
        settings().search_max_limit = 20;
        assertThat(keys(sort, " LIMIT 20")).hasSize(20);
        assertRefused(select("k", sort, " LIMIT 21"), "more than search_max_limit (20)");
        assertThat(keys("{\"sort\": {\"age\": 1}, \"skip\": 5}", " LIMIT 15")).hasSize(15);
        assertRefused(select("k", "{\"sort\": {\"age\": 1}, \"skip\": 6}", " LIMIT 15"),
                      "more than search_max_limit (20)");
    }

    @Test
    public void testRangeWhoseReplicaIsDown() throws Throwable
    {
        String query = select("k", "{\"sort\": {\"age\": 1}}", " LIMIT 5");
        InetAddressAndPort other = InetAddressAndPort.getByName("127.0.0.9");
        TokenMetadata ring = StorageService.instance.getTokenMetadata();
        ring.updateNormalToken(new Murmur3Partitioner.LongToken(77), other);
        try
        {
            assertRefused(query, "Not enough replicas available for query at consistency");
        }
        finally
        {
            ring.removeEndpoint(other);
        }
        assertThat(keys(executeNet(query))).hasSize(5);
    }

    @Test
    public void testRefusedStatements() throws Throwable
    {
        String sort = "{\"sort\": {\"age\": 1}}";
        assertRefused(select("k", sort, " AND k = 1 LIMIT 5"), "must be the only restriction");
        assertRefused(select("k", sort, " AND c = 1 LIMIT 5 ALLOW FILTERING"), "must be the only restriction");
        assertRefused(select("count(*)", sort, " LIMIT 5"), "Aggregates and GROUP BY are not supported");
        assertInvalidMessage("not supported in an internal query", select("k", sort, " LIMIT 5"));
    }

    // random sorts against one in memory

    private static final String LONG = "p".repeat(256);
    private static final String[] VALUES = { null, null, "null", "1", "2", "2.5", "-3", "10", "\"x\"", "\"y\"", "\"\"",
                                             "{\"q\":1}", "[1]", "[2,3]", "true", "false" };
    /** Some differ only after what a sort key keeps. */
    private static final String[] STRINGS = { null, "\"b\"", '"' + LONG + "a\"", '"' + LONG + "b\"", '"' + LONG + '"',
                                              '"' + LONG.substring(1) + "z\"", "\"\u00e9\"", "7" };
    private static final String[] PATHS = { "a", "s", "_id" };

    /** The rows of the table: the literals of a and s, null when missing, and that of even. */
    private final Map<Integer, String[]> model = new TreeMap<>();

    private final class RandomSort
    {
        final List<Integer> paths = new ArrayList<>();
        final Comparator<Map.Entry<Integer, String[]>> order;
        final String json;
        final boolean isFiltered;

        RandomSort(Random random)
        {
            List<Integer> all = new ArrayList<>(List.of(0, 1, 2));
            Collections.shuffle(all, random);
            Comparator<Map.Entry<Integer, String[]>> comparator = (x, y) -> 0;
            List<String> fields = new ArrayList<>();
            for (int path : all.subList(0, 1 + random.nextInt(3)))
            {
                paths.add(path);
                boolean isDescending = random.nextBoolean();
                Comparator<Map.Entry<Integer, String[]>> one =
                    path == 2 ? Map.Entry.comparingByKey()
                              : (x, y) -> compareLiterals(x.getValue()[path], y.getValue()[path]);
                comparator = comparator.thenComparing(isDescending ? one.reversed() : one);
                fields.add("{\"" + PATHS[path] + "\": " + (isDescending ? -1 : 1) + '}');
            }
            order = comparator.thenComparing(row -> token(row.getKey()));
            isFiltered = random.nextBoolean();
            json = (isFiltered ? "\"filter\": {\"even\": true}, " : "") + "\"sort\": " + fields;
        }

        List<Integer> expected()
        {
            List<Map.Entry<Integer, String[]>> rows = new ArrayList<>(model.entrySet());
            rows.removeIf(row -> isFiltered && !row.getValue()[2].equals("true"));
            rows.sort(order);
            List<Integer> keys = new ArrayList<>();
            for (Map.Entry<Integer, String[]> row : rows)
                keys.add(row.getKey());
            return keys;
        }

        String after(int k)
        {
            List<String> cursor = new ArrayList<>();
            for (int path : paths)
            {
                String value = path == 2 ? String.valueOf(k) : model.get(k)[path];
                if (value == null)
                    value = "{\"$missing\": true}";
                else if (value.startsWith("{"))
                    value = "{\"$type\": \"object\"}";
                else if (value.startsWith("["))
                    value = "{\"$type\": \"array\"}";
                cursor.add(value);
            }
            cursor.add(String.valueOf(k));
            return ", \"after\": " + cursor;
        }
    }

    private static int rank(@Nullable String literal)
    {
        if (literal == null)
            return 0;
        if (literal.equals("null"))
            return 1;
        int rank = "\"{[tf".indexOf(literal.charAt(0));
        return rank < 0 ? 2 : 3 + Math.min(rank, 3);
    }

    private static int compareLiterals(@Nullable String x, @Nullable String y)
    {
        int byRank = Integer.compare(rank(x), rank(y));
        if (byRank != 0)
            return byRank;
        switch (rank(x))
        {
            case 2:
                return Double.compare(Double.parseDouble(x), Double.parseDouble(y));
            case 3:
                return Arrays.compareUnsigned(sortedPart(x), sortedPart(y));
            case 6:
                return x.compareTo(y);
            default:
                return 0;
        }
    }

    private static byte[] sortedPart(String literal)
    {
        byte[] bytes = literal.substring(1, literal.length() - 1).getBytes(StandardCharsets.UTF_8);
        return Arrays.copyOf(bytes, Math.min(256, bytes.length));
    }

    private void putRandom(int k, Random random) throws Throwable
    {
        String[] row = { VALUES[random.nextInt(VALUES.length)], STRINGS[random.nextInt(STRINGS.length)],
                         String.valueOf(random.nextBoolean()) };
        model.put(k, row);
        execute("INSERT INTO %s (k, doc, c) VALUES (?, ?, 1)", k,
                "{\"even\": " + row[2] + (row[0] == null ? "" : ", \"a\": " + row[0]) +
                (row[1] == null ? "" : ", \"s\": " + row[1]) + '}');
    }

    /** Writes or deletes a row. */
    private int changeRandom(Random random) throws Throwable
    {
        int k = random.nextInt(ROWS);
        if (random.nextInt(3) == 0)
        {
            model.remove(k);
            execute("DELETE FROM %s WHERE k = ?", k);
        }
        else
        {
            putRandom(k, random);
        }
        return k;
    }

    private void startRandom(Random random) throws Throwable
    {
        model.clear();
        for (int k = 0; k < ROWS; k++)
            putRandom(k, random);
        settings().fetch_window = 1 + random.nextInt(40);
        refresh();
    }

    @Test
    public void testRandomSorts() throws Throwable
    {
        for (int seed = 1; seed <= 6; seed++)
        {
            Random random = new Random(seed);
            startRandom(random);
            for (int i = 0; i < 40; i++)
            {
                if (i == 20)
                {
                    for (int change = 0; change < 40; change++)
                        changeRandom(random);
                    refresh();
                }
                RandomSort sort = new RandomSort(random);
                List<Integer> all = sort.expected();
                int from = 0;
                String rest = "";
                switch (random.nextInt(4))
                {
                    case 0:
                        from = random.nextInt(120);
                        rest = ", \"skip\": " + from;
                        break;
                    case 1:
                        from = random.nextInt(all.size());
                        rest = sort.after(all.get(from++));
                        break;
                    default:
                        break;
                }
                int limit = 1 + random.nextInt(130);
                List<Integer> expected = all.subList(Math.min(from, all.size()), Math.min(from + limit, all.size()));
                String query = select("k", '{' + sort.json + rest + '}', " LIMIT " + limit);
                assertThat(keys(executeNet(query))).as("seed %s: %s", seed, query).isEqualTo(expected);
                int pageSize = 1 + random.nextInt(30);
                assertThat(keys(executeNetWithPaging(query, pageSize))).as("seed %s, pages of %s: %s", seed, pageSize, query)
                                                                       .isEqualTo(expected);
            }
        }
    }

    /** Each page is in order for the rows of its time; a row that does not change is returned once. */
    @Test
    public void testRandomWritesBetweenPages() throws Throwable
    {
        for (int seed = 100; seed < 106; seed++)
        {
            Random random = new Random(seed);
            startRandom(random);
            for (int i = 0; i < 12; i++)
            {
                refresh();
                RandomSort sort = new RandomSort(random);
                List<Integer> unchanged = sort.expected();
                List<Integer> found = new ArrayList<>();
                String query = select("k", '{' + sort.json + '}', " LIMIT 1000");
                int pageSize = 1 + random.nextInt(30);
                byte[] state = null;
                do
                {
                    for (int change = random.nextInt(8); change > 0; change--)
                        unchanged.remove((Integer) changeRandom(random));
                    if (random.nextInt(3) == 0)
                        refresh();
                    ResultSet page = page(ProtocolVersion.V5, query, pageSize, state);
                    List<Integer> keys = keysOfPage(page);
                    List<Integer> now = sort.expected();
                    now.retainAll(keys);
                    assertThat(keys).as("seed %s: %s", seed, query).isEqualTo(now);
                    found.addAll(keys);
                    state = state(page);
                    if (state != null)
                        assertThat(keys).hasSize(pageSize);
                }
                while (state != null);
                found.retainAll(unchanged);
                assertThat(found).as("seed %s: %s", seed, query).isEqualTo(unchanged);
            }
        }
    }
}
