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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DurationSpec;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.builds.UnbuiltRanges;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.write.RefreshScheduler;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.metrics.ClientRangeRequestMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Statements with {@code json_index_count}, on one node.
 */
public class CountQueryTest extends CQLTester
{
    private static final int ROWS = 60;
    private static final long INTERVAL_MS = TimeUnit.HOURS.toMillis(1);
    /** The time of the last tick that the test made. */
    private static long lastTick;

    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private int maxStatements;
    private DurationSpec.LongMillisecondsBound timeout;
    private long clientTimeout;
    private JsonIndex index;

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
    public void createTableAndIndex() throws Throwable
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = settings().allow_create;
        maxStatements = settings().aggregation_max_statements;
        timeout = settings().aggregation_timeout;
        clientTimeout = DatabaseDescriptor.getNativeTransportTimeout(TimeUnit.MILLISECONDS);
        settings().allow_create = true;
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text, c text)");
        createIndexAsync("CREATE CUSTOM INDEX " + indexName() + " ON %s (doc) USING 'JsonIndex' " +
                         "WITH OPTIONS = {'sort_paths': 'a'}");
        index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(indexName());
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(),
                                                                          KEYSPACE, indexName())
                               == Index.Status.BUILD_SUCCEEDED);
        for (int k = 0; k < ROWS; k++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", k, "{\"a\": " + k % 3 + '}');
        for (ShardQueue queue : index.lifecycle().shards().queues().queues())
            assertThat(queue.barrier().await(1, TimeUnit.MINUTES)).isTrue();
        lastTick = Math.max(nanoTime(), lastTick) + TimeUnit.MILLISECONDS.toNanos(INTERVAL_MS);
        RefreshScheduler.node().tick(lastTick).get(1, TimeUnit.MINUTES);
    }

    @After
    public void restore()
    {
        settings().allow_create = allowCreate;
        settings().aggregation_max_statements = maxStatements;
        settings().aggregation_timeout = timeout;
        DatabaseDescriptor.setNativeTransportTimeout(clientTimeout, TimeUnit.MILLISECONDS);
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        assertThat(NodeSearches.node().size()).isZero();
        assertThat(SortStatements.counts().running()).isZero();
    }

    private static JsonIndexOptions settings()
    {
        return DatabaseDescriptor.getRawConfig().json_index;
    }

    private String indexName()
    {
        return currentTable() + "_doc";
    }

    private String select(String expression)
    {
        return "SELECT json_index_count(doc) FROM %s WHERE expr(" + indexName() + ", '" + expression + "')";
    }

    private long count(String expression)
    {
        return executeNet(select(expression)).one().getLong(0);
    }

    @Test
    public void testCount()
    {
        assertThat(count("{}")).isEqualTo(ROWS);
        assertThat(count("{\"filter\": {\"a\": 1}}")).isEqualTo(ROWS / 3);
        assertThat(count("{\"filter\": {\"a\": 5}}")).isZero();
        assertThat(count("{\"filter\": {\"a\": 1}, \"max_count\": 4}")).isEqualTo(4);
        assertThat(count("{\"filter\": {\"a\": 1}, \"max_count\": 1000}")).isEqualTo(ROWS / 3);
        assertThat(count("{\"filter\": {\"_id\": {\"$gt\": 9}}}")).isEqualTo(ROWS - 10);
    }

    @Test
    public void testExpressionsNotSupported()
    {
        assertRefused("{\"sort\": {\"a\": 1}}", "sorts the rows");
        assertRefused("{\"filter\": {\"_id\": 1}}", "restricts the partition key");
        assertRefused("{\"max_count\": 0}", "Not an integer from 1");
        assertRefused("{\"verify\": true}", "verify");
    }

    private void assertRefused(String expression, String message)
    {
        assertThatThrownBy(() -> count(expression)).isInstanceOf(InvalidQueryException.class)
                                                   .hasMessageContaining(message);
    }

    @Test
    public void testTooManyStatements()
    {
        settings().aggregation_max_statements = 0;
        assertThatThrownBy(() -> count("{}")).hasStackTraceContaining("aggregation_max_statements (0) counts");
        // a sort is not one of them
        assertThat(executeNet("SELECT k FROM %s WHERE expr(" + indexName() + ", '{\"sort\": {\"a\": 1}}') LIMIT 5")
                   .all()).hasSize(5);
    }

    /** Only the sorts need the index of a path. */
    @Test
    public void testCountWhileAPathIndexIsBuilt()
    {
        String path = createIndexAsync("CREATE CUSTOM INDEX ON %s (doc) USING 'JsonIndex' " +
                                       "WITH OPTIONS = {'path': 'city', 'sortable': 'true'}");
        SecondaryIndexManager indexes = getCurrentColumnFamilyStore().indexManager;
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> indexes.isIndexQueryable(path));
        indexes.reportIndexBuilding(indexes.getIndexByName(path));
        assertThat(count("{}")).isEqualTo(ROWS);
        assertThat(count("{\"filter\": {\"city\": {\"$exists\": false}}}")).isEqualTo(ROWS);
        assertThatThrownBy(() -> executeNet("SELECT k FROM %s WHERE expr(" + indexName() +
                                            ", '{\"sort\": {\"city\": 1}}') LIMIT 5"))
        .isInstanceOfSatisfying(com.datastax.driver.core.exceptions.ReadFailureException.class,
                                failure -> assertThat(failure.getFailuresMap().values())
                                           .containsExactly(RequestFailureReason.INDEX_BUILD_IN_PROGRESS.code));
    }

    /** What the searches of a statement answer, in place of the shards; nothing after the last one. */
    private final class FakeSearches implements ReplicaRequests.Searches
    {
        final List<Consumer<NodeSearches.Reply>> answers = new ArrayList<>();
        final List<SortRequest> requests = new ArrayList<>();
        final List<TimeUUID> cancelled = new ArrayList<>();
        final List<Long> deadlines = new ArrayList<>();

        @Override
        public void search(SortRequest request, long deadline, NodeSearches.Reply reply)
        {
            requests.add(request);
            deadlines.add(deadline);
            if (requests.size() <= answers.size())
                answers.get(requests.size() - 1).accept(reply);
        }

        @Override
        public void cancel(TimeUUID id)
        {
            cancelled.add(id);
        }

        void answer(long count, SortAnswer.Report... excluded)
        {
            answers.add(reply -> reply.answer(new SortAnswer(count, List.of(excluded), List.of(), Map.of(),
                                                             SortAnswer.Counters.NONE)));
        }

        long count(String expression, Dispatcher.RequestTime requestTime)
        {
            TableMetadata table = currentTableMetadata();
            JsonExpression parsed =
                (JsonExpression) index.reads().customExpressionFor(table, ByteBufferUtil.bytes(expression));
            RowFilter filter = RowFilter.builder(false).add(parsed).build();
            return new CountCoordinator(PartitionRangeReadCommand.create(table, FBUtilities.nowInSeconds(),
                                                                         ColumnFilter.all(table), filter,
                                                                         DataLimits.NONE,
                                                                         DataRange.allData(table.partitioner)),
                                        parsed, ConsistencyLevel.ONE, requestTime, this).count();
        }

        long count(String expression)
        {
            return count(expression, Dispatcher.RequestTime.forImmediateExecution());
        }
    }

    private static SortAnswer.Report report(long first, long last, SortAnswer.Reason reason)
    {
        return new SortAnswer.Report(TokenIntervals.of(first, last), reason, SortAnswer.Scope.ALL_QUERIES);
    }

    @Test
    public void testRangesNotCounted()
    {
        for (SortAnswer.Reason reason : List.of(SortAnswer.Reason.NOT_INDEXED, SortAnswer.Reason.NOT_OWNED))
        {
            FakeSearches searches = new FakeSearches();
            searches.answer(3, report(1, 5, reason));
            ClientWarn.instance.captureWarnings();
            try
            {
                assertThatThrownBy(() -> searches.count("{}"))
                .isInstanceOfSatisfying(ReadFailureException.class,
                                        e -> assertThat(e.failureReasonByEndpoint.values())
                                             .containsExactly(RequestFailureReason.INDEX_NOT_AVAILABLE));
                assertThat(ClientWarn.instance.getWarnings())
                .containsExactly("The read of the JSON index " + indexName() + " failed: INDEX_NOT_AVAILABLE");
            }
            finally
            {
                ClientWarn.instance.resetWarnings();
            }
        }
    }

    /** Nobody else has them: the replica counts them too, and the client is told. */
    @Test
    public void testIncompleteRanges()
    {
        FakeSearches searches = new FakeSearches();
        SortAnswer.Report report = report(1, 5, SortAnswer.Reason.INCOMPLETE);
        searches.answer(30, report);
        searches.answers.add(reply -> reply.answer(new SortAnswer(4, List.of(), List.of(report),
                                                                  Map.of(), SortAnswer.Counters.NONE)));
        ClientWarn.instance.captureWarnings();
        try
        {
            assertThat(searches.count("{}")).isEqualTo(34);
            assertThat(ClientWarn.instance.getWarnings())
            .containsExactly("The answer of the JSON index " + indexName() + " can miss rows received by an import " +
                             "or a repair until they are indexed");
        }
        finally
        {
            ClientWarn.instance.resetWarnings();
        }
        assertThat(searches.requests).extracting(request -> request.acceptIncomplete).containsExactly(false, true);
        assertThat(searches.requests.get(1).tokens).isEqualTo(TokenIntervals.of(1, 5));

        FakeSearches limited = new FakeSearches();
        limited.answer(30, report);
        limited.answer(4);
        assertThat(limited.count("{\"max_count\": 32}")).isEqualTo(32);
    }

    @Test
    public void testReplicaThatAwaitsHints()
    {
        SortAnswer.Report report = report(1, 5, SortAnswer.Reason.AWAITS_HINTS);
        checkWarnings("{}", 4, new SortAnswer(4, List.of(), List.of(report), Map.of(), SortAnswer.Counters.NONE),
                      "The answer of the JSON index " + indexName() + " can miss rows written while a replica was " +
                      "down, until its hints are delivered");
    }

    /** The client is told, unless what the replicas are sure of reaches the maximum. */
    @Test
    public void testRowsThatWereTooManyToRead()
    {
        SortAnswer answer = new SortAnswer(30, List.of(), List.of(),
                                           Map.of(SortAnswer.Note.UNDECIDED_DOCUMENTS, 10L,
                                                  SortAnswer.Note.ESTIMATED_MATCHES, 6L), SortAnswer.Counters.NONE);
        String warning = "The answer of the JSON index " + indexName() + " can be off because of 10 documents: the " +
                         "index cannot tell whether they match, and they are too many to be read";
        checkWarnings("{}", 30, answer, warning);
        checkWarnings("{\"max_count\": 30}", 30, answer, warning);
        checkWarnings("{\"max_count\": 25}", 25, answer, warning);
        checkWarnings("{\"max_count\": 24}", 24, answer);
    }

    /** What several replicas are sure of reaches it together, whatever the other documents of one of them are. */
    @Test
    public void testCertainMaximumOfSeveralAnswers()
    {
        SortAnswer.Report report = report(1, 5, SortAnswer.Reason.INCOMPLETE);
        SortAnswer first = new SortAnswer(60, List.of(report), List.of(),
                                          Map.of(SortAnswer.Note.UNDECIDED_DOCUMENTS, 50L), SortAnswer.Counters.NONE);
        SortAnswer second = new SortAnswer(60, List.of(), List.of(), Map.of(), SortAnswer.Counters.NONE);
        String warning = "The answer of the JSON index " + indexName() + " can be off because of 50 documents: the " +
                         "index cannot tell whether they match, and they are too many to be read";
        checkWarnings("{\"max_count\": 120}", 120, List.of(first, second));
        checkWarnings("{\"max_count\": 121}", 120, List.of(first, second), warning);
    }

    private void checkWarnings(String expression, long count, SortAnswer answer, String... warnings)
    {
        checkWarnings(expression, count, List.of(answer), warnings);
    }

    private void checkWarnings(String expression, long count, List<SortAnswer> answers, String... warnings)
    {
        FakeSearches searches = new FakeSearches();
        for (SortAnswer answer : answers)
            searches.answers.add(reply -> reply.answer(answer));
        ClientWarn.instance.captureWarnings();
        try
        {
            assertThat(searches.count(expression)).isEqualTo(count);
            List<String> given = ClientWarn.instance.getWarnings();
            assertThat(given == null ? List.of() : given).isEqualTo(List.of(warnings));
        }
        finally
        {
            ClientWarn.instance.resetWarnings();
        }
    }

    /** The nodes of the first count may not have had all the rows: nothing of it is kept. */
    @Test
    public void testRingThatChangesDuringTheCount() throws Exception
    {
        InetAddressAndPort other = InetAddressAndPort.getByName("127.0.0.9");
        TokenMetadata ring = StorageService.instance.getTokenMetadata();
        FakeSearches searches = new FakeSearches();
        searches.answers.add(reply -> {
            ring.updateNormalToken(new Murmur3Partitioner.LongToken(77), other);
            ring.removeEndpoint(other);
            reply.answer(new SortAnswer(100, List.of(), List.of(), Map.of(), SortAnswer.Counters.NONE));
        });
        searches.answer(7);
        assertThat(searches.count("{}")).isEqualTo(7);
    }

    @Test
    public void testCountThatDoesNotEnd()
    {
        settings().aggregation_timeout = new DurationSpec.LongMillisecondsBound("200ms");
        FakeSearches searches = new FakeSearches();
        assertThatThrownBy(() -> searches.count("{}"))
        .isInstanceOf(ReadTimeoutException.class)
        .hasMessageContaining("aggregation_timeout (200ms)")
        .hasMessageContaining("the request timeout of the client");
        assertThat(searches.cancelled).containsExactly(searches.requests.get(0).id);
    }

    /** The time is not over: more of it would not help. */
    @Test
    public void testReplicaThatIsLost()
    {
        FakeSearches searches = new FakeSearches();
        searches.answers.add(reply -> reply.failure(RequestFailureReason.TIMEOUT));
        assertThatThrownBy(() -> searches.count("{}"))
        .isInstanceOf(ReadTimeoutException.class)
        .satisfies(e -> assertThat(e.getMessage()).doesNotContain("aggregation_timeout"));
    }

    /** What the other replicas would answer cannot change the result. */
    @Test
    public void testCountThatReachesItsMaximum()
    {
        FakeSearches searches = new FakeSearches();
        searches.answer(20, report(1, 5, SortAnswer.Reason.NOT_INDEXED));
        assertThat(searches.count("{\"max_count\": 20}")).isEqualTo(20);
        FakeSearches fewer = new FakeSearches();
        fewer.answer(19, report(1, 5, SortAnswer.Reason.NOT_INDEXED));
        assertThatThrownBy(() -> fewer.count("{\"max_count\": 20}")).isInstanceOf(ReadFailureException.class);
    }

    /** The rows of the tokens that an answer leaves out are counted once, by the one that has them. */
    @Test
    public void testRowsOfRangesLeftOut() throws Throwable
    {
        flush();
        UnbuiltRanges unbuilt = index.lifecycle().shards().reported();
        unbuilt.set(TokenIntervals.NONE, TokenIntervals.of(0, Long.MAX_VALUE));
        try
        {
            ResultSet result = executeNet(select("{}"));
            assertThat(result.one().getLong(0)).isEqualTo(ROWS);
            assertThat(result.getExecutionInfo().getWarnings()).hasSize(1).first().asString().contains("can miss rows");
        }
        finally
        {
            unbuilt.set(TokenIntervals.NONE, TokenIntervals.NONE);
        }
    }

    @Test
    public void testMetrics()
    {
        ClientRangeRequestMetrics metrics = ClientRequestsMetricsProvider.instance.metrics(KEYSPACE).rangeMetrics;
        long latencies = metrics.executionTimeMetrics.latency.getCount();
        long timeouts = metrics.timeouts.getCount();
        long failures = metrics.failures.getCount();
        assertThat(count("{}")).isEqualTo(ROWS);
        assertThat(metrics.executionTimeMetrics.latency.getCount()).isEqualTo(latencies + 1);

        FakeSearches searches = new FakeSearches();
        searches.answers.add(reply -> reply.failure(RequestFailureReason.TIMEOUT));
        searches.answers.add(reply -> reply.failure(RequestFailureReason.INDEX_NOT_AVAILABLE));
        assertThatThrownBy(() -> searches.count("{}")).isInstanceOf(ReadTimeoutException.class);
        assertThatThrownBy(() -> searches.count("{}")).isInstanceOf(ReadFailureException.class);
        searches.answers.add(reply -> reply.failure(RequestFailureReason.INDEX_RESULT_TOO_LARGE));
        // an error of the client, which is not counted here
        assertThatThrownBy(() -> searches.count("{}")).isInstanceOf(InvalidRequestException.class);
        settings().aggregation_max_statements = 0;
        assertThatThrownBy(() -> searches.count("{}")).isInstanceOf(OverloadedException.class);
        assertThat(metrics.timeouts.getCount()).isEqualTo(timeouts + 1);
        assertThat(metrics.failures.getCount()).isEqualTo(failures + 2);
    }

    /** The timeouts of the range reads and of the client requests are shorter. */
    @Test
    public void testDeadline()
    {
        DatabaseDescriptor.setNativeTransportTimeout(1, TimeUnit.MILLISECONDS);
        FakeSearches searches = new FakeSearches();
        searches.answer(1);
        Dispatcher.RequestTime start = Dispatcher.RequestTime.forImmediateExecution();
        assertThat(searches.count("{}", start)).isEqualTo(1);
        assertThat(searches.deadlines).containsExactly(start.startedAtNanos() + TimeUnit.SECONDS.toNanos(60));
    }
}
