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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import com.google.common.collect.Iterators;
import com.google.common.net.InetAddresses;
import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.space.SearchSpace;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Range reads of the JSON index in which a replica refuses, fails or stops answering: the coordinator continues them on
 * another replica, and they return the same rows as without the fault.
 */
public class JsonRangeReadRetryTest extends TestBaseImpl
{
    private static final String INDEX = "docs_index";
    private static final String TABLE = "docs";
    private static final String SELECT = "SELECT k, v FROM " + KEYSPACE + '.' + TABLE + " WHERE expr(" + INDEX +
                                         ", '{\"filter\": {\"a\": 1}}')";
    private static final int ROWS = 60;

    /**
     * The coordinator knows no built replica, as just after its start, and asks itself first, but it is building.
     */
    @Test
    public void testRefusalOfTheFirstReplicaAtOne() throws Throwable
    {
        try (Cluster cluster = start(2))
        {
            IInvokableInstance coordinator = cluster.get(2);
            for (int k = 0; k < ROWS; k++)
                cluster.coordinator(1).execute(insert(k, 1, 0), ConsistencyLevel.ALL);
            awaitRows(cluster, ROWS);

            coordinator.runOnInstance(() -> {
                SecondaryIndexManager indexes = indexes();
                indexes.reportIndexBuilding(indexes.getIndexByName(INDEX));
                forgetStatuses(2);
            });
            AtomicInteger refused = new AtomicInteger();
            cluster.filters().inbound().verbs(Verb.MULTI_RANGE_REQ.id).messagesMatching((from, to, message) -> {
                if (to == 2)
                    refused.incrementAndGet();
                return false;
            }).drop();
            for (ConsistencyLevel level : new ConsistencyLevel[]{ ONE, ConsistencyLevel.LOCAL_ONE })
            {
                refused.set(0);
                long start = System.nanoTime();
                assertThat(cluster.coordinator(2).execute(SELECT, level)).as(level.name()).hasNumberOfRows(ROWS);
                // before a slow replica would have been given up, a third of the timeout
                long millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                assertThat(millis).as(level.name()).isLessThan(timeoutMillis(coordinator) / 3);
                assertThat(refused).as(level.name()).hasPositiveValue();
            }
            assertNothingReserved(cluster);
        }
    }

    /**
     * The coordinator reads the ranges in one round when it expects no match, and a few at a time when it expects many.
     */
    @Test
    public void testWrongEstimates() throws Throwable
    {
        try (Cluster cluster = start(Cluster.build(3).withTokenCount(4), Map.of("allow_create", true)))
        {
            cluster.schemaChange("ALTER KEYSPACE " + KEYSPACE + " WITH replication = " +
                                 "{'class': 'SimpleStrategy', 'replication_factor': 2}");
            for (int k = 0; k < ROWS; k++)
                cluster.coordinator(1).execute(insert(k, k % 3 == 0 ? 2 : 1, 0), ConsistencyLevel.ALL);
            int matches = 2 * ROWS / 3;
            Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                      .until(() -> cluster.coordinator(1).execute(SELECT, QUORUM).length == matches);
            Object[][] all = cluster.coordinator(1).execute(SELECT, QUORUM);

            AtomicInteger requests = new AtomicInteger();
            cluster.filters().inbound().verbs(Verb.MULTI_RANGE_REQ.id).messagesMatching((from, to, message) -> {
                requests.incrementAndGet();
                return false;
            }).drop();
            for (int limit : new int[]{ 1, 7, matches - 1, matches, matches + 1 })
            {
                Object[][] expected = Arrays.copyOf(all, Math.min(limit, matches));
                int[] sent = new int[2];
                for (int i = 0; i < 2; i++)
                {
                    long estimate = i == 0 ? 0 : 1_000_000;
                    cluster.get(1).runOnInstance(() -> {
                        ByteBuffer filter = ByteBufferUtil.bytes("{\"filter\": {\"a\": 1}}");
                        ((JsonIndex) indexes().getIndexByName(INDEX)).reads()
                                                                    .keep(filter,
                                                                          new IndexReads.Estimate(estimate, true));
                    });
                    requests.set(0);
                    assertThat(cluster.coordinator(1).execute(SELECT + " LIMIT " + limit, QUORUM))
                    .as("limit %s, estimate %s", limit, estimate).isEqualTo(expected);
                    sent[i] = requests.get();
                }
                // the estimates were used: with the high one, the ranges are read in several rounds
                if (limit > matches)
                    assertThat(sent[1]).isGreaterThan(sent[0]);
            }
            assertNothingReserved(cluster);
        }
    }

    /**
     * Replica 1 has older versions of some rows; the others have a newer one that stops matching, one that starts to
     * match, and a deletion. Each request examines few documents, so the read continues each replica several times.
     */
    @Test
    public void testFaultsDuringAReadAtQuorum() throws Throwable
    {
        try (Cluster cluster = start(3))
        {
            for (IInvokableInstance node : cluster)
            {
                for (int k = 0; k < ROWS; k++)
                    node.executeInternal(insert(k, k == 1 ? 2 : 1, 1));
            }
            for (int node = 2; node <= 3; node++)
            {
                cluster.get(node).executeInternal(insert(0, 2, 2));
                cluster.get(node).executeInternal(insert(1, 1, 2));
                cluster.get(node).executeInternal("DELETE FROM " + KEYSPACE + '.' + TABLE +
                                                  " USING TIMESTAMP 2 WHERE k = 2");
            }
            awaitRows(cluster.get(1), ROWS - 1);
            awaitRows(cluster.get(2), ROWS - 2);
            awaitRows(cluster.get(3), ROWS - 2);

            Object[][] expected = cluster.coordinator(2).execute(SELECT, ConsistencyLevel.ALL);
            assertThat(expected).hasNumberOfRows(ROWS - 2);
            AtomicInteger requests = new AtomicInteger();
            IMessageFilters.Filter counting = cluster.filters().inbound().verbs(Verb.MULTI_RANGE_REQ.id)
                                                     .messagesMatching((from, to, message) -> {
                                                         requests.incrementAndGet();
                                                         return false;
                                                     }).drop();
            assertThat(cluster.coordinator(1).execute(SELECT, QUORUM)).isEqualTo(expected);
            // more than one for each of the two replicas
            assertThat(requests).hasValueGreaterThan(4);
            counting.off();

            // a replica that does not answer after its first answer
            Fault silent = new Fault();
            IMessageFilters.Filter dropping = cluster.filters().inbound().verbs(Verb.MULTI_RANGE_REQ.id)
                                                     .messagesMatching((from, to, message) -> silent.reaches(to))
                                                     .drop();
            assertThat(cluster.coordinator(1).execute(SELECT, QUORUM)).isEqualTo(expected);
            assertThat(silent.hits).hasPositiveValue();
            dropping.off();

            // a replica that refuses after its first answer
            Fault refusing = new Fault();
            cluster.filters().inbound().verbs(Verb.MULTI_RANGE_REQ.id).messagesMatching((from, to, message) -> {
                if (refusing.reaches(to))
                    cluster.get(to).runOnInstance(() -> {
                        SecondaryIndexManager indexes = indexes();
                        indexes.reportIndexBuilding(indexes.getIndexByName(INDEX));
                    });
                return false;
            }).drop();
            assertThat(cluster.coordinator(1).execute(SELECT, QUORUM)).isEqualTo(expected);
            assertThat(refusing.hits).hasPositiveValue();
            assertNothingReserved(cluster);
        }
    }

    /**
     * At any coordinator, rows of a stale replica that were updated, deleted or have expired on the others are not
     * returned, and those that a replica missed are, with limits, pages, more stale rows than a window, several ranges
     * for each replica, and a coordinator that is itself the replica to complete. A replica that then stops answering
     * the completion reads is replaced.
     */
    @Test
    public void testRowsCompletedFromSilentReplicas() throws Throwable
    {
        Cluster.Builder builder = Cluster.build(3).withTokenCount(4);
        // node 1, slow on a loaded machine, would be replaced by the third node, and no row would be left to complete
        try (Cluster cluster = start(builder, Map.of("allow_create", true, "fetch_window", 8, "search_max_moved", 0,
                                                     "search_space", "2MiB", "search_merge_space", "256KiB")))
        {
            // large newer versions on the silent replicas: first, so that no read of the statement was large before
            int large = 200 << 10;
            String filler = "x".repeat(large);
            for (int k = 0; k < 40; k++)
            {
                cluster.get(1).executeInternal(insert(k, 1, 1));
                for (int node = 2; node <= 3; node++)
                    cluster.get(node).executeInternal("INSERT INTO " + KEYSPACE + '.' + TABLE +
                                                      " (k, doc, v) VALUES (" + k + ", '{\"a\": 2, \"filler\": \"" + filler +
                                                      "\"}', 2) USING TIMESTAMP 2");
            }
            awaitRows(cluster.get(1), 40);
            awaitIndexed(cluster.get(2), "{\"filter\": {\"a\": 2}}", 40);
            awaitIndexed(cluster.get(3), "{\"filter\": {\"a\": 2}}", 40);
            AtomicLong reserved = new AtomicLong();
            IMessageFilters.Filter sampling = cluster.filters().inbound().verbs(Verb.READ_RSP.id)
                                                     .messagesMatching((from, to, message) -> {
                                                         long now = cluster.get(to).callOnInstance(
                                                             () -> SearchSpace.node().reserved());
                                                         reserved.accumulateAndGet(now, Math::max);
                                                         return false;
                                                     }).drop();
            assertThat(cluster.coordinator(1).execute(SELECT, QUORUM)).isEmpty();
            // a first window of 4 partitions passes the space of the statement, not one of 8
            assertThat(reserved).hasValueGreaterThan(large);
            assertThat(reserved).hasValueLessThan((256 << 10) + 5L * large);
            sampling.off();
            assertNothingReserved(cluster);

            for (int k = 100; k < 160; k++)
            {
                cluster.get(1).executeInternal(insert(k, 1, 1));
                for (int node = 2; node <= 3; node++)
                    cluster.get(node).executeInternal(newer(k));
            }
            // rows that node 1 missed
            for (int k = 160; k < 170; k++)
            {
                for (int node = 2; node <= 3; node++)
                    cluster.get(node).executeInternal(insert(k, 1, 2));
            }
            awaitRows(cluster.get(1), 100);
            awaitRows(cluster.get(2), 25);
            awaitRows(cluster.get(3), 25);

            List<Object[]> expected = new ArrayList<>();
            for (Object[] row : cluster.coordinator(1).execute("SELECT k, v, doc FROM " + KEYSPACE + '.' + TABLE,
                                                               ConsistencyLevel.ALL))
            {
                if (row[2].equals("{\"a\": 1}"))
                    expected.add(new Object[]{ row[0], row[1] });
            }
            assertThat(expected).hasSize(25);
            AtomicInteger toItself = new AtomicInteger();
            IMessageFilters.Filter counting = cluster.filters().inbound().verbs(Verb.READ_REQ.id)
                                                     .messagesMatching((from, to, message) -> {
                                                         if (from == to)
                                                             toItself.incrementAndGet();
                                                         return false;
                                                     }).drop();
            for (int coordinator = 1; coordinator <= 3; coordinator++)
            {
                for (ConsistencyLevel level : new ConsistencyLevel[]{ QUORUM, ConsistencyLevel.ALL })
                {
                    assertRows(cluster.coordinator(coordinator).execute(SELECT, level), expected);
                    assertRows(cluster.coordinator(coordinator).execute(SELECT + " LIMIT 7", level),
                               expected.subList(0, 7));
                    Iterator<Object[]> paged = cluster.coordinator(coordinator).executeWithPaging(SELECT, level, 3);
                    assertRows(Iterators.toArray(paged, Object[].class), expected);
                }
            }
            // node 1 is the coordinator and the replica that misses rows
            assertThat(toItself).hasPositiveValue();
            counting.off();

            long before = completionReads(cluster.get(1));
            UUID session = TimeUUID.Generator.nextTimeUUID().asUUID();
            assertRows(cluster.coordinator(1).executeWithTracing(session, SELECT, QUORUM), expected);
            assertThat(completionReads(cluster.get(1))).isGreaterThan(before);
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> {
                for (Object[] event : cluster.coordinator(1).execute("SELECT activity FROM system_traces.events " +
                                                                     "WHERE session_id = ?", QUORUM, session))
                {
                    if (((String) event[0]).contains("for replica filtering protection"))
                        return true;
                }
                return false;
            });

            // a replica that is up and answers its range read, and then no completion read
            cluster.get(1).runOnInstance(() -> DatabaseDescriptor.setReadRpcTimeout(1000));
            AtomicInteger silent = new AtomicInteger();
            IMessageFilters.Filter one = cluster.filters().inbound().verbs(Verb.READ_REQ.id)
                                                .messagesMatching((from, to, message) -> {
                                                    if (to != 1)
                                                        silent.compareAndSet(0, to);
                                                    return silent.get() == to;
                                                }).drop();
            assertRows(cluster.coordinator(1).execute(SELECT, QUORUM), expected);
            assertThat(silent).hasPositiveValue();
            one.off();

            // no replica is left
            cluster.filters().inbound().verbs(Verb.READ_REQ.id).messagesMatching((from, to, message) -> to != 1).drop();
            assertThatThrownBy(() -> cluster.coordinator(1).execute(SELECT, QUORUM))
            .satisfies(e -> assertThat(e.getClass().getSimpleName()).isEqualTo("ReadTimeoutException"));
            assertNothingReserved(cluster);
        }
    }

    /**
     * At {@code LOCAL_QUORUM} the completion reads stay in the datacenter of the coordinator.
     */
    @Test
    public void testCompletionReadsStayInTheLocalDatacenter() throws Throwable
    {
        try (Cluster cluster = startNodes(Cluster.build().withRacks(2, 1, 2), Map.of("allow_create", true)))
        {
            cluster.schemaChange("ALTER KEYSPACE " + KEYSPACE + " WITH replication = {'class': " +
                                 "'NetworkTopologyStrategy', 'datacenter1': 2, 'datacenter2': 2}");
            createIndexedTable(cluster);
            for (int k = 0; k < 20; k++)
            {
                cluster.get(1).executeInternal(insert(k, 1, 1));
                cluster.get(2).executeInternal(insert(k, k % 2 + 1, 2));
            }
            awaitRows(cluster.get(1), 20);
            awaitRows(cluster.get(2), 10);
            AtomicInteger local = new AtomicInteger();
            AtomicInteger remote = new AtomicInteger();
            cluster.filters().inbound().verbs(Verb.READ_REQ.id, Verb.MULTI_RANGE_REQ.id)
                   .messagesMatching((from, to, message) -> {
                       if (to > 2)
                           remote.incrementAndGet();
                       else if (message.verb() == Verb.READ_REQ.id)
                           local.incrementAndGet();
                       return false;
                   }).drop();
            assertThat(cluster.coordinator(1).execute(SELECT, ConsistencyLevel.LOCAL_QUORUM)).hasNumberOfRows(10);
            assertThat(local).hasPositiveValue();
            assertThat(remote).hasValue(0);
        }
    }

    /**
     * @return a newer version of a row that matched: it still does, or was updated or deleted, or expires in a second
     */
    private static String newer(int k)
    {
        switch (k % 4)
        {
            case 0:
                return insert(k, 1, 2);
            case 1:
                return insert(k, 2, 2);
            case 2:
                return "DELETE FROM " + KEYSPACE + '.' + TABLE + " USING TIMESTAMP 2 WHERE k = " + k;
            default:
                return insert(k, 1, 2) + " AND TTL 1";
        }
    }

    private static void assertRows(Object[][] rows, List<Object[]> expected)
    {
        assertThat(rows).isDeepEqualTo(expected.toArray(new Object[0][]));
    }

    private static long completionReads(IInvokableInstance node)
    {
        return node.callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore(TABLE)
                                                 .metric.replicaFilteringProtectionRequests.getCount());
    }

    private static void assertNothingReserved(Cluster cluster)
    {
        for (IInvokableInstance node : cluster)
            assertThat(node.callOnInstance(() -> SearchSpace.node().reserved())).as(node.toString()).isZero();
    }

    /** Reaches, from its second request on, the first replica other than node 1 that gets a request. */
    private static final class Fault
    {
        final AtomicInteger hits = new AtomicInteger();
        private int replica;

        synchronized boolean reaches(int to)
        {
            if (to == 1)
                return false;
            if (replica == 0)
            {
                replica = to;
                return false;
            }
            if (replica != to)
                return false;
            hits.incrementAndGet();
            return true;
        }
    }

    private static Cluster start(int nodes) throws Throwable
    {
        return start(Cluster.build(nodes), Map.of("allow_create", true, "max_docs_visited", 10));
    }

    private static Cluster start(Cluster.Builder builder, Map<String, Object> settings) throws Throwable
    {
        Cluster cluster = startNodes(builder, settings);
        createIndexedTable(cluster);
        return cluster;
    }

    private static Cluster startNodes(Cluster.Builder builder, Map<String, Object> settings) throws Throwable
    {
        return init(builder.withConfig(config -> config.with(NETWORK, GOSSIP)
                                                       .set("hinted_handoff_enabled", false)
                                                       // each coordinator asks itself first
                                                       .set("dynamic_snitch", false)
                                                       .set("storage_compatibility_mode", "NONE")
                                                       .set("json_index", settings))
                           .start());

    }

    private static void createIndexedTable(Cluster cluster)
    {
        cluster.schemaChange("CREATE TABLE " + KEYSPACE + '.' + TABLE + " (k int PRIMARY KEY, doc text, v int) " +
                             "WITH read_repair = 'NONE'");
        cluster.schemaChange("CREATE CUSTOM INDEX " + INDEX + " ON " + KEYSPACE + '.' + TABLE +
                             " (doc) USING 'JsonIndex'");
        // the index of an empty table is built once its shards are open
        awaitRows(cluster, 0);
    }

    private static String insert(int k, int a, int timestamp)
    {
        return "INSERT INTO " + KEYSPACE + '.' + TABLE + " (k, doc, v) VALUES (" + k + ", '{\"a\": " + a + "}', " +
               timestamp + ") USING TIMESTAMP " + timestamp;
    }

    private static void awaitRows(Cluster cluster, int rows)
    {
        for (IInvokableInstance node : cluster)
            awaitRows(node, rows);
    }

    private static void awaitIndexed(IInvokableInstance node, String expression, int rows)
    {
        String query = "SELECT k FROM " + KEYSPACE + '.' + TABLE + " WHERE expr(" + INDEX + ", '" + expression + "')";
        Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                  .until(() -> node.executeInternal(query).length == rows);
    }

    private static void awaitRows(IInvokableInstance node, int rows)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                  .until(() -> node.executeInternal(SELECT).length == rows);
    }

    private static long timeoutMillis(IInvokableInstance node)
    {
        return node.callOnInstance(() -> DatabaseDescriptor.getRangeRpcTimeout(TimeUnit.MILLISECONDS));
    }

    private static SecondaryIndexManager indexes()
    {
        return Keyspace.open(KEYSPACE).getColumnFamilyStore(TABLE).indexManager;
    }

    private static void forgetStatuses(int nodes)
    {
        IndexStatusManager statuses = IndexStatusManager.instance;
        synchronized (statuses)
        {
            for (int node = 1; node <= nodes; node++)
            {
                InetAddressAndPort address =
                    InetAddressAndPort.getByAddress(InetAddresses.forString("127.0.0." + node));
                Map<String, Index.Status> known = statuses.peerIndexStatus.get(address);
                known.remove(KEYSPACE + '.' + INDEX);
            }
        }
    }
}
