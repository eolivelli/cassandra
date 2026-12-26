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

import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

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
import org.apache.cassandra.index.json.space.SearchSpace;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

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
        Cluster cluster = init(Cluster.build(nodes)
                                      .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                  .set("hinted_handoff_enabled", false)
                                                                  // each coordinator asks itself first
                                                                  .set("dynamic_snitch", false)
                                                                  .set("storage_compatibility_mode", "NONE")
                                                                  .set("json_index", Map.of("allow_create", true,
                                                                                            "max_docs_visited", 10)))
                                      .start());
        cluster.schemaChange("CREATE TABLE " + KEYSPACE + '.' + TABLE + " (k int PRIMARY KEY, doc text, v int) " +
                             "WITH read_repair = 'NONE'");
        cluster.schemaChange("CREATE CUSTOM INDEX " + INDEX + " ON " + KEYSPACE + '.' + TABLE +
                             " (doc) USING 'JsonIndex'");
        // the index of an empty table is built once its shards are open
        awaitRows(cluster, 0);
        return cluster;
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
