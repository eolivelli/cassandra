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


package org.apache.cassandra.index.json.status;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import com.google.common.net.InetAddresses;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.locator.InetAddressAndPort;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Reads of replicas whose status the coordinator does not know: a replica answers for itself, so a read gives all the
 * rows or fails.
 */
public class UnknownStatusReadTest extends TestBaseImpl
{
    private static final String INDEX = "docs_index";
    private static final String TABLE = "docs";
    private static final int ROWS = 10;

    @Test
    public void testReplicasOfUnknownStatus() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("storage_compatibility_mode", "NONE")
                                                                       .set("json_index", Map.of("allow_create", true)))
                                           .start()))
        {
            IInvokableInstance node1 = cluster.get(1);
            IInvokableInstance node2 = cluster.get(2);
            String table = KEYSPACE + '.' + TABLE;
            cluster.schemaChange("CREATE TABLE " + table + " (k int PRIMARY KEY, doc text)");
            cluster.schemaChange("CREATE CUSTOM INDEX " + INDEX + " ON " + table + " (doc) USING 'JsonIndex'");
            String query = "SELECT k FROM " + table + " WHERE expr(" + INDEX + ", '{\"filter\": {\"a\": 1}}')";
            // the index of an empty table is built once its shards are open
            awaitStatus(node1, 2, Index.Status.BUILD_SUCCEEDED);
            awaitStatus(node2, 1, Index.Status.BUILD_SUCCEEDED);
            for (int k = 0; k < ROWS; k++)
                cluster.coordinator(1).execute("INSERT INTO " + table + " (k, doc) VALUES (?, '{\"a\": 1}')",
                                               ConsistencyLevel.ALL, k);
            for (IInvokableInstance node : cluster)
                await().atMost(1, TimeUnit.MINUTES).until(() -> node.executeInternal(query).length == ROWS);

            // node 1 has so many indexes that it leaves its JSON index out of the value that it gossips
            node1.runOnInstance(UnknownStatusReadTest::addStatusesUntilOneIsLeftOut);
            awaitStatus(node2, 1, Index.Status.UNKNOWN);
            for (ConsistencyLevel level : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.ALL })
                assertThat(cluster.coordinator(2).execute(query, level)).as(level.name()).hasNumberOfRows(ROWS);

            // node 2 is building, so only the replica of unknown status can serve its reads
            node2.runOnInstance(() -> manager().reportIndexBuilding(manager().getIndexByName(INDEX)));
            assertThat(cluster.coordinator(2).execute(query, ConsistencyLevel.ONE)).hasNumberOfRows(ROWS);

            // node 1 does not know that node 2 is building, and prefers itself, whose status is known
            awaitStatus(node1, 2, Index.Status.FULL_REBUILD_STARTED);
            node1.runOnInstance(() -> forgetStatusOfNode2());
            assertThat(cluster.coordinator(1).execute(query, ConsistencyLevel.ONE)).hasNumberOfRows(ROWS);
            for (ConsistencyLevel level : new ConsistencyLevel[]{ ConsistencyLevel.QUORUM, ConsistencyLevel.ALL })
                assertThatThrownBy(() -> cluster.coordinator(1).execute(query, level))
                    .as(level.name()).hasMessageContaining("INDEX_BUILD_IN_PROGRESS");

            // the statuses are not checked again while gossip is off
            assertThat(node1.callOnInstance(() -> IndexStatusManager.instance.sizeCheck() != null)).isTrue();
            node1.nodetoolResult("disablegossip").asserts().success();
            assertThat(node1.callOnInstance(() -> IndexStatusManager.instance.sizeCheck() == null)).isTrue();
            node1.nodetoolResult("enablegossip").asserts().success();
            assertThat(node1.callOnInstance(() -> IndexStatusManager.instance.sizeCheck() != null)).isTrue();
        }
    }

    /** The added statuses are of indexes that do not report their own, so only the JSON index can be left out. */
    private static void addStatusesUntilOneIsLeftOut()
    {
        // one format whatever the time since the start of the node
        DatabaseDescriptor.setForceOptimizedIndexStatusFormat(true);
        IndexStatusManager manager = IndexStatusManager.instance;
        synchronized (manager)
        {
            Map<String, Index.Status> statuses = manager.peerIndexStatus.get(address(1));
            for (int i = 0; i < 2900; i++)
                statuses.put("f." + (10_000 + i), Index.Status.BUILD_SUCCEEDED);
        }
        for (int i = 2900; manager.getOmittedStatuses() == 0; i++)
        {
            assertThat(i).isLessThan(5000);
            manager.propagateLocalIndexStatus("f", Integer.toString(10_000 + i), Index.Status.BUILD_SUCCEEDED);
        }
        assertThat(manager.isStatusSent()).isTrue();
        assertThat(manager.getOmittedStatuses()).isEqualTo(1);
    }

    private static void forgetStatusOfNode2()
    {
        IndexStatusManager manager = IndexStatusManager.instance;
        synchronized (manager)
        {
            manager.peerIndexStatus.get(address(2)).remove(KEYSPACE + '.' + INDEX);
        }
    }

    private static void awaitStatus(IInvokableInstance on, int of, Index.Status status)
    {
        String expected = status.name();
        await().atMost(1, TimeUnit.MINUTES).until(() -> expected.equals(on.callOnInstance(() -> status(of))));
    }

    private static String status(int node)
    {
        return IndexStatusManager.instance.getIndexStatus(address(node), KEYSPACE, INDEX).name();
    }

    private static InetAddressAndPort address(int node)
    {
        return InetAddressAndPort.getByAddress(InetAddresses.forString("127.0.0." + node));
    }

    private static SecondaryIndexManager manager()
    {
        return Keyspace.open(KEYSPACE).getColumnFamilyStore(TABLE).indexManager;
    }
}
