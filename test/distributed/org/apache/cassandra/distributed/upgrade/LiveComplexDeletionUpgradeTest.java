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

package org.apache.cassandra.distributed.upgrade;

import java.util.Arrays;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.impl.AbstractCluster;
import org.apache.cassandra.distributed.impl.InstanceConfig;
import org.apache.cassandra.distributed.shared.Versions;
import org.apache.cassandra.utils.NativeLibrary;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A row that writes a LIVE complex deletion must not cause digest mismatches between HCD 1.2 and HCD 2.0 nodes, in a
 * mixed cluster and after a rollback.
 * <p>
 * This holds with either encoding of the LIVE deletion, because the row builder of HCD 1.2 discards a deletion at
 * {@code Long.MIN_VALUE}. {@code LiveComplexDeletionSerializationTest} is the test that pins the encoding.
 * <p>
 * Node 1 is upgraded and node 2 stays on the old version. The replica that serves the data of a read depends on the
 * token of the key, so reading a few keys covers data responses from both nodes.
 */
public class LiveComplexDeletionUpgradeTest extends UpgradeTestBase
{
    private static final int KEYS = 20;
    private static final String TABLE = KEYSPACE + ".t";
    private static final String UPDATE = "UPDATE " + TABLE + " SET l1 = [1], l2 = l2 + [2] WHERE k = ?";
    private static final String SELECT = "SELECT * FROM " + TABLE + " WHERE k = ?";

    private static final int MUTATIONS_FROM_UPGRADED = 0;
    private static final int LOGGED_BATCHES_FROM_UPGRADED = 100;
    private static final int RESPONSES_FROM_UPGRADED = 200;

    @Test
    public void testLiveComplexDeletionInMixedClusterAndAfterRollback() throws Throwable
    {
        Versions.Version[] old = new Versions.Version[1];
        new TestCase()
        .nodes(2)
        .nodesToUpgrade(1)
        .withConfig(config -> config.with(Feature.NETWORK, Feature.GOSSIP))
        // the shared NativeLibrary* wrappers differ between HCD 1.x and the current version: load them per instance
        .withBuilder(builder -> builder.withSharedClasses(AbstractCluster.SHARED_PREDICATE.and(name -> !name.startsWith(NativeLibrary.class.getName()))))
        .singleUpgradeToCurrentFrom(v40)
        .setup(cluster -> {
            old[0] = Versions.find().getLatest(v40);
            cluster.schemaChange(format("ALTER KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}", KEYSPACE));
            cluster.schemaChange(format("CREATE TABLE %s (k int PRIMARY KEY, l1 list<int>, l2 list<int>)", TABLE));
            cluster.disableAutoCompaction(KEYSPACE);
        })
        .runBeforeNodeRestart((cluster, node) -> cluster.get(node).config().set("storage_compatibility_mode", StorageCompatibilityMode.HCD_1.toString()))
        .runAfterClusterUpgrade(cluster -> {
            ICoordinator upgraded = cluster.coordinator(1);
            ICoordinator notUpgraded = cluster.coordinator(2);

            // mutations from the upgraded node, read from both nodes
            for (int k = MUTATIONS_FROM_UPGRADED; k < MUTATIONS_FROM_UPGRADED + KEYS; k++)
            {
                upgraded.execute(UPDATE, ConsistencyLevel.ALL, k);
                assertNoDigestMismatch(k, notUpgraded, upgraded);
            }

            // batchlog replicas receive the mutations in the batch from the upgraded node
            for (int k = LOGGED_BATCHES_FROM_UPGRADED; k < LOGGED_BATCHES_FROM_UPGRADED + KEYS; k++)
            {
                upgraded.execute(format("BEGIN BATCH UPDATE %s SET l1 = [1], l2 = l2 + [2] WHERE k = %d; APPLY BATCH", TABLE, k), ConsistencyLevel.ALL);
                assertNoDigestMismatch(k, notUpgraded, upgraded);
            }

            // both replicas get the row from the old node: this exercises the data responses of the upgraded node
            for (int k = RESPONSES_FROM_UPGRADED; k < RESPONSES_FROM_UPGRADED + KEYS; k++)
            {
                notUpgraded.execute(UPDATE, ConsistencyLevel.ALL, k);
                assertNoDigestMismatch(k, notUpgraded);
            }

            rollback(cluster, 1, old[0]);

            // the upgraded node serialized these rows into its own sstable; read them as they are and after a compaction
            for (int k = RESPONSES_FROM_UPGRADED; k < RESPONSES_FROM_UPGRADED + KEYS; k++)
                assertNoDigestMismatch(k, cluster.coordinator(2), cluster.coordinator(1));

            cluster.get(1).nodetool("compact", KEYSPACE);
            for (int k = RESPONSES_FROM_UPGRADED; k < RESPONSES_FROM_UPGRADED + KEYS; k++)
                assertNoDigestMismatch(k, cluster.coordinator(2), cluster.coordinator(1));
        })
        .run();
    }

    private static void rollback(UpgradeableCluster cluster, int node, Versions.Version version) throws Exception
    {
        cluster.get(node).flush(KEYSPACE);
        cluster.get(node).shutdown().get();
        ((InstanceConfig) cluster.get(node).config()).remove("storage_compatibility_mode");
        cluster.get(node).setVersion(version);
        cluster.get(node).startup();
    }

    private static void assertNoDigestMismatch(int key, ICoordinator... coordinators)
    {
        for (ICoordinator coordinator : coordinators)
        {
            UUID session = TimeUUID.Generator.nextTimeUUID().asUUID();
            coordinator.executeWithTracing(session, SELECT, ConsistencyLevel.ALL, key);

            // trace events are written asynchronously, and the session gets its duration once they are done
            Awaitility.await()
                      .atMost(1, TimeUnit.MINUTES)
                      .until(() -> {
                          Object[][] duration = coordinator.execute("SELECT duration FROM system_traces.sessions WHERE session_id = ?", ConsistencyLevel.ALL, session);
                          return duration.length == 1 && duration[0][0] != null;
                      });

            Object[][] events = coordinator.execute("SELECT activity FROM system_traces.events WHERE session_id = ?", ConsistencyLevel.ALL, session);
            assertThat(events).isNotEmpty();
            assertThat(Arrays.stream(events).map(event -> (String) event[0]))
                .as("read of key %d on %s", key, coordinator.instance().getReleaseVersionString())
                .noneMatch(activity -> activity.contains("Mismatch for key"));
        }
    }
}
