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

package org.apache.cassandra.index.json.lifecycle;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import com.google.common.base.Throwables;
import org.junit.Test;

import org.awaitility.Awaitility;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.config.CassandraRelevantProperties.SUPERUSER_SETUP_DELAY_MS;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A sort path added by a path index to a table with rows, whose nodes build it at different times.
 */
public class JsonPathIndexTest extends TestBaseImpl
{
    private static final String TABLE = KEYSPACE + ".docs";
    private static final String CREATE = "CREATE CUSTOM INDEX by_a ON " + TABLE + " (doc) USING 'JsonIndex' " +
                                         "WITH OPTIONS = {'path': 'a', 'sortable': 'true'}";
    private static final String FILTERED = "SELECT k FROM " + TABLE + " WHERE expr(docs_index, '{}')";
    private static final int ROWS = 200;

    private static String sorted(String path)
    {
        return "SELECT k FROM " + TABLE + " WHERE expr(docs_index, '{\"sort\": {\"" + path + "\": 1}}') LIMIT 1000";
    }

    private static Cluster cluster() throws Exception
    {
        Cluster cluster =
            init(Cluster.build(3)
                        .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                    .set("storage_compatibility_mode", "NONE")
                                                    .set("json_index", Map.of("allow_create", true)))
                        .start());
        cluster.schemaChange("CREATE TABLE " + TABLE + " (k int PRIMARY KEY, doc text)");
        cluster.schemaChange("CREATE CUSTOM INDEX docs_index ON " + TABLE + " (doc) USING 'JsonIndex' " +
                             "WITH OPTIONS = {'sort_paths': 'b'}");
        for (int key = 0; key < ROWS; key++)
            write(cluster, key);
        for (IInvokableInstance node : cluster)
            awaitQueryable(node, "docs_index");
        for (int coordinator = 1; coordinator <= 3; coordinator++)
        {
            int from = coordinator;
            Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                      .until(() -> cluster.coordinator(from).execute(FILTERED, ALL).length == ROWS);
        }
        return cluster;
    }

    private static void write(Cluster cluster, int key)
    {
        cluster.coordinator(1).execute("INSERT INTO " + TABLE + " (k, doc) VALUES (?, ?)", QUORUM, key,
                                       "{\"a\": " + key % 7 + ", \"b\": " + -key + '}');
    }

    private static List<Integer> expected(int rows)
    {
        List<Integer> keys = new ArrayList<>();
        for (int key = 0; key < rows; key++)
            keys.add(key);
        keys.sort(Comparator.<Integer>comparingInt(key -> key % 7)
                            .thenComparing(key -> Murmur3Partitioner.instance.getToken(ByteBufferUtil.bytes(key))));
        return keys;
    }

    private static List<Integer> keys(Cluster cluster, int coordinator, String query, ConsistencyLevel level)
    {
        List<Integer> keys = new ArrayList<>();
        for (Object[] row : cluster.coordinator(coordinator).execute(query, level))
            keys.add((Integer) row[0]);
        return keys;
    }

    private static boolean isQueryable(IInvokableInstance node, String index)
    {
        return node.callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("docs").indexManager
                                                 .isIndexQueryable(index));
    }

    private static void awaitQueryable(IInvokableInstance node, String index)
    {
        Awaitility.await().atMost(3, TimeUnit.MINUTES).until(() -> isQueryable(node, index));
    }

    /** The builds of a node wait while its shards are under pressure. */
    private static void holdBuilds(IInvokableInstance node, boolean hold)
    {
        node.runOnInstance(() -> {
            JsonIndex index = (JsonIndex) Keyspace.open(KEYSPACE).getColumnFamilyStore("docs").indexManager
                                                  .getIndexByName("docs_index");
            for (ShardQueue queue : index.lifecycle().shards().queues().queues())
                queue.setPressureFloor(hold ? 100 : 0);
        });
    }

    private static void assertRefused(Cluster cluster)
    {
        for (int coordinator = 1; coordinator <= 3; coordinator++)
        {
            int from = coordinator;
            assertThatThrownBy(() -> keys(cluster, from, sorted("a"), QUORUM))
            .satisfies(e -> assertThat(Throwables.getStackTraceAsString(e)).contains("INDEX_BUILD_IN_PROGRESS"));
        }
    }

    /** Sorts by the path go to the replicas that have built it, and nothing else notices the build. */
    @Test
    public void testSortsWhileReplicasBuild() throws Throwable
    {
        try (Cluster cluster = cluster())
        {
            for (IInvokableInstance node : cluster)
                holdBuilds(node, true);
            cluster.schemaChange(CREATE);
            assertRefused(cluster);
            for (int coordinator = 1; coordinator <= 3; coordinator++)
            {
                assertThat(keys(cluster, coordinator, FILTERED, ALL)).hasSize(ROWS);
                assertThat(keys(cluster, coordinator, sorted("b"), ALL)).hasSize(ROWS);
            }

            // the level asks for two replicas that have the path, though one of them is searched
            holdBuilds(cluster.get(2), false);
            awaitQueryable(cluster.get(2), "by_a");
            assertRefused(cluster);

            holdBuilds(cluster.get(1), false);
            awaitQueryable(cluster.get(1), "by_a");
            for (int coordinator = 1; coordinator <= 3; coordinator++)
            {
                int from = coordinator;
                // it may not have heard yet of the end of the builds
                Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                          .until(() -> keys(cluster, from, sorted("a"), QUORUM).equals(expected(ROWS)));
                for (int i = 0; i < 10; i++)
                    assertThat(keys(cluster, from, sorted("a"), QUORUM)).isEqualTo(expected(ROWS));
            }
            assertThat(isQueryable(cluster.get(3), "by_a")).isFalse();
            for (IInvokableInstance node : cluster)
                holdBuilds(node, false);
            for (IInvokableInstance node : cluster)
                awaitQueryable(node, "by_a");
        }
    }

    /**
     * A node that was down when the path index was created, and one that crashed while it built it, build it once they
     * have started, and then answer the sorts.
     */
    @Test
    public void testNodesDownDuringTheBuild() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(SUPERUSER_SETUP_DELAY_MS, 0);
             Cluster cluster = cluster())
        {
            IInvokableInstance crashed = cluster.get(2);
            IInvokableInstance down = cluster.get(3);
            ClusterUtils.stopUnchecked(down);
            holdBuilds(crashed, true);
            cluster.schemaChangeIgnoringStoppedInstances(CREATE);
            awaitQueryable(cluster.get(1), "by_a");
            assertThat(isQueryable(crashed, "by_a")).isFalse();
            // the stop of the instance waits for the operations that run
            crashed.nodetoolResult("stop", "INDEX_MAINTENANCE").asserts().success();
            ClusterUtils.stopAbrupt(cluster, crashed);
            crashed.startup();
            awaitQueryable(crashed, "by_a");
            for (int key = ROWS; key < ROWS + 20; key++)
                write(cluster, key);

            down.startup();
            awaitQueryable(down, "by_a");
            Awaitility.await().atMost(3, TimeUnit.MINUTES).ignoreExceptions()
                      .until(() -> cluster.coordinator(1).execute(FILTERED, ALL).length == ROWS + 20
                                   && down.executeInternal(FILTERED).length == ROWS + 20);
            // the two nodes left, each of which searches its own index first
            ClusterUtils.stopUnchecked(cluster.get(1));
            for (int coordinator = 2; coordinator <= 3; coordinator++)
            {
                int from = coordinator;
                Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                          .until(() -> keys(cluster, from, sorted("a"), QUORUM).equals(expected(ROWS + 20)));
            }
        }
    }
}
