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

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.function.BiConsumer;

import com.google.common.base.Throwables;
import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.utils.ByteBufferUtil;

import static net.bytebuddy.matcher.ElementMatchers.named;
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
        return cluster((classLoader, node) -> {});
    }

    private static Cluster cluster(BiConsumer<ClassLoader, Integer> initializer) throws Exception
    {
        Cluster cluster =
            init(Cluster.build(3)
                        .withInstanceInitializer(initializer)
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
                                       "{\"a\": " + key % 7 + ", \"b\": " + -key +
                                       ", \"t\": \"Every word" + key % 7 + "\"}");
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

    /** @return the state of the path index on each node, as this one tells it to a client */
    @SuppressWarnings("unchecked")
    private static Map<String, String> states(IInvokableInstance node)
    {
        Object[][] rows = node.executeInternal("SELECT nodes FROM system_views.json_index_status WHERE keyspace_name = " +
                                               "? AND table_name = 'docs' AND index_name = 'by_a'", KEYSPACE);
        return (Map<String, String>) rows[0][0];
    }

    private static void awaitQueryable(IInvokableInstance node, String index)
    {
        Awaitility.await().atMost(3, TimeUnit.MINUTES).until(() -> isQueryable(node, index));
    }

    /**
     * Waits until every node knows that the others build the path index: one of unknown status counts as queryable, and
     * is asked.
     */
    private static void awaitKnownBuilds(Cluster cluster)
    {
        for (IInvokableInstance node : cluster)
        {
            for (IInvokableInstance other : cluster)
            {
                InetSocketAddress address = other.config().broadcastAddress();
                Awaitility.await().atMost(1, TimeUnit.MINUTES)
                          .until(() -> node.callOnInstance(() -> status(address))
                                           .equals(Index.Status.FULL_REBUILD_STARTED.name()));
            }
        }
    }

    /** @return what the node that this runs on knows of another one */
    private static String status(InetSocketAddress node)
    {
        return IndexStatusManager.instance.getIndexStatus(InetAddressAndPort.getByAddress(node), KEYSPACE, "by_a")
                                          .name();
    }

    /** The builds of a node wait while its shards are under pressure, too little of it to refuse writes. */
    private static void holdBuilds(IInvokableInstance node, boolean hold)
    {
        holdBuilds(node, 0, hold);
    }

    /** @param others how many shards of the node are left as they are */
    private static void holdBuilds(IInvokableInstance node, int others, boolean hold)
    {
        node.runOnInstance(() -> {
            JsonIndex index = (JsonIndex) Keyspace.open(KEYSPACE).getColumnFamilyStore("docs").indexManager
                                                  .getIndexByName("docs_index");
            List<ShardQueue> queues = index.lifecycle().shards().queues().queues();
            assertThat(queues.size()).isGreaterThan(others);
            for (ShardQueue queue : queues.subList(others, queues.size()))
                queue.setPressureFloor(hold ? 55 : 0);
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
            awaitKnownBuilds(cluster);
            assertRefused(cluster);
            for (IInvokableInstance node : cluster)
                assertThat(states(node)).hasSize(3).allSatisfy((other, state) -> assertThat(state).isEqualTo("building"));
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
            // any node tells which replicas have the path
            for (IInvokableInstance node : cluster)
                Awaitility.await().atMost(1, TimeUnit.MINUTES)
                          .until(() -> List.copyOf(new TreeMap<>(states(node)).values())
                                           .equals(List.of("built", "built", "building")));
            for (IInvokableInstance node : cluster)
                holdBuilds(node, false);
            for (IInvokableInstance node : cluster)
                awaitQueryable(node, "by_a");
        }
    }

    /**
     * The coordinator has not heard that a replica builds the path, so it can ask that one to sort: the replica refuses
     * by itself, and another one gives the answer.
     */
    @Test
    public void testCoordinatorThatDoesNotKnowOfABuild() throws Throwable
    {
        try (Cluster cluster = cluster(HeldStatuses::install))
        {
            IInvokableInstance coordinator = cluster.get(1);
            AtomicIntegerArray requests = new AtomicIntegerArray(4);
            cluster.filters().verbs(Verb.JSON_INDEX_SEARCH_REQ.id).from(1).messagesMatching((from, to, message) -> {
                requests.incrementAndGet(to);
                return false;
            }).drop();
            coordinator.runOnInstance(() -> HeldStatuses.areHeld = true);
            int refusing = 0;
            // each of the two others is the one that builds, since the coordinator can prefer either
            for (int building : new int[]{ 2, 3 })
            {
                int built = 5 - building;
                for (IInvokableInstance node : cluster)
                    holdBuilds(node, true);
                cluster.schemaChange(CREATE);
                for (int node : new int[]{ building, built })
                {
                    InetSocketAddress address = cluster.get(node).config().broadcastAddress();
                    assertThat(coordinator.callOnInstance(() -> status(address))).isEqualTo("UNKNOWN");
                }

                // the reasons are those of the replicas asked
                clear(requests);
                assertThatThrownBy(() -> keys(cluster, 1, sorted("a"), QUORUM))
                .satisfies(e -> assertThat(Throwables.getStackTraceAsString(e)).contains("INDEX_BUILD_IN_PROGRESS"));
                assertThat(requests.get(building)).isPositive();
                assertThat(requests.get(built)).isPositive();

                holdBuilds(cluster.get(built), false);
                awaitQueryable(cluster.get(built), "by_a");
                clear(requests);
                for (int i = 0; i < 10; i++)
                    assertThat(keys(cluster, 1, sorted("a"), QUORUM)).isEqualTo(expected(ROWS));
                assertThat(isQueryable(cluster.get(building), "by_a")).isFalse();
                refusing += requests.get(building);

                for (IInvokableInstance node : cluster)
                    holdBuilds(node, false);
                for (IInvokableInstance node : cluster)
                    awaitQueryable(node, "by_a");
                cluster.schemaChange("DROP INDEX " + KEYSPACE + ".by_a");
            }
            assertThat(refusing).isPositive();
        }
    }

    private static void clear(AtomicIntegerArray counts)
    {
        for (int i = 0; i < counts.length(); i++)
            counts.set(i, 0);
    }

    /** Lets the first node lose what the others tell of their indexes, as when it has not heard of it yet. */
    public static class HeldStatuses
    {
        private static volatile boolean areHeld;

        private static void install(ClassLoader classLoader, int node)
        {
            if (node != 1)
                return;
            new ByteBuddy().rebase(IndexStatusManager.class)
                           .method(named("receivePeerIndexStatus"))
                           .intercept(MethodDelegation.to(HeldStatuses.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static void receivePeerIndexStatus(@SuperCall Callable<Void> receive) throws Exception
        {
            if (!areHeld)
                receive.call();
        }
    }

    /** @return how much the node has done of the build of its path indexes, in percent; 0 when none runs */
    private static int progress(IInvokableInstance node)
    {
        return node.callOnInstance(() -> {
            JsonIndex index = (JsonIndex) Keyspace.open(KEYSPACE).getColumnFamilyStore("docs").indexManager
                                                  .getIndexByName("docs_index");
            Integer percent = index.lifecycle().shards().pathBuilds().percent();
            return percent == null ? 0 : percent;
        });
    }

    private static void assertWordsFound(Cluster cluster, int coordinator, int rows)
    {
        for (int value = 0; value < 7; value++)
        {
            String query = "SELECT k FROM " + TABLE + " WHERE expr(docs_index, '{\"filter\": {\"t\": {\"$match\": " +
                           "\"every WORD" + value + "\"}}}')";
            List<Integer> expected = new ArrayList<>();
            for (int key = value; key < rows; key += 7)
                expected.add(key);
            assertThat(keys(cluster, coordinator, query, ALL)).containsExactlyInAnyOrderElementsOf(expected);
        }
    }

    /**
     * Nodes that restart when they have indexed the words of a part of their rows, one of them after a crash, find
     * every row by its words once they have started, those written meanwhile too.
     */
    @Test
    public void testRestartInTheMiddleOfTheBuildOfAnAnalyzer() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(SUPERUSER_SETUP_DELAY_MS, 0);
             Cluster cluster = cluster())
        {
            for (IInvokableInstance node : cluster)
                holdBuilds(node, 1, true);
            cluster.schemaChange("CREATE CUSTOM INDEX words ON " + TABLE + " (doc) USING 'JsonIndex' " +
                                 "WITH OPTIONS = {'path': 't', 'index_analyzer': 'standard'}");
            for (IInvokableInstance node : cluster)
            {
                Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> progress(node) > 0);
                assertThat(isQueryable(node, "words")).isFalse();
            }
            for (int key = ROWS; key < ROWS + 20; key++)
                write(cluster, key);
            for (int id = 1; id <= 3; id++)
            {
                IInvokableInstance node = cluster.get(id);
                // the stop of the instance waits for the operations that run
                node.nodetoolResult("stop", "INDEX_MAINTENANCE").asserts().success();
                if (id == 2)
                    ClusterUtils.stopAbrupt(cluster, node);
                else
                    ClusterUtils.stopUnchecked(node);
                node.startup();
                awaitQueryable(node, "words");
            }
            for (int coordinator = 1; coordinator <= 3; coordinator++)
            {
                int from = coordinator;
                Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                          .untilAsserted(() -> assertWordsFound(cluster, from, ROWS + 20));
            }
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
