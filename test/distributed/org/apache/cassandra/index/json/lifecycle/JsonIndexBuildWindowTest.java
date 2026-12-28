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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import com.google.common.base.Throwables;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.SimpleQueryResult;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPointInjector;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.index.json.write.TableQueues;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.service.StorageService;
import org.awaitility.Awaitility;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.LOCAL_QUORUM;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What queries answer while the builds of some nodes are held before their first row.
 */
public class JsonIndexBuildWindowTest extends TestBaseImpl
{
    private static final String TABLE = KEYSPACE + ".docs";
    private static final String QUERY = "SELECT k FROM " + TABLE +
                                        " WHERE expr(docs_index, '{\"filter\": {\"a\": 1}}')";

    private static final String SORTED = "SELECT k FROM " + TABLE + " WHERE expr(docs_index, " +
                                         "'{\"filter\": {\"a\": 1}, \"sort\": {\"a\": 1}}') LIMIT 1000";

    private static final String INCOMPLETE = "The answer of the JSON index docs_index can miss rows received by an " +
                                             "import or a repair until they are indexed";

    private static final String BUILD_ROW = "row of a build";

    private static final String COUNT = QUERY.replace("SELECT k", "SELECT count(*)");

    private static String lookup(int key, int value)
    {
        return "SELECT k FROM " + TABLE + " WHERE k = " + key + " AND expr(docs_index, '{\"filter\": {\"a\": " + value +
               "}}')";
    }

    private static Cluster cluster(int nodes, int replicas) throws Exception
    {
        return cluster(Cluster.build(nodes), "{'class': 'SimpleStrategy', 'replication_factor': " + replicas + '}');
    }

    private static Cluster cluster(Cluster.Builder builder, String replication) throws Exception
    {
        Cluster cluster =
            builder
                   .withConfig(config -> config.with(NETWORK, GOSSIP)
                                               .set("hinted_handoff_enabled", false)
                                               .set("storage_compatibility_mode", "NONE")
                                               // a repair or an import of any size, so that the tables can be small
                                               .set("json_index", Map.of("allow_create", true,
                                                                         "large_repair_percent", 100,
                                                                         "large_import_percent", 100)))
                   .start();
        cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = " + replication);
        cluster.schemaChange("CREATE TABLE " + TABLE + " (k int PRIMARY KEY, doc text) WITH read_repair = 'NONE'");
        cluster.schemaChange("CREATE CUSTOM INDEX docs_index ON " + TABLE + " (doc) USING 'JsonIndex' " +
                             "WITH OPTIONS = {'sort_paths': 'a'}");
        for (IInvokableInstance node : cluster)
            awaitLocalRows(node, 0);
        awaitKnownBuilt(cluster);
        return cluster;
    }

    /** Waits until every node knows that the others have built the index: a coordinator asks only those. */
    private static void awaitKnownBuilt(Cluster cluster)
    {
        for (IInvokableInstance node : cluster)
        {
            for (IInvokableInstance other : cluster)
            {
                InetSocketAddress address = other.config().broadcastAddress();
                Awaitility.await().atMost(1, TimeUnit.MINUTES)
                          .until(() -> node.callOnInstance(() -> status(address))
                                           .equals(Index.Status.BUILD_SUCCEEDED.name()));
            }
        }
    }

    /** @return what the node that this runs on knows of the index of another one */
    private static String status(InetSocketAddress node)
    {
        return IndexStatusManager.instance.getIndexStatus(InetAddressAndPort.getByAddress(node), KEYSPACE, "docs_index")
                                          .name();
    }

    private static String insert(int key, int value, long timestamp)
    {
        return "INSERT INTO " + TABLE + " (k, doc) VALUES (" + key + ", '{\"a\": " + value + "}') USING TIMESTAMP " +
               timestamp;
    }

    /**
     * A repaired replica whose index lacks most rows goes on answering. The levels that ask another replica too find
     * every row.
     */
    @Test
    public void testQueriesDuringTheBuildOfARepair() throws Throwable
    {
        try (Cluster cluster = cluster(3, 3))
        {
            IInvokableInstance stale = cluster.get(2);
            Set<Integer> expected = new TreeSet<>();
            for (int key = 0; key < 300; key++)
            {
                cluster.get(1).executeInternal(insert(key, 1, 10));
                cluster.get(3).executeInternal(insert(key, 1, 10));
                if (key < 5)
                    stale.executeInternal(insert(key, 1, 10));
                expected.add(key);
            }
            // rows that match on the stale replica only, and rows that do not match on it only
            for (int key = 300; key < 320; key++)
            {
                stale.executeInternal(insert(key, 1 + key % 2, 10));
                cluster.get(1).executeInternal(insert(key, 2 - key % 2, 20));
                cluster.get(3).executeInternal(insert(key, 2 - key % 2, 20));
                if (key % 2 == 1)
                    expected.add(key);
            }
            awaitLocalRows(cluster.get(1), expected.size());
            awaitLocalRows(cluster.get(3), expected.size());
            awaitLocalRows(stale, 15);

            holdBuilds(stale, true);
            cluster.get(1).nodetoolResult("repair", "--full", KEYSPACE, "docs").asserts().success();
            assertThat(stale.executeInternal("SELECT k FROM " + TABLE).length).isEqualTo(320);
            assertThat(stale.executeInternal(QUERY).length).isLessThan(expected.size());

            for (int coordinator = 1; coordinator <= 3; coordinator++)
            {
                for (ConsistencyLevel level : List.of(QUORUM, LOCAL_QUORUM, ALL))
                {
                    assertThat(keys(cluster.coordinator(coordinator).execute(QUERY, level)))
                    .as("coordinator %s, %s", coordinator, level).isEqualTo(expected);
                    assertThat(keys(cluster.coordinator(coordinator).execute(QUERY + " LIMIT 100", level)))
                    .as("coordinator %s, %s", coordinator, level).hasSize(100);
                    Set<Integer> paged = new TreeSet<>();
                    cluster.coordinator(coordinator).executeWithPaging(QUERY, level, 7)
                           .forEachRemaining(row -> paged.add((Integer) row[0]));
                    assertThat(paged).as("coordinator %s, %s", coordinator, level).isEqualTo(expected);
                }
                // with the answer of the stale replica the client is warned
                SimpleQueryResult all = cluster.coordinator(coordinator).executeWithResult(QUERY, ALL);
                assertThat(all.warnings()).as("coordinator %s", coordinator).containsExactly(INCOMPLETE);
                // a sort searches one replica, and the others are complete
                SimpleQueryResult sorted = cluster.coordinator(coordinator).executeWithResult(SORTED, QUORUM);
                assertThat(keys(sorted.toObjectArrays())).as("coordinator %s", coordinator).isEqualTo(expected);
                assertThat(sorted.warnings()).as("coordinator %s", coordinator).isEmpty();
            }
            holdBuilds(stale, false);
            awaitLocalRows(stale, expected.size());
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> cluster.coordinator(1).executeWithResult(QUERY, ALL).warnings().isEmpty());
        }
    }

    /**
     * The answers for the ranges of a small import have a warning until its rows are built: also once the build was
     * stopped, and when it fails at the next start. Those for the other ranges are whole.
     */
    @Test
    public void testQueriesUntilTheEndOfTheBuildOfAnImport() throws Throwable
    {
        Cluster.Builder builder = Cluster.build(1).withInstanceInitializer(
            (loader, node) -> FaultPointInjector.of(TableQueues.class)
                                                .before("enqueueBuild", BUILD_ROW)
                                                .install(loader));
        try (Cluster cluster = cluster(builder, "{'class': 'SimpleStrategy', 'replication_factor': 1}"))
        {
            IInvokableInstance node = cluster.get(1);
            Set<Integer> imported = new TreeSet<>();
            Set<Integer> others = new TreeSet<>();
            for (int key = 0; key < 300; key++)
                (Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(key)).getLongValue() < 0
                 ? imported : others).add(key);
            for (int key : imported)
                node.executeInternal(insert(key, 1, 10));
            node.flush(KEYSPACE);
            String directory = node.callOnInstance(JsonIndexOperationCrashTest::copySSTables);
            cluster.schemaChange("TRUNCATE " + TABLE);
            for (int key : others)
                cluster.coordinator(1).execute(insert(key, 1, 10), ONE);
            node.flush(KEYSPACE);
            awaitLocalRows(node, others.size());

            try (Fault read = FaultPoints.stop(BUILD_ROW))
            {
                node.nodetoolResult("import", KEYSPACE, "docs", directory).asserts().success();
                read.awaitHit();
                assertThat(cluster.coordinator(1).execute("SELECT k FROM " + TABLE, ONE)).hasDimensions(300, 1);
                assertWarned(cluster, others);
                node.nodetoolResult("stop", "INDEX_MAINTENANCE").asserts().success();
            }
            awaitBuild(node, false);
            assertWarned(cluster, others);

            try (Fault read = FaultPoints.fail(BUILD_ROW, () -> new IllegalStateException("broken sstable")))
            {
                node.shutdown().get(1, TimeUnit.MINUTES);
                node.startup();
                read.awaitHit();
                // refused until the coordinator knows that the index is built
                Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                          .until(() -> cluster.coordinator(1).execute(QUERY + " AND token(k) >= 0", ONE).length > 0);
                assertWarned(cluster, others);
            }
            node.nodetoolResult("rebuild_index", KEYSPACE, "docs", "docs_index").asserts().success();
            SimpleQueryResult all = cluster.coordinator(1).executeWithResult(QUERY, ONE);
            assertThat(keys(all.toObjectArrays())).hasSize(300);
            assertThat(all.warnings()).isEmpty();
        }
    }

    /** The answers for the tokens below 0, where the index can miss rows, have a warning, and the others are whole. */
    private static void assertWarned(Cluster cluster, Set<Integer> others)
    {
        for (String query : List.of(QUERY, QUERY + " AND token(k) < 0", SORTED))
        {
            SimpleQueryResult result = cluster.coordinator(1).executeWithResult(query, ONE);
            assertThat(result.warnings()).as(query).containsExactly(INCOMPLETE);
        }
        // the other warning of a count is that of every aggregation without a partition key
        assertThat(cluster.coordinator(1).executeWithResult(COUNT, ONE).warnings()).hasSize(2).contains(INCOMPLETE);
        assertThat(keys(cluster.coordinator(1).execute(QUERY, ONE))).containsAll(others);
        SimpleQueryResult whole = cluster.coordinator(1).executeWithResult(QUERY + " AND token(k) >= 0", ONE);
        assertThat(keys(whole.toObjectArrays())).isEqualTo(others);
        assertThat(whole.warnings()).isEmpty();
    }

    /**
     * A node that takes ranges of one that leaves reports those as not indexed until it has built them, and the other
     * replica of each answers. A build that is stopped goes on when the user asks for it.
     */
    @Test
    public void testQueriesDuringTheBuildsOfADecommission() throws Throwable
    {
        try (Cluster cluster = cluster(3, 2))
        {
            Set<Integer> expected = new TreeSet<>();
            for (int key = 0; key < 300; key++)
            {
                cluster.coordinator(1).execute(insert(key, 1, 10), ALL);
                expected.add(key);
            }
            List<IInvokableInstance> survivors = List.of(cluster.get(1), cluster.get(2));
            for (IInvokableInstance node : survivors)
                holdBuilds(node, true);
            cluster.get(3).nodetoolResult("decommission", "--force").asserts().success();
            assertAnsweredAtOne(cluster, expected);

            for (IInvokableInstance node : survivors)
            {
                awaitBuild(node, true);
                node.nodetoolResult("stop", "INDEX_MAINTENANCE").asserts().success();
                awaitBuild(node, false);
                holdBuilds(node, false);
            }
            assertAnsweredAtOne(cluster, expected);
            for (IInvokableInstance node : survivors)
                node.nodetoolResult("rebuild_index", KEYSPACE, "docs", "docs_index").asserts().success();
            // the coordinator learns the status of the other node by gossip
            Awaitility.await().atMost(3, TimeUnit.MINUTES).ignoreExceptions()
                      .until(() -> keys(cluster.coordinator(1).execute(QUERY, ALL)).equals(expected));
        }
    }

    /**
     * A node that takes the range that another one gives up by moving reports it as not indexed until it has built it,
     * and the other replicas answer.
     */
    @Test
    public void testQueriesDuringTheBuildsOfAMove() throws Throwable
    {
        try (Cluster cluster = cluster(4, 3))
        {
            Set<Integer> expected = new TreeSet<>();
            for (int key = 0; key < 300; key++)
            {
                cluster.coordinator(1).execute(insert(key, 1, 10), ALL);
                expected.add(key);
            }
            for (IInvokableInstance node : cluster)
                holdBuilds(node, true);
            // half of its part of the ring goes to node 1, and so gets node 3 as a new replica
            long before = Long.parseLong(cluster.get(3).config().getString("initial_token"));
            long own = Long.parseLong(cluster.get(4).config().getString("initial_token"));
            String token = Long.toString(before + (own - before) / 2);
            cluster.get(4).nodetoolResult("move", "--", token).asserts().success();

            awaitBuild(cluster.get(3), true);
            int refused = cluster.get(3).callOnInstance(() -> index().lifecycle().shards().unindexedRanges());
            assertThat(refused).isPositive();
            for (int coordinator = 1; coordinator <= 4; coordinator++)
            {
                for (ConsistencyLevel level : List.of(ONE, QUORUM))
                {
                    assertThat(keys(cluster.coordinator(coordinator).execute(QUERY, level)))
                    .as("coordinator %s, %s", coordinator, level).isEqualTo(expected);
                    assertThat(keys(cluster.coordinator(coordinator).execute(QUERY + " LIMIT 100", level)))
                    .as("coordinator %s, %s", coordinator, level).hasSize(100);
                    List<Integer> paged = new ArrayList<>();
                    cluster.coordinator(coordinator).executeWithPaging(QUERY, level, 7)
                           .forEachRemaining(row -> paged.add((Integer) row[0]));
                    assertThat(paged).as("coordinator %s, %s", coordinator, level).hasSameSizeAs(expected);
                    assertThat(new TreeSet<>(paged)).as("coordinator %s, %s", coordinator, level).isEqualTo(expected);
                    assertThat(cluster.coordinator(coordinator).execute(COUNT, level)[0][0])
                    .as("coordinator %s, %s", coordinator, level).isEqualTo((long) expected.size());
                    for (int key = 0; key < 310; key++)
                    {
                        // reads the row without the index
                        assertThat(keys(cluster.coordinator(coordinator).execute(lookup(key, 1), level)))
                        .as("coordinator %s, %s", coordinator, level)
                        .isEqualTo(expected.contains(key) ? Set.of(key) : Set.of());
                    }
                    assertThat(cluster.coordinator(coordinator).execute(lookup(0, 2), level)).isEmpty();
                }
                int from = coordinator;
                assertThatThrownBy(() -> cluster.coordinator(from).execute(QUERY, ALL))
                .satisfies(e -> assertThat(Throwables.getStackTraceAsString(e)).contains("INDEX_NOT_AVAILABLE"));

                // a sort asks one replica of each range at any level, or as many as the level reads
                for (boolean isQuorum : new boolean[]{ false, true })
                {
                    cluster.get(from).runOnInstance(
                        () -> DatabaseDescriptor.getRawConfig().json_index.sort_searches_quorum = isQuorum);
                    Object[][] sorted = cluster.coordinator(from).execute(SORTED, QUORUM);
                    assertThat(sorted).as("coordinator %s, %s", from, isQuorum).hasDimensions(expected.size(), 1);
                    assertThat(keys(sorted)).as("coordinator %s, %s", from, isQuorum).isEqualTo(expected);
                }
                assertThatThrownBy(() -> cluster.coordinator(from).execute(SORTED, ALL))
                .satisfies(e -> assertThat(Throwables.getStackTraceAsString(e)).contains("INDEX_NOT_AVAILABLE"));
                cluster.get(from).runOnInstance(
                    () -> DatabaseDescriptor.getRawConfig().json_index.sort_searches_quorum = false);
                assertThat(keys(cluster.coordinator(from).execute(SORTED, ALL))).isEqualTo(expected);
            }

            for (IInvokableInstance node : cluster)
                holdBuilds(node, false);
            Awaitility.await().atMost(3, TimeUnit.MINUTES).ignoreExceptions()
                      .until(() -> keys(cluster.coordinator(1).execute(QUERY, ALL)).equals(expected));
        }
    }

    /**
     * The nodes of a new datacenter that have all received their rows from another one refuse only the queries of the
     * ranges that they have still to build, for which no replica of the datacenter is left. They receive one stream
     * each, from one node: the build of a second one would start after the end of the first, which is held here.
     */
    @Test
    public void testQueriesDuringTheBuildsOfANewDatacenter() throws Throwable
    {
        String replication = "{'class': 'NetworkTopologyStrategy', 'dc1': 1";
        try (Cluster cluster = cluster(Cluster.build().withDC("dc1", 1).withDC("dc2", 2), replication + '}'))
        {
            Set<Integer> expected = new TreeSet<>();
            for (int key = 0; key < 300; key++)
            {
                cluster.coordinator(1).execute(insert(key, 1, 10), ALL);
                expected.add(key);
            }
            cluster.schemaChange("ALTER KEYSPACE " + KEYSPACE + " WITH replication = " + replication + ", 'dc2': 2}");
            List<IInvokableInstance> added = List.of(cluster.get(2), cluster.get(3));
            long bound = Long.MAX_VALUE;
            for (IInvokableInstance node : added)
            {
                bound = Math.min(bound, holdLastShard(node, true));
                node.nodetoolResult("rebuild", "--keyspace", KEYSPACE, "--", "dc1").asserts().success();
            }
            long lastBuilt = bound;
            for (IInvokableInstance node : added)
                awaitLastShardLeft(node, lastBuilt);

            Set<Integer> built = keys(cluster.coordinator(1).execute("SELECT k FROM " + TABLE + " WHERE token(k) <= " +
                                                                     lastBuilt, ALL));
            assertThat(built).isNotEmpty().hasSizeLessThan(expected.size());
            for (int coordinator : new int[]{ 2, 3 })
            {
                assertThat(keys(cluster.coordinator(coordinator).execute(QUERY + " AND token(k) <= " + lastBuilt,
                                                                         LOCAL_QUORUM)))
                .as("coordinator %s", coordinator).isEqualTo(built);
                assertNotIndexed(cluster, coordinator);
            }
            assertThat(keys(cluster.coordinator(1).execute(QUERY, LOCAL_QUORUM))).isEqualTo(expected);

            for (IInvokableInstance node : added)
                holdLastShard(node, false);
            Awaitility.await().atMost(3, TimeUnit.MINUTES).ignoreExceptions()
                      .until(() -> keys(cluster.coordinator(2).execute(QUERY, LOCAL_QUORUM)).equals(expected));
        }
    }

    /**
     * The nodes of a new datacenter that have received a part of their ranges answer for the others as a read of the
     * table does: without the rows, and without an error or a warning.
     */
    @Test
    public void testQueriesAfterARebuildOfAPartOfTheRanges() throws Throwable
    {
        String replication = "{'class': 'NetworkTopologyStrategy', 'dc1': 1";
        try (Cluster cluster = cluster(Cluster.build().withDC("dc1", 1).withDC("dc2", 2), replication + '}'))
        {
            for (int key = 0; key < 300; key++)
                cluster.coordinator(1).execute(insert(key, 1, 10), ALL);
            cluster.schemaChange("ALTER KEYSPACE " + KEYSPACE + " WITH replication = " + replication + ", 'dc2': 2}");
            assertAnswersOfTheTable(cluster, Set.of());

            // every node of the datacenter has every range
            long[] part = cluster.get(2).callOnInstance(() -> {
                for (Replica replica : StorageService.instance.getLocalReplicas(KEYSPACE))
                {
                    Range<Token> range = replica.range();
                    if (!range.isTrulyWrapAround() && !range.left.isMinimum() && !range.right.isMinimum())
                        return new long[]{ range.left.getLongValue(), range.right.getLongValue() };
                }
                throw new IllegalStateException();
            });
            for (IInvokableInstance node : List.of(cluster.get(2), cluster.get(3)))
            {
                node.nodetoolResult("rebuild", "--keyspace", KEYSPACE, "--tokens", "(" + part[0] + ',' + part[1] + ']',
                                    "--", "dc1").asserts().success();
                awaitNothingLeft(node);
            }
            String query = "SELECT k FROM " + TABLE + " WHERE token(k) > " + part[0] + " AND token(k) <= " + part[1];
            Set<Integer> received = keys(cluster.coordinator(1).execute(query, LOCAL_QUORUM));
            assertThat(received).isNotEmpty().hasSizeLessThan(300);
            assertAnswersOfTheTable(cluster, received);
        }
    }

    /** The coordinators of the second datacenter find these rows, with the index and without it. */
    private static void assertAnswersOfTheTable(Cluster cluster, Set<Integer> expected)
    {
        for (int coordinator : new int[]{ 2, 3 })
        {
            for (String query : List.of("SELECT k FROM " + TABLE, QUERY, SORTED))
            {
                SimpleQueryResult result = cluster.coordinator(coordinator).executeWithResult(query, LOCAL_QUORUM);
                assertThat(keys(result.toObjectArrays())).as("coordinator %s, %s", coordinator, query)
                                                         .isEqualTo(expected);
                assertThat(result.warnings()).as("coordinator %s, %s", coordinator, query).isEmpty();
            }
            assertThat(cluster.coordinator(coordinator).execute(COUNT, LOCAL_QUORUM)[0][0])
            .as("coordinator %s", coordinator).isEqualTo((long) expected.size());
        }
    }

    /**
     * A node that crashes before it has built what a rebuild gave it: its queries are refused before the crash, and no
     * answer lacks a row while it starts again and builds the rest.
     */
    @Test
    public void testCrashBeforeTheEndOfTheBuildOfARebuild() throws Throwable
    {
        String replication = "{'class': 'NetworkTopologyStrategy', 'dc1': 1";
        try (Cluster cluster = cluster(Cluster.build().withDC("dc1", 1).withDC("dc2", 2), replication + '}'))
        {
            Set<Integer> expected = new TreeSet<>();
            for (int key = 0; key < 300; key++)
            {
                cluster.coordinator(1).execute(insert(key, 1, 10), ALL);
                expected.add(key);
            }
            cluster.schemaChange("ALTER KEYSPACE " + KEYSPACE + " WITH replication = " + replication + ", 'dc2': 2}");
            IInvokableInstance crashed = cluster.get(2);
            long lastBuilt = holdLastShard(crashed, true);
            for (IInvokableInstance node : List.of(crashed, cluster.get(3)))
                node.nodetoolResult("rebuild", "--keyspace", KEYSPACE, "--", "dc1").asserts().success();
            awaitNothingLeft(cluster.get(3));
            awaitLastShardLeft(crashed, lastBuilt);
            assertNotIndexed(cluster, 3);

            ClusterUtils.stopAbrupt(cluster, crashed);
            Set<Set<Integer>> answers = ConcurrentHashMap.newKeySet();
            AtomicBoolean ended = new AtomicBoolean();
            Thread reads = new Thread(() -> {
                while (!ended.get())
                {
                    try
                    {
                        answers.add(keys(cluster.coordinator(3).execute(QUERY, LOCAL_QUORUM)));
                    }
                    catch (Throwable t)
                    {
                        // refused
                    }
                }
            });
            reads.start();
            try
            {
                crashed.startup();
                Awaitility.await().atMost(3, TimeUnit.MINUTES).until(() -> !answers.isEmpty());
                awaitNothingLeft(crashed);
                awaitLocalRows(crashed, 300);
            }
            finally
            {
                ended.set(true);
                reads.join(TimeUnit.MINUTES.toMillis(1));
            }
            assertThat(reads.isAlive()).isFalse();
            assertThat(answers).containsExactly(expected);
            assertThat(keys(cluster.coordinator(3).execute(SORTED, LOCAL_QUORUM))).isEqualTo(expected);
        }
    }

    /**
     * A range that no replica left has indexed fails the queries, and the reason is not that of a range which is
     * searched although it lacks rows.
     */
    private static void assertNotIndexed(Cluster cluster, int coordinator)
    {
        assertThatThrownBy(() -> cluster.coordinator(coordinator).execute(QUERY, LOCAL_QUORUM))
        .satisfies(e -> assertThat(Throwables.getStackTraceAsString(e)).contains("INDEX_NOT_AVAILABLE")
                                                                       .doesNotContain("INDEX_RANGE_INCOMPLETE")
                                                                       .doesNotContain("INDEX_BUILD_IN_PROGRESS"));
    }

    /** Waits until the node has built all that it received. */
    private static void awaitNothingLeft(IInvokableInstance node)
    {
        Awaitility.await().atMost(3, TimeUnit.MINUTES).until(() -> node.callOnInstance(
            () -> index().lifecycle().shards().unbuilt().notIndexed().equals(TokenIntervals.NONE)));
    }

    /** Waits until the node has built all that it received but for its last shard, whose rows it has still to build. */
    private static void awaitLastShardLeft(IInvokableInstance node, long lastBuilt)
    {
        Awaitility.await().atMost(3, TimeUnit.MINUTES).until(() -> node.callOnInstance(() -> {
            TokenIntervals left = index().lifecycle().shards().unbuilt().notIndexed();
            return !left.intervals().isEmpty() && left.intervals().get(0).first() > lastBuilt;
        }));
    }

    /** A node that crashes before the end of a build has every row in its index once it has started again. */
    @Test
    public void testCrashBeforeTheEndOfABuild() throws Throwable
    {
        try (Cluster cluster = cluster(1, 1))
        {
            IInvokableInstance node = cluster.get(1);
            for (int key = 0; key < 300; key++)
                cluster.coordinator(1).execute(insert(key, 1, 10), ONE);
            holdBuilds(node, true);
            node.runOnInstance(() -> index().rebuild());
            awaitBuild(node, true);
            // the stop of the instance waits for the operations that run
            node.nodetoolResult("stop", "INDEX_MAINTENANCE").asserts().success();
            awaitBuild(node, false);
            ClusterUtils.stopAbrupt(cluster, node);
            node.startup();
            awaitLocalRows(node, 300);
        }
    }

    /** The queries that need one replica of each range get every row, and those that need both are refused. */
    private static void assertAnsweredAtOne(Cluster cluster, Set<Integer> expected)
    {
        for (int coordinator = 1; coordinator <= 2; coordinator++)
        {
            int from = coordinator;
            assertThat(keys(cluster.coordinator(from).execute(QUERY, ONE))).as("coordinator %s", from)
                                                                           .isEqualTo(expected);
            Set<Integer> paged = new TreeSet<>();
            cluster.coordinator(from).executeWithPaging(QUERY, ONE, 7)
                   .forEachRemaining(row -> paged.add((Integer) row[0]));
            assertThat(paged).as("coordinator %s", from).isEqualTo(expected);
            assertThatThrownBy(() -> cluster.coordinator(from).execute(QUERY, ALL))
            .satisfies(e -> assertThat(Throwables.getStackTraceAsString(e)).contains("INDEX_NOT_AVAILABLE"));
        }
    }

    private static JsonIndex index()
    {
        return (JsonIndex) Keyspace.open(KEYSPACE).getColumnFamilyStore("docs").indexManager
                                   .getIndexByName("docs_index");
    }

    /** The builds of a node wait while its shards are under pressure. */
    private static void holdBuilds(IInvokableInstance node, boolean hold)
    {
        node.runOnInstance(() -> {
            for (ShardQueue queue : index().lifecycle().shards().queues().queues())
                queue.setPressureFloor(hold ? 100 : 0);
        });
    }

    /**
     * The builds of the last shard of a node wait while it is under pressure.
     *
     * @return the last token of the other shards
     */
    private static long holdLastShard(IInvokableInstance node, boolean hold)
    {
        return node.callOnInstance(() -> {
            for (ShardQueue queue : index().lifecycle().shards().queues().queues())
            {
                if (queue.slice().right.isMinimum())
                {
                    queue.setPressureFloor(hold ? 100 : 0);
                    return queue.slice().left.getLongValue();
                }
            }
            throw new IllegalStateException();
        });
    }

    private static void awaitBuild(IInvokableInstance node, boolean runs)
    {
        Awaitility.await().atMost(3, TimeUnit.MINUTES)
                  .until(() -> node.callOnInstance(() -> !CompactionManager.instance.active.getTableOperations()
                                                                                           .isEmpty()) == runs);
    }

    private static Set<Integer> keys(Object[][] rows)
    {
        Set<Integer> keys = new TreeSet<>();
        for (Object[] row : rows)
            keys.add((Integer) row[0]);
        return keys;
    }

    /** Waits until the index of the node is built and finds that many rows in its own data. */
    private static void awaitLocalRows(IInvokableInstance node, int count)
    {
        Awaitility.await().atMost(3, TimeUnit.MINUTES).until(() -> {
            try
            {
                return node.executeInternal(QUERY).length == count;
            }
            catch (Throwable t)
            {
                assertThat(Throwables.getStackTraceAsString(t)).contains("IndexBuildInProgressException");
                return false;
            }
        });
    }
}
