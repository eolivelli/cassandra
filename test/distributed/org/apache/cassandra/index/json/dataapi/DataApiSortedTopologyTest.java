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

package org.apache.cassandra.index.json.dataapi;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import com.datastax.driver.core.Row;
import com.datastax.driver.core.exceptions.ReadFailureException;
import com.google.common.util.concurrent.Uninterruptibles;
import org.awaitility.Awaitility;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.lifecycle.LiveShards;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Sorted finds while a node joins, leaves or is removed, with one replica searched for each row and with as many as
 * {@code LOCAL_QUORUM} reads: each gives every row that was there before, in order, also while indexes are being built.
 */
public class DataApiSortedTopologyTest extends DataApiTopologyTester
{
    private static final Logger logger = LoggerFactory.getLogger(DataApiSortedTopologyTest.class);

    private static final String CREATE_SORTED_INDEX = CREATE_INDEX + " WITH OPTIONS = {'sort_paths': 'n'}";
    private static final String INSERT_ANY = "INSERT INTO " + TABLE + " (key, tx_id, doc_json) VALUES (?, now(), ?)";
    private static final String SORT = "{\"sort\": {\"n\": 1}, \"refresh\": \"wait_for\"}";
    private static final String ALL_SORTED = FIND + " LIMIT 5000";
    private static final String TOKENS_SORTED = ALL_SORTED.replace("tx_id, doc_json", "token(key)");
    /** Those there before the change. */
    private static final int ROWS = 300;
    private static final String FIRST_SORTED = FIND + " LIMIT " + ROWS;
    /** Of the nodes that the clients use. */
    private static final int STAYING = 3;
    /** To end while a node lacks rows, before the builds go on. */
    private static final int FINDS_DURING_BUILDS = 30;

    private final List<Client> clients = new ArrayList<>();

    @Test
    public void testNodeThatJoins() throws Throwable
    {
        testNodeThatJoins(false);
    }

    @Test
    public void testNodeThatJoinsAtQuorum() throws Throwable
    {
        testNodeThatJoins(true);
    }

    @Test
    public void testNodeThatLeaves() throws Throwable
    {
        testNodeThatLeaves(false);
    }

    @Test
    public void testNodeThatLeavesAtQuorum() throws Throwable
    {
        testNodeThatLeaves(true);
    }

    @Test
    public void testNodeThatIsRemoved() throws Throwable
    {
        testNodeThatIsRemoved(false);
    }

    @Test
    public void testNodeThatIsRemovedAtQuorum() throws Throwable
    {
        testNodeThatIsRemoved(true);
    }

    /** The new node refuses every search until it has indexed the rows that it received. */
    private void testNodeThatJoins(boolean isQuorum) throws Throwable
    {
        try (Cluster cluster = startCluster(STAYING, 4, TokenSupplier.evenlyDistributedTokens(4, 8)))
        {
            start(cluster, isQuorum);
            test(cluster, isQuorum, () -> joinWithoutBuilding(cluster),
                 () -> nodesInRing(cluster) == 4 && !indexStatus(cluster.get(4)).equals("BUILD_SUCCEEDED"),
                 () -> holdBuilds(cluster.get(4), false), () -> {});
        }
    }

    /** The three others each lack the rows that they received, of other ranges, until they have indexed them. */
    private void testNodeThatLeaves(boolean isQuorum) throws Throwable
    {
        try (Cluster cluster = startCluster(4, 4, TokenSupplier.evenlyDistributedTokens(4, 8)))
        {
            start(cluster, isQuorum);
            testNodeThatGoes(cluster, isQuorum,
                             () -> cluster.get(4).nodetoolResult("decommission").asserts().success(),
                             () -> {});
        }
    }

    /**
     * As when it leaves, but the rows come from the others: the node is down. A write through a node that does not know
     * yet of the removal does not reach the new replica, whose table and index then lack the row until a repair. A find
     * that searches one replica of each range can ask that one, so the rows written meanwhile are looked for after a
     * repair. One that searches as many as {@code LOCAL_QUORUM} reads always asks one that acknowledged the write, and
     * finds every row without a repair.
     */
    private void testNodeThatIsRemoved(boolean isQuorum) throws Throwable
    {
        try (Cluster cluster = startCluster(4, 4, TokenSupplier.evenlyDistributedTokens(4, 8)))
        {
            start(cluster, isQuorum);
            String host = cluster.get(4).callOnInstance(() -> StorageService.instance.getLocalHostId().toString());
            ClusterUtils.stopUnchecked(cluster.get(4));
            awaitSeen(cluster, 4, "Down");
            testNodeThatGoes(cluster, isQuorum,
                             () -> cluster.get(1).nodetoolResult("removenode", host).asserts().success(),
                             () -> {
                                 if (!isQuorum)
                                     cluster.get(1).nodetoolResult("repair", "--full", KEYSPACE).asserts().success();
                             });
        }
    }

    private void testNodeThatGoes(Cluster cluster, boolean isQuorum, Change change, Change after) throws Throwable
    {
        List<IInvokableInstance> staying = List.of(cluster.get(1), cluster.get(2), cluster.get(3));
        staying.forEach(node -> holdBuilds(node, true));
        test(cluster, isQuorum, change,
             () -> nodesInRing(cluster) == STAYING
                   && staying.stream().anyMatch(DataApiSortedTopologyTest::lacksRows),
             () -> staying.forEach(node -> holdBuilds(node, false)), after);
    }

    private static int nodesInRing(Cluster cluster)
    {
        return cluster.get(1).callOnInstance(
            () -> StorageService.instance.getTokenMetadata().getAllMembers().size());
    }

    private static boolean lacksRows(IInvokableInstance node)
    {
        return node.callOnInstance(() -> !shards().unbuilt().notIndexed().intervals().isEmpty());
    }

    private static LiveShards shards()
    {
        return ((JsonIndex) Keyspace.open(KEYSPACE).getColumnFamilyStore("Coll").indexManager.getIndexByName(INDEX))
               .lifecycle().shards();
    }

    /** Builds wait while the pressure is as high as this, and writes go on. */
    private static void holdBuilds(IInvokableInstance node, boolean hold)
    {
        node.runOnInstance(() -> {
            Collection<ShardQueue> queues = shards().queues().queues();
            assertThat(queues).isNotEmpty();
            for (ShardQueue queue : queues)
                queue.setPressureFloor(hold ? 50 : 0);
        });
    }

    private static IInvokableInstance add(Cluster cluster)
    {
        return ClusterUtils.addInstance(cluster, "datacenter0", "rack0", config -> config.set("auto_bootstrap", true));
    }

    /**
     * Its builds are held from before it receives rows. A low {@code compaction_throughput} would not slow them down:
     * it does not apply to a node that bootstraps.
     */
    private static void joinWithoutBuilding(Cluster cluster) throws Exception
    {
        IInvokableInstance joining = add(cluster);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try
        {
            // the node has the schema, and waits for the others to know its tokens before it asks for rows
            Future<?> held = executor.submit(() -> {
                Awaitility.await().atMost(2, TimeUnit.MINUTES).ignoreExceptions()
                          .until(() -> !joining.logs().grep("Starting to bootstrap").getResult().isEmpty());
                Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                          .untilAsserted(() -> holdBuilds(joining, true));
            });
            joining.startup();
            held.get();
        }
        finally
        {
            executor.shutdown();
        }
    }

    /** Documents whose order is that of their numbers. */
    private static void write(Client client, int first, int last)
    {
        for (int n = first; n <= last; n++)
            client.execute(INSERT_ANY, client.key("d" + n), document("d" + n, "'n': " + n));
    }

    private static List<String> written(int first, int last)
    {
        List<String> ids = new ArrayList<>();
        for (int n = first; n <= last; n++)
            ids.add("d" + n);
        return ids;
    }

    private void start(Cluster cluster, boolean isQuorum)
    {
        cluster.forEach(node -> node.runOnInstance(
            () -> DatabaseDescriptor.getRawConfig().json_index.sort_searches_quorum = isQuorum));
        for (int node = 1; node <= STAYING; node++)
            clients.add(new Client(cluster, node));
        clients.get(0).session.execute(CREATE_TABLE);
        clients.get(0).session.execute(CREATE_SORTED_INDEX);
        clients.forEach(Client::awaitServing);
        write(clients.get(0), 1, ROWS);
        awaitSorted(written(1, ROWS));
        cluster.forEach(node -> node.flush(KEYSPACE));
    }

    private void awaitSorted(List<String> expected)
    {
        for (Client client : clients)
            Awaitility.await().atMost(2, TimeUnit.MINUTES).ignoreExceptions()
                      .untilAsserted(() -> assertThat(ids(client.execute(ALL_SORTED, SORT))).isEqualTo(expected));
    }

    /**
     * @param change made while the clients write and search
     * @param isBuilding whether a node that has got ranges has not indexed their rows
     * @param build lets it index them
     * @param after done once the clients have stopped, before every row is looked for
     */
    private void test(Cluster cluster, boolean isQuorum, Change change, BooleanSupplier isBuilding, Runnable build,
                      Change after)
    throws Throwable
    {
        ExecutorService executor = Executors.newFixedThreadPool(STAYING + 1);
        AtomicBoolean stop = new AtomicBoolean();
        try
        {
            List<String> before = written(1, ROWS);
            Queue<String> wrong = new ConcurrentLinkedQueue<>();
            Collection<String> refused = new ConcurrentSkipListSet<>();
            AtomicInteger right = new AtomicInteger();
            AtomicInteger last = new AtomicInteger(ROWS);
            List<Future<?>> work = new ArrayList<>();
            for (Client client : clients)
                work.add(executor.submit(() -> {
                    for (int round = 0; !stop.get(); round++)
                    {
                        int n = last.incrementAndGet();
                        write(client, n, n);
                        find(client, round % 2 == 0 ? ROWS : 60, before, right, refused, wrong);
                    }
                }));
            Future<?> changed = executor.submit(() -> {
                change.run();
                return null;
            });
            int counted = right.get();
            int whileBuilding = 0;
            boolean wasBuilding = false;
            long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(4);
            while (whileBuilding < FINDS_DURING_BUILDS && System.nanoTime() < deadline && refused.isEmpty()
                   && wrong.isEmpty())
            {
                if (changed.isDone())
                    changed.get();
                Uninterruptibles.sleepUninterruptibly(50, TimeUnit.MILLISECONDS);
                boolean building = isBuilding.getAsBoolean();
                int now = right.get();
                if (building && wasBuilding)
                    whileBuilding += now - counted;
                counted = now;
                wasBuilding = building;
            }
            logger.info("With several replicas {}: {} finds during the builds; refused: {}, wrong: {}", isQuorum,
                        whileBuilding, refused, wrong);
            assertThat(wrong).isEmpty();
            assertThat(refused).isEmpty();
            assertThat(whileBuilding).isGreaterThanOrEqualTo(FINDS_DURING_BUILDS);
            changed.get(2, TimeUnit.MINUTES);
            build.run();
            Awaitility.await().atMost(2, TimeUnit.MINUTES).until(() -> !isBuilding.getAsBoolean());
            int built = right.get();
            Awaitility.await().atMost(2, TimeUnit.MINUTES).until(() -> right.get() > built + 20);
            stop.set(true);
            for (Future<?> worker : work)
                worker.get();

            assertThat(wrong).isEmpty();
            assertThat(refused).isEmpty();
            after.run();
            List<String> acknowledged = written(1, last.get());
            if (isQuorum)
            {
                // the replicas searched overlap those of each write: the first find has every row
                for (Client client : clients)
                    assertThat(ids(client.execute(ALL_SORTED, SORT))).as("through node %s", client.node)
                                                                     .isEqualTo(acknowledged);
            }
            else
            {
                awaitSorted(acknowledged);
            }
            assertNoErrorLogged(cluster);
        }
        finally
        {
            stop.set(true);
            executor.shutdown();
            close(clients);
        }
    }

    /** Reads the rows in pages; those written meanwhile are after the ones that were there before. */
    private static void find(Client client, int pageSize, List<String> before, AtomicInteger right,
                             Collection<String> refused, Collection<String> wrong)
    {
        List<Row> rows = new ArrayList<>();
        try
        {
            String state = null;
            do
                state = client.page(FIRST_SORTED, pageSize, SORT, state, rows);
            while (state != null);
        }
        catch (ReadFailureException e)
        {
            for (int code : e.getFailuresMap().values())
                refused.add(RequestFailureReason.fromCode(code).name());
            return;
        }
        catch (RuntimeException e)
        {
            wrong.add("Through node " + client.node + ": " + e);
            return;
        }
        List<String> found = ids(rows);
        if (found.equals(before))
        {
            right.incrementAndGet();
            return;
        }
        Set<String> missing = new TreeSet<>(before);
        missing.removeAll(found);
        wrong.add("Through node " + client.node + ", in pages of " + pageSize + ": " + found.size() + " rows, " +
                  "without " + missing);
    }

    /**
     * A coordinator that does not know yet of a node that joined can ask a replica that no longer receives the writes
     * of some ranges, which says so: the rows are found on another one, and a find that needs both fails.
     */
    @Test
    public void testCoordinatorThatDoesNotKnowTheNodeThatJoined() throws Throwable
    {
        try (Cluster cluster = startCluster(STAYING, 4, TokenSupplier.evenlyDistributedTokens(4, 8)))
        {
            // the coordinator has to ask the two others for the ranges between nodes 3 and 1
            cluster.schemaChange("ALTER KEYSPACE " + KEYSPACE + " WITH replication = " +
                                 "{'class': 'NetworkTopologyStrategy', 'datacenter0': 2}");
            start(cluster, false);
            add(cluster).startup();
            clients.forEach(client -> awaitBuilt(client, cluster.get(4)));
            write(clients.get(1), ROWS + 1, 2 * ROWS);
            awaitSorted(written(1, 2 * ROWS));

            IInvokableInstance coordinator = cluster.get(3);
            InetSocketAddress joined = cluster.get(4).config().broadcastAddress();
            coordinator.runOnInstance(
                () -> StorageService.instance.getTokenMetadata()
                                             .removeEndpoint(InetAddressAndPort.getByAddress(joined)));
            // it cannot know that itself no longer has some of its ranges
            assertThat(searchedElsewhere(coordinator, clients.get(2).execute(TOKENS_SORTED, SORT)))
                .isEqualTo(searchedElsewhere(coordinator, clients.get(1).execute(TOKENS_SORTED, SORT)))
                .hasSizeGreaterThan(ROWS / 4);

            // node 2 is asked too: node 4 took its ranges between nodes 3 and 4
            coordinator.runOnInstance(() -> DatabaseDescriptor.getRawConfig().json_index.sort_searches_quorum = true);
            assertThatThrownBy(() -> clients.get(2).execute(ALL_SORTED, SORT))
                .isInstanceOfSatisfying(ReadFailureException.class, e -> assertThat(e.getFailuresMap().values())
                    .containsOnly(RequestFailureReason.INDEX_NOT_AVAILABLE.codeForNativeProtocol()));
        }
        finally
        {
            close(clients);
        }
    }

    /** @return the ids of the rows that the coordinator thinks it does not replicate */
    private static List<String> searchedElsewhere(IInvokableInstance coordinator, Iterable<Row> rows)
    {
        List<String> ids = new ArrayList<>();
        for (Row row : rows)
        {
            long token = row.getLong(1);
            boolean isLocal = coordinator.callOnInstance(
                () -> Keyspace.open(KEYSPACE).getReplicationStrategy().getNaturalReplicasForToken(new LongToken(token))
                              .endpoints().contains(FBUtilities.getBroadcastAddressAndPort()));
            if (!isLocal)
                ids.add(id(row));
        }
        return ids;
    }
}
