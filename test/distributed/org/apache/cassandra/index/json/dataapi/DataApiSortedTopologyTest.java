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
import java.util.Base64;
import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.Random;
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

import org.apache.cassandra.config.DataRateSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Sorted finds while a node joins or leaves, with one replica searched for each row and with as many as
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

    private void testNodeThatJoins(boolean isQuorum) throws Throwable
    {
        try (Cluster cluster = startCluster(STAYING, 4, TokenSupplier.evenlyDistributedTokens(4, 8)))
        {
            test(cluster, isQuorum, () -> join(cluster),
                 () -> nodesInRing(cluster) == 4 && !indexStatus(cluster.get(4)).equals("BUILD_SUCCEEDED"));
        }
    }

    /** The three others each lack the rows that they received, of other ranges, until they have indexed them. */
    private void testNodeThatLeaves(boolean isQuorum) throws Throwable
    {
        try (Cluster cluster = startCluster(4, 4, TokenSupplier.evenlyDistributedTokens(4, 8)))
        {
            int finds = test(cluster, isQuorum, () -> cluster.get(4).nodetoolResult("decommission").asserts().success(),
                             () -> nodesInRing(cluster) == STAYING
                                   && cluster.stream().limit(STAYING).anyMatch(DataApiSortedTopologyTest::lacksRows));
            assertThat(finds).as("finds during the builds").isPositive();
        }
    }

    private static int nodesInRing(Cluster cluster)
    {
        return cluster.get(1).callOnInstance(
            () -> StorageService.instance.getTokenMetadata().getAllMembers().size());
    }

    private static boolean lacksRows(IInvokableInstance node)
    {
        return node.callOnInstance(() -> {
            JsonIndex index = (JsonIndex) Keyspace.open(KEYSPACE).getColumnFamilyStore("Coll").indexManager
                                                  .getIndexByName(INDEX);
            return !index.lifecycle().shards().notIndexed().intervals().isEmpty();
        });
    }

    private static void join(Cluster cluster)
    {
        ClusterUtils.addInstance(cluster, "datacenter0", "rack0", config -> config.set("auto_bootstrap", true)
                                                                                         .set("compaction_throughput",
                                                                                              "256KiB/s"))
                    .startup();
    }

    /** Documents whose order is that of their numbers. */
    private static void write(Client client, int first, int last)
    {
        Random random = new Random(first);
        for (int n = first; n <= last; n++)
        {
            // the builds are slowed down by the bytes on disk
            byte[] pad = new byte[9000];
            random.nextBytes(pad);
            String members = "'n': " + n + ", 'pad': '" + Base64.getEncoder().encodeToString(pad) + '\'';
            client.execute(INSERT_ANY, client.key("d" + n), document("d" + n, members));
        }
    }

    private static List<String> written(int first, int last)
    {
        List<String> ids = new ArrayList<>();
        for (int n = first; n <= last; n++)
            ids.add("d" + n);
        return ids;
    }

    private void start(Cluster cluster)
    {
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
     * @param isBuilding whether a node that has got ranges has not indexed their rows
     * @return how many finds ended meanwhile
     */
    private int test(Cluster cluster, boolean isQuorum, Change change, BooleanSupplier isBuilding) throws Throwable
    {
        ExecutorService executor = Executors.newFixedThreadPool(STAYING + 1);
        AtomicBoolean stop = new AtomicBoolean();
        try
        {
            cluster.forEach(node -> node.runOnInstance(
                () -> DatabaseDescriptor.getRawConfig().json_index.sort_searches_quorum = isQuorum));
            start(cluster);
            cluster.forEach(node -> node.runOnInstance(
                () -> DatabaseDescriptor.getRawConfig().compaction_throughput =
                      new DataRateSpec.LongBytesPerSecondBound("64KiB/s")));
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
            int atStart = right.get();
            int counted = atStart;
            int whileBuilding = 0;
            boolean wasBuilding = false;
            while (!changed.isDone() || wasBuilding)
            {
                Uninterruptibles.sleepUninterruptibly(50, TimeUnit.MILLISECONDS);
                boolean building = isBuilding.getAsBoolean();
                int now = right.get();
                if (building && wasBuilding)
                    whileBuilding += now - counted;
                counted = now;
                wasBuilding = building;
            }
            changed.get();
            logger.info("Finds, with several replicas {}: {} during the change, {} of them during the builds; " +
                        "refused: {}, wrong: {}", isQuorum, counted - atStart, whileBuilding, refused, wrong);
            int built = right.get();
            Awaitility.await().atMost(2, TimeUnit.MINUTES).until(() -> right.get() > built + 20);
            stop.set(true);
            for (Future<?> worker : work)
                worker.get();

            assertThat(wrong).isEmpty();
            assertThat(refused).isEmpty();
            awaitSorted(written(1, last.get()));
            assertNoErrorLogged(cluster);
            return whileBuilding;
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
            start(cluster);
            join(cluster);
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
