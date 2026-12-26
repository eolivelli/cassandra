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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import org.awaitility.Awaitility;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.exceptions.ReadFailureException;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.utils.ByteBufferUtil;

import static com.datastax.driver.core.ConsistencyLevel.ALL;
import static com.datastax.driver.core.ConsistencyLevel.LOCAL_ONE;
import static com.datastax.driver.core.ConsistencyLevel.LOCAL_QUORUM;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Changes of the nodes of a cluster with three replicas, while clients write and search through the nodes that stay:
 * every write is accepted and ends in the index of each of its replicas, and a search gives a right answer or fails
 * because an index is being built. The same is done with an SAI index, which never refuses.
 */
public abstract class DataApiTopologyTester extends DataApiClusterTester
{
    private static final Logger logger = LoggerFactory.getLogger(DataApiTopologyTester.class);

    /**
     * A node that receives sstables refuses all the searches of its JSON index until they are indexed. When it refuses
     * only the ranges that it has received, set this to false: no search fails while two replicas of its ranges serve.
     */
    static final boolean REFUSES_BY_NODE = true;

    private static final int GROUPS = 50;
    private static final int GROUP_SIZE = 20;
    /** The searches at each level to wait for in a phase. */
    private static final int SEARCHES_OF_A_PHASE = 20;
    private static final String CREATE_SAI = "CREATE CUSTOM INDEX \"" + INDEX + "\" ON " + TABLE + " (doc_json) " +
                                             "USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}";
    private static final String FIND_SAI = "SELECT key, tx_id, doc_json FROM " + TABLE + " WHERE doc_json : ?";

    enum IndexType { JSON, SAI }

    interface Change
    {
        /** Returns when the change has ended for the operator; the indexes may still be built. */
        void run() throws Exception;
    }

    /** A request that was sent, and its end: null when it was right. */
    private static final class Outcome
    {
        final String phase;
        final String request;
        final long start;
        final long end;
        final String failure;

        Outcome(String phase, String request, long start, long end, String failure)
        {
            this.phase = phase;
            this.request = request;
            this.start = start;
            this.end = end;
            this.failure = failure;
        }
    }

    private static WithProperties properties;

    private final Queue<Outcome> outcomes = new ConcurrentLinkedQueue<>();
    private final List<Client> clients = new ArrayList<>();
    private volatile String phase = "before";
    private IndexType type;

    @BeforeClass
    public static void shortenRingDelay()
    {
        properties = new WithProperties().set(CassandraRelevantProperties.RING_DELAY, 5000);
    }

    @AfterClass
    public static void restoreRingDelay()
    {
        properties.close();
    }

    /** @param allNodes how many nodes the cluster will have had */
    static Cluster startCluster(int nodes, int allNodes, TokenSupplier tokens) throws Throwable
    {
        Map<Integer, NetworkTopology.DcAndRack> topology =
            NetworkTopology.singleDcNetworkTopology(allNodes, "datacenter0", "rack0");
        return startCluster(Cluster.build(nodes)
                                   .withTokenCount(8)
                                   .withTokenSupplier(tokens)
                                   .withNodeIdTopology(topology),
                            // a node that receives a quarter of the table indexes it in some seconds
                            config -> config.set("compaction_throughput", "128KiB/s"));
    }

    /**
     * @param staying the nodes that the clients use, the first ones of the cluster
     * @param receiversOf the nodes that have received sstables once the change has ended
     * @param quorumFails whether too few replicas are left for a quorum while the receivers refuse all searches
     * @param oneFails whether no replica is left then
     */
    void test(Cluster cluster, IndexType index, int staying, Change change,
              Function<Cluster, List<IInvokableInstance>> receiversOf,
              boolean quorumFails, boolean oneFails) throws Throwable
    {
        type = index;
        ExecutorService executor = Executors.newFixedThreadPool(4);
        AtomicBoolean stop = new AtomicBoolean();
        try
        {
            for (int node = 1; node <= staying; node++)
                clients.add(new Client(cluster, node));
            clients.get(0).session.execute(CREATE_TABLE);
            clients.get(0).session.execute(type == IndexType.JSON ? CREATE_INDEX : CREATE_SAI);
            awaitServing();
            load(cluster, clients.get(0), GROUPS, GROUP_SIZE, 2400);

            List<Future<?>> work = new ArrayList<>();
            for (int i = 0; i < 4; i++)
            {
                int worker = i;
                work.add(executor.submit(() -> {
                    for (int round = 0; !stop.get(); round++)
                    {
                        if (worker < 2)
                            writeAndFind(worker, round);
                        else
                            findGroup(worker == 2 ? LOCAL_QUORUM : LOCAL_ONE, round);
                    }
                }));
            }
            awaitSearches();
            phase = "change";
            long started = System.nanoTime();
            change.run();
            logger.info("The change ended after {} ms", millis(System.nanoTime() - started));
            phase = "building";
            long changed = System.nanoTime();
            for (IInvokableInstance node : receiversOf.apply(cluster))
            {
                Awaitility.await().atMost(2, TimeUnit.MINUTES).pollInterval(50, TimeUnit.MILLISECONDS)
                          .until(() -> answers(node));
                if (type == IndexType.JSON)
                    clients.forEach(client -> awaitBuilt(client, node));
            }
            logger.info("The indexes were built {} ms after the change", millis(System.nanoTime() - changed));
            phase = "after";
            awaitSearches();
            stop.set(true);
            for (Future<?> worker : work)
                worker.get();

            assertOutcomes(quorumFails, oneFails);
            assertIndexesComplete(cluster);
            assertNoErrorLogged(cluster);
        }
        finally
        {
            stop.set(true);
            executor.shutdown();
            log();
            close(clients);
            clients.clear();
        }
    }

    private void assertOutcomes(boolean quorumFails, boolean oneFails)
    {
        for (Outcome outcome : outcomes)
        {
            if (outcome.failure == null)
                continue;
            String description = outcome.phase + ": " + outcome.request + ": " + outcome.failure;
            assertThat(outcome.request).as(description).startsWith("find");
            assertThat(outcome.phase).as(description).isNotIn("before", "after");
            assertThat(outcome.failure).as(description).startsWith("refused");
            assertThat(type).as(description).isEqualTo(IndexType.JSON);
            assertThat(REFUSES_BY_NODE).as(description).isTrue();
            assertThat(outcome.request.contains("LOCAL_ONE") ? oneFails : quorumFails).as(description).isTrue();
        }
        if (type == IndexType.JSON && REFUSES_BY_NODE)
        {
            assertThat(failures(LOCAL_QUORUM) > 0).as("searches failed at LOCAL_QUORUM").isEqualTo(quorumFails);
            assertThat(failures(LOCAL_ONE) > 0).as("searches failed at LOCAL_ONE").isEqualTo(oneFails);
        }
    }

    private long failures(ConsistencyLevel level)
    {
        return outcomes.stream()
                       .filter(outcome -> outcome.failure != null && outcome.request.endsWith(" " + level))
                       .count();
    }

    /** @return whether the index of the node answers for all that the node holds */
    private boolean answers(IInvokableInstance node)
    {
        try
        {
            node.executeInternal(localSearch());
            return true;
        }
        catch (RuntimeException e)
        {
            return false;
        }
    }

    private String localSearch()
    {
        return type == IndexType.JSON
               ? "SELECT key, tx_id FROM " + TABLE + " WHERE expr(\"" + INDEX + "\", '" + fresh("{}") + "')"
               : "SELECT key, tx_id FROM " + TABLE + " WHERE doc_json : 'document'";
    }

    /** The rows of the table are what each node finds with its own index, and what each client finds at each level. */
    private void assertIndexesComplete(Cluster cluster)
    {
        Set<String> table = new TreeSet<>();
        Client first = clients.get(0);
        String read = "SELECT key, tx_id FROM " + TABLE;
        for (Row row : first.session.execute(first.bind(read).setConsistencyLevel(ALL)))
            table.add(id(row) + ' ' + row.getUUID("tx_id"));
        assertThat(table).hasSizeGreaterThanOrEqualTo(GROUPS * GROUP_SIZE);
        for (Client client : clients)
        {
            for (ConsistencyLevel level : List.of(LOCAL_ONE, LOCAL_QUORUM, ALL))
            {
                List<String> found = new ArrayList<>();
                for (Row row : client.session.execute(statement(client, level, "document", true)))
                    found.add(id(row) + ' ' + row.getUUID("tx_id"));
                assertThat(found).as("through node %s at %s", client.node, level).hasSameSizeAs(table);
                assertThat(new TreeSet<>(found)).as("through node %s at %s", client.node, level).isEqualTo(table);
            }
        }
        for (IInvokableInstance node : cluster)
        {
            if (node.isShutdown())
                continue;
            Set<String> held = keysAndVersions(node.executeInternal("SELECT key, tx_id FROM " + TABLE));
            assertThat(held.size()).as("rows of node %s", node.config().num()).isGreaterThan(table.size() / 2);
            // a node that refuses only the ranges it lacks may answer before its last rows are indexed
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .untilAsserted(() -> assertThat(keysAndVersions(node.executeInternal(localSearch())))
                                           .as("index of node %s", node.config().num()).isEqualTo(held));
        }
    }

    private static Set<String> keysAndVersions(Object[][] rows)
    {
        Set<String> result = new TreeSet<>();
        for (Object[] row : rows)
            assertThat(result.add(ByteBufferUtil.bytesToHex((ByteBuffer) row[0]) + ' ' + row[1])).isTrue();
        return result;
    }

    private void awaitServing()
    {
        for (Client client : clients)
            Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                      .until(() -> client.session.execute(statement(client, ALL, "document", false)) != null);
    }

    private void awaitSearches()
    {
        String current = phase;
        Awaitility.await().atMost(2, TimeUnit.MINUTES)
                  .until(() -> List.of(LOCAL_ONE, LOCAL_QUORUM).stream()
                                   .allMatch(level -> outcomes.stream()
                                                              .filter(o -> o.phase.equals(current)
                                                                           && o.request.equals("find a group at " + level))
                                                              .count() >= SEARCHES_OF_A_PHASE));
    }

    /** @param word a word that the documents to find have */
    private com.datastax.driver.core.Statement statement(Client client, ConsistencyLevel level, String word, boolean fresh)
    {
        String member = word.startsWith("group") ? "tag" : word.equals("document") ? "kind" : "n";
        String filter = "{'" + member + "': '" + word + "'}";
        return (type == IndexType.JSON ? client.bind(FIND, fresh ? fresh(filter) : filter(filter))
                                       : client.bind(FIND_SAI, word)).setConsistencyLevel(level);
    }

    private List<String> find(Client client, ConsistencyLevel level, String word, boolean fresh)
    {
        return ids(client.session.execute(statement(client, level, word, fresh)));
    }

    /** Inserts, updates and deletes a document, each through one node, and finds it through another. */
    private void writeAndFind(int worker, int round)
    {
        String id = "w" + worker + 'x' + round;
        String before = id + 'a';
        String after = id + 'b';
        // some stay, so that rows written during the change are in the indexes at the end
        boolean delete = round % 2 == 0;
        if (!expect(round, "insert", true, client -> client.insert(id, members(before))))
            return;
        expect(round + 1, "find an insert at LOCAL_QUORUM", List.of(id),
               client -> find(client, LOCAL_QUORUM, before, true));
        if (!expect(round + 1, "update", true, client -> client.update(id, members(after), client.version(id))))
            return;
        expect(round + 2, "find an old value at LOCAL_QUORUM", List.of(),
               client -> find(client, LOCAL_QUORUM, before, true));
        expect(round, "find an update at LOCAL_QUORUM", List.of(id), client -> find(client, LOCAL_QUORUM, after, true));
        if (!delete || !expect(round + 2, "delete", true, client -> client.delete(id, client.version(id))))
            return;
        expect(round, "find a delete at LOCAL_QUORUM", List.of(), client -> find(client, LOCAL_QUORUM, after, true));
    }

    private static String members(String value)
    {
        return "'n': '" + value + "', 'kind': 'document'";
    }

    private void findGroup(ConsistencyLevel level, int round)
    {
        expect(round, "find a group at " + level, GROUP_SIZE, client -> {
            List<String> ids = find(client, level, "group" + round % GROUPS, round % 2 == 0);
            return ids.stream().distinct().count() == ids.size() ? ids.size() : -ids.size();
        });
    }

    /** @return whether the request gave the result expected */
    private <T> boolean expect(int node, String what, T expected, Function<Client, T> request)
    {
        Client client = clients.get(node % clients.size());
        String during = phase;
        String failure = null;
        long start = System.nanoTime();
        try
        {
            T result = request.apply(client);
            if (!expected.equals(result))
                failure = "WRONG through node " + client.node + ": " + result;
        }
        catch (ReadFailureException e)
        {
            Set<String> reasons = new TreeSet<>();
            for (int code : e.getFailuresMap().values())
                reasons.add(RequestFailureReason.fromCode(code).name());
            boolean refused = Set.of("INDEX_BUILD_IN_PROGRESS", "INDEX_NOT_AVAILABLE").containsAll(reasons);
            failure = (refused && !reasons.isEmpty() ? "refused " : "failed ") + reasons;
        }
        catch (RuntimeException e)
        {
            failure = "failed: " + e;
        }
        // a request that a phase ended under belongs to neither
        String phases = during.equals(phase) ? during : during + " to " + phase;
        outcomes.add(new Outcome(phases, what, start, System.nanoTime(), failure));
        return failure == null;
    }

    private void log()
    {
        TreeMap<String, List<Outcome>> grouped = new TreeMap<>();
        for (Outcome outcome : outcomes)
        {
            String kind = outcome.request.startsWith("find")
                          ? "finds at " + outcome.request.substring(outcome.request.lastIndexOf(' ') + 1)
                          : "writes";
            grouped.computeIfAbsent(kind + ", " + outcome.phase, k -> new ArrayList<>()).add(outcome);
            grouped.computeIfAbsent(kind + ", in all", k -> new ArrayList<>()).add(outcome);
        }
        grouped.forEach((what, list) -> logger.info("{} {}: {}", type, what, summary(list)));
    }

    private static String summary(Collection<Outcome> list)
    {
        TreeMap<String, Integer> failures = new TreeMap<>();
        long first = Long.MAX_VALUE;
        long last = Long.MIN_VALUE;
        long longest = 0;
        int failed = 0;
        for (Outcome outcome : list)
        {
            longest = Math.max(longest, outcome.end - outcome.start);
            if (outcome.failure == null)
                continue;
            failed++;
            failures.merge(outcome.failure, 1, Integer::sum);
            first = Math.min(first, outcome.start);
            last = Math.max(last, outcome.end);
        }
        return list.size() + " sent, the longest " + millis(longest) + " ms, " + failed + " failed" +
               (failed == 0 ? "" : " in " + millis(last - first) + " ms: " + failures);
    }

    private static long millis(long nanos)
    {
        return TimeUnit.NANOSECONDS.toMillis(nanos);
    }
}
