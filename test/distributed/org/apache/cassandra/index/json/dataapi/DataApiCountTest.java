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
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.TypeCodec;
import com.datastax.driver.core.utils.Bytes;
import com.google.common.util.concurrent.Uninterruptibles;
import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.read.SortsInProgress;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code json_index_count} against the rows of the table: each one is counted once, whichever of its replicas answers.
 * There are more nodes than copies, so no node has every row.
 */
public class DataApiCountTest extends DataApiClusterTester
{
    private static final String COUNT = "SELECT json_index_count(doc_json) FROM " + TABLE + " WHERE expr(\"" + INDEX +
                                        "\", ?)";
    private static final String INSERT_ANY = "INSERT INTO " + TABLE + " (key, tx_id, doc_json) VALUES (?, now(), ?)";
    private static final String SCAN = "SELECT key, doc_json FROM " + TABLE;
    private static final int NODES = 4;
    private static final int ROWS = 300;
    private static final int GROUPS = 3;

    private Cluster cluster;
    private List<Client> clients;

    @Before
    public void startCollection() throws Throwable
    {
        // the replicas that miss a write must stay behind
        cluster = startCluster(Cluster.build(NODES).withTokenCount(8),
                               config -> config.set("hinted_handoff_enabled", false)
                                               .set("json_index", Map.of("allow_create", true,
                                                                         "aggregation_timeout", "10s")));
        clients = connect(cluster);
        clients.add(new Client(cluster, NODES));
        createCollection(clients);
        for (int i = 0; i < ROWS; i++)
            write(clients.get(i % NODES), "d" + i, i % GROUPS);
        awaitCounts();
    }

    @After
    public void stopCluster()
    {
        close(clients);
        cluster.close();
    }

    private static void write(Client client, String id, int group)
    {
        // large enough for a build that lasts
        Random random = new Random(id.hashCode());
        byte[] bytes = new byte[random.nextInt(6_000)];
        random.nextBytes(bytes);
        client.execute(INSERT_ANY, client.key(id),
                       document(id, "'group': " + group + ", 'pad': '" + Bytes.toHexString(bytes) + '\''));
    }

    private static long count(Client client, ConsistencyLevel level, String expression)
    {
        return client.session.execute(client.bind(COUNT, expression).setConsistencyLevel(level)).one().getLong(0);
    }

    private static long count(Client client, String expression)
    {
        return count(client, ConsistencyLevel.LOCAL_QUORUM, expression);
    }

    private static String group(int group)
    {
        return filter("{'group': " + group + '}');
    }

    /** @return the number of rows of the group, from a scan of the table; of all of them for -1 */
    private long scanned(int group)
    {
        Client client = clients.get(0);
        long rows = 0;
        for (Row row : client.session.execute(client.bind(SCAN)))
        {
            if (group < 0 || row.getString("doc_json").contains("\"group\": " + group + ','))
                rows++;
        }
        return rows;
    }

    private void assertCounts()
    {
        long all = scanned(-1);
        long first = scanned(0);
        for (Client client : clients)
        {
            for (ConsistencyLevel level : List.of(ConsistencyLevel.ONE, ConsistencyLevel.LOCAL_QUORUM))
            {
                assertThat(count(client, level, "{}")).as("through node %d", client.node).isEqualTo(all);
                assertThat(count(client, level, group(0))).as("through node %d", client.node).isEqualTo(first);
            }
            assertThat(count(client, "{\"max_count\": 7}")).isEqualTo(7);
            assertThat(count(client, "{\"max_count\": 1000}")).isEqualTo(all);
        }
    }

    /** The indexes show the writes some time after they are acknowledged. */
    private void awaitCounts()
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).untilAsserted(this::assertCounts);
    }

    @Test
    public void testNodeDownThenBuilding() throws Throwable
    {
        for (int i = 0; i < ROWS; i += 10)
            assertThat(clients.get(1).delete("d" + i, clients.get(1).version("d" + i))).isTrue();
        awaitCounts();
        assertThat(scanned(-1)).isEqualTo(ROWS - ROWS / 10);

        slowBuilds(cluster.get(3));
        cluster.forEach(node -> node.flush(KEYSPACE));
        clients.remove(2).close();
        ClusterUtils.stopUnchecked(cluster.get(3));
        awaitSeen(cluster, 3, "Down");
        assertCounts();

        // the others count for it until its index is built
        startWithoutJournal(cluster.get(3));
        awaitSeen(cluster, 3, "Up");
        clients.add(2, new Client(cluster, 3));
        assertCounts();
        assertThat(indexStatus(cluster.get(3))).isEqualTo("FULL_REBUILD_STARTED");
        endBuild(cluster.get(3));
        awaitBuilt(clients.get(0), cluster.get(3));
        assertCounts();
        SortsInProgress.assertNone(cluster);
        assertNoErrorLogged(cluster);
    }

    /** What is counted twice, by a slow replica and by the ones that took its place, is added once. */
    @Test
    public void testSlowReplicas()
    {
        // of 10 seconds
        delayAnswers(6000, 6000, 6000);
        assertThat(count(clients.get(0), "{}")).isEqualTo(ROWS);
        cluster.filters().reset();
        // the answers of those that take the place of others come before or after theirs
        for (int[] delays : new int[][]{ { 300, 600, 900 }, { 900, 300, 600 }, { 400, 400, 400 }, { 1500, 100, 100 } })
        {
            delayAnswers(delays);
            assertThat(count(clients.get(0), "{}")).isEqualTo(ROWS);
            cluster.filters().reset();
        }
        SortsInProgress.assertNone(cluster);
        assertNoErrorLogged(cluster);
    }

    /** Of the nodes 2 to 4. */
    private void delayAnswers(int... millis)
    {
        cluster.filters().verbs(Verb.JSON_INDEX_SEARCH_RSP.id).messagesMatching((from, to, message) -> {
            if (from > 1)
                Uninterruptibles.sleepUninterruptibly(millis[from - 2], TimeUnit.MILLISECONDS);
            return false;
        }).drop();
    }

    /** Others count the rows of the ranges that a replica leaves out. */
    @Test
    public void testRangesNotIndexed()
    {
        cluster.forEach(node -> node.flush(KEYSPACE));
        cluster.get(2).runOnInstance(() -> {
            ColumnFamilyStore table = Keyspace.open(KEYSPACE).getColumnFamilyStore("Coll");
            JsonIndex index = (JsonIndex) table.indexManager.getIndexByName(INDEX);
            index.lifecycle().shards().reported().set(TokenIntervals.of(-(1L << 62), 1L << 62), TokenIntervals.NONE);
        });
        assertCounts();
        // the counts did without them
        assertThat(cluster.get(2).callOnInstance(() -> {
            ColumnFamilyStore table = Keyspace.open(KEYSPACE).getColumnFamilyStore("Coll");
            JsonIndex index = (JsonIndex) table.indexManager.getIndexByName(INDEX);
            return index.lifecycle().shards().unindexedRanges();
        })).isEqualTo(1);
        assertNoErrorLogged(cluster);
    }

    /** Its ranges are counted by the others, soon, unless none is left. */
    @Test
    public void testReplicaThatDoesNotAnswer()
    {
        IMessageFilters.Filter lost = cluster.filters().verbs(Verb.JSON_INDEX_SEARCH_REQ.id).to(2).drop();
        long start = System.nanoTime();
        assertThat(count(clients.get(0), "{}")).isEqualTo(ROWS);
        assertThat(System.nanoTime() - start).isLessThan(TimeUnit.SECONDS.toNanos(5));
        lost.off();
        lost = cluster.filters().verbs(Verb.JSON_INDEX_SEARCH_RSP.id).from(2).drop();
        assertThat(count(clients.get(0), "{}")).isEqualTo(ROWS);
        lost.off();

        // no other replica is left for some of the ranges
        lost = cluster.filters().verbs(Verb.JSON_INDEX_SEARCH_REQ.id).to(2, 3, 4).drop();
        assertThatThrownBy(() -> count(clients.get(0), "{}")).hasStackTraceContaining("timeout");
        lost.off();
        SortsInProgress.assertNone(cluster);
        assertThat(count(clients.get(0), "{}")).isEqualTo(ROWS);
        assertNoErrorLogged(cluster);
    }

    /** One index is asked for each range at every level: that of a replica that lacks a row does not count it. */
    @Test
    public void testReplicaThatMissedAWrite()
    {
        cluster.filters().verbs(Verb.MUTATION_REQ.id).to(3).drop().on();
        cluster.filters().verbs(Verb.READ_REPAIR_REQ.id).to(3).drop().on();
        String missed = idOnNodesButTheLast();
        write(clients.get(0), missed, 0);
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> count(clients.get(0), "{}") == ROWS + 1);
        // each of these nodes asks its own index
        assertThat(count(clients.get(2), "{}")).isEqualTo(ROWS);
        assertThat(clients.get(2).version(missed)).isNotNull();
    }

    /** @return the id of a row that the first three nodes replicate */
    private String idOnNodesButTheLast()
    {
        for (int i = 0; ; i++)
        {
            String id = "missed" + i;
            byte[] key = Bytes.getArray(TypeCodec.tuple(clients.get(0).key(id).getType())
                                                 .serialize(clients.get(0).key(id), ProtocolVersion.NEWEST_SUPPORTED));
            if (!cluster.get(NODES).callOnInstance(
                () -> StorageService.instance.getNaturalReplicasForToken(KEYSPACE, ByteBuffer.wrap(key))
                                             .endpoints().contains(FBUtilities.getBroadcastAddressAndPort())))
                return id;
        }
    }
}
