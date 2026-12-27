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
import java.util.Base64;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.TypeCodec;
import com.datastax.driver.core.utils.Bytes;
import com.google.common.util.concurrent.Uninterruptibles;
import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.index.json.read.SortsInProgress;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Sorted finds in pages against a sort in memory, with one replica searched for each row and with as many as
 * {@code LOCAL_QUORUM} reads. There are more nodes than copies: no node has every row.
 */
public class DataApiSortedFindTest extends DataApiClusterTester
{
    private static final String CREATE_SORTED_INDEX = CREATE_INDEX + " WITH OPTIONS = {'sort_paths': 'n', " +
                                                      "'max_document_bytes': '20000'}";
    private static final String INSERT_ANY = "INSERT INTO " + TABLE + " (key, tx_id, doc_json) VALUES (?, now(), ?)";
    private static final String SCAN = "SELECT key, token(key), doc_json FROM " + TABLE;
    private static final int NODES = 4;
    private static final int ROWS = 300;
    private static final int LIMIT = 1000;

    private Cluster cluster;
    private List<Client> clients;

    @Before
    public void startCollection() throws Throwable
    {
        // the replicas that miss a write must stay behind
        cluster = startCluster(Cluster.build(NODES).withTokenCount(8),
                               config -> config.set("hinted_handoff_enabled", false)
                                               .set("range_request_timeout", "10s"));
        clients = connect(cluster);
        clients.add(new Client(cluster, NODES));
        clients.get(0).session.execute(CREATE_TABLE);
        clients.get(0).session.execute(CREATE_SORTED_INDEX);
        clients.forEach(Client::awaitServing);
        Random random = new Random(1);
        for (int i = 0; i < ROWS; i++)
            write(clients.get(i % NODES), "d" + i, random.nextInt(10) == 0 ? null : random.nextInt(60));
    }

    @After
    public void stopCluster()
    {
        close(clients);
        cluster.close();
    }

    private void searchQuorum(boolean isQuorum)
    {
        cluster.stream().filter(node -> !node.isShutdown()).forEach(node -> node.runOnInstance(
            () -> DatabaseDescriptor.getRawConfig().json_index.sort_searches_quorum = isQuorum));
    }

    private static void write(Client client, String id, Integer n)
    {
        // documents of unequal sizes, large enough for a build that lasts
        Random random = new Random(id.hashCode());
        byte[] bytes = new byte[random.nextInt(12_000)];
        random.nextBytes(bytes);
        String pad = Base64.getEncoder().encodeToString(bytes);
        client.execute(INSERT_ANY, client.key(id),
                       document(id, (n == null ? "" : "'n': " + n + ", ") + "'pad': '" + pad + '\''));
    }

    private static String sort(int direction)
    {
        return "{\"sort\": {\"n\": " + direction + "}}";
    }

    /** The sort key of a document as this test writes it, less than all others when it has none. */
    private static int n(Row row)
    {
        String document = row.getString("doc_json");
        int start = document.indexOf("\"n\": ");
        return start < 0 ? -1 : Integer.parseInt(document.substring(start + 5, document.indexOf(',', start)));
    }

    /** The ids of all the rows: by value in either direction, then by token. */
    private static List<String> sorted(Client client, int direction)
    {
        List<Row> rows = client.session.execute(client.bind(SCAN)).all();
        Comparator<Row> byValue = Comparator.comparingInt(DataApiSortedFindTest::n);
        rows.sort((direction > 0 ? byValue : byValue.reversed()).thenComparingLong(row -> row.getLong(1)));
        return ids(rows);
    }

    /** Reads all the pages, each through another node. */
    private List<String> find(int first, int direction, int pageSize)
    {
        List<Row> rows = new ArrayList<>();
        String state = null;
        int page = first;
        do
        {
            Client client = clients.get(page++ % clients.size());
            state = client.page(FIND + " LIMIT " + LIMIT, pageSize, sort(direction), state, rows);
        }
        while (state != null);
        return ids(rows);
    }

    private void assertSortedFinds()
    {
        for (int direction : new int[]{ 1, -1 })
        {
            List<String> expected = sorted(clients.get(0), direction);
            // a page through each node in turn
            assertThat(find(0, direction, 15)).isEqualTo(expected);
            for (Client client : clients)
                assertThat(ids(client.execute(FIND + " LIMIT 25", sort(direction)))).isEqualTo(expected.subList(0, 25));
        }
    }

    /** The indexes show the writes some time after they are acknowledged. */
    private void awaitShown()
    {
        List<String> expected = sorted(clients.get(0), 1);
        for (boolean isQuorum : new boolean[]{ false, true })
        {
            searchQuorum(isQuorum);
            for (int i = 0; i < clients.size(); i++)
            {
                int first = i;
                Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                          .until(() -> find(first, 1, LIMIT).equals(expected));
            }
        }
    }

    private void assertSortedFindsInBothModes()
    {
        for (boolean isQuorum : new boolean[]{ false, true })
        {
            searchQuorum(isQuorum);
            assertSortedFinds();
        }
    }

    @Test
    public void testNodeDownThenBuilding() throws Throwable
    {
        awaitShown();
        assertSortedFindsInBothModes();

        slowBuilds(cluster.get(3));
        cluster.forEach(node -> node.flush(KEYSPACE));
        clients.remove(2).close();
        ClusterUtils.stopUnchecked(cluster.get(3));
        awaitSeen(cluster, 3, "Down");
        assertSortedFindsInBothModes();

        // the others search for it until its index is built
        startWithoutJournal(cluster.get(3));
        awaitSeen(cluster, 3, "Up");
        clients.add(2, new Client(cluster, 3));
        assertSortedFindsInBothModes();
        assertThat(indexStatus(cluster.get(3))).isEqualTo("FULL_REBUILD_STARTED");
        endBuild(cluster.get(3));
        awaitBuilt(clients.get(0), cluster.get(3));
        assertSortedFindsInBothModes();
        assertNoErrorLogged(cluster);
    }

    @Test
    public void testWritesAndDeletesBetweenPages()
    {
        awaitShown();
        int round = 0;
        for (boolean isQuorum : new boolean[]{ false, true })
        {
            searchQuorum(isQuorum);
            for (int direction : new int[]{ 1, -1 })
            {
                awaitShown();
                searchQuorum(isQuorum);
                List<String> before = sorted(clients.get(0), direction);
                Set<String> deleted = new HashSet<>();
                Set<String> added = new HashSet<>();
                List<Row> rows = new ArrayList<>();
                Random random = new Random(round);
                String state = null;
                int page = 0;
                do
                {
                    state = clients.get(page % NODES).page(FIND + " LIMIT " + LIMIT, 20, sort(direction), state, rows);
                    Client writer = clients.get((page + 1) % NODES);
                    int read = before.indexOf(id(rows.get(rows.size() - 1)));
                    // one that was returned, the next one, and one further
                    for (int i : new int[]{ read, read + 1, read + 2 + random.nextInt(40) })
                    {
                        if (i >= 0 && i < before.size() && deleted.add(before.get(i)))
                            assertThat(writer.delete(before.get(i), writer.version(before.get(i)))).isTrue();
                    }
                    String id = "new" + round + '-' + page;
                    write(writer, id, random.nextInt(60));
                    added.add(id);
                    page++;
                }
                while (state != null);

                List<String> found = ids(rows);
                assertThat(found).doesNotHaveDuplicates();
                // the rows read before their deletion are there, those that were not touched are all, in order
                List<String> untouched = new ArrayList<>(before);
                untouched.removeAll(deleted);
                List<String> foundUntouched = new ArrayList<>(found);
                foundUntouched.removeAll(deleted);
                foundUntouched.removeAll(added);
                assertThat(foundUntouched).isEqualTo(untouched);
                for (int i = 20; i < found.size(); i += 20)
                    assertThat(found.get(i)).isNotEqualTo(next(before, found.get(i - 1)));
                round++;
            }
        }
        assertNoErrorLogged(cluster);
    }

    private static String next(List<String> ids, String id)
    {
        int i = ids.indexOf(id);
        return i < 0 || i + 1 == ids.size() ? null : ids.get(i + 1);
    }

    /**
     * A write acknowledged by two nodes. The third one, which does not have it, lacks it in a sort that searches only
     * its own index; a search of two replicas finds it on another one.
     */
    @Test
    public void testReplicaThatMissedAWrite()
    {
        awaitShown();
        cluster.filters().verbs(Verb.MUTATION_REQ.id).to(3).drop().on();
        cluster.filters().verbs(Verb.READ_REPAIR_REQ.id).to(3).drop().on();
        String missed = idOnNodesButTheLast();
        write(clients.get(0), missed, -5);
        searchQuorum(true);
        for (Client client : clients)
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> firstId(client).equals(missed));
        searchQuorum(false);
        assertThat(firstId(clients.get(2))).isNotEqualTo(missed);
        assertThat(firstId(clients.get(0))).isEqualTo(missed);
        assertThat(clients.get(2).version(missed)).isNotNull();
    }

    /** @return the id of a row that the first three nodes replicate: each of them searches its own index for it */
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

    /** Its ranges are searched on the others: soon after they have answered, or as soon as it is known to be down. */
    @Test
    public void testReplicaThatDoesNotAnswer() throws Exception
    {
        awaitShown();
        List<String> expected = sorted(clients.get(0), 1).subList(0, 25);
        IMessageFilters.Filter lost = cluster.filters().verbs(Verb.JSON_INDEX_SEARCH_REQ.id).to(2).drop();
        assertThat(first25()).isEqualTo(expected);
        lost.off();

        searchQuorum(true);
        AtomicInteger late = new AtomicInteger();
        IMessageFilters.Filter slow = cluster.filters().verbs(Verb.JSON_INDEX_SEARCH_RSP.id).from(2)
                                             .messagesMatching((from, to, message) -> {
                                                 late.incrementAndGet();
                                                 Uninterruptibles.sleepUninterruptibly(7, TimeUnit.SECONDS);
                                                 return false;
                                             }).drop();
        assertThat(first25()).isEqualTo(expected);
        assertThat(late.get()).isPositive();
        SortsInProgress.assertNone(cluster);
        slow.off();

        cluster.get(1).runOnInstance(() -> {
            DatabaseDescriptor.setRangeRpcTimeout(120_000);
            DatabaseDescriptor.setNativeTransportTimeout(120, TimeUnit.SECONDS);
        });
        // while so many owe an answer none is replaced as slow
        cluster.filters().verbs(Verb.JSON_INDEX_SEARCH_RSP.id).from(3, 4).messagesMatching((from, to, message) -> {
            Uninterruptibles.sleepUninterruptibly(4, TimeUnit.SECONDS);
            return false;
        }).drop();
        CountDownLatch asked = new CountDownLatch(1);
        cluster.filters().verbs(Verb.JSON_INDEX_SEARCH_REQ.id).to(2).messagesMatching((from, to, message) -> {
            asked.countDown();
            return true;
        }).drop();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try
        {
            Future<List<String>> find = executor.submit(this::first25);
            assertThat(asked.await(1, TimeUnit.MINUTES)).isTrue();
            clients.remove(1).close();
            ClusterUtils.stopUnchecked(cluster.get(2));
            assertThat(find.get(40, TimeUnit.SECONDS)).isEqualTo(expected);
        }
        finally
        {
            executor.shutdown();
        }
        SortsInProgress.assertNone(cluster);
    }

    /** Those asked in their place are as slow: the first ones have the time that they need. */
    @Test
    public void testReplicasThatNeedMostOfTheTime()
    {
        awaitShown();
        searchQuorum(false);
        List<String> expected = sorted(clients.get(0), 1).subList(0, 25);
        IMessageFilters.Filter slow = cluster.filters().verbs(Verb.JSON_INDEX_SEARCH_RSP.id).from(2, 3, 4)
                                             .messagesMatching((from, to, message) -> {
                                                 Uninterruptibles.sleepUninterruptibly(6, TimeUnit.SECONDS);
                                                 return false;
                                             }).drop();
        assertThat(first25()).isEqualTo(expected);
        slow.off();
        SortsInProgress.assertNone(cluster);
    }

    private List<String> first25()
    {
        return ids(clients.get(0).execute(FIND + " LIMIT 25", sort(1)));
    }

    /**
     * Its index has too many documents without a sort key, so it leaves out their ranges, which others search. When all
     * have too many, one searches them and the client is told.
     */
    @Test
    public void testReplicaThatLeavesOutRanges()
    {
        cluster.forEach(node -> node.runOnInstance(
            () -> DatabaseDescriptor.getRawConfig().json_index.skip_validation = true));
        String pad = "x".repeat(20_000);
        for (int i = 0; i < 20; i++)
            clients.get(0).execute(INSERT_ANY, clients.get(0).key("large" + i),
                                   document("large" + i, "'n': " + i + ", 'pad': '" + pad + '\''));
        awaitShown();
        rereadNoRow(cluster.get(2));
        assertSortedFindsInBothModes();
        assertThat(warnings(1)).isEmpty();

        cluster.forEach(DataApiSortedFindTest::rereadNoRow);
        searchQuorum(false);
        List<String> found = find(1, 1, LIMIT);
        assertThat(sorted(clients.get(0), 1)).containsSubsequence(found).hasSizeGreaterThan(found.size());
        assertThat(warnings(1)).hasSize(1).first().asString()
                               .matches("The answer of the JSON index " + INDEX + " can miss up to [0-9]+ rows whose " +
                                        "documents the sort cannot place");
        assertNoErrorLogged(cluster);
    }

    private static void rereadNoRow(IInvokableInstance node)
    {
        node.runOnInstance(() -> DatabaseDescriptor.getRawConfig().json_index.max_recheck_rows = 0);
    }

    private List<String> warnings(int client)
    {
        return clients.get(client).execute(FIND + " LIMIT " + LIMIT, sort(1)).getExecutionInfo().getWarnings();
    }

    /** A search of two replicas waits for the refresh on one that has the write at least. */
    @Test
    public void testReadYourWrites()
    {
        searchQuorum(true);
        String expression = "{\"filter\": {\"n\": {\"$lt\": 0}}, \"sort\": {\"n\": 1}, \"refresh\": \"wait_for\"}";
        List<String> expected = new ArrayList<>();
        for (int i = 1; i <= 40; i++)
        {
            write(clients.get(i % NODES), "own" + i, -i);
            expected.add(0, "own" + i);
            Client reader = clients.get((i / NODES) % NODES);
            assertThat(ids(reader.execute(FIND + " LIMIT 100", expression))).isEqualTo(expected);
        }
        assertNoErrorLogged(cluster);
    }

    private static String firstId(Client client)
    {
        // every document with a value is after the ones without
        String expression = "{\"filter\": {\"n\": {\"$exists\": true}}, \"sort\": {\"n\": 1}}";
        return id(client.session.execute(client.bind(FIND + " LIMIT 1", expression)).one());
    }
}
