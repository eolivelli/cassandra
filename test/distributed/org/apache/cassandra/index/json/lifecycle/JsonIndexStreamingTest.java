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

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;

import com.google.common.base.Throwables;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.journal.Checkpoint;
import org.apache.cassandra.index.json.journal.JournalState;
import org.apache.cassandra.index.json.journal.KnownSSTable;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.awaitility.Awaitility;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The JSON index of a node that receives sstables from others: it ends with the documents of the rows that the node
 * holds, as each replica answers for itself.
 */
public class JsonIndexStreamingTest extends TestBaseImpl
{
    private static final String TABLE = KEYSPACE + ".docs";
    /** By a value and by a word of the same rows. */
    private static final List<String> QUERIES =
        List.of("SELECT k FROM " + TABLE + " WHERE expr(docs_index, '{\"filter\": {\"a\": 1}}')",
                "SELECT k FROM " + TABLE + " WHERE expr(docs_index, '{\"filter\": {\"t\": {\"$match\": \"WORD1\"}}}')");
    private static final int ROWS = 400;

    private static Cluster cluster(int nodes, int tokens) throws Exception
    {
        return Cluster.build(nodes)
                      .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(tokens, 1))
                      .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(tokens, "dc0", "rack0"))
                      .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                  .set("hinted_handoff_enabled", false)
                                                  .set("storage_compatibility_mode", "NONE")
                                                  .set("json_index", Map.of("allow_create", true)))
                      .start();
    }

    private static void createTable(Cluster cluster, int replicas)
    {
        cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', " +
                             "'replication_factor': " + replicas + '}');
        cluster.schemaChange("CREATE TABLE " + TABLE + " (k int PRIMARY KEY, doc text, a int) " +
                             "WITH read_repair = 'NONE'");
        cluster.schemaChange("CREATE CUSTOM INDEX docs_index ON " + TABLE + " (doc) USING 'JsonIndex'");
        cluster.schemaChange("CREATE CUSTOM INDEX words ON " + TABLE + " (doc) USING 'JsonIndex' " +
                             "WITH OPTIONS = {'path': 't', 'index_analyzer': 'standard'}");
        // so that the next writes are not left to the build of the index
        for (IInvokableInstance node : cluster)
            awaitIndexedRows(node, Set.of());
    }

    @Test
    public void testFullRepair() throws Throwable
    {
        testRepair("repair", "--full", KEYSPACE, "docs");
    }

    @Test
    public void testIncrementalRepair() throws Throwable
    {
        testRepair("repair", KEYSPACE, "docs");
    }

    /**
     * Rows that one replica lacks, older and newer versions, and deletions of rows that it still has.
     */
    private static void testRepair(String... repair) throws Throwable
    {
        try (Cluster cluster = cluster(2, 2))
        {
            createTable(cluster, 2);
            for (int key = 0; key < ROWS; key++)
                cluster.coordinator(1).execute(insert(key, 1 + key % 2, 10), ALL);
            // only on the first replica
            for (int key = 0; key < ROWS; key += 3)
                cluster.get(1).executeInternal(insert(key, 2 - key % 2, 20));
            for (int key = 1; key < ROWS; key += 5)
                cluster.get(1).executeInternal("DELETE FROM " + TABLE + " USING TIMESTAMP 30 WHERE k = " + key);
            for (int key = ROWS; key < 2 * ROWS; key++)
                cluster.get(1).executeInternal(insert(key, 1 + key % 2, 10));
            // a newer version, only on the second replica
            for (int key = 7; key < ROWS; key += 7)
                cluster.get(2).executeInternal(insert(key, 1, 40));

            cluster.get(1).nodetoolResult(repair).asserts().success();

            Set<Integer> expected = rows(cluster.get(1));
            assertThat(rows(cluster.get(2))).isEqualTo(expected);
            assertThat(expected).hasSizeGreaterThan(ROWS / 2);
            for (IInvokableInstance node : cluster)
            {
                awaitIndexedRows(node, expected);
                awaitJournal(node);
            }
        }
    }

    /**
     * A node that joins, and the nodes that take the ranges of one that leaves; some of the sstables are streamed
     * entire, and others in part.
     */
    @Test
    public void testBootstrapAndDecommission() throws Throwable
    {
        try (Cluster cluster = cluster(2, 3))
        {
            createTable(cluster, 1);
            for (int key = 0; key < ROWS; key++)
                cluster.coordinator(1).execute(insert(key, 1 + key % 2, 10), ALL);
            cluster.forEach(node -> node.flush(KEYSPACE));
            for (int key = 0; key < ROWS; key += 9)
                cluster.coordinator(1).execute(insert(key, 1, 20), ALL);

            IInstanceConfig config = cluster.newInstanceConfig();
            config.set("auto_bootstrap", true);
            IInvokableInstance joined = cluster.bootstrap(config);
            joined.startup(cluster);
            assertThat(rows(joined)).isNotEmpty();
            awaitIndexedRows(joined, rows(joined));
            awaitJournal(joined);

            joined.nodetoolResult("decommission", "--force").asserts().success();
            Set<Integer> all = new TreeSet<>();
            for (int i = 1; i <= 2; i++)
            {
                awaitIndexedRows(cluster.get(i), rows(cluster.get(i)));
                awaitJournal(cluster.get(i));
                all.addAll(rows(cluster.get(i)));
            }
            for (int key = 0; key < ROWS; key++)
                assertThat(all.contains(key)).as("key %s", key).isEqualTo(key % 2 == 0 || key % 9 == 0);
        }
    }

    private static String insert(int key, int value, long timestamp)
    {
        return "INSERT INTO " + TABLE + " (k, doc, a) VALUES (" + key + ", '{\"a\": " + value +
               ", \"t\": \"every word" + value + "\"}', " + value + ") USING TIMESTAMP " + timestamp;
    }

    /** @return the keys of the rows that the node holds with the value 1, without the index */
    private static Set<Integer> rows(IInvokableInstance node)
    {
        Set<Integer> keys = new TreeSet<>();
        for (Object[] row : node.executeInternal("SELECT k, a FROM " + TABLE))
        {
            if ((Integer) row[1] == 1)
                keys.add((Integer) row[0]);
        }
        return keys;
    }

    private static void awaitIndexedRows(IInvokableInstance node, Set<Integer> expected)
    {
        for (String query : QUERIES)
            Awaitility.await().atMost(3, TimeUnit.MINUTES)
                      .untilAsserted(() -> assertThat(indexedRows(node, query)).as(query).isEqualTo(expected));
    }

    /** Waits until the journal of the index knows the sstables of the table, and no others. */
    private static void awaitJournal(IInvokableInstance node)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> node.callOnInstance(() -> {
            ColumnFamilyStore table = ColumnFamilyStore.getIfExists(KEYSPACE, "docs");
            Checkpoint state = ((JsonIndex) table.indexManager.getIndexByName("docs_index"))
                               .lifecycle().shards().journal().journal().read(JournalState::checkpoint);
            Set<String> known = new TreeSet<>();
            for (KnownSSTable sstable : state.known())
                known.add(sstable.id().toString());
            Set<String> live = new TreeSet<>();
            for (SSTableReader sstable : table.getLiveSSTables())
                live.add(sstable.descriptor.id.toString());
            return state.openTransactions().isEmpty() && known.equals(live);
        }));
    }

    /** @return the keys that the index of the node finds in its own data, null while the index is not built */
    private static Set<Integer> indexedRows(IInvokableInstance node, String query)
    {
        Object[][] rows;
        try
        {
            rows = node.executeInternal(query);
        }
        catch (Throwable t)
        {
            assertThat(Throwables.getStackTraceAsString(t)).contains("IndexBuildInProgressException");
            return null;
        }
        Set<Integer> keys = new TreeSet<>();
        for (Object[] row : rows)
            keys.add((Integer) row[0]);
        return keys;
    }
}
