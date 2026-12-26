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

import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;

import com.google.common.base.Throwables;
import org.junit.Test;

import org.awaitility.Awaitility;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.config.CassandraRelevantProperties.SUPERUSER_SETUP_DELAY_MS;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The JSON index of a node that stops and starts again: it answers with every row of the table, those that were in
 * sstables and those that only the commit log had, and refuses the queries until then.
 */
public class JsonIndexRestartTest extends TestBaseImpl
{
    private static final String TABLE = KEYSPACE + ".docs";
    private static final String QUERY = "SELECT k FROM " + TABLE +
                                        " WHERE expr(docs_index, '{\"filter\": {\"a\": 1}}')";

    @Test
    public void testRestarts() throws Throwable
    {
        // the default role is created at each start, not 10 seconds later, when the node may stop: a write to the
        // closed commit log would hold the stop
        try (WithProperties properties = new WithProperties().set(SUPERUSER_SETUP_DELAY_MS, 0);
             Cluster cluster = init(Cluster.build(1)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("storage_compatibility_mode", "NONE")
                                                                       .set("json_index", Map.of("allow_create", true)))
                                           .start()))
        {
            cluster.schemaChange("CREATE TABLE " + TABLE + " (k int PRIMARY KEY, doc text)");
            cluster.schemaChange("CREATE CUSTOM INDEX docs_index ON " + TABLE + " (doc) USING 'JsonIndex'");
            awaitRows(cluster, Set.of());
            Set<Integer> expected = new TreeSet<>();
            write(cluster, 0, expected);

            IInvokableInstance node = cluster.get(1);
            // it flushes the tables
            ClusterUtils.stopUnchecked(node);
            node.startup();
            assertThat(firstAnswer(cluster)).isEqualTo(expected);
            write(cluster, 1000, expected);

            ClusterUtils.stopAbrupt(cluster, node);
            node.startup();
            assertThat(firstAnswer(cluster)).isEqualTo(expected);

            // the index goes on with the writes after the restart
            write(cluster, 2000, expected);
            awaitRows(cluster, expected);
        }
    }

    /**
     * Writes rows from a key on, some of them in an sstable and others only in the commit log: inserts, updates that
     * stop or start to match, and deletions of rows written here and before.
     *
     * @param expected the keys that match, which this changes
     */
    private static void write(Cluster cluster, int first, Set<Integer> expected)
    {
        for (int key = first; key < first + 200; key++)
            insert(cluster, key, key % 2 == 0 ? 1 : 2, expected);
        for (int key : first == 0 ? new int[]{ 4, 6 } : new int[]{ 4, 6, first - 1000 + 10, first - 1000 + 60 })
            delete(cluster, key, expected);
        cluster.get(1).flush(KEYSPACE);
        for (int key = first + 50; key < first + 300; key++)
            insert(cluster, key, key % 3 == 0 ? 1 : 2, expected);
        for (int key = first + 20; key < first + 220; key += 10)
            delete(cluster, key, expected);
    }

    private static void insert(Cluster cluster, int key, int value, Set<Integer> expected)
    {
        cluster.coordinator(1).execute("INSERT INTO " + TABLE + " (k, doc) VALUES (?, ?)", ONE, key,
                                       "{\"a\": " + value + '}');
        if (value == 1)
            expected.add(key);
        else
            expected.remove(key);
    }

    private static void delete(Cluster cluster, int key, Set<Integer> expected)
    {
        cluster.coordinator(1).execute("DELETE FROM " + TABLE + " WHERE k = ?", ONE, key);
        expected.remove(key);
    }

    /** Waits until the last writes are visible. */
    private static void awaitRows(Cluster cluster, Set<Integer> expected)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> firstAnswer(cluster).equals(expected));
    }

    /** @return the first answer that is not the refusal of an index that is not built */
    private static Set<Integer> firstAnswer(Cluster cluster)
    {
        return Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> {
            Object[][] rows;
            try
            {
                rows = cluster.coordinator(1).execute(QUERY, ONE);
            }
            catch (Throwable t)
            {
                assertThat(Throwables.getStackTraceAsString(t)).containsAnyOf("INDEX_BUILD_IN_PROGRESS",
                                                                              "IndexBuildInProgressException");
                return null;
            }
            Set<Integer> keys = new TreeSet<>();
            for (Object[] row : rows)
                keys.add((Integer) row[0]);
            return keys;
        }, Objects::nonNull);
    }
}
