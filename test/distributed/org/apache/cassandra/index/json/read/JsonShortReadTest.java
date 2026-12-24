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

package org.apache.cassandra.index.json.read;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.assertj.core.api.SoftAssertions;
import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Reads of the JSON index at a consistency level above one, whose replicas disagree: range reads, and the reads of the
 * partitions whose keys a filter names by {@code _id}.
 */
public class JsonShortReadTest extends TestBaseImpl
{
    private static final int ROWS = 10;

    /**
     * Rows of the coordinator that the other replica shadows with newer deletions make the merged page short. The read
     * returns the rows that are left: on a table without clustering columns, short-read protection never asks for more
     * rows of a partition, which would be a single-partition read with the plan of the range read, refused by the
     * searcher of the index on the coordinator.
     */
    @Test
    public void testRowsShadowedOnOneReplica() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("hinted_handoff_enabled", false)
                                                                       .set("storage_compatibility_mode", "NONE")
                                                                       .set("json_index", Map.of("allow_create", true)))
                                           .start()))
        {
            String table = KEYSPACE + ".docs";
            cluster.schemaChange("CREATE TABLE " + table + " (k int PRIMARY KEY, doc text) WITH read_repair = 'NONE'");
            cluster.schemaChange("CREATE CUSTOM INDEX docs_index ON " + table + " (doc) USING 'JsonIndex'");
            String query = "SELECT k FROM " + table + " WHERE expr(docs_index, '{\"filter\": {\"a\": 1}}')";
            // the index of an empty table is built once its shards are open
            awaitRows(cluster, query, 0);
            for (int k = 0; k < ROWS; k++)
                cluster.coordinator(1).execute("INSERT INTO " + table + " (k, doc) VALUES (?, '{\"a\": 1}')", ALL, k);
            awaitRows(cluster, query, ROWS);

            // the other replica deletes all the rows but the last two that the coordinator returns
            List<Integer> keys = keys(cluster.get(1).executeInternal(query));
            for (int k : keys.subList(0, ROWS - 2))
                cluster.get(2).executeInternal("DELETE FROM " + table + " WHERE k = ?", k);

            assertThat(keys(cluster.coordinator(1).execute(query + " LIMIT 2", ALL)))
            .isEqualTo(keys.subList(ROWS - 2, ROWS));
        }
    }

    /**
     * The partitions that a filter names by {@code _id} are read by key, and the coordinator applies the filter again
     * to the rows that it merges from the replicas, complete: a newer version on one replica that stops matching hides
     * the row, one that starts matching returns it with the current values of the other replicas, and a deletion on
     * one replica hides it, unpaged, with a limit and on pages, at {@code ALL} and at {@code QUORUM}.
     */
    @Test
    public void testKeysOfIdsOnReplicasThatDisagree() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("hinted_handoff_enabled", false)
                                                                       .set("storage_compatibility_mode", "NONE")
                                                                       .set("json_index", Map.of("allow_create", true,
                                                                                                 "fetch_window", 2)))
                                           .start()))
        {
            createDisagreeingReplicas(cluster, "all_docs");
            createDisagreeingReplicas(cluster, "quorum_docs");
            // every case is checked, and every one that fails is reported
            SoftAssertions softly = new SoftAssertions();
            assertKeysOfIds(cluster, "all_docs", ALL, softly);
            // a quorum of nodes 1 and 2, which disagree
            ClusterUtils.stopAbrupt(cluster, cluster.get(3));
            ClusterUtils.awaitRingStatus(cluster.get(1), cluster.get(3), "Down");
            assertKeysOfIds(cluster, "quorum_docs", QUORUM, softly);
            softly.assertAll();
        }
    }

    /**
     * Creates a table of the keys 0 to 5, whose rows all match {@code {"a": 1}} with {@code v = 0} on every replica but
     * node 2 disagrees: key 0 stops matching there, key 1 starts matching there while the other replicas set
     * {@code v = 1} later, and key 2 is deleted there.
     */
    private static void createDisagreeingReplicas(Cluster cluster, String name)
    {
        String table = KEYSPACE + '.' + name;
        cluster.schemaChange("CREATE TABLE " + table + " (k int PRIMARY KEY, doc text, v int) " +
                             "WITH read_repair = 'NONE'");
        cluster.schemaChange("CREATE CUSTOM INDEX " + name + "_index ON " + table + " (doc) USING 'JsonIndex'");
        // the index of an empty table is built once its shards are open
        String filter = "'{\"filter\": {\"a\": 1}}'";
        awaitRows(cluster, "SELECT k FROM " + table + " WHERE expr(" + name + "_index, " + filter + ")", 0);
        String insert = "INSERT INTO " + table + " (k, doc, v) VALUES (?, ?, 0) USING TIMESTAMP 1";
        for (IInvokableInstance node : cluster)
        {
            for (int k = 0; k < 6; k++)
                node.executeInternal(insert, k, k == 1 ? "{\"a\": 2}" : "{\"a\": 1}");
        }
        IInvokableInstance node2 = cluster.get(2);
        node2.executeInternal("UPDATE " + table + " USING TIMESTAMP 2 SET doc = '{\"a\": 2}' WHERE k = 0");
        node2.executeInternal("UPDATE " + table + " USING TIMESTAMP 2 SET doc = '{\"a\": 1}' WHERE k = 1");
        node2.executeInternal("DELETE FROM " + table + " USING TIMESTAMP 2 WHERE k = 2");
        for (IInvokableInstance node : cluster)
        {
            if (node != node2)
                node.executeInternal("UPDATE " + table + " USING TIMESTAMP 3 SET v = 1 WHERE k = 1");
        }
    }

    private static void assertKeysOfIds(Cluster cluster, String name, ConsistencyLevel level, SoftAssertions softly)
    {
        String select = "SELECT k, v FROM " + KEYSPACE + '.' + name + " WHERE expr(" + name + "_index, ";
        String all = select + "'{\"filter\": {\"_id\": {\"$in\": [0, 1, 2, 3, 4, 5]}, \"a\": 1}}')";
        ICoordinator coordinator = cluster.coordinator(1);
        List<List<Integer>> expected = new ArrayList<>(List.of(row(1, 1), row(3, 0), row(4, 0), row(5, 0)));
        expected.sort(Comparator.comparing(row -> token(row.get(0))));
        // the limit ends after the keys that node 2 hides
        assertThat(token(expected.get(2).get(0))).isGreaterThan(token(0)).isGreaterThan(token(2));

        softly.assertThat(keysAndValues(coordinator.execute(select + "'{\"filter\": {\"_id\": 0, \"a\": 1}}')", level)))
              .as(level + ": a newer version that does not match").isEmpty();
        softly.assertThat(keysAndValues(coordinator.execute(select + "'{\"filter\": {\"_id\": 1, \"a\": 1}}')", level)))
              .as(level + ": a newer version that matches").containsExactly(row(1, 1));
        softly.assertThat(keysAndValues(coordinator.execute(all, level))).as(level + ": all the keys")
              .isEqualTo(expected);
        softly.assertThat(keysAndValues(coordinator.execute(all + " LIMIT 3", level))).as(level + ": a limit")
              .isEqualTo(expected.subList(0, 3));
        for (int pageSize = 1; pageSize <= 3; pageSize++)
        {
            List<List<Integer>> paged = new ArrayList<>();
            coordinator.executeWithPaging(all, level, pageSize)
                       .forEachRemaining(row -> paged.add(row((Integer) row[0], (Integer) row[1])));
            softly.assertThat(paged).as(level + ": pages of " + pageSize).isEqualTo(expected);
        }
    }

    private static Token token(int k)
    {
        return Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(k));
    }

    private static List<Integer> row(int k, int v)
    {
        return List.of(k, v);
    }

    private static List<List<Integer>> keysAndValues(Object[][] rows)
    {
        List<List<Integer>> list = new ArrayList<>();
        for (Object[] row : rows)
            list.add(row((Integer) row[0], (Integer) row[1]));
        return list;
    }

    /** Waits until the index of each node finds the rows of the query. */
    private static void awaitRows(Cluster cluster, String query, int rows)
    {
        for (IInvokableInstance node : cluster)
        {
            Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                      .until(() -> node.executeInternal(query).length == rows);
        }
    }

    private static List<Integer> keys(Object[][] rows)
    {
        List<Integer> keys = new ArrayList<>();
        for (Object[] row : rows)
            keys.add((Integer) row[0]);
        return keys;
    }
}
