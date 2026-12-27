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
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.awaitility.Awaitility;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.NodeCrash;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Rows that the table no longer has after a crash, and that the last commit of the shards has.
 */
public class JsonIndexLostWritesTest extends JsonIndexCrashTester
{
    private static final int COUNT = 60;

    /** The machine stops with acknowledged writes that neither the commit log nor an sstable has. */
    @Test
    public void testMachineCrashThatLosesWrites() throws Throwable
    {
        try (Cluster cluster = start(1, 1))
        {
            IInvokableInstance node = cluster.get(1);
            cluster.schemaChange(CREATE_INDEX);
            awaitBuilt(cluster);
            insert(cluster, 0, COUNT);
            node.flush(KEYSPACE);
            for (int key = 0; key < COUNT; key += 3)
                write(cluster, key, 1 - key % 2);
            NodeCrash.writeCommitLog(node, true);
            Map<Integer, Integer> durable = new TreeMap<>(rows);

            // those are lost: updates, deletions and new rows
            for (int key = 1; key < COUNT; key += 4)
                write(cluster, key, 1 - durable.get(key));
            for (int key = 2; key < COUNT; key += 5)
                delete(cluster, key);
            insert(cluster, COUNT, COUNT + 20);
            commitShards(node);
            NodeCrash.crash(cluster, node, disk, CrashKind.MACHINE);
            node.startup();
            rows.clear();
            rows.putAll(durable);
            assertThat(node.executeInternal("SELECT k FROM " + TABLE)).hasNumberOfRows(COUNT);
            // the index has the lost writes, or placeholders for them
            assertCount(cluster, 1, expected().size());
            assertCount(cluster, 12345, 0);
            assertAnswers(cluster);
            assertNoRebuild(node);
        }
    }

    /** Rows of an sstable and of the commit log that expire while the node is down. */
    @Test
    public void testRowsThatExpireAcrossTheRestart() throws Throwable
    {
        try (Cluster cluster = start(1, 1))
        {
            IInvokableInstance node = cluster.get(1);
            cluster.schemaChange(CREATE_INDEX);
            awaitBuilt(cluster);
            insert(cluster, 0, COUNT);
            int ttl = 20;
            for (int key = 0; key < COUNT; key += 3)
                write(cluster, key, 1, ttl);
            node.flush(KEYSPACE);
            for (int key = 1; key < COUNT; key += 3)
                write(cluster, key, 1, ttl);
            NodeCrash.writeCommitLog(node, true);
            commitShards(node);
            assertThat(node.executeInternal("SELECT k FROM " + TABLE)).hasNumberOfRows(COUNT);
            NodeCrash.crash(cluster, node, disk, CrashKind.PROCESS);
            node.startup();
            for (int key = 0; key < COUNT; key++)
            {
                if (key % 3 != 2)
                    rows.remove(key);
            }
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> cluster.coordinator(1).execute("SELECT k FROM " + TABLE, ALL).length ==
                                   rows.size());
            assertAnswers(cluster);
            assertNoRebuild(node);
        }
    }

    /**
     * Placeholders of rows that never reached the table, more than a sort may read: the sorts are refused until the
     * node has looked for the rows, as it does after a start, and {@code rebuild_index} does at once.
     */
    @Test
    public void testPlaceholdersOfRowsThatTheTableNeverHad() throws Throwable
    {
        try (Cluster cluster = start(1, 1);
             Fault round = FaultPoints.fail(PLACEHOLDERS_ROUND + 1, () -> new IllegalStateException("broken disk")))
        {
            IInvokableInstance node = cluster.get(1);
            cluster.schemaChange(CREATE_INDEX);
            awaitBuilt(cluster);
            insert(cluster, 0, COUNT);
            node.flush(KEYSPACE);
            NodeCrash.writeCommitLog(node, true);
            Map<Integer, Integer> durable = new TreeMap<>(rows);
            insert(cluster, COUNT, COUNT + 60);
            commitShards(node);
            NodeCrash.crash(cluster, node, disk, CrashKind.MACHINE);
            node.startup();
            rows.clear();
            rows.putAll(durable);
            node.runOnInstance(() -> DatabaseDescriptor.getRawConfig().json_index.max_recheck_rows = 1);
            assertThatThrownBy(() -> sorted(cluster, "n"));
            assertThat(node.logs().grep("more than max_recheck_rows").getResult()).isNotEmpty();

            round.close();
            node.nodetoolResult("rebuild_index", KEYSPACE, "docs", "docs_index").asserts().success();
            assertThat(placeholders(node)).isZero();
            assertThat(keys(sorted(cluster, "n"))).isEqualTo(expected());
            assertAnswers(cluster);

            node.shutdown().get();
            node.startup();
            node.runOnInstance(() -> DatabaseDescriptor.getRawConfig().json_index.max_recheck_rows = 1);
            assertAnswers(cluster);
            assertNoRebuild(node);
        }
    }

    private static void assertCount(Cluster cluster, int value, long expected)
    {
        String query = "SELECT json_index_count(doc) FROM " + TABLE + " WHERE expr(docs_index, '{\"filter\": {\"a\": " +
                       value + "}}')";
        assertThat(awaitAnswer(() -> cluster.coordinator(1).execute(query, ONE))[0][0]).isEqualTo(expected);
    }
}
