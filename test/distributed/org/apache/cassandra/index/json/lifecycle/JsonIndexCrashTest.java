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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import com.google.common.base.Throwables;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.NodeCrash;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.awaitility.Awaitility;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The JSON index of a node that crashes: after the restart its filters and its sorts have every row of the table, and
 * it has read again only what the crash left it to build.
 */
public class JsonIndexCrashTest extends JsonIndexCrashTester
{
    /**
     * Rows in sstables, and later versions, deletions and rows in the commit log only, of which the shards have
     * committed a part with the flush of another memtable.
     */
    @Test
    public void testProcessCrashWithRowsInTheCommitLog() throws Throwable
    {
        testRowsInTheCommitLog(CrashKind.PROCESS);
    }

    @Test
    public void testMachineCrashWithRowsInTheCommitLog() throws Throwable
    {
        testRowsInTheCommitLog(CrashKind.MACHINE);
    }

    private void testRowsInTheCommitLog(CrashKind kind) throws Throwable
    {
        try (Cluster cluster = start(1, 1))
        {
            IInvokableInstance node = cluster.get(1);
            cluster.schemaChange(CREATE_INDEX);
            awaitBuilt(cluster);
            insert(cluster, 0, ROWS);
            writeKinds(cluster, 1000);
            node.flush(KEYSPACE);
            for (int key = 0; key < ROWS; key += 3)
                write(cluster, key, 1 - key % 2);
            for (int key = 0; key < ROWS; key += 7)
                delete(cluster, key);
            insert(cluster, ROWS, ROWS + 50);
            writeKinds(cluster, 1000 + KINDS / 2);
            // the shards commit documents whose rows are in no sstable, which the restart cannot trust
            refresh(node);
            node.runOnInstance(() -> index().lifecycle().shards().flushes().requestCommits());
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> node.callOnInstance(() -> {
                for (ShardQueue queue : index().lifecycle().shards().queues().queues())
                {
                    if (queue.committedChanges() < queue.appliedChanges())
                        return false;
                }
                return true;
            }));
            for (int key = 1; key < ROWS; key += 11)
                delete(cluster, key);
            writeKinds(cluster, 2000);
            NodeCrash.writeCommitLog(node, true);

            NodeCrash.crash(cluster, node, disk, kind);
            node.startup();
            assertAnswers(cluster);
            assertNoRebuild(node);
            assertThat(rowsRead(node)).isZero();

            // and goes on
            insert(cluster, ROWS + 50, ROWS + 100);
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .untilAsserted(() -> assertThat(keys(sorted(cluster, "n"))).isEqualTo(expected()));
            assertAnswers(cluster);
        }
    }

    /** The build of a new index goes on after the restart, which refuses the queries until its end. */
    @Test
    public void testCrashDuringABuild() throws Throwable
    {
        try (Cluster cluster = start(1, 1))
        {
            IInvokableInstance node = cluster.get(1);
            insert(cluster, 0, ROWS);
            writeKinds(cluster, 1000);
            node.flush(KEYSPACE);
            insert(cluster, ROWS, ROWS + 50);
            writeKinds(cluster, 2000);
            NodeCrash.writeCommitLog(node, true);
            try (Fault build = FaultPoints.stop(BUILD_ROW + 1))
            {
                cluster.schemaChange(CREATE_INDEX);
                build.awaitHit();
                NodeCrash.writeCommitLog(node, true);
                NodeCrash.crash(cluster, node, disk, CrashKind.PROCESS, build);
            }
            node.startup();
            assertAnswers(cluster);
            assertNoRebuild(node);
            assertThat(rowsRead(node)).isBetween(1L, ROWS + 50L + 2 * KINDS);
        }
    }

    /** The rows of the flush come from the commit log. */
    @Test
    public void testCrashAfterAFailedFlush() throws Throwable
    {
        try (Cluster cluster = start(1, 1))
        {
            cluster.setUncaughtExceptionsFilter(t -> Throwables.getStackTraceAsString(t).contains("disk full"));
            IInvokableInstance node = cluster.get(1);
            cluster.schemaChange(CREATE_INDEX);
            awaitBuilt(cluster);
            insert(cluster, 0, ROWS / 2);
            writeKinds(cluster, 1000);
            node.flush(KEYSPACE);
            insert(cluster, ROWS / 2, ROWS);
            writeKinds(cluster, 1000 + KINDS / 2);
            for (int key = 0; key < ROWS; key += 9)
                delete(cluster, key);
            try (Fault flush = FaultPoints.fail(FLUSH + 1, () -> new IllegalStateException("disk full")))
            {
                assertThatThrownBy(() -> node.flush(KEYSPACE)).hasStackTraceContaining("disk full");
            }
            insert(cluster, ROWS, ROWS + 50);
            writeKinds(cluster, 2000);
            NodeCrash.writeCommitLog(node, true);
            NodeCrash.crash(cluster, node, disk, CrashKind.PROCESS);
            node.startup();
            assertAnswers(cluster);
            assertNoRebuild(node);
            assertThat(rowsRead(node)).isZero();
        }
    }

    /**
     * The table has dropped its sstables, and not all the shards are empty yet: the restart takes empty ones, and
     * builds them from the rows that the table then has.
     */
    @Test
    public void testCrashDuringATruncate() throws Throwable
    {
        try (Cluster cluster = start(1, 1))
        {
            IInvokableInstance node = cluster.get(1);
            cluster.schemaChange(CREATE_INDEX);
            awaitBuilt(cluster);
            insert(cluster, 0, ROWS);
            writeKinds(cluster, 1000);
            node.flush(KEYSPACE);
            int shards = node.callOnInstance(() -> index().lifecycle().shards().shards().size());
            try (Fault truncate = FaultPoints.stop(TRUNCATE + 1))
            {
                CompletableFuture<Void> statement =
                    CompletableFuture.runAsync(() -> cluster.coordinator(1).execute("TRUNCATE " + TABLE, ALL));
                truncate.awaitHit();
                NodeCrash.writeCommitLog(node, true);
                NodeCrash.crash(cluster, node, disk, CrashKind.PROCESS, truncate);
                statement.handle((result, failure) -> null).get(2, TimeUnit.MINUTES);
            }
            node.startup();
            // whatever the commit log gives back
            List<Integer> left = keys(node.executeInternal("SELECT k FROM " + TABLE));
            rows.keySet().retainAll(left);
            withoutDocument.retainAll(left);
            assertAnswers(cluster);
            assertThat(rebuilds(node)).isEqualTo(shards);
            assertThat(node.logs().grep("is built again from the table").getResult()).hasSize(shards);
            insert(cluster, 0, ROWS / 3);
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .untilAsserted(() -> assertThat(keys(sorted(cluster, "n"))).isEqualTo(expected()));
            assertAnswers(cluster);
        }
    }
}
