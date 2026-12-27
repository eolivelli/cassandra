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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.NodeCrash;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The JSON index of a node that stops during a compaction. The journal has the record of the compaction before its
 * commit, so the restart knows of it whether it has committed or not, and builds nothing. Only a compaction that
 * commits without its record leaves shards to build again.
 */
public class JsonIndexCompactionCrashTest extends JsonIndexCrashTester
{
    @Test
    public void testCrashBeforeTheRecord() throws Throwable
    {
        testCrash(COMPACTION, CrashKind.PROCESS, false);
    }

    @Test
    public void testCrashBetweenTheRecordAndTheCommit() throws Throwable
    {
        testCrash(COMPACTION_RECORDED, CrashKind.MACHINE, false);
    }

    @Test
    public void testCrashAfterTheCommit() throws Throwable
    {
        testCrash(COMPACTION_COMMITTED, CrashKind.PROCESS, true);
    }

    private void testCrash(String point, CrashKind kind, boolean isCommitted) throws Throwable
    {
        try (Cluster cluster = start(1, 1))
        {
            IInvokableInstance node = cluster.get(1);
            List<String> compacted = writeSSTables(cluster);
            try (Fault compaction = FaultPoints.stop(point + 1))
            {
                CompletableFuture<Void> running = compact(node);
                compaction.awaitHit();
                NodeCrash.crash(cluster, node, disk, kind, compaction);
                running.handle((result, failure) -> null).get(2, TimeUnit.MINUTES);
            }
            node.startup();
            // it is one of the parallel ones of a major compaction
            assertThat(sstables(node).containsAll(compacted)).isEqualTo(!isCommitted);
            assertAnswers(cluster);
            assertNoRebuild(node);
            assertThat(rowsRead(node)).isZero();
        }
    }

    /** The disk of the journal is held: the compaction goes on without its record, which the crash loses. */
    @Test
    public void testCrashAfterACommitWithoutRecord() throws Throwable
    {
        try (Cluster cluster = start(1, 1))
        {
            IInvokableInstance node = cluster.get(1);
            List<String> compacted = writeSSTables(cluster);
            try (Fault journal = FaultPoints.stop(JOURNAL + 1);
                 Fault compaction = FaultPoints.stop(COMPACTION_COMMITTED + 1))
            {
                CompletableFuture<Void> running = compact(node);
                compaction.awaitHit();
                NodeCrash.crash(cluster, node, disk, CrashKind.PROCESS, compaction, journal);
                running.handle((result, failure) -> null).get(2, TimeUnit.MINUTES);
            }
            node.startup();
            assertThat(sstables(node).containsAll(compacted)).isFalse();
            assertShardsBuiltAgain(cluster);
        }
    }

    /** The compaction ends after the index has closed, as one that a drain no longer waits for. */
    @Test
    public void testCompactionThatOutlivesTheIndex() throws Throwable
    {
        try (Cluster cluster = start(1, 1))
        {
            IInvokableInstance node = cluster.get(1);
            List<String> compacted = writeSSTables(cluster);
            try (Fault compaction = FaultPoints.stop(COMPACTION + 1);
                 Fault closed = FaultPoints.delay(RECORDS_CLOSED + 1, 0))
            {
                CompletableFuture<Void> running = compact(node);
                compaction.awaitHit();
                CompletableFuture<Void> stop = CompletableFuture.runAsync(() -> ClusterUtils.stopUnchecked(node));
                closed.awaitHit();
                compaction.close();
                running.get(2, TimeUnit.MINUTES);
                stop.get(3, TimeUnit.MINUTES);
            }
            node.startup();
            assertThat(sstables(node).containsAll(compacted)).isFalse();
            assertShardsBuiltAgain(cluster);
        }
    }

    private void assertShardsBuiltAgain(Cluster cluster)
    {
        IInvokableInstance node = cluster.get(1);
        assertAnswers(cluster);
        long shards = node.callOnInstance(() -> (long) index().lifecycle().shards().shards().size());
        assertThat(rebuilds(node)).isBetween(1L, shards);
        assertThat(node.logs().grep("is built again from the table").getResult()).hasSize((int) rebuilds(node));
        assertThat(node.logs().grep("is built again from the whole table").getResult()).isEmpty();
    }

    /** @return the sstables to compact; later changes are in the commit log only */
    private List<String> writeSSTables(Cluster cluster)
    {
        IInvokableInstance node = cluster.get(1);
        cluster.schemaChange(CREATE_INDEX);
        awaitBuilt(cluster);
        node.nodetoolResult("disableautocompaction", KEYSPACE).asserts().success();
        insert(cluster, 0, ROWS);
        writeKinds(cluster, 1000);
        node.flush(KEYSPACE);
        for (int key = 0; key < ROWS; key += 3)
            write(cluster, key, 1 - key % 2);
        for (int key = 0; key < ROWS; key += 7)
            delete(cluster, key);
        writeKinds(cluster, 1000 + KINDS / 2);
        node.flush(KEYSPACE);
        List<String> compacted = sstables(node);
        assertThat(compacted).hasSizeGreaterThan(1);
        for (int key = 1; key < ROWS; key += 11)
            delete(cluster, key);
        writeKinds(cluster, 2000);
        NodeCrash.writeCommitLog(node, true);
        return compacted;
    }

    private static CompletableFuture<Void> compact(IInvokableInstance node)
    {
        return CompletableFuture.runAsync(() -> node.forceCompact(KEYSPACE, "docs"));
    }

    private static List<String> sstables(IInvokableInstance node)
    {
        return node.callOnInstance(() -> {
            List<String> ids = new ArrayList<>();
            for (SSTableReader sstable : Keyspace.open(KEYSPACE).getColumnFamilyStore("docs").getLiveSSTables())
                ids.add(sstable.descriptor.id.toString());
            return ids;
        });
    }
}
