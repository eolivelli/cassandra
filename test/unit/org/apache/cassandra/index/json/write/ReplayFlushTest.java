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

package org.apache.cassandra.index.json.write;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.awaitility.Awaitility;

import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.WriteOptions;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPointRule;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.lifecycle.LiveShards;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.Future;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The flushes of tables with a JSON index while a write of the commit log replay waits for room in the queue. The
 * writes are applied as the commit log replay applies them.
 */
@RunWith(BMUnitRunner.class)
@BMRule(name = "a batch applied to a shard",
        targetClass = "org.apache.cassandra.index.json.write.ShardQueue",
        targetMethod = "apply",
        targetLocation = FaultPointRule.AT_ENTRY,
        action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" + ReplayFlushTest.APPLY + "\")")
public class ReplayFlushTest extends CQLTester
{
    static final String APPLY = "apply of a batch";

    private static final int QUEUE_SPACE_MIB = 4;
    private static final String DOCUMENT = "{\"a\":\"" + "x".repeat(32 << 10) + "\"}";
    /** More writes than the queue has room for. */
    private static final int WRITES = 2 * (QUEUE_SPACE_MIB << 20) / DOCUMENT.length();

    @Rule
    public FaultRule faults = new FaultRule();

    private StorageCompatibilityMode mode;
    private boolean allowCreate;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization(() -> {
            Config config = DatabaseDescriptor.loadConfig();
            config.json_index.queue_space = new DataStorageSpec.LongBytesBound((long) QUEUE_SPACE_MIB << 20);
            config.json_index.max_indexed_tables = 2;
            return config;
        });
        prePrepareServer();
        prepareServer();
    }

    @Before
    public void allowCreate()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = DatabaseDescriptor.getRawConfig().json_index.allow_create;
        DatabaseDescriptor.getRawConfig().json_index.allow_create = true;
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DatabaseDescriptor.getRawConfig().json_index.allow_create = allowCreate;
    }

    private LiveShards createTableAndIndex(String name) throws Exception
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync("CREATE CUSTOM INDEX " + name + " ON %s (doc) USING 'JsonIndex' " +
                         "WITH OPTIONS = {'max_document_bytes': '65536'}");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(name);
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        return index.lifecycle().shards();
    }

    private static void replay(ColumnFamilyStore table, int key) throws Exception
    {
        Mutation mutation = new RowUpdateBuilder(table.metadata(), 1, key).add("doc", DOCUMENT).build();
        Keyspace.open(KEYSPACE).applyFuture(mutation, WriteOptions.FOR_COMMITLOG_REPLAY, false)
                .get(1, TimeUnit.MINUTES);
    }

    /**
     * A replayed write waits for room, as no indexer thread gets on, while the memtable of its table and that of
     * another table must flush. Both flushes wait for the write, which holds the order of the writes, and all complete
     * once its entry is taken: nothing is dropped, and no shard has a gap.
     */
    @Test
    public void testFlushesWhileAReplayedWriteWaits() throws Throwable
    {
        LiveShards second = createTableAndIndex("second_docs");
        ColumnFamilyStore secondTable = getCurrentColumnFamilyStore();
        LiveShards first = createTableAndIndex("first_docs");
        ColumnFamilyStore firstTable = getCurrentColumnFamilyStore();
        AtomicInteger replayed = new AtomicInteger();
        ExecutorPlus replayer = executorFactory().sequential("Replay");
        try
        {
            Future<?> replay;
            Future<?> firstFlush;
            Future<?> secondFlush;
            try (Fault apply = FaultPoints.stop(APPLY))
            {
                replay(secondTable, 0);
                replay = replayer.submit(() -> {
                    for (int key = 0; key < WRITES; key++)
                    {
                        replay(firstTable, key);
                        replayed.incrementAndGet();
                    }
                    return null;
                });
                Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> QueueSpace.writes().waiting() == 1);
                assertThat(replayed.get()).isBetween(1, WRITES - 1);
                assertThat(IndexerPool.node().isCommitLogReplay()).isTrue();
                assertThat(NodeFlushes.node().isCommitLogReplay()).isTrue();
                firstFlush = firstTable.forceFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
                secondFlush = secondTable.forceFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
                assertThat(firstFlush.isDone()).isFalse();
                assertThat(secondFlush.isDone()).isFalse();
            }
            replay.get(1, TimeUnit.MINUTES);
            firstFlush.get(1, TimeUnit.MINUTES);
            secondFlush.get(1, TimeUnit.MINUTES);
        }
        finally
        {
            replayer.shutdownNow();
        }
        for (LiveShards shards : List.of(first, second))
        {
            for (ShardQueue queue : shards.queues().queues())
                assertThat(queue.barrier().await(1, TimeUnit.MINUTES)).isTrue();
            assertThat(shards.queues().droppedEntries()).isZero();
            assertThat(shards.flushes().gaps()).isZero();
        }
        assertThat(QueueSpace.writes().used()).isZero();
        assertThat(firstTable.getLiveSSTables()).isNotEmpty();
        assertThat(secondTable.getLiveSSTables()).isNotEmpty();
        assertThat(execute("SELECT k FROM %s").size()).isEqualTo(WRITES);

        // the first write that is not replayed tells that the replay has ended
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 0, "{}");
        assertThat(NodeFlushes.node().isCommitLogReplay()).isFalse();
    }
}
