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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.awaitility.Awaitility;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DurationSpec;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.document.DocumentBuilder;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPointRule;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.shard.NodeShards;
import org.apache.cassandra.index.json.shard.ShardPaths;
import org.apache.cassandra.index.json.write.QueueSpace;
import org.apache.cassandra.index.json.write.RefreshScheduler;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What fails or waits while the shards of an index open or close: a shard that cannot be created, a drop during the
 * opening, a write that started before the opening, and a batch that still runs when the shards close.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = { @BMRule(name = "creation of the second shard",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.LiveShards",
                           targetMethod = "createShard",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "$3.shard() == 1",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.SECOND_SHARD + "\")"),
                   @BMRule(name = "put of a row of the test keyspace",
                           targetClass = "^org.apache.cassandra.db.memtable.Memtable",
                           isInterface = true,
                           targetMethod = "put",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "$1.metadata().keyspace.equals(\"" + CQLTester.KEYSPACE + "\")",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.PUT + "\")"),
                   @BMRule(name = "wait for the writes without an indexer",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.IndexLifecycle",
                           targetMethod = "awaitWritesWithoutIndexer",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.WRITE_BARRIER + "\")"),
                   @BMRule(name = "a batch applied to a shard",
                           targetClass = "org.apache.cassandra.index.json.write.ShardQueue",
                           targetMethod = "apply",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.APPLY + "\")"),
                   @BMRule(name = "charges of entries given back",
                           targetClass = "org.apache.cassandra.index.json.write.ShardQueue",
                           targetMethod = "uncharge",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "!$1.isEmpty()",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFailureTest.UNCHARGE + "\")") })
public class LiveShardsFailureTest extends CQLTester
{
    static final String SECOND_SHARD = "creation of the second shard";
    static final String PUT = "put of a row";
    static final String WRITE_BARRIER = "wait for the writes without an indexer";
    static final String APPLY = "apply of a batch";
    static final String UNCHARGE = "charges given back";

    @Rule
    public FaultRule faults = new FaultRule();

    private StorageCompatibilityMode mode;
    private boolean allowCreate;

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

    @Test
    public void testFailureToCreateAShard() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        int open = NodeShards.node().openShards();
        long used = QueueSpace.writes().used();
        JsonIndex index;
        try (Fault fault = FaultPoints.fail(SECOND_SHARD, () -> new IOException("broken disk")))
        {
            createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
            index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
            assertThatThrownBy(() -> index.lifecycle().initialization().get(1, TimeUnit.MINUTES))
            .isInstanceOf(ExecutionException.class)
            .hasRootCauseMessage("broken disk");
            assertThat(fault.hits()).isEqualTo(1);
        }
        assertThat(index.status().failure()).isEqualTo("The initialization of the index failed: " +
                                                       "java.io.IOException: broken disk");
        assertThat(IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(), KEYSPACE,
                                                              "docs"))
        .isEqualTo(Index.Status.BUILD_FAILED);

        // nothing is open, and the first shard was closed and deleted
        assertThat(index.lifecycle().shards()).isNull();
        assertThat(index.writes().queues()).isNull();
        assertThat(NodeShards.node().openShards()).isEqualTo(open);
        assertThat(QueueSpace.writes().used()).isEqualTo(used);
        assertThat(RefreshScheduler.node().tables()).doesNotContain(currentTableMetadata().toString());
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        for (Directories.DataDirectory data : Directories.dataDirectories.getDataDirectoriesFor(table.metadata()))
        {
            Path tableDirectory = ShardPaths.tableDirectory(table.getDirectories(), data);
            assertThat(ShardPaths.indexDirectory(tableDirectory, index.lifecycle().view().nonce())).doesNotExist();
        }
        // the writes go on without the index
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
        assertThat(execute("SELECT doc FROM %s WHERE k = 1").size()).isEqualTo(1);

        // an initialization that succeeds opens the shards; the row is not indexed, so the index is building
        index.lifecycle().getInitializationTask().call();
        assertThat(index.lifecycle().shards()).isNotNull();
        assertThat(index.status().failure()).isNull();
        assertThat(index.writes().queues()).isNotNull();
        assertThat(status("docs")).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
    }

    private static Index.Status status(String index)
    {
        return IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(), KEYSPACE, index);
    }

    /**
     * A drop of the index while its shards open waits for the opening, then closes and deletes everything.
     */
    @Test
    public void testDropDuringTheOpening() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        int open = NodeShards.node().openShards();
        JsonIndex index;
        Thread drop;
        AtomicReference<Throwable> dropFailure = new AtomicReference<>();
        try (Fault fault = FaultPoints.stop(SECOND_SHARD))
        {
            createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
            index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
            fault.awaitHit();
            drop = new Thread(() -> {
                try
                {
                    dropIndex("DROP INDEX %s.docs");
                }
                catch (Throwable t)
                {
                    dropFailure.set(t);
                }
            });
            drop.start();
            // the drop waits for the opening to end
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> isClosingShards(drop));
        }
        drop.join(TimeUnit.MINUTES.toMillis(1));
        assertThat(drop.isAlive()).isFalse();
        assertThat(dropFailure.get()).isNull();
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);

        assertThat(index.lifecycle().shards()).isNull();
        assertThat(index.writes().queues()).isNull();
        assertThat(NodeShards.node().openShards()).isEqualTo(open);
        assertThat(QueueSpace.writes().used()).isZero();
        assertThat(RefreshScheduler.node().tables()).doesNotContain(currentTableMetadata().toString());
        assertNoFiles(index);
    }

    /** @return whether the thread waits to close shards */
    private static boolean isClosingShards(Thread thread)
    {
        if (thread.getState() != Thread.State.BLOCKED)
            return false;
        for (StackTraceElement frame : thread.getStackTrace())
        {
            if (frame.getClassName().equals(IndexLifecycle.class.getName())
                && frame.getMethodName().equals("closeShards"))
                return true;
        }
        return false;
    }

    private void assertNoFiles(JsonIndex index)
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        for (Directories.DataDirectory data : Directories.dataDirectories.getDataDirectoriesFor(table.metadata()))
        {
            Path tableDirectory = ShardPaths.tableDirectory(table.getDirectories(), data);
            assertThat(ShardPaths.indexDirectory(tableDirectory, index.lifecycle().view().nonce())).doesNotExist();
        }
    }

    /**
     * A write that took no indexer before the shards opened, and puts its row while they open, is waited for: the
     * index then finds the row in the memtable and stays building, so it never claims a row that it misses.
     */
    @Test
    public void testWriteRacingTheOpening() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        AtomicReference<Throwable> writeFailure = new AtomicReference<>();
        Thread write;
        JsonIndex index;
        try (Fault put = FaultPoints.stop(PUT); Fault barrier = FaultPoints.delay(WRITE_BARRIER, 0))
        {
            write = new Thread(() -> {
                try
                {
                    execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
                }
                catch (Throwable t)
                {
                    writeFailure.set(t);
                }
            });
            write.start();
            // the write holds no indexer, as the table has no index yet, and has not put its row
            put.awaitHit();
            createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
            index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
            // the shards are open, and the opening waits for the writes that started before
            barrier.awaitHit();
            assertThat(index.lifecycle().initialization().isDone()).isFalse();
        }
        write.join(TimeUnit.MINUTES.toMillis(1));
        assertThat(writeFailure.get()).isNull();
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);

        assertThat(status("docs")).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
        assertThat(getCurrentColumnFamilyStore().indexManager.isIndexQueryable(index)).isFalse();
        assertThat(execute("SELECT doc FROM %s WHERE k = 1").size()).isEqualTo(1);
        // the row is not in the shards
        for (ShardQueue queue : index.lifecycle().shards().queues().queues())
            assertThat(queue.barrier().await(1, TimeUnit.MINUTES)).isTrue();
        long due = nanoTime() + TimeUnit.MILLISECONDS.toNanos(DatabaseDescriptor.getRawConfig().json_index
                                                                                .refresh_interval_ms);
        RefreshScheduler.node().tick(due).get(1, TimeUnit.MINUTES);
        ByteBuffer partitionKey = Int32Type.instance.decompose(1);
        long token = DatabaseDescriptor.getPartitioner().getToken(partitionKey).getLongValue();
        DocumentKey key = DocumentBuilder.key(partitionKey, token);
        for (IndexShard shard : index.lifecycle().shards().shards())
        {
            try (ShardReader reader = shard.engine().acquireReader())
            {
                assertThat(reader.lookup(key)).isNull();
            }
        }
    }

    /**
     * The indexer threads are held: a flush stops waiting for the shards when its time runs out, and completes; the
     * shards that hold writes of its memtable get a gap, which drops them, and the index fails with a reason that says
     * a flush could not wait for it.
     */
    @Test
    public void testFlushThatCannotWaitFailsTheIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        LiveShards shards = index.lifecycle().shards();
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        DurationSpec.LongMillisecondsBound timeout = settings.flush_wait_timeout;
        try (Fault apply = FaultPoints.stop(APPLY))
        {
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 0, "{\"a\":0}");
            apply.awaitHit();
            for (int key = 1; key <= 100; key++)
                execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, "{\"a\":" + key + '}');
            // below the least value of the setting, to keep the test short: the shards get a second
            settings.flush_wait_timeout = new DurationSpec.LongMillisecondsBound("6s");
            flush();
            assertThat(shards.flushes().gaps()).isPositive();
            assertThat(shards.queues().droppedByGaps()).isPositive();
        }
        finally
        {
            settings.flush_wait_timeout = timeout;
        }
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> index.status().failure() != null);
        assertThat(index.status().failure()).contains("writes of the table were dropped without being indexed")
                                            .contains("because a flush of the table could not wait for the index");
    }

    /**
     * A batch that still runs when the shards close after their time is failed first; the shards are closed and their
     * files deleted all the same.
     */
    @Test
    public void testCloseAfterItsTime() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        LiveShards shards = index.lifecycle().shards();
        int open = NodeShards.node().openShards() - shards.shards().size();
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        DurationSpec.LongMillisecondsBound timeout = settings.flush_wait_timeout;
        ShardQueue applying = null;
        try (Fault apply = FaultPoints.stop(APPLY))
        {
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
            apply.awaitHit();
            for (ShardQueue queue : shards.queues().queues())
            {
                if (queue.barrier().await(0, TimeUnit.NANOSECONDS))
                    continue;
                applying = queue;
            }
            assertThat(applying).isNotNull();
            // below the least value of the setting, to keep the test short
            settings.flush_wait_timeout = new DurationSpec.LongMillisecondsBound("10ms");
            dropIndex("DROP INDEX %s.docs");
            assertThat(applying.hasFailed()).isTrue();
        }
        finally
        {
            settings.flush_wait_timeout = timeout;
        }
        // the batch ends on the closed shard
        assertThat(applying.barrier().await(1, TimeUnit.MINUTES)).isTrue();
        assertThat(index.lifecycle().shards()).isNull();
        assertThat(NodeShards.node().openShards()).isEqualTo(open);
        assertThat(QueueSpace.writes().used()).isZero();
        for (IndexShard shard : shards.shards())
            assertThatThrownBy(() -> shard.engine().acquireReader()).isInstanceOf(IllegalStateException.class);
        assertNoFiles(index);
    }

    /**
     * The barrier of a queue passes only once the entries applied before it are given back to their space: an unload
     * that starts while a thread gives back the charges of its batch returns with nothing held.
     */
    @Test
    public void testBarrierPassesOnceTheChargesAreGivenBack() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        LiveShards shards = index.lifecycle().shards();
        assertThat(QueueSpace.writes().used()).isZero();
        AtomicReference<Throwable> unloadFailure = new AtomicReference<>();
        Thread unload = new Thread(() -> {
            try
            {
                index.getUnloadTask().call();
            }
            catch (Throwable t)
            {
                unloadFailure.set(t);
            }
        });
        ShardQueue.Barrier barrier = null;
        try (Fault uncharge = FaultPoints.stop(UNCHARGE))
        {
            try (Fault apply = FaultPoints.stop(APPLY))
            {
                execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
                apply.awaitHit();
                for (ShardQueue queue : shards.queues().queues())
                {
                    ShardQueue.Barrier waiting = queue.barrier();
                    if (!waiting.await(0, TimeUnit.NANOSECONDS))
                        barrier = waiting;
                }
                assertThat(barrier).isNotNull();
            }
            // the batch is applied, and its thread gives back the charge of its entry
            uncharge.awaitHit();
            assertThat(QueueSpace.writes().used()).isPositive();
            assertThat(barrier.await(0, TimeUnit.NANOSECONDS)).isFalse();
            unload.start();
        }
        unload.join();
        assertThat(unloadFailure.get()).isNull();
        assertThat(barrier.await(0, TimeUnit.NANOSECONDS)).isTrue();
        assertThat(QueueSpace.writes().used()).isZero();
        assertThat(index.lifecycle().shards()).isNull();
    }
}
