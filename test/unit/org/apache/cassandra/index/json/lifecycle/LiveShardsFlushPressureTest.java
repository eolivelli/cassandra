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

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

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
import org.apache.cassandra.config.DurationSpec;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.memtable.AbstractAllocatorMemtable;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPointRule;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.memory.MemtablePool;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The flush of a table with a JSON index under a small memtable space: writes parked for memtable space do not wait
 * for slow commits of the index, and the index does not leave a gap when only the sstable writers are slow.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = { @BMRule(name = "commit of a shard",
                           targetClass = "org.apache.cassandra.index.json.write.ShardQueue",
                           targetMethod = "commit",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFlushPressureTest.COMMIT + "\")"),
                   @BMRule(name = "sstable writer of a flush of the test keyspace",
                           targetClass = "org.apache.cassandra.db.memtable.Flushing$FlushRunnable",
                           targetMethod = "call",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "$0.toFlush.metadata().keyspace.equals(\"" + CQLTester.KEYSPACE + "\")",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFlushPressureTest.WRITER + "\")"),
                   @BMRule(name = "sync of the first copy of a journal",
                           targetClass = "org.apache.cassandra.index.json.journal.JournalCopy",
                           targetMethod = "sync",
                           targetLocation = "AT INVOKE force" + FaultPointRule.COMPILE,
                           condition = "$0.name.equals(\"a\")",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFlushPressureTest.SYNC_FIRST + "\")"),
                   @BMRule(name = "sync of the second copy of a journal",
                           targetClass = "org.apache.cassandra.index.json.journal.JournalCopy",
                           targetMethod = "sync",
                           targetLocation = "AT INVOKE force" + FaultPointRule.COMPILE,
                           condition = "$0.name.equals(\"b\")",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    LiveShardsFlushPressureTest.SYNC_SECOND + "\")") })
public class LiveShardsFlushPressureTest extends CQLTester
{
    static final String COMMIT = "commit of a shard";
    static final String WRITER = "sstable writer";
    static final String SYNC_FIRST = "sync of the first copy";
    static final String SYNC_SECOND = "sync of the second copy";

    private static final int MEMTABLE_SPACE_MIB = 8;
    private static final String DOCUMENT;

    static
    {
        StringBuilder document = new StringBuilder("{\"t\":\"");
        for (int i = 0; i < 16 * 1024; i++)
            document.append('x');
        DOCUMENT = document.append("\"}").toString();
    }

    /** A small memtable space, on and off heap, flushed only when nearly full. */
    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization(() -> {
            Config config = DatabaseDescriptor.loadConfig();
            config.memtable_heap_space = new DataStorageSpec.IntMebibytesBound(MEMTABLE_SPACE_MIB);
            config.memtable_offheap_space = new DataStorageSpec.IntMebibytesBound(MEMTABLE_SPACE_MIB);
            config.memtable_cleanup_threshold = 0.95f;
            return config;
        });
        prePrepareServer();
        prepareServer();
    }

    @Rule
    public FaultRule faults = new FaultRule();

    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private DurationSpec.LongMillisecondsBound flushWaitTimeout;

    private static JsonIndexOptions settings()
    {
        return DatabaseDescriptor.getRawConfig().json_index;
    }

    @Before
    public void setUpSettings()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = settings().allow_create;
        settings().allow_create = true;
        flushWaitTimeout = settings().flush_wait_timeout;
        settings().flush_wait_timeout = new DurationSpec.LongMillisecondsBound("15s");
    }

    @After
    public void restoreSettings()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        settings().allow_create = allowCreate;
        settings().flush_wait_timeout = flushWaitTimeout;
    }

    /** @return the ratio of the memtable space used, of the heap or off it, whichever the allocation type fills */
    private static float memtableSpaceUsed()
    {
        MemtablePool pool = AbstractAllocatorMemtable.MEMORY_POOL;
        return Math.max(pool.onHeap.usedRatio(), pool.offHeap.usedRatio());
    }

    private JsonIndex createJsonIndex() throws Exception
    {
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs");
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        return index;
    }

    /**
     * The commits of the shards stop. The flush of the indexed table, whose memtable takes most of the memtable space,
     * waits for them; writes to a table without an index then park for memtable space, which ends the wait half a
     * second later, as the sstables of the flush are written: the memtable is released and the writes go on, long
     * before the time of the shards runs out. The shard that did not commit has a gap.
     */
    @Test
    public void testParkedWritesDoNotWaitForSlowCommits() throws Throwable
    {
        String other = createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        ColumnFamilyStore indexed = getCurrentColumnFamilyStore();
        JsonIndex index = createJsonIndex();
        int maxKeys = MEMTABLE_SPACE_MIB * 1024 * 1024 / DOCUMENT.length();
        for (int key = 0; memtableSpaceUsed() < 0.6f; key++)
        {
            assertThat(key).isLessThan(maxKeys);
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, DOCUMENT);
        }

        long slowest;
        int changed;
        try (Fault commits = FaultPoints.stop(COMMIT))
        {
            Future<?> flush = indexed.forceFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            commits.awaitHit();
            slowest = writeOther(other, 2 * MEMTABLE_SPACE_MIB * 1024 * 1024);
            flush.get(1, TimeUnit.MINUTES);
            // the commits still wait
            changed = 0;
            for (ShardQueue queue : index.lifecycle().shards().queues().queues())
            {
                assertThat(queue.committedChanges()).isZero();
                if (queue.appliedChanges() > 0)
                    changed++;
            }
        }
        assertThat(slowest).isLessThan(TimeUnit.SECONDS.toNanos(5));
        assertThat(changed).isPositive();
        assertThat(index.lifecycle().shards().flushes().gaps()).isEqualTo(changed);
        assertThat(index.lifecycle().shards().queues().droppedEntries()).isZero();
    }

    /**
     * The second copy of the journal hangs: no write waits for it, as one copy that has synced the record of the flush
     * is enough while writes are parked. The epoch of the flush ends once the copy answers again or is given up.
     */
    @Test
    public void testParkedWritesDoNotWaitForAStuckCopyOfTheJournal() throws Throwable
    {
        testParkedWritesWithASlowJournal(() -> FaultPoints.stop(SYNC_SECOND));
    }

    /**
     * A sync of the journal takes 1.5 seconds, longer than a parked write leaves for the record of a flush.
     */
    @Test
    public void testParkedWritesDoNotWaitForSlowSyncsOfTheJournal() throws Throwable
    {
        testParkedWritesWithASlowJournal(() -> FaultPoints.delay(SYNC_FIRST, 1500));
    }

    private void testParkedWritesWithASlowJournal(Supplier<Fault> journal) throws Throwable
    {
        long epoch;
        String other = createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        ColumnFamilyStore indexed = getCurrentColumnFamilyStore();
        JsonIndex index = createJsonIndex();
        LiveShards shards = index.lifecycle().shards();
        // else a copy would be stuck with a record of the opening, and never start to sync that of the flush
        assertThat(shards.journal().journal().sync(TimeUnit.MINUTES.toNanos(1))).isTrue();
        try (Fault slow = journal.get().mayBeMissed())
        {
            int maxKeys = MEMTABLE_SPACE_MIB * 1024 * 1024 / DOCUMENT.length();
            for (int key = 0; memtableSpaceUsed() < 0.6f; key++)
            {
                assertThat(key).isLessThan(maxKeys);
                execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, DOCUMENT);
            }
            epoch = shards.queues().epochOf(indexed.getCurrentMemtable());
            int hits = slow.hits();
            Future<?> flush = indexed.forceFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            slow.awaitHits(hits + 1);
            long slowest = writeOther(other, 2 * MEMTABLE_SPACE_MIB * 1024 * 1024);
            flush.get(1, TimeUnit.MINUTES);
            assertThat(slowest).isLessThan(TimeUnit.SECONDS.toNanos(5));
            assertThat(index.status().failure()).isNull();
            assertThat(indexed.indexManager.isIndexQueryable(index)).isTrue();
        }
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.queues().epochs().hasEnded(epoch));
        assertThat(shards.flushes().gaps()).isZero();
        assertThat(shards.queues().droppedEntries()).isZero();
        assertThat(index.status().failure()).isNull();
    }

    /** @return the longest time of a write of these bytes in rows of the table without an index */
    private long writeOther(String table, long bytes) throws Throwable
    {
        long slowest = 0;
        for (int key = 0; key * (long) DOCUMENT.length() < bytes; key++)
        {
            long start = nanoTime();
            execute("INSERT INTO " + KEYSPACE + '.' + table + " (k, v) VALUES (?, ?)", key, DOCUMENT);
            slowest = Math.max(slowest, nanoTime() - start);
        }
        return slowest;
    }

    /**
     * The sstable writers are slower than the commits, and the memtable fills faster than it is written, so writes park
     * for memtable space: the flush still waits for the shards, whose commits take longer than writes may stay parked
     * but end before the sstables are written, and leaves no gap. The writers are held until the commits have ended.
     */
    @Test
    public void testSlowWritersLeaveNoGap() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index = createJsonIndex();
        LiveShards shards = index.lifecycle().shards();
        ExecutorPlus writer = executorFactory().sequential("Writes");
        AtomicBoolean stop = new AtomicBoolean();
        try
        {
            Future<?> writes;
            // closed in reverse order: the commits are slow until the writers are released
            try (Fault writers = FaultPoints.stop(WRITER); Fault commits = FaultPoints.delay(COMMIT, 1500))
            {
                long bytes = 3L * MEMTABLE_SPACE_MIB * 1024 * 1024;
                writes = writer.submit(() -> {
                    for (int key = 0; !stop.get() && key * (long) DOCUMENT.length() < bytes; key++)
                        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, DOCUMENT);
                    return null;
                });
                writers.awaitHit();
                Awaitility.await().atMost(1, TimeUnit.MINUTES)
                          .until(AbstractAllocatorMemtable.MEMORY_POOL::hasBlockedWrites);
                commits.awaitHit();
                // the flush task has ended once every shard committed what it applied, as the writes are parked
                Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> allCommitted(shards));
                assertThat(writes.isDone()).isFalse();
                stop.set(true);
            }
            writes.get(1, TimeUnit.MINUTES);
            flush();
        }
        finally
        {
            writer.shutdownNow();
        }
        assertThat(shards.flushes().gaps()).isZero();
        assertThat(shards.queues().droppedEntries()).isZero();
        assertThat(index.status().failure()).isNull();
    }

    private static boolean allCommitted(LiveShards shards)
    {
        for (ShardQueue queue : shards.queues().queues())
        {
            if (queue.pending() > 0 || queue.committedChanges() < queue.appliedChanges())
                return false;
        }
        return true;
    }
}
