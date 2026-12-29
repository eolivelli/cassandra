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
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.awaitility.Awaitility;
import org.awaitility.core.ConditionTimeoutException;

import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DurationSpec;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPointRule;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.journal.Checkpoint;
import org.apache.cassandra.index.json.journal.CheckpointEntry;
import org.apache.cassandra.index.json.journal.Journal;
import org.apache.cassandra.index.json.journal.JournalRecord;
import org.apache.cassandra.index.json.journal.JournalState;
import org.apache.cassandra.index.json.journal.KnownSSTable;
import org.apache.cassandra.index.json.journal.PendingEntry;
import org.apache.cassandra.index.json.journal.ReplacingEntry;
import org.apache.cassandra.index.json.write.IndexerPool;
import org.apache.cassandra.index.json.write.MemtableEpochs;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.index.json.write.TableQueuesAccess;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.JVMKiller;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.KillerForTests;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * What the journal of an index records of the flushes, truncates and epochs of its table, and what becomes of a flush
 * and of the index when the journal does not answer.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = { @BMRule(name = "a file of a journal",
                           targetClass = "org.apache.cassandra.index.json.journal.JournalCopy",
                           targetMethod = "writeFile",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    FlushRecordsTest.WRITE_JOURNAL + "\")"),
                   @BMRule(name = "a sync of a journal",
                           targetClass = "org.apache.cassandra.index.json.journal.JournalCopy",
                           targetMethod = "sync",
                           targetLocation = "AT INVOKE force" + FaultPointRule.COMPILE,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    FlushRecordsTest.SYNC_JOURNAL + "\")"),
                   @BMRule(name = "record of a flush by its hook",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.FlushRecords",
                           targetMethod = "recordAndWait",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    FlushRecordsTest.RECORD + "\")"),
                   @BMRule(name = "a change of the state of a journal",
                           targetClass = "org.apache.cassandra.index.json.journal.JournalState",
                           targetMethod = "apply",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    FlushRecordsTest.APPLY + "\")"),
                   @BMRule(name = "the documents of a shard deleted by a truncate",
                           targetClass = "org.apache.cassandra.index.json.write.ShardQueue",
                           targetMethod = "truncate",
                           targetLocation = "AT INVOKE deleteAll" + FaultPointRule.COMPILE,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    FlushRecordsTest.DELETE_ALL + "\")"),
                   @BMRule(name = "a batch applied to one of the shards",
                           targetClass = "org.apache.cassandra.index.json.write.ShardQueue",
                           targetMethod = "apply",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "$0 == org.apache.cassandra.index.json.lifecycle.FlushRecordsTest.held",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    FlushRecordsTest.APPLY_BATCH + "\")"),
                   @BMRule(name = "no directory stalls while a test holds a batch",
                           targetClass = "org.apache.cassandra.index.json.write.IndexerPool",
                           targetMethod = "detectStalls",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "return"),
                   @BMRule(name = "the record that sstables are built, by the periodic check",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.SSTableRecords",
                           targetMethod = "built",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "Thread.currentThread().getName().startsWith(\"OptionalTasks\")",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    FlushRecordsTest.BUILT + "\")"),
                   @BMRule(name = "a failure handed to the inspector by the hook or by a thread of the journal",
                           targetClass = "org.apache.cassandra.utils.JVMStabilityInspector",
                           targetMethod = "inspectThrowable(java.lang.Throwable, java.util.function.Consumer, boolean)",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "callerMatches(\"org.apache.cassandra.index.json.*\", true, true, 0, 60)",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    FlushRecordsTest.INSPECT + "\")") })
public class FlushRecordsTest extends CQLTester
{
    static final String WRITE_JOURNAL = "file of a journal";
    static final String SYNC_JOURNAL = "sync of a journal";
    static final String RECORD = "record of a flush";
    static final String APPLY = "change of the state of a journal";
    static final String DELETE_ALL = "deletion of every document";
    static final String INSPECT = "failure handed to the inspector";
    static final String APPLY_BATCH = "apply of a batch";
    static final String BUILT = "record that sstables are built";

    /** The shard whose batches {@link #APPLY_BATCH} is for. */
    public static volatile ShardQueue held;

    @Rule
    public FaultRule faults = new FaultRule();

    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private DurationSpec.LongMillisecondsBound flushWaitTimeout;
    private KillerForTests killer;
    private JVMKiller originalKiller;

    @Before
    public void allowCreate()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = DatabaseDescriptor.getRawConfig().json_index.allow_create;
        DatabaseDescriptor.getRawConfig().json_index.allow_create = true;
        // what a flush waits for a journal that does not answer
        flushWaitTimeout = DatabaseDescriptor.getRawConfig().json_index.flush_wait_timeout;
        DatabaseDescriptor.getRawConfig().json_index.flush_wait_timeout =
            new DurationSpec.LongMillisecondsBound("10s");
        killer = new KillerForTests();
        originalKiller = JVMStabilityInspector.replaceKiller(killer);
    }

    @After
    public void restore()
    {
        held = null;
        JVMStabilityInspector.replaceKiller(originalKiller);
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DatabaseDescriptor.getRawConfig().json_index.allow_create = allowCreate;
        DatabaseDescriptor.getRawConfig().json_index.flush_wait_timeout = flushWaitTimeout;
    }

    private JsonIndex createJsonIndex() throws Exception
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        String name = "docs_" + currentTable();
        createIndexAsync("CREATE CUSTOM INDEX " + name + " ON %s (doc) USING 'JsonIndex'");
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(name);
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        return index;
    }

    private static LiveShards live(JsonIndex index)
    {
        return index.lifecycle().shards();
    }

    private static Checkpoint state(LiveShards shards)
    {
        return shards.journal().journal().read(JournalState::checkpoint);
    }

    private static MemtableEpochs epochs(LiveShards shards)
    {
        return shards.queues().epochs();
    }

    private long currentEpoch(LiveShards shards)
    {
        return shards.queues().epochOf(getCurrentColumnFamilyStore().getCurrentMemtable());
    }

    private void insert(int from, int to) throws Throwable
    {
        for (int key = from; key < to; key++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, "{\"a\":" + key + '}');
    }

    private static void awaitEnd(LiveShards shards, long epoch)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> epochs(shards).hasEnded(epoch));
        assertThat(state(shards).lowWaterMark()).isGreaterThanOrEqualTo(epoch);
        assertThat(state(shards).openTransactions()).isEmpty();
    }

    private static Set<String> known(LiveShards shards)
    {
        Set<String> ids = new TreeSet<>();
        for (KnownSSTable sstable : state(shards).known())
            ids.add(sstable.id().toString());
        return ids;
    }

    private Set<String> liveSSTables()
    {
        Set<String> ids = new TreeSet<>();
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
            ids.add(sstable.descriptor.id.toString());
        return ids;
    }

    /** @return the sstables pending for a gap */
    private static Set<String> gapSources(LiveShards shards)
    {
        Set<String> sources = new TreeSet<>();
        for (CheckpointEntry pending : state(shards).pending())
        {
            PendingEntry entry = pending.entry();
            SSTableId source = entry.source();
            if (source == null)
                continue;
            assertThat(entry.cause().known()).isEqualTo(PendingEntry.Cause.GAP);
            assertThat(entry.report().known()).isEqualTo(PendingEntry.Report.NOT_INDEXED);
            sources.add(source.toString());
        }
        return sources;
    }

    /**
     * A flush makes its sstables known, and the end of its epoch moves the low-water mark. Its shards have no gap.
     */
    @Test
    public void testFlushEndsItsEpoch() throws Throwable
    {
        LiveShards shards = live(createJsonIndex());
        assertThat(state(shards).lowWaterMark()).isEqualTo(MemtableEpochs.lastBefore(1));
        for (int flush = 0; flush < 3; flush++)
        {
            insert(flush * 10, flush * 10 + 10);
            long epoch = currentEpoch(shards);
            assertThat(epochs(shards).hasEnded(epoch)).isFalse();
            flush();
            awaitEnd(shards, epoch);
            assertThat(state(shards).endedEpochs()).isEmpty();
            assertThat(known(shards)).isEqualTo(liveSSTables());
        }
        assertThat(liveSSTables()).hasSize(3);
        assertThat(gapSources(shards)).isEmpty();
        assertThat(shards.flushes().keptBudgets()).isZero();
    }

    /**
     * The sstables of a flush are pending for a shard that has failed.
     */
    @Test
    public void testGapOfAFailedShard() throws Throwable
    {
        LiveShards shards = live(createJsonIndex());
        insert(0, 10);
        ShardQueue failed = shards.queues().queues().get(0);
        failed.fail(new IOException("Input/output error"));
        long epoch = currentEpoch(shards);
        flush();
        awaitEnd(shards, epoch);
        assertThat(gapSources(shards)).isEqualTo(liveSSTables()).isNotEmpty();
    }

    /**
     * A write dropped after the record of its flush is written makes the sstables of the flush pending; one dropped
     * once the epoch has ended, whose memtable is in them, changes nothing.
     */
    @Test
    public void testGapAfterTheRecordOfTheFlush() throws Throwable
    {
        LiveShards shards = live(createJsonIndex());
        insert(0, 10);
        long epoch = currentEpoch(shards);
        ShardQueue queue = shards.queues().queues().get(0);
        try (Fault sync = FaultPoints.stop(SYNC_JOURNAL))
        {
            flush();
            sync.awaitHit();
            assertThat(epochs(shards).hasEnded(epoch)).isFalse();
            assertThat(gapSources(shards)).isEmpty();
            shards.records().gapMarked(queue, epoch);
            assertThat(gapSources(shards)).isEqualTo(liveSSTables()).isNotEmpty();
        }
        awaitEnd(shards, epoch);

        long next = currentEpoch(shards);
        insert(10, 20);
        flush();
        awaitEnd(shards, next);
        Set<String> before = gapSources(shards);
        shards.records().gapMarked(queue, next);
        assertThat(gapSources(shards)).isEqualTo(before);
    }

    /** @return the shards for which the sstables are pending */
    private static Set<ShardQueue> pendingShards(LiveShards shards, Set<String> sstables)
    {
        Set<ShardQueue> pending = new HashSet<>();
        for (CheckpointEntry entry : state(shards).pending())
        {
            SSTableId source = entry.entry().source();
            if (source == null || !sstables.contains(source.toString()))
                continue;
            for (ShardQueue queue : shards.queues().queues())
            {
                if (queue.slice().intersects(entry.entry().ranges()))
                    pending.add(queue);
            }
        }
        return pending;
    }

    private static void awaitNothingPending(LiveShards shards)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> state(shards).pending().isEmpty());
    }

    private static void awaitApplied(LiveShards shards)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> shards.queues().queues().stream().allMatch(queue -> queue.pending() == 0));
    }

    /** Below the least value of the setting, to keep the test short: the shards get a second. */
    private static void shortenFlushWait()
    {
        DatabaseDescriptor.getRawConfig().json_index.flush_wait_timeout =
            new DurationSpec.LongMillisecondsBound("6s");
    }

    /**
     * The sstables of a flush that waited for neither of two shards stay pending for the one that has not committed.
     */
    @Test
    public void testOneOfTwoShardsCommits() throws Throwable
    {
        LiveShards shards = live(createJsonIndex());
        shortenFlushWait();
        ShardQueue committed = shards.queues().queues().get(0);
        held = shards.queues().queues().get(1);
        try (Fault apply = FaultPoints.stop(APPLY_BATCH);
             Fault built = FaultPoints.stop(BUILT))
        {
            insert(0, 100);
            apply.awaitHit();
            long epoch = currentEpoch(shards);
            committed.notCommitted(epoch);
            flush();
            awaitEnd(shards, epoch);
            built.awaitHit();
            Set<String> flushed = liveSSTables();
            assertThat(flushed).hasSize(1);
            assertThat(pendingShards(shards, flushed)).containsExactlyInAnyOrder(committed, held);
            built.close();
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> pendingShards(shards, flushed).size() == 1);
            assertThat(pendingShards(shards, flushed)).containsExactly(held);
        }
        awaitNothingPending(shards);
    }

    /**
     * Two flushes in a row do not wait for a shard: the sstables of both are pending until it commits.
     */
    @Test
    public void testTwoFlushesThatDoNotWaitForAShard() throws Throwable
    {
        LiveShards shards = live(createJsonIndex());
        shortenFlushWait();
        held = shards.queues().queues().get(0);
        try (Fault built = FaultPoints.stop(BUILT);
             Fault apply = FaultPoints.stop(APPLY_BATCH))
        {
            for (int flush = 0; flush < 2; flush++)
            {
                insert(flush * 100, flush * 100 + 100);
                apply.awaitHit();
                long epoch = currentEpoch(shards);
                flush();
                awaitEnd(shards, epoch);
            }
            assertThat(shards.expiredFlushWaits()).isEqualTo(2);
            assertThat(gapSources(shards)).isEqualTo(liveSSTables()).hasSize(2);
            // the other shard too, when its commit takes longer than the wait
            assertThat(pendingShards(shards, liveSSTables())).contains(held);
            apply.close();
            built.awaitHit();
            assertThat(held.pending()).isZero();
            assertThat(held.committedChanges()).isEqualTo(held.appliedChanges());
        }
        awaitNothingPending(shards);
        assertThat(shards.droppedEntries()).isZero();
    }

    /**
     * The shard commits all of the epoch before the flush that did not wait for it is recorded.
     */
    @Test
    public void testCommitBeforeTheRecordOfTheFlush() throws Throwable
    {
        LiveShards shards = live(createJsonIndex());
        insert(0, 10);
        ShardQueue queue = shards.queues().queues().get(0);
        queue.notCommitted(currentEpoch(shards));
        awaitApplied(shards);
        assertThat(shards.flushes().commit(queue, () -> false)).isTrue();
        try (Fault built = FaultPoints.stop(BUILT))
        {
            flush();
            built.awaitHit();
            assertThat(gapSources(shards)).isEqualTo(liveSSTables()).isNotEmpty();
        }
        awaitNothingPending(shards);
    }

    /**
     * A shard that dropped a write, of the epoch of the flush that did not wait for it or of the next one, commits: the
     * sstables stay pending for it.
     */
    @Test
    public void testCommitOfAShardThatDroppedAWrite() throws Throwable
    {
        for (boolean isOfTheEpoch : new boolean[]{ true, false })
        {
            LiveShards shards = live(createJsonIndex());
            ShardQueue queue = shards.queues().queues().get(0);
            held = queue;
            ShardQueue other = shards.queues().queues().get(1);
            long epoch;
            Set<String> flushed;
            try (Fault apply = FaultPoints.stop(APPLY_BATCH))
            {
                insert(0, 100);
                apply.awaitHit();
                epoch = currentEpoch(shards);
                queue.notCommitted(epoch);
                // more than the batch that is held
                insert(100, 1000);
                if (isOfTheEpoch)
                    queue.gap(epoch);
                shortenFlushWait();
                flush();
                awaitEnd(shards, epoch);
                flushed = liveSSTables();
                if (!isOfTheEpoch)
                {
                    long next = currentEpoch(shards);
                    insert(1000, 2000);
                    queue.gap(next);
                }
                assertThat(shards.droppedEntries()).isPositive();
            }
            awaitApplied(shards);
            // left out by a flush after the drop, and checked after the queue above
            insert(2000, 2010);
            long last = currentEpoch(shards);
            other.notCommitted(last);
            flush();
            awaitEnd(shards, last);
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> !pendingShards(shards, liveSSTables()).contains(other));
            assertThat(pendingShards(shards, flushed)).containsExactly(queue);
        }
    }

    /** Queues writes of keys of the shard alone. */
    private void insertInto(LiveShards shards, ShardQueue queue, int count) throws Throwable
    {
        int inserted = 0;
        for (int key = 0; inserted < count; key++)
        {
            if (shards.queues().queueOf(decorated(key)) != queue)
                continue;
            insert(key, key + 1);
            inserted++;
        }
    }

    private DecoratedKey decorated(int key)
    {
        return getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(key));
    }

    /** Queues a refresh of a key of the shard. */
    private void refresh(LiveShards shards, ShardQueue queue, int index, long epoch)
    {
        int found = 0;
        for (int key = 0; ; key++)
        {
            if (shards.queues().queueOf(decorated(key)) == queue && found++ == index)
            {
                TableQueuesAccess.refresh(shards.queues(), decorated(key), epoch);
                return;
            }
        }
    }

    /**
     * Waits for a check that has looked at every flush until now: one that ends what the next flush, which did not wait
     * for this shard, left pending.
     */
    private void awaitCheck(LiveShards shards, ShardQueue healthy) throws Throwable
    {
        Set<String> before = liveSSTables();
        insertInto(shards, healthy, 10);
        long epoch = currentEpoch(shards);
        healthy.notCommitted(epoch);
        flush();
        awaitEnd(shards, epoch);
        Set<String> last = liveSSTables();
        last.removeAll(before);
        assertThat(last).hasSize(1);
        try
        {
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> !pendingShards(shards, last).contains(healthy));
        }
        catch (ConditionTimeoutException e)
        {
            StringBuilder state = new StringBuilder();
            state.append("The entry of the ").append(healthy).append(" did not end: holds entries ")
                 .append(healthy.holdsUpTo(epoch)).append(", changes applied ").append(healthy.appliedChanges())
                 .append(", committed ").append(healthy.committedChanges()).append(", failed ")
                 .append(healthy.hasFailed()).append(", closed ").append(healthy.isClosed()).append(", misses writes ")
                 .append(healthy.missesWrites()).append(", truncates ").append(healthy.startedTruncates())
                 .append(", directory stalled ").append(IndexerPool.node().isStalled(healthy.dataDirectory()))
                 .append(", flushes that left out a shard ").append(shards.flushes().gaps()).append('\n');
            for (Map.Entry<Thread, StackTraceElement[]> thread : Thread.getAllStackTraces().entrySet())
            {
                state.append(thread.getKey()).append(' ').append(thread.getKey().getState()).append('\n');
                for (StackTraceElement element : thread.getValue())
                    state.append("    at ").append(element).append('\n');
            }
            throw new AssertionError(state.toString(), e);
        }
    }

    /**
     * A refresh entry that stands for a write of the epoch, and for a later one, outlives a gap of the epoch with the
     * later epoch: the shard holds nothing of the epoch any more, drops no write, commits, and has not read the row.
     */
    @Test
    public void testGapThatDropsNothing() throws Throwable
    {
        for (String gapAt : List.of("before the wait ends", "before the record", "before the end of the epoch",
                                    "after the epoch"))
        {
            LiveShards shards = live(createJsonIndex());
            ShardQueue queue = shards.queues().queues().get(0);
            ShardQueue other = shards.queues().queues().get(1);
            held = queue;
            // the sstables would not stay pending
            shards.builds().hold();
            shortenFlushWait();
            try (Fault apply = FaultPoints.stop(APPLY_BATCH))
            {
                refresh(shards, queue, 0, 0);
                apply.awaitHit();
                insertInto(shards, other, 10);
                long epoch = currentEpoch(shards);
                refresh(shards, queue, 1, epoch);
                refresh(shards, queue, 1, epoch + 1);
                if (gapAt.equals("before the wait ends"))
                {
                    queue.gap(epoch);
                    queue.notCommitted(epoch);
                }
                else if (gapAt.equals("before the record"))
                {
                    queue.notCommitted(epoch);
                    queue.gap(epoch);
                }
                if (gapAt.equals("before the end of the epoch"))
                {
                    try (Fault sync = FaultPoints.stop(SYNC_JOURNAL))
                    {
                        flush();
                        sync.awaitHit();
                        assertThat(epochs(shards).hasEnded(epoch)).isFalse();
                        assertThat(queue.holdsUpTo(epoch)).isTrue();
                        queue.gap(epoch);
                    }
                }
                else
                {
                    flush();
                }
                awaitEnd(shards, epoch);
                if (gapAt.equals("after the epoch"))
                {
                    assertThat(shards.expiredFlushWaits()).isEqualTo(1);
                    assertThat(queue.holdsUpTo(epoch)).isTrue();
                    queue.gap(epoch);
                }
                Set<String> flushed = liveSSTables();
                assertThat(queue.holdsUpTo(epoch)).as(gapAt).isFalse();
                assertThat(queue.holdsUpTo(epoch + 1)).as(gapAt).isTrue();
                assertThat(queue.missesWrites()).as(gapAt).isFalse();
                awaitCheck(shards, other);
                assertThat(pendingShards(shards, flushed)).as(gapAt).containsExactly(queue);
            }
        }
    }

    /**
     * A shard that fails, closes or is emptied drops what it holds of the epoch without a gap nor a missed write: the
     * sstables stay pending for it, although all that it has applied is committed.
     */
    @Test
    public void testShardThatLosesItsQueue() throws Throwable
    {
        for (String lossBy : List.of("a failure", "a close", "a truncate"))
        {
            LiveShards shards = live(createJsonIndex());
            ShardQueue queue = shards.queues().queues().get(0);
            ShardQueue other = shards.queues().queues().get(1);
            held = queue;
            // the sstables would not stay pending
            shards.builds().hold();
            shortenFlushWait();
            try (Fault apply = FaultPoints.stop(APPLY_BATCH))
            {
                refresh(shards, queue, 0, 0);
                apply.awaitHit();
                insert(0, 100);
                long epoch = currentEpoch(shards);
                flush();
                awaitEnd(shards, epoch);
                Set<String> flushed = liveSSTables();
                assertThat(queue.holdsUpTo(epoch)).isTrue();
                if (lossBy.equals("a failure"))
                    queue.fail(new IOException("Input/output error"));
                else if (lossBy.equals("a close"))
                    queue.close();
                else
                    queue.truncating();
                assertThat(queue.holdsUpTo(epoch)).as(lossBy).isFalse();
                assertThat(queue.missesWrites()).as(lossBy).isFalse();
                assertThat(queue.committedChanges()).as(lossBy).isEqualTo(queue.appliedChanges());
                awaitCheck(shards, other);
                assertThat(pendingShards(shards, flushed)).as(lossBy).containsExactly(queue);
            }
            if (lossBy.equals("a truncate"))
                queue.truncate(shards.journal().bootCounter(), shards.journal().durableSequence());
        }
    }

    /**
     * A flush whose record failed is recorded late, for shards that may lack more than what they hold: all that it
     * wrote stays pending.
     */
    @Test
    public void testLateRecordOfAFlushThatDidNotWait() throws Throwable
    {
        LiveShards shards = live(createJsonIndex());
        ShardQueue queue = shards.queues().queues().get(0);
        // the sstables would not stay pending
        shards.builds().hold();
        insert(0, 10);
        long epoch = currentEpoch(shards);
        queue.notCommitted(epoch);
        try (Fault record = FaultPoints.fail(RECORD, () -> new AssertionError("test")))
        {
            flush();
            assertThat(record.hits()).isEqualTo(1);
        }
        awaitEnd(shards, epoch);
        Set<String> flushed = liveSSTables();
        awaitCheck(shards, shards.queues().queues().get(1));
        assertThat(pendingShards(shards, flushed)).containsExactlyInAnyOrderElementsOf(shards.queues().queues());
    }

    /**
     * An entry of the same sstable and shard, recorded between the flush and the commit, is not ended by the commit.
     */
    @Test
    public void testEntryRecordedAfterTheFlush() throws Throwable
    {
        LiveShards shards = live(createJsonIndex());
        ShardQueue queue = shards.queues().queues().get(0);
        Set<String> flushed;
        try (Fault built = FaultPoints.stop(BUILT))
        {
            insert(0, 10);
            queue.notCommitted(currentEpoch(shards));
            flush();
            built.awaitHit();
            flushed = liveSSTables();
            PendingEntry entry = state(shards).pending().get(0).entry();
            shards.journal().journal().append(
                new JournalRecord.Pending(List.of(new ReplacingEntry(entry, List.of())), null));
        }
        awaitCheck(shards, shards.queues().queues().get(1));
        assertThat(pendingShards(shards, flushed)).containsExactly(queue);
    }

    /**
     * Nothing is kept for a flush that is told, once its epoch has ended, not to have waited: no record would free it.
     */
    @Test
    public void testNotCommittedAfterTheEpoch() throws Throwable
    {
        LiveShards shards = live(createJsonIndex());
        insert(0, 10);
        long epoch = currentEpoch(shards);
        flush();
        awaitEnd(shards, epoch);
        shards.queues().queues().get(0).notCommitted(epoch);
        assertThat(shards.records().unrecordedLeftOut()).isZero();
        assertThat(state(shards).pending()).isEmpty();
    }

    /**
     * A truncate, and the record that the shards are about to be emptied, come between the commit and its record.
     */
    @Test
    public void testShardsEmptiedBeforeTheRecordOfTheCommit() throws Throwable
    {
        LiveShards shards = live(createJsonIndex());
        try (Fault built = FaultPoints.stop(BUILT))
        {
            insert(0, 10);
            shards.queues().queues().get(0).notCommitted(currentEpoch(shards));
            flush();
            built.awaitHit();
            getCurrentColumnFamilyStore().truncateBlockingWithoutSnapshot();
            // as a truncate that has emptied nothing yet, or a build from nothing
            assertThat(shards.recordEmptying(1, TimeUnit.MINUTES)).isTrue();
        }
        ShardQueue queue = shards.queues().queues().get(0);
        // the check of another flush comes after the record that was held
        insert(10, 20);
        long epoch = currentEpoch(shards);
        queue.notCommitted(epoch);
        flush();
        awaitEnd(shards, epoch);
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> pendingShards(shards, liveSSTables()).isEmpty());
        // every row is still recorded as not indexed
        assertThat(state(shards).pending()).isNotEmpty();
        for (CheckpointEntry pending : state(shards).pending())
            assertThat(pending.entry().source()).isNull();
        assertThat(known(shards)).isEqualTo(liveSSTables());
    }

    /**
     * The index is dropped between the commit and its record by the periodic check, which then writes nothing.
     */
    @Test
    public void testDropBeforeTheRecordOfTheCommit() throws Throwable
    {
        JsonIndex index = createJsonIndex();
        LiveShards shards = live(index);
        long written;
        try (Fault built = FaultPoints.stop(BUILT))
        {
            insert(0, 10);
            shards.queues().queues().get(0).notCommitted(currentEpoch(shards));
            flush();
            built.awaitHit();
            dropIndex("DROP INDEX %s." + index.getIndexMetadata().name);
            written = shards.journal().journal().read(JournalState::lastSequence);
        }
        // the thread of the check ends it before it takes another task
        ScheduledExecutors.optionalTasks.submit(() -> {}).get(1, TimeUnit.MINUTES);
        assertThat(shards.journal().journal().read(JournalState::lastSequence)).isEqualTo(written);
        assertThat(killer.wasKilled()).isFalse();
    }

    /**
     * The flush ends although its record is still queued, at the end of its budget; the epoch stays open until the
     * record is durable, so a crash before would replay its writes.
     */
    @Test
    public void testFlushDoesNotWaitForAStuckJournal() throws Throwable
    {
        LiveShards shards = live(createJsonIndex());
        Journal journal = shards.journal().journal();
        insert(0, 10);
        long epoch = currentEpoch(shards);
        try (Fault sync = FaultPoints.stop(SYNC_JOURNAL))
        {
            long durable = journal.durableSequence();
            flush();
            sync.awaitHit();
            assertThat(liveSSTables()).hasSize(1);
            assertThat(known(shards)).isEqualTo(liveSSTables());
            assertThat(journal.durableSequence()).isEqualTo(durable);
            assertThat(epochs(shards).hasEnded(epoch)).isFalse();
            assertThat(state(shards).lowWaterMark()).isLessThan(epoch);
        }
        awaitEnd(shards, epoch);
    }

    /**
     * The epoch of a flush that failed after its record stays open, and its sstables are forgotten. Those of the
     * later flushes end above the low-water mark, which waits for it.
     */
    @Test
    public void testFailedFlushStaysOpen() throws Throwable
    {
        LiveShards shards = live(createJsonIndex());
        insert(0, 10);
        flush();
        SSTableReader sstable = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
        insert(10, 20);
        Memtable memtable = getCurrentColumnFamilyStore().getCurrentMemtable();
        long failed = currentEpoch(shards);
        TimeUUID transaction = TimeUUID.Generator.nextTimeUUID();
        shards.records().committing(transaction, memtable, List.of(sstable));
        assertThat(state(shards).openTransactions()).hasSize(1);
        shards.records().aborted(TimeUUID.Generator.nextTimeUUID());
        assertThat(state(shards).openTransactions()).hasSize(1);
        shards.records().aborted(transaction);
        assertThat(state(shards).openTransactions()).isEmpty();
        assertThat(epochs(shards).hasEnded(failed)).isFalse();
        assertThat(state(shards).lowWaterMark()).isLessThan(failed);
        assertThat(state(shards).endedEpochs()).isEmpty();
    }

    /**
     * The epoch of a memtable without a row is retired when the memtable is discarded.
     */
    @Test
    public void testCleanMemtableIsRetired() throws Throwable
    {
        LiveShards shards = live(createJsonIndex());
        long epoch = currentEpoch(shards);
        Memtable memtable = getCurrentColumnFamilyStore().getCurrentMemtable();
        getCurrentColumnFamilyStore().switchMemtable(ColumnFamilyStore.FlushReason.UNIT_TESTS)
                                     .get(1, TimeUnit.MINUTES);
        assertThat(getCurrentColumnFamilyStore().getCurrentMemtable()).isNotSameAs(memtable);
        awaitEnd(shards, epoch);
        assertThat(known(shards)).isEmpty();
    }

    /**
     * The epoch of a memtable that a truncate drops is retired once the shards are empty, and not before.
     */
    @Test
    public void testTruncatedMemtableIsRetired() throws Throwable
    {
        LiveShards shards = live(createJsonIndex());
        insert(0, 10);
        long epoch = currentEpoch(shards);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        // the durable tables are flushed by the others
        FutureTask<?> truncate = new FutureTask<>(table::truncateBlockingWithoutSnapshot, null);
        try (Fault delete = FaultPoints.stop(DELETE_ALL))
        {
            new Thread(truncate, "truncate").start();
            delete.awaitHit();
            assertThat(epochs(shards).hasEnded(epoch)).isFalse();
        }
        truncate.get(1, TimeUnit.MINUTES);
        awaitEnd(shards, epoch);
        assertThat(known(shards)).isEmpty();
        assertThat(shards.flushes().keptBudgets()).isZero();
    }

    /**
     * A truncate that does not empty a shard leaves the epoch open: the shard has documents of it.
     */
    @Test
    public void testFailedTruncateRetiresNothing() throws Throwable
    {
        LiveShards shards = live(createJsonIndex());
        insert(0, 10);
        long epoch = currentEpoch(shards);
        try (Fault delete = FaultPoints.fail(DELETE_ALL, () -> new IOException("Input/output error")))
        {
            getCurrentColumnFamilyStore().truncateBlockingWithoutSnapshot();
        }
        assertThat(shards.queues().failure()).isNotNull();
        assertThat(epochs(shards).hasEnded(epoch)).isFalse();
    }

    /**
     * The flushes of the tables with an index hold every flush thread while the journals do not answer, for much less
     * than the whole time of a flush: the other tables wait for them.
     */
    @Test
    public void testStuckJournalsDoNotHoldTheOtherTables() throws Throwable
    {
        DatabaseDescriptor.getRawConfig().json_index.flush_wait_timeout =
            new DurationSpec.LongMillisecondsBound("30s");
        List<ColumnFamilyStore> documents = new ArrayList<>();
        for (int i = 0; i < DatabaseDescriptor.getFlushWriters(); i++)
        {
            createJsonIndex();
            insert(0, 10);
            documents.add(getCurrentColumnFamilyStore());
        }
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        insert(0, 10);
        List<Future<?>> flushes = new ArrayList<>();
        try (Fault sync = FaultPoints.stop(SYNC_JOURNAL))
        {
            long start = nanoTime();
            for (ColumnFamilyStore table : documents)
                flushes.add(table.forceFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS));
            sync.awaitHit();
            flush();
            assertThat(TimeUnit.NANOSECONDS.toSeconds(nanoTime() - start)).isLessThan(20);
        }
        for (Future<?> flush : flushes)
            flush.get(1, TimeUnit.MINUTES);
    }

    /**
     * An error in a change of the state ends the journal: the flush goes on, and the index says that it needs a
     * restart, also after an abort that the journal refuses.
     */
    @Test
    public void testBrokenJournal() throws Throwable
    {
        JsonIndex index = createJsonIndex();
        LiveShards shards = live(index);
        insert(0, 10);
        TimeUUID transaction = TimeUUID.Generator.nextTimeUUID();
        shards.records().committing(transaction, getCurrentColumnFamilyStore().getCurrentMemtable(), List.of());
        try (Fault apply = FaultPoints.fail(APPLY, () -> new IllegalStateException("Seeded")))
        {
            index.lifecycle().onTransactionAborted(transaction);
            apply.awaitHit();
        }
        flush();
        assertThat(liveSSTables()).hasSize(1);
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> index.status().failure() != null);
        assertThat(index.status().failure()).contains("restart the node").contains("Seeded")
                                            .doesNotContain("tried again");
        assertThat(killer.wasKilled()).isFalse();
    }

    /**
     * No file of the journal can be written: the flushes go on and nothing reaches the inspector, but the index is not
     * queryable, and is again once a file is written, which also ends the epochs.
     */
    @Test
    public void testUnavailableJournal() throws Throwable
    {
        JsonIndex index = createJsonIndex();
        LiveShards shards = live(index);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        insert(0, 10);
        long epoch = currentEpoch(shards);
        try (Fault inspect = FaultPoints.delay(INSPECT, 0).mayBeMissed();
             Fault write = FaultPoints.fail(WRITE_JOURNAL, () -> new IOException("Input/output error"));
             Fault sync = FaultPoints.fail(SYNC_JOURNAL, () -> new IOException("Input/output error")))
        {
            flush();
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> index.status().failure() != null);
            assertThat(index.status().failure()).contains("its files are tried again (java.io.IOException: Input");
            assertThat(table.indexManager.isIndexQueryable(index)).isFalse();
            assertThat(liveSSTables()).hasSize(1);
            insert(10, 20);
            flush();
            assertThat(liveSSTables()).hasSize(2);
            // the files are tried again
            write.awaitHit();
            assertThat(epochs(shards).hasEnded(epoch)).isFalse();
            assertThat(inspect.hits()).isZero();
            assertThat(write.hits() + sync.hits()).isPositive();
        }
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> table.indexManager.isIndexQueryable(index));
        assertThat(index.status().failure()).isNull();
        awaitEnd(shards, epoch);
        assertThat(known(shards)).isEqualTo(liveSSTables());
        assertThat(killer.wasKilled()).isFalse();
    }

    /**
     * A record that fails does not fail the flush, nor reach the inspector. The table then has the sstables, and the
     * flush is recorded late, with a gap for every shard.
     */
    @Test
    public void testFlushWhoseRecordFails() throws Throwable
    {
        LiveShards shards = live(createJsonIndex());
        insert(0, 10);
        long epoch = currentEpoch(shards);
        try (Fault inspect = FaultPoints.delay(INSPECT, 0).mayBeMissed();
             Fault record = FaultPoints.fail(RECORD, () -> new AssertionError("test")))
        {
            flush();
            assertThat(record.hits()).isEqualTo(1);
            assertThat(inspect.hits()).isZero();
        }
        awaitEnd(shards, epoch);
        assertThat(known(shards)).isEqualTo(liveSSTables());
        assertThat(gapSources(shards)).isEqualTo(liveSSTables()).isNotEmpty();
    }
}
