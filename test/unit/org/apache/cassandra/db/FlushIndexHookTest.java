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

package org.apache.cassandra.db;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;

import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Sets;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransactionIndexHookTest.BlindIndex;
import org.apache.cassandra.db.lifecycle.LifecycleTransactionIndexHookTest.HookGroup;
import org.apache.cassandra.db.lifecycle.LifecycleTransactionIndexHookTest.HookIndex;
import org.apache.cassandra.db.lifecycle.LifecycleTransactionIndexHookTest.InterruptingIndex;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPointRule;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.notifications.INotificationConsumer;
import org.apache.cassandra.notifications.SSTableAddedNotification;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.TimeUUID;
import org.assertj.core.api.Assertions;
import org.awaitility.Awaitility;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * Tests that the flush of a memtable tells the index groups that observe the transactions of its table which sstables
 * it adds, once, after they are written and before the writers and the transaction commit, and that it tells them when
 * the flush fails after that.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = { @BMRule(name = "the hook",
                           targetClass = "org.apache.cassandra.index.SecondaryIndexManager",
                           targetMethod = "onSSTablesCommitting",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "$0.baseCfs.getKeyspaceName().equals(\"" + CQLTester.KEYSPACE + "\")",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" + FlushIndexHookTest.HOOK + "\")"),
                   @BMRule(name = "the task of the indexes",
                           targetClass = "org.apache.cassandra.index.SecondaryIndexManager",
                           targetMethod = "flushAllNonCFSBackedIndexesBlocking",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "$0.baseCfs.getKeyspaceName().equals(\"" + CQLTester.KEYSPACE + "\")",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" + FlushIndexHookTest.INDEX_TASK + "\")"),
                   @BMRule(name = "a writer of a flush",
                           targetClass = "org.apache.cassandra.db.memtable.Flushing$FlushRunnable",
                           targetMethod = "call",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "$0.toFlush.metadata().keyspace.equals(\"" + CQLTester.KEYSPACE + "\")",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    FlushIndexHookTest.WRITER + "\")"),
                   @BMRule(name = "the commit of a writer",
                           targetClass = "org.apache.cassandra.io.sstable.SSTableMultiWriter",
                           isInterface = true,
                           targetMethod = "commit",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = FlushIndexHookTest.OF_A_FLUSH_OF_THE_TEST_KEYSPACE,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" + FlushIndexHookTest.WRITER_COMMIT + "\")"),
                   @BMRule(name = "the commit of the transaction",
                           targetClass = "org.apache.cassandra.db.lifecycle.LifecycleTransaction",
                           targetMethod = "doCommit",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "$0.opType() == org.apache.cassandra.db.compaction.OperationType.FLUSH && " +
                                       "$0.tracker.metadata.keyspace.equals(\"" + CQLTester.KEYSPACE + "\")",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" + FlushIndexHookTest.COMMIT + "\")"),
                   @BMRule(name = "the readers of a writer after the commit of the transaction",
                           targetClass = "org.apache.cassandra.io.sstable.SSTableMultiWriter",
                           isInterface = true,
                           targetMethod = "finished",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = FlushIndexHookTest.OF_A_FLUSH_OF_THE_TEST_KEYSPACE,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    FlushIndexHookTest.AFTER_COMMIT + "\")"),
                   @BMRule(name = "an interrupt after the readers are opened, before the call of the indexes",
                           targetClass = "org.apache.cassandra.io.sstable.SSTableMultiWriter",
                           isInterface = true,
                           targetMethod = "openResult",
                           targetLocation = "AT EXIT",
                           condition = FlushIndexHookTest.OF_A_FLUSH_OF_THE_TEST_KEYSPACE + " && " +
                                       "org.apache.cassandra.db.FlushIndexHookTest.interruptBeforeTheCall",
                           action = "Thread.currentThread().interrupt()"),
                   @BMRule(name = "the interrupt state at the end of a flush",
                           targetClass = "org.apache.cassandra.db.ColumnFamilyStore$Flush",
                           targetMethod = "run",
                           // before the flush signals its end, which the test waits for
                           targetLocation = "AT INVOKE decrement",
                           action = "org.apache.cassandra.db.FlushIndexHookTest.flushEnded()") })
public class FlushIndexHookTest extends CQLTester
{
    // called by the flush itself, not by the call of the indexes
    static final String OF_A_FLUSH_OF_THE_TEST_KEYSPACE = "callerEquals(\"flushMemtable\") && " +
                                                          "$0.getFilename().contains(\"/" + CQLTester.KEYSPACE + "/\")";
    static final String HOOK = "the commit hook of the test keyspace";
    static final String INDEX_TASK = "the flush task of the indexes of the test keyspace";
    static final String WRITER = "a writer of a flush of the test keyspace";
    static final String WRITER_COMMIT = "the commit of a writer of a flush of the test keyspace";
    static final String COMMIT = "the commit of the transaction of a flush of the test keyspace";
    static final String AFTER_COMMIT = "after the commit of the transaction of a flush of the test keyspace";

    // whether the test interrupts the flush thread once its readers are opened, just before the call of the indexes
    public static volatile boolean interruptBeforeTheCall;
    // whether a flush thread was left interrupted at the end of a flush
    private static volatile boolean interruptedAtTheEndOfAFlush;

    @Rule
    public FaultRule faultRule = new FaultRule();

    public static void flushEnded()
    {
        if (Thread.currentThread().isInterrupted())
            interruptedAtTheEndOfAFlush = true;
    }

    private final List<SSTableAddedNotification> added = new CopyOnWriteArrayList<>();
    private final INotificationConsumer addedConsumer = (notification, sender) -> {
        if (notification instanceof SSTableAddedNotification)
            added.add((SSTableAddedNotification) notification);
    };

    @After
    public void clearFailures()
    {
        HookGroup.failure = null;
        interruptBeforeTheCall = false;
        interruptedAtTheEndOfAFlush = false;
    }

    @Test
    public void flushTellsOnce()
    {
        HookGroup group = createIndexedTable();
        // a clean memtable writes nothing and tells nothing
        try (Fault hook = counter(HOOK))
        {
            flush();
            assertEquals(0, hook.hits());
        }
        writeRows(100);
        getCurrentColumnFamilyStore().getTracker().subscribe(addedConsumer);
        try (Fault hook = counter(HOOK))
        {
            flush();
            assertEquals(1, hook.hits());
        }
        finally
        {
            getCurrentColumnFamilyStore().getTracker().unsubscribe(addedConsumer);
        }
        Set<SSTableReader> flushed = live();
        assertFalse(flushed.isEmpty());
        TimeUUID id = assertCommitting(group, flushed);
        // the id is that of the transaction of the flush
        assertEquals(Optional.of(id), Iterables.getOnlyElement(added).operationId);
        assertTrue(group.calls.to("onTransactionAborted").isEmpty());
    }

    @Test
    public void flushTaskOfAnIndexLearnsWhenTheWritersOfTheFlushHaveFinished() throws Exception
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'", WaitingIndex.class.getName()));
        writeRows(10);
        Memtable memtable = getCurrentColumnFamilyStore().getCurrentMemtable();
        WaitingIndex.clearObservations();

        Future<?> flush;
        try (Fault writer = FaultPoints.stop(WRITER))
        {
            flush = getCurrentColumnFamilyStore().forceFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            writer.awaitHit();
            // the task of the index runs while the writer is held, and waits for it
            assertTrue(WaitingIndex.started.await(1, TimeUnit.MINUTES));
            assertEquals(Boolean.FALSE, WaitingIndex.writtenAtTheStart);
            assertFalse(flush.isDone());
        }
        flush.get(1, TimeUnit.MINUTES);

        assertEquals(Boolean.TRUE, WaitingIndex.writtenAtTheEnd);
        assertSame(memtable, WaitingIndex.memtable);
        assertEquals(1, live().size());
    }

    @Test
    public void flushTaskOfAnIndexLearnsThatAWriterOfTheFlushFailed()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'", WaitingIndex.class.getName()));
        writeRows(10);
        WaitingIndex.clearObservations();

        try (Fault writer = FaultPoints.fail(WRITER, () -> new IllegalStateException("writer failed")))
        {
            Assertions.assertThatThrownBy(this::flush).hasStackTraceContaining("writer failed");
        }

        // a writer that ended by an exception counts as finished
        assertEquals(Boolean.TRUE, WaitingIndex.writtenAtTheEnd);
        assertTrue(live().isEmpty());
    }

    @Test
    public void tableWithoutObserversIsNotTold()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'", BlindIndex.class.getName()));
        writeRows(100);
        try (Fault hook = counter(HOOK))
        {
            flush();
            assertEquals(0, hook.hits());
        }
        assertEquals(1, live().size());
    }

    @Test
    public void failureOfTheIndexTaskTellsNothing()
    {
        HookGroup group = createIndexedTable();
        writeRows(100);
        try (Fault task = FaultPoints.fail(INDEX_TASK, () -> new IllegalStateException("index task failed")))
        {
            Assertions.assertThatThrownBy(this::flush).hasStackTraceContaining("index task failed");
            assertEquals(1, task.hits());
        }
        assertTrue(group.calls.to("onSSTablesCommitting").isEmpty());
        assertTrue(group.calls.to("onTransactionAborted").isEmpty());
        assertTrue(live().isEmpty());
    }

    @Test
    public void failureOfAWriterAfterTheHookTellsTheAbort()
    {
        HookGroup group = createIndexedTable();
        writeRows(100);
        try (Fault commit = FaultPoints.fail(WRITER_COMMIT, () -> new IllegalStateException("writer commit failed")))
        {
            Assertions.assertThatThrownBy(this::flush).hasStackTraceContaining("writer commit failed");
        }
        assertAborted(group, false);
    }

    @Test
    public void failureOfTheTransactionAfterTheHookTellsTheAbort()
    {
        HookGroup group = createIndexedTable();
        writeRows(100);
        try (Fault commit = FaultPoints.fail(COMMIT, () -> new IllegalStateException("transaction commit failed")))
        {
            Assertions.assertThatThrownBy(this::flush).hasStackTraceContaining("transaction commit failed");
        }
        assertAborted(group, false);
    }

    @Test
    public void failureAfterTheCommitOfTheTransactionTellsTheAbort()
    {
        HookGroup group = createIndexedTable();
        writeRows(100);
        try (Fault commit = FaultPoints.fail(AFTER_COMMIT, () -> new IllegalStateException("failed after the commit")))
        {
            Assertions.assertThatThrownBy(this::flush).hasStackTraceContaining("failed after the commit");
        }
        // the sstables are committed, but the flush failed before they reached the tracker: a restart makes them live
        assertAborted(group, true);
    }

    @Test
    public void failureAfterTheSSTablesAreLiveTellsNoAbort()
    {
        HookGroup group = createIndexedTable();
        writeRows(100);
        INotificationConsumer failing = (notification, sender) -> {
            if (notification instanceof SSTableAddedNotification)
                throw new IllegalStateException("subscriber failed");
        };
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.getTracker().subscribe(failing);
        try
        {
            Assertions.assertThatThrownBy(this::flush).hasStackTraceContaining("subscriber failed");
        }
        finally
        {
            cfs.getTracker().unsubscribe(failing);
        }
        // the sstables reached the tracker before the failure
        assertTrue(cfs.getTracker().getView().flushingMemtables.isEmpty());
        assertCommitting(group, live());
        assertTrue(group.calls.to("onTransactionAborted").isEmpty());
    }

    @Test
    public void failureOfTheTransactionOfATableWithoutObserversIsAsBefore()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        writeRows(100);
        try (Fault commit = FaultPoints.fail(COMMIT, () -> new IllegalStateException("transaction commit failed")))
        {
            Assertions.assertThatThrownBy(this::flush).hasStackTraceContaining("transaction commit failed");
        }
        assertTrue(live().isEmpty());
        assertFalse(getCurrentColumnFamilyStore().getTracker().getView().flushingMemtables.isEmpty());
    }

    @Test
    public void hookThatThrowsDoesNotFailTheFlush()
    {
        HookGroup group = createIndexedTable();
        writeRows(100);
        HookGroup.failure = new AssertionError("index failed");
        flush();
        assertCommitting(group, live());
        assertTrue(group.calls.to("onTransactionAborted").isEmpty());
    }

    @Test
    public void outOfMemoryInTheHookAbortsTheFlush()
    {
        HookGroup group = createIndexedTable();
        writeRows(100);
        // the default handler of an OutOfMemoryError removes the shutdown hooks of the process: this one only
        // rethrows it
        BiConsumer<Throwable, Boolean> handler = JVMStabilityInspector.getGlobalErrorHandler();
        JVMStabilityInspector.setGlobalErrorHandler((t, uncaught) -> {
            if (t instanceof OutOfMemoryError)
                throw (OutOfMemoryError) t;
        });
        try
        {
            HookGroup.failure = new OutOfMemoryError("index out of memory");
            Assertions.assertThatThrownBy(this::flush).hasStackTraceContaining("index out of memory");
        }
        finally
        {
            JVMStabilityInspector.setGlobalErrorHandler(handler);
        }
        Set<SSTableReader> outputs = assertAborted(group, false);
        // the readers that the hook was given are released with the writers
        for (SSTableReader output : outputs)
            assertEquals(0, output.selfRef().globalCount());
    }

    @Test
    public void interruptOfAGroupIsDroppedAndDoesNotFailTheFlush()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int, x int)");
        disableCompaction();
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'", InterruptingIndex.class.getName()));
        // the memtable of a legacy index is flushed after that of the table, and SAI reads its new files when the
        // sstables are added: neither runs interrupted
        String legacy = createIndex("CREATE INDEX ON %s(w) USING 'legacy_local_table'");
        createIndex("CREATE CUSTOM INDEX ON %s(x) USING 'StorageAttachedIndex'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        HookGroup group = null;
        for (Index.Group candidate : cfs.indexManager.listIndexGroups())
        {
            if (candidate instanceof HookGroup)
                group = (HookGroup) candidate;
        }
        for (int key = 0; key < 100; key++)
            execute("INSERT INTO %s (k, v, w, x) VALUES (?, ?, ?, ?)", key, key, key, key);
        flush();
        assertFalse(interruptedAtTheEndOfAFlush);
        assertEquals(List.of(false), group.interruptedAtTheCall);
        assertCommitting(group, live());
        ColumnFamilyStore legacyIndex = cfs.indexManager.getIndexByName(legacy).getBackingTable().get();
        assertFalse(legacyIndex.getLiveSSTables().isEmpty());
        assertTrue(legacyIndex.getTracker().getView().flushingMemtables.isEmpty());
        assertRows(execute("SELECT k FROM %s WHERE w = 7"), row(7));
        assertRows(execute("SELECT k FROM %s WHERE x = 7"), row(7));
    }

    @Test
    public void interruptFromBeforeTheCallFailsTheFlushAsWithoutObservers()
    {
        // a table without observers
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        writeRows(100);
        Throwable withoutObservers = flushInterrupted();
        boolean interruptedAtTheEndWithoutObservers = interruptedAtTheEndOfAFlush;
        interruptedAtTheEndOfAFlush = false;

        HookGroup group = createIndexedTable();
        writeRows(100);
        Throwable failure = flushInterrupted();
        // the groups run uninterrupted, and the commits that follow see the interrupt and fail in the same way
        assertEquals(Throwables.getRootCause(withoutObservers).getClass(), Throwables.getRootCause(failure).getClass());
        assertEquals(List.of(false), group.interruptedAtTheCall);
        assertAborted(group, false);
        assertEquals(interruptedAtTheEndWithoutObservers, interruptedAtTheEndOfAFlush);
    }

    /** An index whose flush task waits until the sstable writers of the flush have finished. */
    public static class WaitingIndex extends StubIndex
    {
        static volatile CountDownLatch started;
        static volatile Boolean writtenAtTheStart;
        static volatile Boolean writtenAtTheEnd;
        static volatile Memtable memtable;

        public WaitingIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        static void clearObservations()
        {
            started = new CountDownLatch(1);
            writtenAtTheStart = null;
            writtenAtTheEnd = null;
            memtable = null;
        }

        @Override
        public Callable<?> getBlockingFlushTask(Memtable flushed, BooleanSupplier sstablesWritten)
        {
            return () -> {
                memtable = flushed;
                writtenAtTheStart = sstablesWritten.getAsBoolean();
                started.countDown();
                Awaitility.await().atMost(1, TimeUnit.MINUTES).until(sstablesWritten::getAsBoolean);
                writtenAtTheEnd = sstablesWritten.getAsBoolean();
                return null;
            };
        }
    }

    private Throwable flushInterrupted()
    {
        interruptBeforeTheCall = true;
        Throwable failure = Assertions.catchThrowable(this::flush);
        interruptBeforeTheCall = false;
        assertNotNull(failure);
        return failure;
    }

    private HookGroup createIndexedTable()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'", HookIndex.class.getName()));
        Index.Group group = Iterables.getOnlyElement(getCurrentColumnFamilyStore().indexManager.listIndexGroups());
        return (HookGroup) group;
    }

    private void writeRows(int rows)
    {
        for (int key = 0; key < rows; key++)
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", key, key);
    }

    private Set<SSTableReader> live()
    {
        return ImmutableSet.copyOf(getCurrentColumnFamilyStore().getLiveSSTables());
    }

    private static Fault counter(String point)
    {
        return FaultPoints.delay(point, 0).mayBeMissed();
    }

    @SuppressWarnings("unchecked")
    private static Set<SSTableReader> sstables(Object collection)
    {
        return ImmutableSet.copyOf((Collection<SSTableReader>) collection);
    }

    /** @return the id of the transaction */
    private static TimeUUID assertCommitting(HookGroup group, Set<SSTableReader> outputs)
    {
        List<Object> call = Iterables.getOnlyElement(group.calls.to("onSSTablesCommitting"));
        assertEquals(OperationType.FLUSH, call.get(1));
        assertNull(call.get(2));
        assertTrue(((Collection<?>) call.get(3)).isEmpty());
        assertEquals(outputs, sstables(call.get(4)));
        assertTrue(call.get(5) instanceof Memtable);
        assertEquals(List.of(), group.unexpectedAtTheCall);
        return (TimeUUID) call.get(0);
    }

    /** @return the outputs that the index was told of */
    private Set<SSTableReader> assertAborted(HookGroup group, boolean committed)
    {
        List<Object> call = Iterables.getOnlyElement(group.calls.to("onSSTablesCommitting"));
        Set<SSTableReader> outputs = sstables(call.get(4));
        assertFalse(outputs.isEmpty());
        assertEquals(List.of(), group.unexpectedAtTheCall);
        assertEquals(List.of(List.of(call.get(0))), group.calls.to("onTransactionAborted"));
        // the flush failed: nothing reached the tracker, and the memtable is still flushing
        assertTrue(live().isEmpty());
        assertFalse(getCurrentColumnFamilyStore().getTracker().getView().flushingMemtables.isEmpty());
        for (SSTableReader output : outputs)
            assertEquals(output.toString(), committed, output.getDataFile().exists());
        assertTrue(Sets.intersection(outputs, live()).isEmpty());
        return outputs;
    }
}
