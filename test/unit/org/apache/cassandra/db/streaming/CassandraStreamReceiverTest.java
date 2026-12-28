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

package org.apache.cassandra.db.streaming;

import java.nio.channels.ClosedByInterruptException;
import java.util.Collection;
import java.util.List;
import java.util.Set;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Sets;
import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.TrackerIndexHookTest;
import org.apache.cassandra.db.TrackerIndexHookTest.HookGroup;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.lifecycle.Tracker;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.TimeUUID;
import org.assertj.core.api.Assertions;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Tests that the receiver of a stream tells the index groups that observe the transactions of its table of the sstables
 * it received, once, before its transaction finishes, and of the abort when it fails before they reach the tracker.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = { @BMRule(name = "the hook",
                           targetClass = "org.apache.cassandra.index.SecondaryIndexManager",
                           targetMethod = "onSSTablesCommitting",
                           targetLocation = "AT ENTRY",
                           condition = "$0.baseCfs.getKeyspaceName().equals(\"" + CQLTester.KEYSPACE + "\")",
                           action = "org.apache.cassandra.db.streaming.CassandraStreamReceiverTest.hooked()"),
                   @BMRule(name = "the end of the transaction of a stream",
                           targetClass = "org.apache.cassandra.db.streaming.CassandraStreamReceiver",
                           targetMethod = "finishTransaction",
                           targetLocation = "AT ENTRY",
                           condition = "org.apache.cassandra.db.streaming.CassandraStreamReceiverTest.failsAt(" +
                                       "org.apache.cassandra.db.streaming.CassandraStreamReceiverTest.FINISH)",
                           action = "throw new RuntimeException(\"injected failure\")"),
                   @BMRule(name = "after the sstables of a stream reached the tracker",
                           targetClass = "org.apache.cassandra.db.lifecycle.Tracker",
                           targetMethod = "addSSTables",
                           targetLocation = "AT EXIT",
                           condition = "$0.metadata.keyspace.equals(\"" + CQLTester.KEYSPACE + "\") && " +
                                       "org.apache.cassandra.db.streaming.CassandraStreamReceiverTest.failsAt(" +
                                       "org.apache.cassandra.db.streaming.CassandraStreamReceiverTest.AFTER_TRACKER)",
                           action = "throw new RuntimeException(\"injected failure\")"),
                   @BMRule(name = "after the sstables of a stream reached the tracker and were compacted away",
                           targetClass = "org.apache.cassandra.db.lifecycle.Tracker",
                           targetMethod = "addSSTables",
                           targetLocation = "AT EXIT",
                           condition = "$0.metadata.keyspace.equals(\"" + CQLTester.KEYSPACE + "\") && " +
                                       "org.apache.cassandra.db.streaming.CassandraStreamReceiverTest.failsAt(" +
                                       "org.apache.cassandra.db.streaming.CassandraStreamReceiverTest.COMPACTED)",
                           action = "org.apache.cassandra.db.streaming.CassandraStreamReceiverTest.obsolete($0, $1);" +
                                    "throw new RuntimeException(\"injected failure\")"),
                   @BMRule(name = "while a compaction commits the sstables of a stream",
                           targetClass = "org.apache.cassandra.db.lifecycle.Tracker",
                           targetMethod = "addSSTables",
                           targetLocation = "AT EXIT",
                           condition = "$0.metadata.keyspace.equals(\"" + CQLTester.KEYSPACE + "\") && " +
                                       "org.apache.cassandra.db.streaming.CassandraStreamReceiverTest.failsAt(" +
                                       "org.apache.cassandra.db.streaming.CassandraStreamReceiverTest.COMPACTING)",
                           action = "org.apache.cassandra.db.streaming.CassandraStreamReceiverTest." +
                                    "holdCompaction($0, $1);" +
                                    "throw new RuntimeException(\"injected failure\")"),
                   @BMRule(name = "before the sstables of a stream enter the view",
                           targetClass = "org.apache.cassandra.db.lifecycle.Tracker",
                           targetMethod = "addSSTablesInternal",
                           targetLocation = "AT ENTRY",
                           condition = "$0.metadata.keyspace.equals(\"" + CQLTester.KEYSPACE + "\") && " +
                                       "org.apache.cassandra.db.streaming.CassandraStreamReceiverTest.failsAt(" +
                                       "org.apache.cassandra.db.streaming.CassandraStreamReceiverTest.VIEW)",
                           action = "throw new RuntimeException(\"injected failure\")"),
                   @BMRule(name = "an interrupt before the hook",
                           targetClass = "org.apache.cassandra.index.SecondaryIndexManager",
                           targetMethod = "onSSTablesCommitting",
                           targetLocation = "AT ENTRY",
                           condition = "$0.baseCfs.getKeyspaceName().equals(\"" + CQLTester.KEYSPACE + "\") && " +
                                       "org.apache.cassandra.db.streaming.CassandraStreamReceiverTest.interruptBefore",
                           action = "java.lang.Thread.currentThread().interrupt()"),
                   @BMRule(name = "the end of the hook",
                           targetClass = "org.apache.cassandra.index.SecondaryIndexManager",
                           targetMethod = "onSSTablesCommitting",
                           targetLocation = "AT EXIT",
                           condition = "$0.baseCfs.getKeyspaceName().equals(\"" + CQLTester.KEYSPACE + "\")",
                           action = "org.apache.cassandra.db.streaming.CassandraStreamReceiverTest.hookReturned()") })
public class CassandraStreamReceiverTest extends CQLTester
{
    static final String FINISH = "the end of the transaction of a stream";
    static final String AFTER_TRACKER = "after the sstables of a stream reached the tracker";
    static final String COMPACTED = "after the sstables of a stream reached the tracker and were compacted away";
    static final String COMPACTING = "while a compaction commits the sstables of a stream";
    static final String VIEW = "before the sstables of a stream enter the view";

    private static volatile String failure;
    private static volatile int hooked;
    private static volatile LifecycleTransaction heldCompaction;
    public static volatile boolean interruptBefore;
    private static volatile boolean interruptedAfterTheHook;

    public static void hookReturned()
    {
        interruptedAfterTheHook = Thread.currentThread().isInterrupted();
    }

    /** Removes the sstables from the view and marks them compacted, as a compaction without outputs. */
    public static void obsolete(Tracker tracker, Collection<SSTableReader> sstables)
    {
        try (LifecycleTransaction txn = tracker.tryModify(sstables, OperationType.COMPACTION))
        {
            txn.obsoleteOriginals();
            txn.finish();
        }
    }

    /** Starts a compaction without outputs and stops it before its commit: its inputs have left the live set. */
    public static void holdCompaction(Tracker tracker, Collection<SSTableReader> sstables)
    {
        heldCompaction = tracker.tryModify(sstables, OperationType.COMPACTION);
        heldCompaction.obsoleteOriginals();
        heldCompaction.checkpoint();
    }

    private static void endHeldCompaction()
    {
        LifecycleTransaction held = heldCompaction;
        heldCompaction = null;
        if (held != null)
            held.close();
    }

    public static void hooked()
    {
        hooked++;
    }

    public static boolean failsAt(String point)
    {
        return point.equals(failure);
    }

    @After
    public void clear()
    {
        failure = null;
        hooked = 0;
        endHeldCompaction();
        interruptBefore = false;
        interruptedAfterTheHook = false;
        HookGroup.interrupt = false;
        HookGroup.failure = null;
        HookGroup.abortFailure = null;
        Thread.interrupted();
    }

    @Test
    public void streamTellsOnceBeforeItsTransactionFinishes() throws Throwable
    {
        for (boolean entire : new boolean[]{ false, true })
        {
            HookGroup group = createIndexedTable();
            SSTableReader source = writeSSTable();
            stream(source, entire);

            Set<SSTableReader> received = received(source);
            assertEquals(1, received.size());
            assertAdding(group, received);
            assertTrue(group.calls.to("onTransactionAborted").isEmpty());
        }
    }

    @Test
    public void streamOfATableWithoutObserversDoesNotTell() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        SSTableReader source = writeSSTable();
        stream(source, false);

        assertEquals(1, received(source).size());
        assertEquals(0, hooked);
    }

    @Test
    public void streamThatFailsBeforeItsSSTablesReachTheTrackerTellsOfTheAbort() throws Throwable
    {
        HookGroup group = createIndexedTable();
        SSTableReader source = writeSSTable();
        failure = FINISH;
        Assertions.assertThatThrownBy(() -> stream(source, false)).hasStackTraceContaining("injected failure");
        failure = null;

        assertEquals(Set.of(source), live());
        TimeUUID id = assertAdding(group, null);
        assertEquals(List.of(List.of(id)), group.calls.to("onTransactionAborted"));
    }

    @Test
    public void streamThatFailsAfterItsSSTablesReachedTheTrackerDoesNotTellOfAnAbort() throws Throwable
    {
        HookGroup group = createIndexedTable();
        SSTableReader source = writeSSTable();
        failure = AFTER_TRACKER;
        Assertions.assertThatThrownBy(() -> stream(source, false)).hasStackTraceContaining("injected failure");
        failure = null;

        Set<SSTableReader> received = received(source);
        assertEquals(1, received.size());
        assertAdding(group, received);
        assertTrue(group.calls.to("onTransactionAborted").isEmpty());
    }

    @Test
    public void outOfMemoryInTheCallFailsTheStreamAndTellsOfTheAbort() throws Throwable
    {
        HookGroup group = createIndexedTable();
        SSTableReader source = writeSSTable();
        HookGroup.failure = new OutOfMemoryError("index out of memory");
        TrackerIndexHookTest.assertOutOfMemory(() -> stream(source, false));

        assertEquals(Set.of(source), live());
        TimeUUID id = assertAdding(group, null);
        assertEquals(List.of(List.of(id)), group.calls.to("onTransactionAborted"));
    }

    @Test
    public void interruptDuringTheCallIsDroppedAndTheStreamCompletes() throws Throwable
    {
        HookGroup group = createIndexedTable();
        SSTableReader source = writeSSTable();
        HookGroup.interrupt = true;
        stream(source, false);

        assertFalse(Thread.interrupted());
        Set<SSTableReader> received = received(source);
        assertEquals(1, received.size());
        assertAdding(group, received);
        assertTrue(group.calls.to("onTransactionAborted").isEmpty());
    }

    @Test
    public void streamThatFailsAfterItsTransactionCommittedBeforeTheViewTellsOfTheAbort() throws Throwable
    {
        HookGroup group = createIndexedTable();
        SSTableReader source = writeSSTable();
        failure = VIEW;
        Assertions.assertThatThrownBy(() -> stream(source, false)).hasStackTraceContaining("injected failure");
        failure = null;

        assertEquals(Set.of(source), live());
        TimeUUID id = assertAdding(group, null);
        assertEquals(List.of(List.of(id)), group.calls.to("onTransactionAborted"));
    }

    @Test
    public void streamThatFailsAfterACompactionTookItsSSTablesDoesNotTellOfAnAbort() throws Throwable
    {
        HookGroup group = createIndexedTable();
        SSTableReader source = writeSSTable();
        failure = COMPACTED;
        Assertions.assertThatThrownBy(() -> stream(source, false)).hasStackTraceContaining("injected failure");
        failure = null;

        assertEquals(Set.of(source), live());
        List<List<Object>> calls = group.calls.to("onSSTablesCommitting");
        assertEquals(2, calls.size());
        assertEquals(OperationType.STREAM, calls.get(0).get(1));
        Set<SSTableReader> received = sstables(calls.get(0).get(4));
        assertEquals(OperationType.COMPACTION, calls.get(1).get(1));
        assertEquals(received, sstables(calls.get(1).get(3)));
        assertTrue(group.calls.to("onTransactionAborted").isEmpty());
    }

    @Test
    public void streamThatFailsWhileACompactionCommitsItsSSTablesDoesNotTellOfAnAbort() throws Throwable
    {
        HookGroup group = createIndexedTable();
        SSTableReader source = writeSSTable();
        failure = COMPACTING;
        Assertions.assertThatThrownBy(() -> stream(source, false)).hasStackTraceContaining("injected failure");
        failure = null;
        assertEquals(Set.of(source), live());

        // the compaction gives up
        endHeldCompaction();
        Set<SSTableReader> received = received(source);
        assertEquals(1, received.size());
        assertAdding(group, received);
        assertTrue(group.calls.to("onTransactionAborted").isEmpty());
    }

    @Test
    public void outOfMemoryInTheAbortOfAStreamIsAddedToItsFailure() throws Throwable
    {
        HookGroup group = createIndexedTable();
        SSTableReader source = writeSSTable();
        failure = FINISH;
        HookGroup.abortFailure = new OutOfMemoryError("index out of memory");
        TrackerIndexHookTest.assertOutOfMemory(() -> stream(source, false)).hasStackTraceContaining("injected failure");

        assertEquals(Set.of(source), live());
        TimeUUID id = assertAdding(group, null);
        assertEquals(List.of(List.of(id)), group.calls.to("onTransactionAborted"));
    }

    @Test
    public void streamThroughTheWritePathTellsOnlyOfTheFlushThatFollows() throws Throwable
    {
        boolean cdc = DatabaseDescriptor.isCDCEnabled();
        DatabaseDescriptor.setCDCEnabled(true);
        try
        {
            // CDC on repair sends a repair stream of a CDC table through the write path
            HookGroup group = createIndexedTable("WITH cdc = true");
            SSTableReader source = writeSSTable();
            stream(source, false);

            assertEquals(Set.of(source), live());
            assertEquals(0, hooked);
            flush();

            Set<SSTableReader> flushed = received(source);
            assertEquals(1, flushed.size());
            assertEquals(1, hooked);
            List<Object> call = Iterables.getOnlyElement(group.calls.to("onSSTablesCommitting"));
            assertEquals(OperationType.FLUSH, call.get(1));
            assertNull(call.get(2));
            assertEquals(flushed, sstables(call.get(4)));
            assertTrue(group.calls.to("onTransactionAborted").isEmpty());
        }
        finally
        {
            DatabaseDescriptor.setCDCEnabled(cdc);
        }
    }

    @Test
    public void interruptBeforeTheCallIsSetAgainAfterIt() throws Throwable
    {
        HookGroup group = createIndexedTable();
        SSTableReader source = writeSSTable();
        interruptBefore = true;
        try
        {
            // the interrupt fails the commit of the log of the stream, as on a table without observers
            Assertions.assertThatThrownBy(() -> stream(source, false))
                      .hasRootCauseInstanceOf(ClosedByInterruptException.class);
        }
        finally
        {
            interruptBefore = false;
            Thread.interrupted();
        }

        assertTrue(interruptedAfterTheHook);
        assertEquals(Set.of(source), live());
        TimeUUID id = assertAdding(group, null);
        assertEquals(List.of(List.of(id)), group.calls.to("onTransactionAborted"));
    }

    private HookGroup createIndexedTable()
    {
        return createIndexedTable("");
    }

    private HookGroup createIndexedTable(String options)
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) " + options);
        disableCompaction();
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'",
                                  TrackerIndexHookTest.HookIndex.class.getName()));
        HookGroup group = TrackerIndexHookTest.groupOf(getCurrentColumnFamilyStore());
        // the build of the index flushed the table, which told the group
        group.clear();
        hooked = 0;
        return group;
    }

    /** @return the only live sstable, after writing it; the flush told the groups, which forget it */
    private SSTableReader writeSSTable()
    {
        for (int key = 0; key < 10; key++)
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", key, key);
        flush();
        for (Object group : getCurrentColumnFamilyStore().indexManager.listIndexGroups())
        {
            if (group instanceof HookGroup)
                ((HookGroup) group).clear();
        }
        hooked = 0;
        return Iterables.getOnlyElement(live());
    }

    /** Streams the sstable to its own table, as a whole if {@code entire}, else as a part of it. */
    private void stream(SSTableReader source, boolean entire) throws Throwable
    {
        boolean streamEntireSSTables = DatabaseDescriptor.streamEntireSSTables();
        DatabaseDescriptor.setStreamEntireSSTables(entire);
        try
        {
            DseStreamTestUtil.streamToThisNode(getCurrentColumnFamilyStore(), source, entire);
        }
        finally
        {
            DatabaseDescriptor.setStreamEntireSSTables(streamEntireSSTables);
        }
    }

    private Set<SSTableReader> live()
    {
        return ImmutableSet.copyOf(getCurrentColumnFamilyStore().getLiveSSTables());
    }

    private Set<SSTableReader> received(SSTableReader source)
    {
        return ImmutableSet.copyOf(Sets.difference(live(), Set.of(source)));
    }

    /**
     * Checks the only call of the hook, and that the sstables it adds are those received, if given.
     *
     * @return the id of the transaction
     */
    private static TimeUUID assertAdding(HookGroup group, Set<SSTableReader> received)
    {
        assertEquals(1, hooked);
        List<Object> call = Iterables.getOnlyElement(group.calls.to("onSSTablesCommitting"));
        assertEquals(OperationType.STREAM, call.get(1));
        assertEquals(StreamOperation.REPAIR, call.get(2));
        assertEquals(Set.of(), sstables(call.get(3)));
        Set<SSTableReader> outputs = sstables(call.get(4));
        assertEquals(1, outputs.size());
        if (received != null)
            assertEquals(received, outputs);
        assertNull(call.get(5));
        assertEquals(List.of(), group.unexpectedAtTheCall);
        return (TimeUUID) call.get(0);
    }

    @SuppressWarnings("unchecked")
    private static Set<SSTableReader> sstables(Object collection)
    {
        return ImmutableSet.copyOf((Collection<SSTableReader>) collection);
    }
}
