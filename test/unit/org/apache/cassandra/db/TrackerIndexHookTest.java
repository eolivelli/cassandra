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

import java.io.IOException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Sets;
import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.lifecycle.Tracker;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.index.StubIndexGroup;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.PathUtils;
import org.apache.cassandra.notifications.INotificationConsumer;
import org.apache.cassandra.notifications.SSTableAddedNotification;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.service.DefaultFSErrorHandler;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.JVMKiller;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;
import org.assertj.core.api.AbstractThrowableAssert;
import org.assertj.core.api.Assertions;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Tests that the tracker of a table tells the index groups that observe its transactions of the sstables that an import
 * adds and that a truncate or a drop removes, once, before the sstables enter or once they have left the view, and
 * that an import whose sstables do not enter it, and a removal that fails and puts them back, tell of the abort.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = { @BMRule(name = "the hook",
                           targetClass = "org.apache.cassandra.index.SecondaryIndexManager",
                           targetMethod = "onSSTablesCommitting",
                           targetLocation = "AT ENTRY",
                           condition = "$0.baseCfs.getKeyspaceName().equals(\"" + CQLTester.KEYSPACE + "\")",
                           action = "org.apache.cassandra.db.TrackerIndexHookTest.hooked()"),
                   // a failure thrown by a rule escapes the catch blocks of the method it is injected into: this one is
                   // thrown by the method that the removal calls
                   @BMRule(name = "the commit of the log of a removal",
                           targetClass = "org.apache.cassandra.utils.concurrent.Transactional$AbstractTransactional",
                           targetMethod = "finish",
                           targetLocation = "AT ENTRY",
                           condition = "callerEquals(\"Tracker.dropSSTables\", true) && " +
                                       "org.apache.cassandra.db.TrackerIndexHookTest.failsRemoval()",
                           action = "throw new RuntimeException(\"injected failure\")"),
                   @BMRule(name = "an interrupt during the handling of the failure of a group",
                           targetClass = "org.apache.cassandra.db.Keyspace",
                           targetMethod = "removeUnreadableSSTables",
                           targetLocation = "AT ENTRY",
                           condition = "org.apache.cassandra.db.TrackerIndexHookTest.interruptsAt(" +
                                       "org.apache.cassandra.db.TrackerIndexHookTest.HANDLING)",
                           action = "java.lang.Thread.currentThread().interrupt()"),
                   @BMRule(name = "the preparation of the obsoletion of a removal",
                           targetClass = "org.apache.cassandra.db.lifecycle.Helpers",
                           targetMethod = "prepareForObsoletion",
                           targetLocation = "AT EXIT",
                           condition = "callerEquals(\"Tracker.dropSSTables\", true) && " +
                                       "org.apache.cassandra.db.TrackerIndexHookTest.failsRemoval() && " +
                                       "org.apache.cassandra.db.TrackerIndexHookTest.preparationFails",
                           action = "return new RuntimeException(\"injected preparation failure\")"),
                   @BMRule(name = "a removal",
                           targetClass = "org.apache.cassandra.db.lifecycle.Tracker",
                           targetMethod = "dropSSTables(com.google.common.base.Predicate, " +
                                          "org.apache.cassandra.db.compaction.OperationType, java.lang.Throwable)",
                           targetLocation = "AT ENTRY",
                           action = "org.apache.cassandra.db.TrackerIndexHookTest.removing($0.metadata.keyspace)"),
                   @BMRule(name = "the incremental backup of imported sstables",
                           targetClass = "org.apache.cassandra.db.lifecycle.Tracker",
                           targetMethod = "maybeIncrementallyBackup",
                           targetLocation = "AT ENTRY",
                           condition = "$0.metadata.keyspace.equals(\"" + CQLTester.KEYSPACE + "\") && " +
                                       "org.apache.cassandra.db.TrackerIndexHookTest.failsAt(" +
                                       "org.apache.cassandra.db.TrackerIndexHookTest.BACKUP)",
                           action = "throw new RuntimeException(\"injected failure\")"),
                   @BMRule(name = "the addition of imported sstables to the view",
                           targetClass = "org.apache.cassandra.db.lifecycle.Tracker",
                           targetMethod = "addSSTablesInternal",
                           targetLocation = "AT ENTRY",
                           condition = "$0.metadata.keyspace.equals(\"" + CQLTester.KEYSPACE + "\") && " +
                                       "org.apache.cassandra.db.TrackerIndexHookTest.failsAt(" +
                                       "org.apache.cassandra.db.TrackerIndexHookTest.IMPORT)",
                           action = "throw new RuntimeException(\"injected failure\")"),
                   @BMRule(name = "an interrupt before the hook",
                           targetClass = "org.apache.cassandra.index.SecondaryIndexManager",
                           targetMethod = "onSSTablesCommitting",
                           targetLocation = "AT ENTRY",
                           condition = "$0.baseCfs.getKeyspaceName().equals(\"" + CQLTester.KEYSPACE + "\") && " +
                                       "org.apache.cassandra.db.TrackerIndexHookTest.interruptsAt(" +
                                       "org.apache.cassandra.db.TrackerIndexHookTest.HOOK)",
                           action = "java.lang.Thread.currentThread().interrupt()"),
                   @BMRule(name = "the end of the hook",
                           targetClass = "org.apache.cassandra.index.SecondaryIndexManager",
                           targetMethod = "onSSTablesCommitting",
                           targetLocation = "AT EXIT",
                           condition = "$0.baseCfs.getKeyspaceName().equals(\"" + CQLTester.KEYSPACE + "\")",
                           action = "org.apache.cassandra.db.TrackerIndexHookTest.hookReturned()"),
                   @BMRule(name = "the end of a compaction before the indexes of a dropped table are dropped",
                           targetClass = "org.apache.cassandra.index.SecondaryIndexManager",
                           targetMethod = "dropAllIndexes",
                           targetLocation = "AT ENTRY",
                           condition = "$0.baseCfs.getKeyspaceName().equals(\"" + CQLTester.KEYSPACE + "\")",
                           action = "org.apache.cassandra.db.TrackerIndexHookTest.endHeldCompaction()") })
public class TrackerIndexHookTest extends CQLTester
{
    static final String REMOVAL = "the commit of the log of a removal";
    static final String IMPORT = "the addition of imported sstables to the view";
    static final String HOOK = "the hook";
    static final String BACKUP = "the incremental backup of imported sstables";
    static final String HANDLING = "the handling of the failure of a group";

    private static volatile String failure;
    private static volatile String interruptAt;
    private static volatile String removingKeyspace;
    public static volatile boolean preparationFails;
    private static volatile int hooked;
    private static volatile LifecycleTransaction heldCompaction;
    private static volatile boolean interruptedAfterTheHook;

    private final List<Path> temporaryDirectories = new ArrayList<>();
    private final Config.DiskFailurePolicy diskFailurePolicy = DatabaseDescriptor.getDiskFailurePolicy();
    private final JVMKiller killer = JVMStabilityInspector.killer();

    public static void hooked()
    {
        hooked++;
    }

    public static boolean failsAt(String point)
    {
        return point.equals(failure);
    }

    public static void removing(String keyspace)
    {
        removingKeyspace = keyspace;
    }

    /** @return whether the removal in progress is of the keyspace of the test, and should fail its log */
    public static boolean failsRemoval()
    {
        return REMOVAL.equals(failure) && KEYSPACE.equals(removingKeyspace);
    }

    public static boolean interruptsAt(String point)
    {
        return point.equals(interruptAt);
    }

    public static void hookReturned()
    {
        interruptedAfterTheHook = Thread.currentThread().isInterrupted();
    }

    /** Starts a compaction without outputs and stops it before its commit: its inputs have left the live set. */
    private static void holdCommittingCompaction(Tracker tracker, Set<SSTableReader> sstables)
    {
        heldCompaction = tracker.tryModify(sstables, OperationType.COMPACTION);
        heldCompaction.obsoleteOriginals();
        heldCompaction.checkpoint();
    }

    public static void endHeldCompaction()
    {
        LifecycleTransaction held = heldCompaction;
        heldCompaction = null;
        if (held != null)
            held.close();
    }

    @After
    public void clear()
    {
        failure = null;
        interruptAt = null;
        preparationFails = false;
        hooked = 0;
        endHeldCompaction();
        HookGroup.interrupt = false;
        HookGroup.failure = null;
        HookGroup.abortFailure = null;
        HookGroup.duringCall = null;
        HookGroup.told.clear();
        interruptedAfterTheHook = false;
        JVMStabilityInspector.replaceKiller(killer);
        Thread.interrupted();
        DatabaseDescriptor.setDiskFailurePolicy(diskFailurePolicy);
        FileUtils.setFSErrorHandler(null);
        DisallowedDirectories.clearUnwritableUnsafe();
        DisallowedDirectories.clearUnreadableUnsafe();
        for (Path directory : temporaryDirectories)
            PathUtils.deleteQuietly(directory);
        temporaryDirectories.clear();
    }

    @Test
    public void truncateTellsOnceAfterTheSSTablesLeftTheView()
    {
        HookGroup group = createIndexedTable();
        Set<SSTableReader> truncated = writeSSTables(3);
        getCurrentColumnFamilyStore().truncateBlocking();

        assertTrue(live().isEmpty());
        assertRemoving(group, OperationType.TRUNCATE_TABLE, truncated);
        assertTrue(group.calls.to("onTransactionAborted").isEmpty());
    }

    @Test
    public void truncateOfATableWithoutSSTablesDoesNotTell()
    {
        HookGroup group = createIndexedTable();
        getCurrentColumnFamilyStore().truncateBlocking();

        assertEquals(0, hooked);
        assertTrue(group.calls.to("onSSTablesCommitting").isEmpty());
    }

    @Test
    public void dropOfTheTableTellsOnceAfterTheSSTablesLeftTheView()
    {
        HookGroup group = createIndexedTable();
        Set<SSTableReader> dropped = writeSSTables(2);
        schemaChange(formatQuery("DROP TABLE %s"));

        assertRemoving(group, OperationType.DROP_TABLE, dropped);
        assertTrue(group.calls.to("onTransactionAborted").isEmpty());
    }

    @Test
    public void removalOfATableWithoutObserversDoesNotTell()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        writeSSTables(2);
        getCurrentColumnFamilyStore().truncateBlocking();

        assertTrue(live().isEmpty());
        assertEquals(0, hooked);
    }

    @Test
    public void removalWhoseLogFailsPutsTheSSTablesBackAndTellsOfTheAbort()
    {
        HookGroup group = createIndexedTable();
        Set<SSTableReader> kept = writeSSTables(2);
        failure = REMOVAL;
        Assertions.assertThatThrownBy(() -> getCurrentColumnFamilyStore().truncateBlocking())
                  .hasStackTraceContaining("injected failure");
        failure = null;

        assertEquals(kept, live());
        TimeUUID id = assertRemoving(group, OperationType.TRUNCATE_TABLE, kept);
        assertEquals(List.of(List.of(id)), group.calls.to("onTransactionAborted"));
    }

    @Test
    public void removalWhosePreparationAndLogFailPutsTheSSTablesBackAndTellsOfTheAbort()
    {
        HookGroup group = createIndexedTable();
        Set<SSTableReader> kept = writeSSTables(2);
        failure = REMOVAL;
        preparationFails = true;
        Assertions.assertThatThrownBy(() -> getCurrentColumnFamilyStore().truncateBlocking())
                  .hasStackTraceContaining("injected preparation failure")
                  .hasStackTraceContaining("injected failure")
                  .satisfies(t -> assertFalse(Throwables.getStackTraceAsString(t).contains("Self-suppression")));
        failure = null;

        assertEquals(kept, live());
        TimeUUID id = assertRemoving(group, OperationType.TRUNCATE_TABLE, kept);
        assertEquals(List.of(List.of(id)), group.calls.to("onTransactionAborted"));
    }

    @Test
    public void outOfMemoryInTheCallOfARemovalPutsTheSSTablesBackAndTellsOfTheAbort()
    {
        HookGroup group = createIndexedTable();
        Set<SSTableReader> kept = writeSSTables(2);
        HookGroup.failure = new OutOfMemoryError("index out of memory");
        assertOutOfMemory(() -> getCurrentColumnFamilyStore().truncateBlocking());

        assertEquals(kept, live());
        TimeUUID id = assertRemoving(group, OperationType.TRUNCATE_TABLE, kept);
        assertEquals(List.of(List.of(id)), group.calls.to("onTransactionAborted"));
    }

    @Test
    public void interruptDuringTheCallOfARemovalIsDroppedAndTheRemovalCompletes()
    {
        HookGroup group = createIndexedTable();
        Set<SSTableReader> truncated = writeSSTables(2);
        HookGroup.interrupt = true;
        getCurrentColumnFamilyStore().truncateBlocking();

        assertFalse(Thread.interrupted());
        assertTrue(live().isEmpty());
        assertRemoving(group, OperationType.TRUNCATE_TABLE, truncated);
        assertTrue(group.calls.to("onTransactionAborted").isEmpty());
    }

    @Test
    public void dropOfTheTableWhoseLogFailsTellsNoAbort()
    {
        HookGroup group = createIndexedTable();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Set<SSTableReader> dropped = writeSSTables(2);
        failure = REMOVAL;
        Assertions.assertThatThrownBy(() -> cfs.invalidate(false)).hasStackTraceContaining("injected failure");
        failure = null;

        // the sstables of a dropped table are notified as removed, not put back
        assertTrue(cfs.getLiveSSTables().isEmpty());
        assertRemoving(group, OperationType.DROP_TABLE, dropped);
        assertTrue(group.calls.to("onTransactionAborted").isEmpty());
    }

    @Test
    public void dropOfTheTableTellsOfEachSSTableOnceWhenACompactionEndsAfterIt()
    {
        HookGroup group = createIndexedTable();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Set<SSTableReader> sstables = writeSSTables(3);
        SSTableReader compacting = sstables.iterator().next();
        heldCompaction = cfs.getTracker().tryModify(compacting, OperationType.COMPACTION);
        assertTrue(heldCompaction != null);
        // the compaction ends once the table has removed the other sstables, while its indexes are still there
        schemaChange(formatQuery("DROP TABLE %s"));

        assertNull(heldCompaction);
        assertEquals(2, hooked);
        List<List<Object>> calls = group.calls.to("onSSTablesCommitting");
        assertEquals(2, calls.size());
        assertEquals(OperationType.DROP_TABLE, calls.get(0).get(1));
        assertEquals(Sets.difference(sstables, Set.of(compacting)), sstables(calls.get(0).get(3)));
        assertEquals(OperationType.DROP_TABLE, calls.get(1).get(1));
        assertEquals(Set.of(compacting), sstables(calls.get(1).get(3)));
        assertEquals(List.of(), group.unexpectedAtTheCall);
        assertTrue(group.calls.to("onTransactionAborted").isEmpty());
    }

    @Test
    public void removalOfAnUnreadableDirectoryTellsOnceOfTheSSTablesThatAreNotCompacting()
    {
        HookGroup group = createIndexedTable();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Set<SSTableReader> sstables = writeSSTables(3);
        SSTableReader compacting = sstables.iterator().next();
        heldCompaction = cfs.getTracker().tryModify(compacting, OperationType.COMPACTION);
        cfs.getTracker().removeUnreadableSSTables(compacting.descriptor.directory);

        assertEquals(Set.of(compacting), live());
        assertRemoving(group, OperationType.REMOVE_UNREADEABLE, Sets.difference(sstables, Set.of(compacting)));
        assertTrue(group.calls.to("onTransactionAborted").isEmpty());
    }

    @Test
    public void removalOfAnUnreadableDirectoryWhoseLogFailsPutsTheSSTablesBackAndTellsOfTheAbort()
    {
        HookGroup group = createIndexedTable();
        Set<SSTableReader> kept = writeSSTables(2);
        failure = REMOVAL;
        File directory = kept.iterator().next().descriptor.directory;
        Assertions.assertThatThrownBy(() -> getCurrentColumnFamilyStore().getTracker()
                                                                         .removeUnreadableSSTables(directory))
                  .hasStackTraceContaining("injected failure");
        failure = null;

        assertEquals(kept, live());
        TimeUUID id = assertRemoving(group, OperationType.REMOVE_UNREADEABLE, kept);
        assertEquals(List.of(List.of(id)), group.calls.to("onTransactionAborted"));
    }

    @Test
    public void removalThatTheFailureOfAGroupLeadsToIsToldBeforeItsLogFinishesOnceEveryGroupWasToldOfTheCall()
    {
        HookGroup group = createIndexedTable();
        HookGroup second = addSecondGroup(group);
        Set<SSTableReader> unreadable = writeSSTables(2);
        FSReadError error = unreadableUnderBestEffort(unreadable);
        // the first group that fails removes the sstables, the other finds the directory already unreadable
        HookGroup.duringCall = operation -> {
            if (operation == OperationType.FLUSH)
                throw error;
        };
        Set<SSTableReader> flushed = flushAndTellOfARemoval(unreadable);

        assertEquals(List.of(OperationType.FLUSH, OperationType.FLUSH,
                             OperationType.REMOVE_UNREADEABLE, OperationType.REMOVE_UNREADEABLE), toldOperations());
        for (HookGroup each : List.of(group, second))
        {
            List<List<Object>> calls = each.calls.to("onSSTablesCommitting");
            assertEquals(2, calls.size());
            assertEquals(flushed, sstables(calls.get(0).get(4)));
            assertEquals(unreadable, sstables(calls.get(1).get(3)));
            // told before the log of the removal finished, and no tracker notification during a call
            assertEquals(List.of(), each.unexpectedAtTheCall);
            assertTrue(each.calls.to("onTransactionAborted").isEmpty());
        }
    }

    @Test
    public void removalThatTheFailureOfAGroupLeadsToAndWhoseLogFailsDoesNotFailTheOperation()
    {
        HookGroup group = createIndexedTable();
        HookGroup second = addSecondGroup(group);
        Set<SSTableReader> unreadable = writeSSTables(2);
        FSReadError error = unreadableUnderBestEffort(unreadable);
        HookGroup.duringCall = operation -> {
            if (operation == OperationType.FLUSH)
                throw error;
        };
        failure = REMOVAL;
        execute("INSERT INTO %s (k, v) VALUES (?, ?)", 1000, 1000);
        flush();
        failure = null;

        // the flush completed, and the removal put the sstables back
        Set<SSTableReader> live = live();
        assertEquals(3, live.size());
        assertTrue(live.containsAll(unreadable));
        assertEquals(List.of(OperationType.FLUSH, OperationType.FLUSH,
                             OperationType.REMOVE_UNREADEABLE, OperationType.REMOVE_UNREADEABLE), toldOperations());
        for (HookGroup each : List.of(group, second))
        {
            List<List<Object>> calls = each.calls.to("onSSTablesCommitting");
            assertEquals(unreadable, sstables(calls.get(1).get(3)));
            assertEquals(List.of(List.of(calls.get(1).get(0))), each.calls.to("onTransactionAborted"));
            assertEquals(List.of(), each.unexpectedAtTheCall);
        }
    }

    @Test
    public void removalOfAnotherTableThatTheFailureOfAGroupLeadsToIsToldToThatTableOnly()
    {
        HookGroup group = createIndexedTable();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        HookGroup other = createIndexedTable();
        Set<SSTableReader> unreadable = writeSSTables(2);
        group.clear();
        FSReadError error = unreadableUnderBestEffort(unreadable);
        HookGroup.duringCall = operation -> {
            if (operation == OperationType.FLUSH)
                throw error;
        };
        executeFormattedQuery(String.format("INSERT INTO %s.%s (k, v) VALUES (1000, 1000)",
                                            KEYSPACE, table.getTableName()));
        table.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);

        assertEquals(1, table.getLiveSSTables().size());
        assertTrue(live().isEmpty());
        assertEquals(List.of(List.of(group, OperationType.FLUSH), List.of(other, OperationType.REMOVE_UNREADEABLE)),
                     HookGroup.told);
        assertEquals(unreadable, sstables(Iterables.getOnlyElement(other.calls.to("onSSTablesCommitting")).get(3)));
        assertEquals(List.of(), group.unexpectedAtTheCall);
        assertEquals(List.of(), other.unexpectedAtTheCall);
    }

    @Test
    public void interruptDuringTheHandlingOfAFailureFailsTheRemovalAndIsDroppedAfterIt()
    {
        HookGroup group = createIndexedTable();
        HookGroup second = addSecondGroup(group);
        Set<SSTableReader> unreadable = writeSSTables(2);
        FSReadError error = unreadableUnderBestEffort(unreadable);
        HookGroup.duringCall = operation -> {
            if (operation == OperationType.FLUSH)
                throw error;
        };
        interruptAt = HANDLING;
        execute("INSERT INTO %s (k, v) VALUES (?, ?)", 1000, 1000);
        flush();
        interruptAt = null;

        // the interrupt failed the log of the removal, which put the sstables back, and the flush completed
        assertFalse(Thread.interrupted());
        Set<SSTableReader> live = live();
        assertEquals(3, live.size());
        assertTrue(live.containsAll(unreadable));
        assertEquals(List.of(OperationType.FLUSH, OperationType.FLUSH,
                             OperationType.REMOVE_UNREADEABLE, OperationType.REMOVE_UNREADEABLE), toldOperations());
        for (HookGroup each : List.of(group, second))
        {
            assertEquals(1, each.calls.to("onTransactionAborted").size());
            assertEquals(List.of(), each.unexpectedAtTheCall);
        }
    }

    @Test
    public void groupThatHandsAFailureToTheInspectorDuringItsCallIsLogged()
    {
        HookGroup group = createIndexedTable();
        Set<SSTableReader> unreadable = writeSSTables(1);
        FSReadError error = unreadableUnderBestEffort(unreadable);
        // as a read of the group that meets the error and has it handled in place
        HookGroup.duringCall = operation -> {
            if (operation == OperationType.FLUSH)
                JVMStabilityInspector.inspectThrowable(error);
        };
        Logger logger = (Logger) LoggerFactory.getLogger(SecondaryIndexManager.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try
        {
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", 1000, 1000);
            flush();
        }
        finally
        {
            logger.detachAppender(appender);
        }

        // the removal reached the group during its call, and that was logged
        assertTrue(group.unexpectedAtTheCall.contains("called again during its call for " +
                                                      OperationType.REMOVE_UNREADEABLE));
        List<String> errors = new ArrayList<>();
        for (ILoggingEvent event : appender.list)
        {
            if (event.getLevel() == Level.ERROR && event.getFormattedMessage().contains("during its call"))
                errors.add(event.getFormattedMessage());
        }
        assertEquals(1, errors.size());
        assertTrue(errors.get(0).contains(HookGroup.class.getName()));
    }

    @Test
    public void removalThatTheFailureOfAGroupAtTheCommitOfACompactionLeadsToSkipsItsSSTables()
    {
        HookGroup group = createIndexedTable();
        HookGroup second = addSecondGroup(group);
        Set<SSTableReader> sstables = writeSSTables(3);
        List<SSTableReader> compacted = new ArrayList<>(sstables).subList(0, 2);
        Set<SSTableReader> other = Sets.difference(sstables, ImmutableSet.copyOf(compacted));
        FSReadError error = unreadableUnderBestEffort(sstables);
        HookGroup.duringCall = operation -> {
            if (operation != OperationType.REMOVE_UNREADEABLE)
                throw error;
        };
        Util.compact(getCurrentColumnFamilyStore(), compacted);

        // the compaction committed its output, which was compacting at the removal; the other sstable was removed
        Set<SSTableReader> live = live();
        assertEquals(1, live.size());
        assertTrue(Sets.intersection(live, sstables).isEmpty());
        List<OperationType> told = toldOperations();
        assertEquals(4, told.size());
        assertEquals(told.get(0), told.get(1));
        assertEquals(List.of(OperationType.REMOVE_UNREADEABLE, OperationType.REMOVE_UNREADEABLE), told.subList(2, 4));
        for (HookGroup each : List.of(group, second))
        {
            List<List<Object>> calls = each.calls.to("onSSTablesCommitting");
            assertEquals(ImmutableSet.copyOf(compacted), sstables(calls.get(0).get(3)));
            assertEquals(live, sstables(calls.get(0).get(4)));
            assertEquals(other, sstables(calls.get(1).get(3)));
            // a compaction commits once its output is live: the only finding at the call is that output
            assertEquals(List.of("output in the view " + Iterables.getOnlyElement(live)), each.unexpectedAtTheCall);
        }
    }

    @Test
    public void outOfMemoryAmongTheSuppressedAfterAnInterruptFailsTheTransaction()
    {
        HookGroup group = createIndexedTable();
        Set<SSTableReader> kept = writeSSTables(2);
        RuntimeException failure = new RuntimeException("index failure");
        failure.addSuppressed(new InterruptedException("a wait of the index"));
        failure.addSuppressed(new OutOfMemoryError("index out of memory"));
        HookGroup.duringCall = operation -> {
            throw failure;
        };
        assertOutOfMemory(() -> getCurrentColumnFamilyStore().truncateBlocking());

        assertEquals(kept, live());
        TimeUUID id = assertRemoving(group, OperationType.TRUNCATE_TABLE, kept);
        assertEquals(List.of(List.of(id)), group.calls.to("onTransactionAborted"));
    }

    @Test
    public void diskFailurePolicyDieStopsTheNodeOnceEveryGroupWasToldOfTheCall()
    {
        HookGroup group = createIndexedTable();
        addSecondGroup(group);
        Set<SSTableReader> sstables = writeSSTables(1);
        FSReadError error = unreadableUnderBestEffort(sstables);
        DatabaseDescriptor.setDiskFailurePolicy(Config.DiskFailurePolicy.die);
        List<List<OperationType>> toldAtTheKill = new CopyOnWriteArrayList<>();
        List<Integer> liveAtTheKill = new CopyOnWriteArrayList<>();
        JVMStabilityInspector.replaceKiller((t, quiet) -> {
            toldAtTheKill.add(toldOperations());
            liveAtTheKill.add(live().size());
        });
        HookGroup.duringCall = operation -> {
            if (operation == OperationType.FLUSH)
                throw error;
        };
        execute("INSERT INTO %s (k, v) VALUES (?, ?)", 1000, 1000);
        flush();

        // every kill comes once both groups were told of the flush; nothing is removed
        assertFalse(toldAtTheKill.isEmpty());
        for (List<OperationType> told : toldAtTheKill)
            assertEquals(List.of(OperationType.FLUSH, OperationType.FLUSH), told);
        // and before the flush goes on: its sstable is not live yet
        for (int size : liveAtTheKill)
            assertEquals(1, size);
        assertEquals(2, live().size());
    }

    @Test
    public void outOfMemoryOfAGroupLeavesTheNextCallOnTheThreadUnchanged()
    {
        HookGroup group = createIndexedTable();
        Set<SSTableReader> sstables = writeSSTables(2);
        HookGroup.failure = new OutOfMemoryError("index out of memory");
        assertOutOfMemory(() -> getCurrentColumnFamilyStore().truncateBlocking());
        HookGroup.failure = null;
        assertEquals(sstables, live());

        getCurrentColumnFamilyStore().truncateBlocking();
        assertTrue(live().isEmpty());
        List<List<Object>> calls = group.calls.to("onSSTablesCommitting");
        assertEquals(2, calls.size());
        assertEquals(sstables, sstables(calls.get(1).get(3)));
        // told before the log of the second removal finished
        assertEquals(List.of(), group.unexpectedAtTheCall);
        assertEquals(1, group.calls.to("onTransactionAborted").size());
    }

    private HookGroup addSecondGroup(HookGroup group)
    {
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'", SecondHookIndex.class.getName()));
        return (HookGroup) Iterables.getOnlyElement(Sets.difference(
            ImmutableSet.copyOf(getCurrentColumnFamilyStore().indexManager.listIndexGroups()), Set.of(group)));
    }

    private static List<OperationType> toldOperations()
    {
        List<OperationType> operations = new ArrayList<>();
        for (List<Object> call : HookGroup.told)
            operations.add((OperationType) call.get(1));
        return operations;
    }

    /** @return a read error of the directory of the sstables, which removes them under the best_effort policy */
    private FSReadError unreadableUnderBestEffort(Set<SSTableReader> sstables)
    {
        DatabaseDescriptor.setDiskFailurePolicy(Config.DiskFailurePolicy.best_effort);
        FileUtils.setFSErrorHandler(new DefaultFSErrorHandler());
        File dataFile = sstables.iterator().next().descriptor.fileFor(Components.DATA);
        return new FSReadError(new IOException("unreadable index file"), dataFile);
    }

    /** @return the sstable of a flush whose call of the groups removed the {@code unreadable} sstables */
    private Set<SSTableReader> flushAndTellOfARemoval(Set<SSTableReader> unreadable)
    {
        HookGroup.told.clear();
        execute("INSERT INTO %s (k, v) VALUES (?, ?)", 1000, 1000);
        flush();

        Set<SSTableReader> flushed = live();
        assertEquals(1, flushed.size());
        assertTrue(Sets.intersection(flushed, unreadable).isEmpty());
        assertEquals(2, hooked);
        return flushed;
    }

    @Test
    public void interruptBeforeTheCallOfARemovalIsSetAgainAfterIt()
    {
        HookGroup group = createIndexedTable();
        Set<SSTableReader> kept = writeSSTables(2);
        interruptAt = HOOK;
        try
        {
            // the interrupt fails the log of the removal, as on a table without observers
            Assertions.assertThatThrownBy(() -> getCurrentColumnFamilyStore().truncateBlocking())
                      .hasRootCauseInstanceOf(ClosedByInterruptException.class);
        }
        finally
        {
            Thread.interrupted();
        }

        assertTrue(interruptedAfterTheHook);
        assertEquals(kept, live());
        TimeUUID id = assertRemoving(group, OperationType.TRUNCATE_TABLE, kept);
        assertEquals(List.of(List.of(id)), group.calls.to("onTransactionAborted"));
    }

    @Test
    public void importTellsOnceBeforeTheSSTablesEnterTheView() throws IOException
    {
        HookGroup group = createIndexedTable();
        Path directory = moveOut(writeSSTables(2));
        assertEquals(List.of(), importFrom(directory));

        Set<SSTableReader> imported = live();
        assertEquals(2, imported.size());
        assertAdding(group, imported);
        assertEquals(20, execute("SELECT * FROM %s").size());
    }

    @Test
    public void importOfSeveralDirectoriesTellsOnce() throws IOException
    {
        HookGroup group = createIndexedTable();
        Path first = moveOut(writeSSTables(1));
        Path second = moveOut(writeSSTables(2, 100));
        assertEquals(List.of(), importFrom(first, second));

        Set<SSTableReader> imported = live();
        assertEquals(3, imported.size());
        assertAdding(group, imported);
    }

    @Test
    public void importTellsOfTheSSTablesOfTheDirectoriesItRead() throws IOException
    {
        HookGroup group = createIndexedTable();
        Path readable = moveOut(writeSSTables(1));
        Path corrupt = moveOut(writeSSTables(1, 100));
        try (DirectoryStream<Path> files = Files.newDirectoryStream(corrupt))
        {
            for (Path file : files)
            {
                if (file.toString().endsWith("-Statistics.db"))
                    Files.write(file, new byte[]{ 'z', 'z' });
            }
        }
        assertEquals(List.of(corrupt.toString()), importFrom(readable, corrupt));

        Set<SSTableReader> imported = live();
        assertEquals(1, imported.size());
        assertAdding(group, imported);
    }

    @Test
    public void importOfADirectoryThatDoesNotExistDoesNotTell()
    {
        HookGroup group = createIndexedTable();
        Path missing = new File(getCurrentColumnFamilyStore().getDirectories().getDirectoryForNewSSTables().parent(),
                                "missing-" + currentTable()).toPath();
        Assertions.assertThatThrownBy(() -> importFrom(missing)).hasMessageContaining("does not exist");

        assertEquals(0, hooked);
        assertTrue(group.calls.to("onSSTablesCommitting").isEmpty());
    }

    @Test
    public void importOfATableWithoutObserversDoesNotTell() throws IOException
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        Path directory = moveOut(writeSSTables(2));
        assertEquals(List.of(), importFrom(directory));

        assertEquals(2, live().size());
        assertEquals(0, hooked);
    }

    @Test
    public void interruptBeforeTheCallOfAnImportIsSetAgainAfterIt() throws IOException
    {
        HookGroup group = createIndexedTable();
        Path directory = moveOut(writeSSTables(2));
        interruptAt = HOOK;
        List<String> failed;
        try
        {
            failed = importFrom(directory);
        }
        finally
        {
            Thread.interrupted();
        }

        assertTrue(interruptedAfterTheHook);
        assertEquals(List.of(), failed);
        Set<SSTableReader> imported = live();
        assertEquals(2, imported.size());
        assertAdding(group, imported);
    }

    @Test
    public void importThatFailsOnceItsSSTablesAreLiveDoesNotTellOfAnAbort() throws IOException
    {
        HookGroup group = createIndexedTable();
        Path directory = moveOut(writeSSTables(1));
        failure = BACKUP;
        Assertions.assertThatThrownBy(() -> importFrom(directory)).hasStackTraceContaining("injected failure");
        failure = null;

        // live, without the notification of their addition
        Set<SSTableReader> imported = live();
        assertEquals(1, imported.size());
        assertAdding(group, imported);
    }

    @Test
    public void importThatFailsBeforeItsSSTablesReachTheViewTellsOfTheAbort() throws IOException
    {
        HookGroup group = createIndexedTable();
        Path directory = moveOut(writeSSTables(1));
        failure = IMPORT;
        Assertions.assertThatThrownBy(() -> importFrom(directory)).hasStackTraceContaining("injected failure");
        failure = null;

        assertImportAborted(group);
    }

    @Test
    public void importThatFailsWhileACompactionCommitsItsSSTablesDoesNotTellOfAnAbort() throws IOException
    {
        HookGroup group = createIndexedTable();
        Tracker tracker = getCurrentColumnFamilyStore().getTracker();
        Path directory = moveOut(writeSSTables(1));
        INotificationConsumer compactsAndFails = (notification, sender) -> {
            if (!(notification instanceof SSTableAddedNotification))
                return;
            holdCommittingCompaction(tracker, live());
            throw new RuntimeException("injected failure");
        };
        tracker.subscribe(compactsAndFails);
        try
        {
            Assertions.assertThatThrownBy(() -> importFrom(directory)).hasStackTraceContaining("injected failure");
        }
        finally
        {
            tracker.unsubscribe(compactsAndFails);
        }
        assertTrue(live().isEmpty());

        // the compaction gives up
        endHeldCompaction();
        Set<SSTableReader> imported = live();
        assertEquals(1, imported.size());
        assertAdding(group, imported);
        assertTrue(group.calls.to("onTransactionAborted").isEmpty());
    }

    @Test
    public void outOfMemoryInTheAbortOfAnImportIsAddedToItsFailure() throws IOException
    {
        HookGroup group = createIndexedTable();
        Path directory = moveOut(writeSSTables(1));
        failure = IMPORT;
        HookGroup.abortFailure = new OutOfMemoryError("index out of memory");
        assertOutOfMemory(() -> importFrom(directory)).hasStackTraceContaining("injected failure");

        assertImportAborted(group);
    }

    @Test
    public void sameOutOfMemoryInTheCallAndInTheAbortOfAnImportFailsIt() throws IOException
    {
        HookGroup group = createIndexedTable();
        Path directory = moveOut(writeSSTables(1));
        HookGroup.failure = new OutOfMemoryError("index out of memory");
        HookGroup.abortFailure = HookGroup.failure;
        assertOutOfMemory(() -> importFrom(directory))
        .satisfies(e -> assertFalse(Throwables.getStackTraceAsString(e).contains("Self-suppression")));

        assertImportAborted(group);
    }

    @Test
    public void outOfMemoryInTheCallOfAnImportFailsItAndTellsOfTheAbort() throws IOException
    {
        HookGroup group = createIndexedTable();
        Path directory = moveOut(writeSSTables(1));
        HookGroup.failure = new OutOfMemoryError("index out of memory");
        assertOutOfMemory(() -> importFrom(directory));

        assertImportAborted(group);
    }

    @Test
    public void interruptDuringTheCallOfAnImportIsDroppedAndTheImportCompletes() throws IOException
    {
        HookGroup group = createIndexedTable();
        Path directory = moveOut(writeSSTables(1));
        HookGroup.interrupt = true;
        assertEquals(List.of(), importFrom(directory));

        assertFalse(Thread.interrupted());
        assertAdding(group, live());
        assertEquals(1, live().size());
    }

    /**
     * Runs an operation whose index group runs out of memory, and checks that the operation fails with that error; the
     * default handler of an {@link OutOfMemoryError} removes the shutdown hooks of the process: this one only rethrows
     * it.
     */
    public static AbstractThrowableAssert<?, ? extends Throwable> assertOutOfMemory(ThrowingCallable operation)
    {
        BiConsumer<Throwable, Boolean> handler = JVMStabilityInspector.getGlobalErrorHandler();
        // as the default handler, without its heap dump and forced error
        JVMStabilityInspector.setGlobalErrorHandler((t, uncaught) -> {
            if (t instanceof OutOfMemoryError)
                throw (OutOfMemoryError) t;
            if (t instanceof InterruptedException)
                throw new UncheckedInterruptedException((InterruptedException) t);
        });
        try
        {
            return Assertions.assertThatThrownBy(operation).hasStackTraceContaining("index out of memory");
        }
        finally
        {
            JVMStabilityInspector.setGlobalErrorHandler(handler);
            HookGroup.failure = null;
        }
    }

    private HookGroup createIndexedTable()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'", HookIndex.class.getName()));
        HookGroup group = groupOf(getCurrentColumnFamilyStore());
        // the build of the index flushed the table, which told the group
        group.clear();
        hooked = 0;
        HookGroup.told.clear();
        return group;
    }

    public static HookGroup groupOf(ColumnFamilyStore cfs)
    {
        return (HookGroup) Iterables.getOnlyElement(cfs.indexManager.listIndexGroups());
    }

    private Set<SSTableReader> writeSSTables(int count)
    {
        return writeSSTables(count, 0);
    }

    /** @return the live sstables, after writing {@code count} more with 10 rows each from the key {@code from} on */
    private Set<SSTableReader> writeSSTables(int count, int from)
    {
        int key = from;
        for (int sstable = 0; sstable < count; sstable++)
        {
            for (int row = 0; row < 10; row++, key++)
                execute("INSERT INTO %s (k, v) VALUES (?, ?)", key, key);
            flush();
        }
        // the flushes told the groups too
        for (Index.Group group : getCurrentColumnFamilyStore().indexManager.listIndexGroups())
        {
            if (group instanceof HookGroup)
                ((HookGroup) group).clear();
        }
        hooked = 0;
        HookGroup.told.clear();
        return live();
    }

    /**
     * Removes the sstables from the view and moves their files to a directory of their own.
     *
     * @return that directory
     */
    private Path moveOut(Set<SSTableReader> sstables) throws IOException
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.clearUnsafe();
        Path directory = Files.createTempDirectory("hook-import");
        temporaryDirectories.add(directory);
        String table = cfs.getDirectories().getDirectoryForNewSSTables().name();
        Path target = Files.createDirectories(directory.resolve(KEYSPACE).resolve(table));
        for (SSTableReader sstable : sstables)
        {
            sstable.selfRef().release();
            for (File file : sstable.descriptor.directory.tryList())
            {
                if (file.toUri().toString().contains(sstable.descriptor.baseFileUri()))
                    Files.move(file.toPath(), target.resolve(file.name()));
            }
        }
        assertTrue(live().isEmpty());
        return target;
    }

    private List<String> importFrom(Path... directories)
    {
        ImmutableSet.Builder<String> paths = ImmutableSet.builder();
        for (Path directory : directories)
            paths.add(directory.toString());
        SSTableImporter.Options options = SSTableImporter.Options.options(paths.build()).build();
        return new SSTableImporter(getCurrentColumnFamilyStore()).importNewSSTables(options);
    }

    private Set<SSTableReader> live()
    {
        return ImmutableSet.copyOf(getCurrentColumnFamilyStore().getLiveSSTables());
    }

    @SuppressWarnings("unchecked")
    private static Set<SSTableReader> sstables(Object collection)
    {
        return ImmutableSet.copyOf((Collection<SSTableReader>) collection);
    }

    /** @return the id of the transaction */
    private static TimeUUID assertRemoving(HookGroup group, OperationType operation, Set<SSTableReader> removed)
    {
        assertEquals(1, hooked);
        List<Object> call = Iterables.getOnlyElement(group.calls.to("onSSTablesCommitting"));
        assertEquals(operation, call.get(1));
        assertNull(call.get(2));
        assertEquals(removed, sstables(call.get(3)));
        assertEquals(Set.of(), sstables(call.get(4)));
        assertNull(call.get(5));
        assertEquals(List.of(), group.unexpectedAtTheCall);
        return (TimeUUID) call.get(0);
    }

    private static void assertAdding(HookGroup group, Set<SSTableReader> added)
    {
        assertEquals(1, hooked);
        List<Object> call = Iterables.getOnlyElement(group.calls.to("onSSTablesCommitting"));
        assertEquals(OperationType.UNKNOWN, call.get(1));
        assertNull(call.get(2));
        assertEquals(Set.of(), sstables(call.get(3)));
        assertEquals(added, sstables(call.get(4)));
        assertNull(call.get(5));
        assertEquals(List.of(), group.unexpectedAtTheCall);
        // the sstables reached the view
        assertTrue(group.calls.to("onTransactionAborted").isEmpty());
    }

    /** The group was told of one import, whose sstables are not live, and of its abort. */
    private void assertImportAborted(HookGroup group)
    {
        assertTrue(live().isEmpty());
        Object id = Iterables.getOnlyElement(group.calls.to("onSSTablesCommitting")).get(0);
        assertEquals(List.of(List.of(id)), group.calls.to("onTransactionAborted"));
    }

    public static class HookIndex extends StubIndex
    {
        private final ColumnFamilyStore baseCfs;

        public HookIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
            this.baseCfs = baseCfs;
        }

        @Override
        public void register(IndexRegistry registry)
        {
            registry.registerIndex(this, new Index.Group.Key(baseCfs.metadata().id), () -> new HookGroup(baseCfs));
        }
    }

    /** A second index whose group is not that of {@link HookIndex}. */
    public static class SecondHookIndex extends StubIndex
    {
        private final ColumnFamilyStore baseCfs;

        public SecondHookIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
            this.baseCfs = baseCfs;
        }

        @Override
        public void register(IndexRegistry registry)
        {
            registry.registerIndex(this, new Index.Group.Key(SecondHookIndex.class), () -> new HookGroup(baseCfs));
        }
    }

    /**
     * Records the calls, checks at each call that the sstables it adds are not in the view yet and that those it
     * removes have left it but are not released yet, that it is not called again and gets no tracker notification
     * during a call, and interrupts the thread or throws if the test asks.
     */
    public static class HookGroup extends StubIndexGroup
    {
        public static volatile boolean interrupt;
        public static volatile Error failure;
        public static volatile Error abortFailure;
        /** Run by every call, inside it, with the operation. */
        public static volatile Consumer<OperationType> duringCall;
        /** The group and the operation of every call, in order. */
        public static final List<List<Object>> told = new CopyOnWriteArrayList<>();

        private final ColumnFamilyStore baseCfs;
        public final List<String> unexpectedAtTheCall = new CopyOnWriteArrayList<>();
        private int depth;
        private volatile Thread inCall;

        public HookGroup(ColumnFamilyStore baseCfs)
        {
            this.baseCfs = baseCfs;
            baseCfs.getTracker().subscribe((notification, sender) -> {
                if (inCall == Thread.currentThread())
                    unexpectedAtTheCall.add("tracker notification during its call: " + notification);
            });
        }

        public void clear()
        {
            calls.clear();
            unexpectedAtTheCall.clear();
        }

        @Override
        public void onSSTablesCommitting(TimeUUID transactionId,
                                         OperationType operation,
                                         StreamOperation stream,
                                         Collection<SSTableReader> inputs,
                                         Collection<SSTableReader> outputs,
                                         Memtable memtable)
        {
            super.onSSTablesCommitting(transactionId, operation, stream, inputs, outputs, memtable);
            if (++depth > 1)
                unexpectedAtTheCall.add("called again during its call for " + operation);
            inCall = Thread.currentThread();
            try
            {
                told.add(List.of(this, operation));
                check(operation, inputs, outputs);
            }
            finally
            {
                inCall = null;
                depth--;
            }
        }

        @Override
        public void onTransactionAborted(TimeUUID transactionId)
        {
            super.onTransactionAborted(transactionId);
            if (abortFailure != null)
                throw abortFailure;
        }

        private void check(OperationType operation,
                           Collection<SSTableReader> inputs,
                           Collection<SSTableReader> outputs)
        {
            if (Thread.currentThread().isInterrupted())
                unexpectedAtTheCall.add("interrupted");
            Set<SSTableReader> live = baseCfs.getTracker().getView().liveSSTables();
            for (SSTableReader output : outputs)
            {
                if (live.contains(output))
                    unexpectedAtTheCall.add("output in the view " + output);
            }
            for (SSTableReader input : inputs)
            {
                if (live.contains(input))
                    unexpectedAtTheCall.add("input in the view " + input);
                // the readers of a removal are released once its log has finished
                if (input.selfRef().globalCount() == 0)
                    unexpectedAtTheCall.add("input released " + input);
            }
            if (interrupt)
                Thread.currentThread().interrupt();
            Consumer<OperationType> during = duringCall;
            if (during != null)
                during.accept(operation);
            if (failure != null)
                throw failure;
        }
    }
}
