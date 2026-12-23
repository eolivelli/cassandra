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

package org.apache.cassandra.db.lifecycle;

import java.nio.ByteBuffer;
import java.nio.channels.ClosedByInterruptException;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiConsumer;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Multimap;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.dht.BootStrapper;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.index.StubIndexGroup;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPointRule;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.PathUtils;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.RangesAtEndpoint;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.streaming.PreviewKind;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.Refs;
import org.assertj.core.api.Assertions;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Tests that a {@link LifecycleTransaction} of a table tells the index groups that observe its transactions which
 * sstables it removes and adds, once, before its log commits, and that it tells them when it aborts after that.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = { @BMRule(name = "the hook",
                           targetClass = "org.apache.cassandra.index.SecondaryIndexManager",
                           targetMethod = "onSSTablesCommitting",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "$0.baseCfs.getKeyspaceName().equals(\"" + CQLTester.KEYSPACE + "\")",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" + LifecycleTransactionIndexHookTest.HOOK + "\")"),
                   @BMRule(name = "the copies of the sstables for the hook",
                           targetClass = "org.apache.cassandra.db.lifecycle.LifecycleTransaction",
                           targetMethod = "tellIndexesOfCommit",
                           targetLocation = "AT INVOKE copyOf" + FaultPointRule.COMPILE,
                           condition = LifecycleTransactionIndexHookTest.OF_THE_TEST_KEYSPACE,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" + LifecycleTransactionIndexHookTest.COPIES + "\")"),
                   @BMRule(name = "the prepare step",
                           targetClass = "org.apache.cassandra.db.lifecycle.LifecycleTransaction",
                           targetMethod = "doPrepare",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = LifecycleTransactionIndexHookTest.OF_THE_TEST_KEYSPACE,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" + LifecycleTransactionIndexHookTest.PREPARE + "\")"),
                   @BMRule(name = "the commit of the log",
                           targetClass = "org.apache.cassandra.db.lifecycle.LifecycleTransaction",
                           targetMethod = "commitLogAndChanges",
                           targetLocation = "AT INVOKE commit" + FaultPointRule.COMPILE,
                           condition = LifecycleTransactionIndexHookTest.OF_THE_TEST_KEYSPACE,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" + LifecycleTransactionIndexHookTest.LOG_COMMIT + "\")"),
                   @BMRule(name = "after the commit of the log",
                           targetClass = "org.apache.cassandra.db.lifecycle.LifecycleTransaction",
                           targetMethod = "commitLogAndChanges",
                           targetLocation = "AFTER INVOKE commit" + FaultPointRule.COMPILE,
                           condition = LifecycleTransactionIndexHookTest.OF_THE_TEST_KEYSPACE,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" + LifecycleTransactionIndexHookTest.AFTER_LOG_COMMIT + "\")"),
                   @BMRule(name = "the restore of the originals in an abort",
                           targetClass = "org.apache.cassandra.db.lifecycle.LifecycleTransaction",
                           targetMethod = "abortChanges",
                           targetLocation = "AT INVOKE restoreUpdatedOriginals" + FaultPointRule.COMPILE,
                           condition = LifecycleTransactionIndexHookTest.OF_THE_TEST_KEYSPACE,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" + LifecycleTransactionIndexHookTest.RESTORE + "\")"),
                   @BMRule(name = "a part of a composite transaction",
                           targetClass = "org.apache.cassandra.db.lifecycle.CompositeLifecycleTransaction",
                           targetMethod = "commitPart",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "$0.mainTransaction.tracker.cfstore != null && " +
                                       "$0.mainTransaction.tracker.cfstore.getKeyspaceName().equals(\"" + CQLTester.KEYSPACE + "\")",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" + LifecycleTransactionIndexHookTest.COMPOSITE_PART + "\")"),
                   @BMRule(name = "an early open",
                           targetClass = "org.apache.cassandra.io.sstable.SSTableRewriter",
                           targetMethod = "moveStarts",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "callerMatches(\".*maybeReopenEarly.*\") && $0.transaction.toString().contains(\"/" + CQLTester.KEYSPACE + "/\")",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" + LifecycleTransactionIndexHookTest.EARLY_OPEN + "\")") })
public class LifecycleTransactionIndexHookTest extends CQLTester
{
    static final String OF_THE_TEST_KEYSPACE = "$0.tracker.cfstore != null && $0.tracker.cfstore.getKeyspaceName().equals(\"" +
                                               CQLTester.KEYSPACE + "\")";
    static final String HOOK = "the commit hook of the test keyspace";
    static final String COPIES = "a copy of the sstables for the commit hook";
    static final String PREPARE = "the prepare step of a transaction of the test keyspace";
    static final String LOG_COMMIT = "the commit of the log of a transaction of the test keyspace";
    static final String AFTER_LOG_COMMIT = "after the commit of the log of a transaction of the test keyspace";
    static final String COMPOSITE_PART = "the commit of a part of a composite transaction";
    static final String EARLY_OPEN = "an early open of the sstables of a rewrite of the test keyspace";
    static final String RESTORE = "the restore of the originals in an abort of the test keyspace";

    @Rule
    public FaultRule faultRule = new FaultRule();

    @After
    public void clearFailures()
    {
        HookGroup.failure = null;
        HookGroup.abortFailure = null;
    }

    @Test
    public void compactionTellsOnceWhateverItsRows()
    {
        for (int rows : new int[]{ 1, 3000 })
        {
            HookGroup group = createIndexedTable();
            Set<SSTableReader> compacted = writeSSTables(3, rows);
            try (Fault hook = counter(HOOK))
            {
                compact();
                assertEquals(1, hook.hits());
            }
            TimeUUID id = assertCommitting(group, OperationType.COMPACTION, compacted, live());
            assertTrue(group.calls.to("onTransactionAborted").isEmpty());
            UntypedResultSet history = execute("SELECT id FROM system.compaction_history WHERE keyspace_name = ? AND columnfamily_name = ? ALLOW FILTERING",
                                               KEYSPACE, currentTable());
            assertEquals(id, history.one().getTimeUUID("id"));
        }
    }

    @Test
    public void tableWithoutIndexIsNotTold()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        writeSSTables(3, 10);
        assertNotTold();
    }

    @Test
    public void tableWhoseGroupsDoNotObserveTransactionsIsNotTold()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'", BlindIndex.class.getName()));
        writeSSTables(3, 10);
        assertNotTold();
        StubIndexGroup group = (StubIndexGroup) Iterables.getOnlyElement(getCurrentColumnFamilyStore().indexManager.listIndexGroups());
        assertTrue(group.calls.to("onSSTablesCommitting").isEmpty());
    }

    private void assertNotTold()
    {
        try (Fault hook = counter(HOOK);
             Fault copies = counter(COPIES))
        {
            compact();
            assertEquals(1, live().size());
            assertEquals(0, hook.hits());
            assertEquals(0, copies.hits());
        }
    }

    @Test
    public void eachRewriteOfOneSSTableTellsOnce() throws Exception
    {
        List<OperationType> operations = List.of(OperationType.GARBAGE_COLLECT, OperationType.SCRUB, OperationType.UPGRADE_SSTABLES);
        for (OperationType operation : operations)
        {
            HookGroup group = createIndexedTable();
            Set<SSTableReader> rewritten = writeSSTables(2, 10);
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            try (Fault hook = counter(HOOK))
            {
                if (operation == OperationType.GARBAGE_COLLECT)
                    CompactionManager.instance.performGarbageCollection(cfs, CompactionParams.TombstoneOption.ROW, 1);
                else if (operation == OperationType.SCRUB)
                    CompactionManager.instance.performScrub(cfs, IScrubber.options().build(), 1);
                else
                    CompactionManager.instance.performSSTableRewrite(cfs, false, Long.MAX_VALUE, false, 1);
                assertEquals(operation.toString(), 2, hook.hits());
            }
            assertOneCallPerSSTable(group, operation, rewritten);
            assertEquals(live(), outputsOf(group));
        }
    }

    @Test
    public void cleanupTellsOncePerSSTable() throws Exception
    {
        HookGroup group = createIndexedTable();
        Set<SSTableReader> cleaned = writeSSTables(2, 100);
        TokenMetadata tokens = StorageService.instance.getTokenMetadata();
        Multimap<InetAddressAndPort, Token> saved = tokens.getEndpointToTokenMapForReading();
        try
        {
            // the node keeps half of the ring
            tokens.clearUnsafe();
            tokens.updateNormalToken(new LongToken(0), FBUtilities.getBroadcastAddressAndPort());
            tokens.updateNormalToken(new LongToken(Long.MIN_VALUE / 2), InetAddressAndPort.getByName("127.0.0.2"));
            try (Fault hook = counter(HOOK))
            {
                CompactionManager.instance.performCleanup(getCurrentColumnFamilyStore(), 1);
                assertEquals(2, hook.hits());
            }
        }
        finally
        {
            tokens.clearUnsafe();
            for (Map.Entry<InetAddressAndPort, Collection<Token>> entry : saved.asMap().entrySet())
                tokens.updateNormalTokens(entry.getValue(), entry.getKey());
        }
        assertOneCallPerSSTable(group, OperationType.CLEANUP, cleaned);
        assertEquals(live(), outputsOf(group));
    }

    @Test
    public void relocationTellsOncePerSSTable() throws Exception
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'", HookIndex.class.getName()));
        Set<SSTableReader> written = writeSSTables(2, 100);
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        TokenMetadata tokens = StorageService.instance.getTokenMetadata();
        Multimap<InetAddressAndPort, Token> saved = tokens.getEndpointToTokenMapForReading();
        // next to the data of the table, so that its files can be linked
        File root = cfs.getDirectories().getDirectoryForNewSSTables().parent().resolve("relocation-" + currentTable());
        ColumnFamilyStore store = null;
        Set<SSTableReader> held = new HashSet<>();
        boolean passed = false;
        try
        {
            tokens.clearUnsafe();
            tokens.updateNormalTokens(BootStrapper.getRandomTokens(tokens, 10), local);
            // a store of the table over two data directories, since the node has only one; its flushes would need an
            // executor per directory, so it gets the sstables of the table, all on its first directory
            List<Directories.DataDirectory> directories = List.of(new Directories.DataDirectory(root.resolve("1")),
                                                                  new Directories.DataDirectory(root.resolve("2")));
            store = new ColumnFamilyStore(cfs.keyspace, cfs.getTableName(), Util.newSeqGen(), cfs.metadata,
                                          new Directories(cfs.metadata(), directories), false, false, true);
            store.disableAutoCompaction();
            File first = store.getDirectories().getLocationForDisk(directories.get(0));
            Set<SSTableReader> misplaced = new HashSet<>();
            for (SSTableReader sstable : written)
            {
                Descriptor linked = new Descriptor(first, sstable.descriptor.ksname, sstable.descriptor.cfname,
                                                   sstable.descriptor.id, sstable.descriptor.getFormat());
                SSTable.hardlink(sstable.descriptor, linked, sstable.components());
                misplaced.add(SSTableReader.open(store, linked));
            }
            store.getTracker().addInitialSSTables(misplaced);
            held.addAll(misplaced);
            for (SSTableReader sstable : misplaced)
                assertFalse(store.getDiskBoundaries().isInCorrectLocation(sstable, directories.get(0)));

            HookGroup group = (HookGroup) Iterables.getOnlyElement(store.indexManager.listIndexGroups());
            group.calls.clear();
            try (Fault hook = counter(HOOK))
            {
                CompactionManager.instance.relocateSSTables(store, 1);
                assertEquals(misplaced.size(), hook.hits());
            }
            assertOneCallPerSSTable(group, OperationType.RELOCATE, misplaced);
            passed = true;
        }
        finally
        {
            // releases the readers of the second store and deletes their files; invalidating it would release the
            // metrics it shares with the table
            if (store != null)
            {
                held.addAll(store.getLiveSSTables());
                store.getTracker().dropSSTables();
            }
            // a reader that is still referenced would keep its files, which the deletion below removes anyway
            if (passed)
            {
                for (SSTableReader reader : held)
                    assertEquals(reader.toString(), 0, reader.selfRef().globalCount());
            }
            // the files of the dropped sstables are deleted in the background, also while this runs
            LifecycleTransaction.waitForDeletions();
            PathUtils.deleteQuietly(root.toPath());
            tokens.clearUnsafe();
            for (Map.Entry<InetAddressAndPort, Collection<Token>> entry : saved.asMap().entrySet())
                tokens.updateNormalTokens(entry.getValue(), entry.getKey());
        }
    }

    @Test
    public void removalOnlyTellsItsInputs()
    {
        HookGroup group = createIndexedTable();
        SSTableReader sstable = Iterables.getOnlyElement(writeSSTables(1, 10));
        // as an expiration task of fully expired sstables does
        try (Fault hook = counter(HOOK);
             LifecycleTransaction transaction = getCurrentColumnFamilyStore().getTracker().tryModify(sstable, OperationType.COMPACTION))
        {
            transaction.obsoleteOriginals();
            transaction.finish();
            assertEquals(1, hook.hits());
        }
        assertTrue(live().isEmpty());
        assertCommitting(group, OperationType.COMPACTION, Set.of(sstable), Set.of());
    }

    @Test
    public void anticompactionTellsOnce() throws Exception
    {
        HookGroup group = createIndexedTable();
        Set<SSTableReader> anticompacted = writeSSTables(2, 100);
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        Range<Token> repaired = new Range<>(new LongToken(Long.MIN_VALUE), new LongToken(0));
        TimeUUID session = TimeUUID.Generator.nextTimeUUID();
        ActiveRepairService.instance().registerParentRepairSession(session, local, List.of(cfs), List.of(repaired), true,
                                                                   ActiveRepairService.UNREPAIRED_SSTABLE, true, PreviewKind.NONE);
        RangesAtEndpoint ranges = RangesAtEndpoint.builder(local).add(new Replica(local, repaired, true)).build();
        try (Fault hook = counter(HOOK);
             LifecycleTransaction transaction = cfs.getTracker().tryModify(anticompacted, OperationType.ANTICOMPACTION);
             Refs<SSTableReader> refs = Refs.ref(anticompacted))
        {
            CompactionManager.instance.performAnticompaction(cfs, ranges, refs, transaction, session, () -> false);
            assertEquals(1, hook.hits());
        }
        finally
        {
            ActiveRepairService.instance().removeParentRepairSession(session);
        }
        // the repaired range and the rest
        assertTrue(Iterables.any(live(), SSTableReader::isPendingRepair));
        assertFalse(Iterables.all(live(), SSTableReader::isPendingRepair));
        assertCommitting(group, OperationType.ANTICOMPACTION, anticompacted, live());
    }

    @Test
    public void compositeTransactionTellsOnce()
    {
        HookGroup group = createParallelIndexedTable();
        Set<SSTableReader> compacted = writeSSTables(2, 2000);
        try (Fault hook = counter(HOOK);
             Fault parts = counter(COMPOSITE_PART))
        {
            compact();
            assertTrue(parts.hits() > 1);
            assertEquals(1, hook.hits());
        }
        assertCommitting(group, OperationType.COMPACTION, compacted, live());
    }

    @Test
    public void earlyOpenTellsOnlyTheFinalReaders()
    {
        int interval = DatabaseDescriptor.getSSTablePreemptiveOpenIntervalInMiB();
        DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMiB(1);
        try
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, b blob)");
            disableCompaction();
            HookGroup group = createIndex();
            ByteBuffer blob = ByteBuffer.wrap(new byte[10 * 1024]);
            for (int sstable = 0; sstable < 2; sstable++)
            {
                for (int row = 0; row < 300; row++)
                    execute("INSERT INTO %s (k, v, b) VALUES (?, ?, ?)", sstable * 300 + row, row, blob);
                flush();
            }
            group.calls.clear();
            Set<SSTableReader> compacted = live();
            try (Fault hook = counter(HOOK);
                 Fault earlyOpen = counter(EARLY_OPEN))
            {
                compact();
                assertTrue(earlyOpen.hits() > 1);
                assertEquals(1, hook.hits());
            }
            assertCommitting(group, OperationType.COMPACTION, compacted, live());
        }
        finally
        {
            DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMiB(interval);
        }
    }

    @Test
    public void otherReadersOfTheSameSSTablesTellNothing()
    {
        // the redistribution of index summaries runs only on BIG sstables, so its transaction is reproduced here, as is
        // the replacement of the originals by early open
        for (OperationType operation : List.of(OperationType.INDEX_SUMMARY, OperationType.COMPACTION))
        {
            HookGroup group = createIndexedTable();
            SSTableReader sstable = Iterables.getOnlyElement(writeSSTables(1, 10));
            try (Fault hook = counter(HOOK);
                 LifecycleTransaction transaction = getCurrentColumnFamilyStore().getTracker().tryModify(sstable, operation))
            {
                transaction.update(sstable.cloneWithRestoredStart(sstable.getFirst()), true);
                transaction.checkpoint();
                transaction.finish();
                assertEquals(0, hook.hits());
            }
            assertEquals(Set.of(sstable), live());
            assertTrue(group.calls.to("onSSTablesCommitting").isEmpty());
        }
    }

    @Test
    public void hookThatThrowsDoesNotFailTheTransaction()
    {
        for (Throwable failure : List.of(new IllegalStateException("broken index"), new AssertionError("broken index")))
        {
            HookGroup group = createIndexedTable();
            Set<SSTableReader> compacted = writeSSTables(2, 10);
            HookGroup.failure = failure;
            compact();
            HookGroup.failure = null;
            assertEquals(1, live().size());
            assertCommitting(group, OperationType.COMPACTION, compacted, live());
            assertTrue(group.calls.to("onTransactionAborted").isEmpty());
        }
    }

    @Test
    public void interruptOfTheHookIsDroppedAndTheTransactionCommits()
    {
        HookGroup group = createIndexedTable();
        SSTableReader sstable = Iterables.getOnlyElement(writeSSTables(1, 10));
        HookGroup.failure = new RuntimeException(new InterruptedException("a wait of the index"));
        try (LifecycleTransaction transaction = getCurrentColumnFamilyStore().getTracker().tryModify(sstable, OperationType.COMPACTION))
        {
            transaction.obsoleteOriginals();
            transaction.finish();
            assertFalse(Thread.currentThread().isInterrupted());
        }
        finally
        {
            Thread.interrupted();
        }
        assertTrue(live().isEmpty());
        assertCommitting(group, OperationType.COMPACTION, Set.of(sstable), Set.of());
        assertTrue(group.calls.to("onTransactionAborted").isEmpty());
    }

    @Test
    public void outOfMemoryInTheHookAbortsTheTransaction()
    {
        HookGroup group = createIndexedTable();
        testOutOfMemoryInTheHook(group, writeSSTables(2, 10));
    }

    @Test
    public void outOfMemoryInTheHookAbortsTheCompositeTransaction()
    {
        HookGroup group = createParallelIndexedTable();
        Set<SSTableReader> compacted = writeSSTables(2, 2000);
        try (Fault parts = counter(COMPOSITE_PART))
        {
            testOutOfMemoryInTheHook(group, compacted);
            assertTrue(parts.hits() > 1);
        }
    }

    private void testOutOfMemoryInTheHook(HookGroup group, Set<SSTableReader> compacted)
    {
        // the default handler of an OutOfMemoryError removes the shutdown hooks of the process: this one only rethrows it
        BiConsumer<Throwable, Boolean> handler = JVMStabilityInspector.getGlobalErrorHandler();
        JVMStabilityInspector.setGlobalErrorHandler((t, uncaught) -> {
            if (t instanceof OutOfMemoryError)
                throw (OutOfMemoryError) t;
        });
        try
        {
            HookGroup.failure = new OutOfMemoryError("index out of memory");
            Assertions.assertThatThrownBy(this::compact).hasStackTraceContaining("index out of memory");
        }
        finally
        {
            JVMStabilityInspector.setGlobalErrorHandler(handler);
        }
        assertAborted(group, compacted);
    }

    @Test
    public void failureOfTheLogAfterTheHookTellsTheAbort()
    {
        HookGroup group = createIndexedTable();
        Set<SSTableReader> compacted = writeSSTables(2, 10);
        try (Fault commit = FaultPoints.fail(LOG_COMMIT, () -> new IllegalStateException("log commit failed")))
        {
            Assertions.assertThatThrownBy(this::compact).hasStackTraceContaining("log commit failed");
            assertEquals(1, commit.hits());
        }
        Set<SSTableReader> outputs = assertAborted(group, compacted);
        LifecycleTransaction.waitForDeletions();
        for (SSTableReader output : outputs)
            assertFalse(output.getDataFile().exists());
        for (SSTableReader input : compacted)
            assertTrue(input.getDataFile().exists());
    }

    @Test
    public void failureOfTheAbortHookDoesNotStopTheAbort()
    {
        HookGroup group = createIndexedTable();
        Set<SSTableReader> compacted = writeSSTables(2, 10);
        HookGroup.abortFailure = new IllegalStateException("broken index");
        try (Fault commit = FaultPoints.fail(LOG_COMMIT, () -> new IllegalStateException("log commit failed")))
        {
            Assertions.assertThatThrownBy(this::compact).hasStackTraceContaining("log commit failed");
        }
        Set<SSTableReader> outputs = assertAborted(group, compacted);
        LifecycleTransaction.waitForDeletions();
        for (SSTableReader output : outputs)
            assertFalse(output.getDataFile().exists());
    }

    @Test
    public void failureAfterTheCommitRecordTellsTheAbort()
    {
        HookGroup group = createIndexedTable();
        Set<SSTableReader> compacted = writeSSTables(2, 10);
        // as when the log fails after its COMMIT record is durable
        try (Fault commit = FaultPoints.fail(AFTER_LOG_COMMIT, () -> new IllegalStateException("log failed after its commit")))
        {
            Assertions.assertThatThrownBy(this::compact).hasStackTraceContaining("log failed after its commit");
            assertEquals(1, commit.hits());
        }
        Set<SSTableReader> outputs = assertAborted(group, compacted);
        // documents what a transaction does today, not a contract: a fix that keeps the committed outputs live changes
        // what follows. The committed log deletes the inputs, which the tracker lists again until a restart makes the
        // outputs live
        LifecycleTransaction.waitForDeletions();
        for (SSTableReader output : outputs)
            assertTrue(output.getDataFile().exists());
        for (SSTableReader input : compacted)
            assertFalse(input.getDataFile().exists());
    }

    @Test
    public void failureAfterTheCommitRecordOfACompositeTransactionAbortsNothing()
    {
        HookGroup group = createParallelIndexedTable();
        Set<SSTableReader> compacted = writeSSTables(2, 2000);
        try (Fault parts = counter(COMPOSITE_PART);
             Fault commit = FaultPoints.fail(AFTER_LOG_COMMIT, () -> new IllegalStateException("log failed after its commit")))
        {
            Assertions.assertThatThrownBy(this::compact).hasStackTraceContaining("log failed after its commit");
            assertTrue(parts.hits() > 1);
        }
        List<Object> call = Iterables.getOnlyElement(group.calls.to("onSSTablesCommitting"));
        Set<SSTableReader> outputs = sstables(call.get(4));
        assertTrue(group.calls.to("onTransactionAborted").isEmpty());
        // the tracker is as the log says, and only the compacting marks stay
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertEquals(outputs, live());
        Set<SSTableReader> compacting = cfs.getTracker().getCompacting();
        assertFalse(compacting.isEmpty());
        for (SSTableReader output : outputs)
            assertTrue(output.getDataFile().exists());
        cfs.getTracker().apply(View.updateCompacting(compacting, Set.of()), null);
    }

    @Test
    public void failureOfTheAbortTellsTheAbort()
    {
        HookGroup group = createIndexedTable();
        writeSSTables(2, 10);
        TimeUUID id = failTheCommitAndItsAbort();
        assertEquals(List.of(List.of(id)), group.calls.to("onTransactionAborted"));
        releaseCompactingMarks();
    }

    @Test
    public void failureOfTheAbortOfATableWithoutObserversIsAsBefore()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'", BlindIndex.class.getName()));
        Set<SSTableReader> compacted = writeSSTables(2, 10);
        failTheCommitAndItsAbort();
        // the failed abort skips its cleanup, which releases the compacting marks
        assertTrue(getCurrentColumnFamilyStore().getTracker().getCompacting().containsAll(compacted));
        releaseCompactingMarks();
    }

    /** @return the id of the transaction, if an index was told of it */
    private TimeUUID failTheCommitAndItsAbort()
    {
        try (Fault commit = FaultPoints.fail(LOG_COMMIT, () -> new IllegalStateException("log commit failed"));
             Fault restore = FaultPoints.fail(RESTORE, () -> new IllegalStateException("restore failed")))
        {
            Assertions.assertThatThrownBy(this::compact)
                      .hasStackTraceContaining("log commit failed")
                      .hasStackTraceContaining("restore failed");
            assertEquals(1, restore.hits());
        }
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        for (Index.Group group : cfs.indexManager.listIndexGroups())
        {
            List<List<Object>> calls = ((StubIndexGroup) group).calls.to("onSSTablesCommitting");
            if (!calls.isEmpty())
                return (TimeUUID) Iterables.getOnlyElement(calls).get(0);
        }
        return null;
    }

    private void releaseCompactingMarks()
    {
        Tracker tracker = getCurrentColumnFamilyStore().getTracker();
        tracker.apply(View.updateCompacting(tracker.getCompacting(), Set.of()), null);
    }

    @Test
    public void interruptFromBeforeTheHookIsPutBackBeforeTheCommitOfTheLog()
    {
        // an interrupted thread fails to write the commit of the log, on a table without observers
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        Assertions.assertThat(commitInterrupted(Iterables.getOnlyElement(writeSSTables(1, 10))))
                  .hasRootCauseInstanceOf(ClosedByInterruptException.class);

        // and as well on one whose group runs uninterrupted
        HookGroup group = createIndexedTable();
        SSTableReader sstable = Iterables.getOnlyElement(writeSSTables(1, 10));
        Assertions.assertThat(commitInterrupted(sstable)).hasRootCauseInstanceOf(ClosedByInterruptException.class);
        assertCommitting(group, OperationType.COMPACTION, Set.of(sstable), Set.of());
        assertEquals(List.of(false), group.interruptedAtTheCall);
        assertEquals(1, group.calls.to("onTransactionAborted").size());
    }

    /**
     * @return the failure of the commit of a compaction of the given sstable, which the thread starts interrupted; the
     * interrupt is still set after the commit
     */
    private Throwable commitInterrupted(SSTableReader sstable)
    {
        Tracker tracker = getCurrentColumnFamilyStore().getTracker();
        LifecycleTransaction transaction = tracker.tryModify(sstable, OperationType.COMPACTION);
        transaction.obsoleteOriginals();
        transaction.prepareToCommit();
        Throwable failure;
        try
        {
            Thread.currentThread().interrupt();
            failure = Assertions.catchThrowable(transaction::commit);
            assertTrue(Thread.currentThread().isInterrupted());
        }
        finally
        {
            Thread.interrupted();
        }
        // the log keeps no COMMIT record, but its state is committed: the abort of the transaction fails
        Assertions.assertThatThrownBy(transaction::close)
                  .hasMessageContaining("Attempted to abort a committed operation");
        return failure;
    }

    @Test
    public void interruptOfAGroupIsDroppedAndDoesNotReachTheNextOne()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        disableCompaction();
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'", InterruptingIndex.class.getName()));
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(w) USING '%s'", InterruptingIndex.class.getName()));
        Collection<Index.Group> groups = getCurrentColumnFamilyStore().indexManager.listIndexGroups();
        assertEquals(2, groups.size());
        SSTableReader sstable = Iterables.getOnlyElement(writeSSTables(1, 10));
        try (LifecycleTransaction transaction = getCurrentColumnFamilyStore().getTracker().tryModify(sstable, OperationType.COMPACTION))
        {
            transaction.obsoleteOriginals();
            transaction.finish();
            assertFalse(Thread.currentThread().isInterrupted());
        }
        finally
        {
            Thread.interrupted();
        }
        assertTrue(live().isEmpty());
        for (Index.Group group : groups)
            assertEquals(List.of(false), ((HookGroup) group).interruptedAtTheCall);
    }

    @Test
    public void failureBeforeTheHookTellsNothing()
    {
        HookGroup group = createIndexedTable();
        Set<SSTableReader> compacted = writeSSTables(2, 10);
        try (Fault prepare = FaultPoints.fail(PREPARE, () -> new IllegalStateException("prepare failed"));
             Fault hook = counter(HOOK))
        {
            Assertions.assertThatThrownBy(this::compact).hasStackTraceContaining("prepare failed");
            assertEquals(1, prepare.hits());
            assertEquals(0, hook.hits());
        }
        assertTrue(group.calls.to("onSSTablesCommitting").isEmpty());
        assertTrue(group.calls.to("onTransactionAborted").isEmpty());
        assertEquals(compacted, live());
    }

    private HookGroup createIndexedTable()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        return createIndex();
    }

    private HookGroup createParallelIndexedTable()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'UnifiedCompactionStrategy', " +
                    "'parallelize_output_shards': 'true', 'num_shards': 4, 'min_sstable_size': '0KiB'}");
        return createIndex();
    }

    private HookGroup createIndex()
    {
        disableCompaction();
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(v) USING '%s'", HookIndex.class.getName()));
        HookGroup group = (HookGroup) Iterables.getOnlyElement(getCurrentColumnFamilyStore().indexManager.listIndexGroups());
        group.calls.clear();
        return group;
    }

    private Set<SSTableReader> writeSSTables(int count, int rows)
    {
        int key = 0;
        for (int sstable = 0; sstable < count; sstable++)
        {
            for (int row = 0; row < rows; row++, key++)
                execute("INSERT INTO %s (k, v) VALUES (?, ?)", key, key);
            flush();
        }
        // the flushes told the groups too
        for (Index.Group group : getCurrentColumnFamilyStore().indexManager.listIndexGroups())
        {
            if (group instanceof HookGroup)
            {
                ((HookGroup) group).calls.clear();
                ((HookGroup) group).interruptedAtTheCall.clear();
            }
        }
        Set<SSTableReader> live = live();
        assertEquals(count, live.size());
        return live;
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
    private static TimeUUID assertCommitting(HookGroup group, OperationType operation, Set<SSTableReader> inputs, Set<SSTableReader> outputs)
    {
        List<Object> call = Iterables.getOnlyElement(group.calls.to("onSSTablesCommitting"));
        assertEquals(operation, call.get(1));
        assertNull(call.get(2));
        assertEquals(inputs, sstables(call.get(3)));
        assertEquals(outputs, sstables(call.get(4)));
        assertNull(call.get(5));
        assertEquals(List.of(), group.unexpectedAtTheCall);
        return (TimeUUID) call.get(0);
    }

    private static void assertOneCallPerSSTable(HookGroup group, OperationType operation, Set<SSTableReader> sstables)
    {
        List<List<Object>> calls = group.calls.to("onSSTablesCommitting");
        assertEquals(operation.toString(), sstables.size(), calls.size());
        Set<SSTableReader> inputs = new HashSet<>();
        Set<TimeUUID> ids = new HashSet<>();
        for (List<Object> call : calls)
        {
            ids.add((TimeUUID) call.get(0));
            assertEquals(operation, call.get(1));
            assertEquals(1, ((Collection<?>) call.get(3)).size());
            inputs.addAll(sstables(call.get(3)));
        }
        assertEquals(sstables.size(), ids.size());
        assertEquals(sstables, inputs);
        assertEquals(List.of(), group.unexpectedAtTheCall);
    }

    private static Set<SSTableReader> outputsOf(HookGroup group)
    {
        Set<SSTableReader> outputs = new HashSet<>();
        for (List<Object> call : group.calls.to("onSSTablesCommitting"))
            outputs.addAll(sstables(call.get(4)));
        return outputs;
    }

    /** @return the outputs that the index was told of */
    private Set<SSTableReader> assertAborted(HookGroup group, Set<SSTableReader> compacted)
    {
        List<Object> call = Iterables.getOnlyElement(group.calls.to("onSSTablesCommitting"));
        assertEquals(compacted, sstables(call.get(3)));
        Set<SSTableReader> outputs = sstables(call.get(4));
        assertFalse(outputs.isEmpty());
        assertEquals(List.of(List.of(call.get(0))), group.calls.to("onTransactionAborted"));
        // the table is as before the compaction
        assertEquals(compacted, live());
        assertTrue(getCurrentColumnFamilyStore().getTracker().getCompacting().isEmpty());
        return outputs;
    }

    /**
     * An index whose group records the calls of the commit hook.
     */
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

    /**
     * Records the calls, checks at each call that the outputs are live and compacting and that the inputs are current
     * readers that are not live, or for a flush that its outputs are not in the tracker and its memtable is flushing,
     * and throws what the test asks.
     */
    public static class HookGroup extends StubIndexGroup
    {
        public static volatile Throwable failure;
        static volatile Throwable abortFailure;

        private final ColumnFamilyStore baseCfs;
        public final List<String> unexpectedAtTheCall = new CopyOnWriteArrayList<>();
        public final List<Boolean> interruptedAtTheCall = new CopyOnWriteArrayList<>();

        HookGroup(ColumnFamilyStore baseCfs)
        {
            this.baseCfs = baseCfs;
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
            interruptedAtTheCall.add(Thread.currentThread().isInterrupted());
            Set<SSTableReader> live = ImmutableSet.copyOf(baseCfs.getLiveSSTables());
            Set<SSTableReader> compacting = baseCfs.getTracker().getCompacting();
            if (memtable != null)
            {
                // a flush: its sstables are not in the tracker yet, and its memtable is still flushing
                if (!baseCfs.getTracker().getView().flushingMemtables.contains(memtable))
                    unexpectedAtTheCall.add("memtable not flushing " + memtable);
                for (SSTableReader output : outputs)
                {
                    if (live.contains(output) || compacting.contains(output))
                        unexpectedAtTheCall.add("flushed output in the tracker " + output);
                }
                throwIfSet(failure);
                return;
            }
            for (SSTableReader output : outputs)
            {
                if (!live.contains(output) || !compacting.contains(output))
                    unexpectedAtTheCall.add("output " + output);
            }
            for (SSTableReader input : inputs)
            {
                if (live.contains(input))
                    unexpectedAtTheCall.add("live input " + input);
                // early open replaces the readers of the inputs
                if (input.isReplaced())
                    unexpectedAtTheCall.add("replaced input " + input);
            }
            throwIfSet(failure);
        }

        @Override
        public void onTransactionAborted(TimeUUID transactionId)
        {
            super.onTransactionAborted(transactionId);
            throwIfSet(abortFailure);
        }

        private static void throwIfSet(Throwable current)
        {
            if (current instanceof RuntimeException)
                throw (RuntimeException) current;
            if (current instanceof Error)
                throw (Error) current;
        }
    }

    /**
     * An index with a group of its own, which interrupts the thread at the commit hook.
     */
    public static class InterruptingIndex extends StubIndex
    {
        private final ColumnFamilyStore baseCfs;

        public InterruptingIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
            this.baseCfs = baseCfs;
        }

        @Override
        public void register(IndexRegistry registry)
        {
            registry.registerIndex(this, new Index.Group.Key(this), () -> new HookGroup(baseCfs)
            {
                @Override
                public void onSSTablesCommitting(TimeUUID transactionId,
                                                 OperationType operation,
                                                 StreamOperation stream,
                                                 Collection<SSTableReader> inputs,
                                                 Collection<SSTableReader> outputs,
                                                 Memtable memtable)
                {
                    super.onSSTablesCommitting(transactionId, operation, stream, inputs, outputs, memtable);
                    Thread.currentThread().interrupt();
                }
            });
        }
    }

    /**
     * An index whose group does not observe the transactions.
     */
    public static class BlindIndex extends StubIndex
    {
        public BlindIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public void register(IndexRegistry registry)
        {
            registry.registerIndex(this, new Index.Group.Key(this), () -> new StubIndexGroup()
            {
                @Override
                public boolean observesSSTableTransactions()
                {
                    return false;
                }
            });
        }
    }
}
