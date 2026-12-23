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

package org.apache.cassandra.distributed.test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.compaction.TableOperation;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.index.StubIndexGroup;
import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPointInjector;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.fault.FaultyFileSystem;
import org.apache.cassandra.index.json.fault.FileFaults;
import org.apache.cassandra.index.json.fault.NodeCrash;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Crashes a node around the call that tells the index groups of a table that a compaction or a flush commits: after the
 * restart the sstables are those of the transaction log, and the index saw the call only when the crash came after it.
 */
public class IndexCommitHookCrashTest extends TestBaseImpl
{
    static final String BEFORE_HOOK = "before the commit hook on node 1";
    static final String AFTER_HOOK = "after the commit hook on node 1";
    static final String AFTER_COMMIT_RECORD = "after the COMMIT record of a transaction on node 1";

    private static final long ROWS = 100;

    private static WithProperties properties;

    @Rule
    public FaultRule faultRule = new FaultRule();

    private final FaultyFileSystem disk = FaultyFileSystem.create(FileSystems.getDefault(), new FileFaults());
    private Path root;

    @BeforeClass
    public static void syncFiles()
    {
        properties = FaultyFileSystem.properties();
    }

    @AfterClass
    public static void restoreProperties()
    {
        properties.close();
    }

    @Test
    public void testProcessCrashBeforeTheHook() throws Throwable
    {
        testCrash(BEFORE_HOOK, CrashKind.PROCESS);
    }

    @Test
    public void testMachineCrashBeforeTheHook() throws Throwable
    {
        testCrash(BEFORE_HOOK, CrashKind.MACHINE);
    }

    @Test
    public void testProcessCrashAfterTheHook() throws Throwable
    {
        testCrash(AFTER_HOOK, CrashKind.PROCESS);
    }

    @Test
    public void testMachineCrashAfterTheHook() throws Throwable
    {
        testCrash(AFTER_HOOK, CrashKind.MACHINE);
    }

    @Test
    public void testProcessCrashAfterTheCommitRecord() throws Throwable
    {
        testCrash(AFTER_COMMIT_RECORD, CrashKind.PROCESS);
    }

    @Test
    public void testMachineCrashAfterTheCommitRecord() throws Throwable
    {
        testCrash(AFTER_COMMIT_RECORD, CrashKind.MACHINE);
    }

    @Test
    public void testProcessCrashOfAFlushBeforeTheHook() throws Throwable
    {
        testFlushCrash(BEFORE_HOOK, CrashKind.PROCESS);
    }

    @Test
    public void testMachineCrashOfAFlushBeforeTheHook() throws Throwable
    {
        testFlushCrash(BEFORE_HOOK, CrashKind.MACHINE);
    }

    @Test
    public void testProcessCrashOfAFlushAfterTheHook() throws Throwable
    {
        testFlushCrash(AFTER_HOOK, CrashKind.PROCESS);
    }

    @Test
    public void testMachineCrashOfAFlushAfterTheHook() throws Throwable
    {
        testFlushCrash(AFTER_HOOK, CrashKind.MACHINE);
    }

    @Test
    public void testProcessCrashOfAFlushAfterTheCommitRecord() throws Throwable
    {
        testFlushCrash(AFTER_COMMIT_RECORD, CrashKind.PROCESS);
    }

    @Test
    public void testMachineCrashOfAFlushAfterTheCommitRecord() throws Throwable
    {
        testFlushCrash(AFTER_COMMIT_RECORD, CrashKind.MACHINE);
    }

    private void testCrash(String point, CrashKind kind) throws Throwable
    {
        try (Cluster cluster = start())
        {
            IInvokableInstance node = cluster.get(1);
            insert(cluster, 0);
            node.flush(KEYSPACE);
            insert(cluster, 1);
            node.flush(KEYSPACE);
            Set<String> compacted = liveDataFiles(node);
            assertThat(compacted).hasSize(2);

            List<List<Set<String>>> told;
            try (Fault stop = FaultPoints.stop(point))
            {
                CompletableFuture<Void> compaction = CompletableFuture.runAsync(() -> node.forceCompact(KEYSPACE, "t"));
                stop.awaitHit();
                told = committingCalls(node, "COMPACTION");
                // the held thread is the compaction: the point after the COMMIT record is not limited to it, and a flush of a
                // system table reaching it first makes the test fail here rather than pass wrongly
                if (point.equals(AFTER_COMMIT_RECORD))
                    assertThat(transactionLogs()).anyMatch(log -> log.contains("COMMIT:"));
                else if (point.equals(AFTER_HOOK))
                    assertThat(transactionLogs()).isNotEmpty().noneMatch(log -> log.contains("COMMIT:"));
                NodeCrash.crash(cluster, node, disk, kind, stop);
                compaction.handle((result, failure) -> null).get(1, TimeUnit.MINUTES);
            }
            node.startup();

            Set<String> live = liveDataFiles(node);
            if (point.equals(BEFORE_HOOK))
            {
                assertThat(told).isEmpty();
                assertThat(live).isEqualTo(compacted);
            }
            else
            {
                assertThat(told).hasSize(1);
                Set<String> inputs = told.get(0).get(0);
                Set<String> outputs = told.get(0).get(1);
                assertThat(inputs).isEqualTo(compacted);
                assertThat(outputs).hasSize(1).doesNotContainAnyElementsOf(compacted);
                // after the restart the live sstables tell which side won
                assertThat(live).isEqualTo(point.equals(AFTER_HOOK) ? inputs : outputs);
            }
            // the index of the restarted node heard of nothing
            assertThat(committingCalls(node, "COMPACTION")).isEmpty();
            assertThat(rows(cluster)).isEqualTo(2L);
        }
    }

    private void testFlushCrash(String point, CrashKind kind) throws Throwable
    {
        try (Cluster cluster = start())
        {
            IInvokableInstance node = cluster.get(1);
            for (int key = 0; key < ROWS; key++)
                insert(cluster, key);
            NodeCrash.writeCommitLog(node, true);

            List<List<Set<String>>> told;
            try (Fault stop = FaultPoints.stop(point))
            {
                CompletableFuture<Void> flush = CompletableFuture.runAsync(() -> node.flush(KEYSPACE));
                stop.awaitHit();
                told = committingCalls(node, "FLUSH");
                // the held thread is the flush; a flush of a system table reaching the point after the COMMIT record
                // first makes the test fail here rather than pass wrongly
                if (point.equals(AFTER_COMMIT_RECORD))
                    assertThat(transactionLogs()).anyMatch(log -> log.contains("COMMIT:"));
                else if (point.equals(AFTER_HOOK))
                    assertThat(transactionLogs()).isNotEmpty().noneMatch(log -> log.contains("COMMIT:"));
                NodeCrash.crash(cluster, node, disk, kind, stop);
                flush.handle((result, failure) -> null).get(1, TimeUnit.MINUTES);
            }
            node.startup();

            // the commit log replays the rows that no committed sstable holds, which the restarted node flushes and
            // tells its index of
            Set<String> replayed = new TreeSet<>();
            for (List<Set<String>> call : committingCalls(node, "FLUSH"))
            {
                assertThat(call.get(0)).isEmpty();
                replayed.addAll(call.get(1));
            }
            if (point.equals(AFTER_COMMIT_RECORD))
                assertThat(replayed).isEmpty();
            else
                assertThat(replayed).isNotEmpty();
            Set<String> expected = new TreeSet<>(replayed);
            if (point.equals(BEFORE_HOOK))
            {
                assertThat(told).isEmpty();
            }
            else
            {
                assertThat(told).hasSize(1);
                assertThat(told.get(0).get(0)).isEmpty();
                // one sstable per data directory
                Set<String> outputs = told.get(0).get(1);
                assertThat(outputs).hasSizeGreaterThan(1);
                assertThat(Collections.disjoint(outputs, replayed)).isTrue();
                // after the restart the live sstables tell which side won
                if (point.equals(AFTER_COMMIT_RECORD))
                    expected.addAll(outputs);
            }
            assertThat(liveDataFiles(node)).isEqualTo(expected);
            assertThat(rows(cluster)).isEqualTo(ROWS);
            String select = withKeyspace("SELECT v FROM %s.t WHERE k = 7");
            Object[][] row = cluster.coordinator(1).execute(select, ConsistencyLevel.ONE);
            assertThat(row).isDeepEqualTo(new Object[][]{ { 7 } });
        }
    }

    private Cluster start() throws Exception
    {
        root = NodeCrash.createRoot(disk);
        return start(root);
    }

    /** @return a started cluster of one node, in the root directory, with an indexed table */
    static Cluster start(Path root) throws IOException
    {
        Cluster cluster = Cluster.build(1)
                                 .withRoot(root)
                                 .withConfig(NodeCrash::configure)
                                 .withInstanceInitializer(IndexCommitHookCrashTest::initialize)
                                 .start();
        init(cluster, 1);
        createTable(cluster);
        NodeCrash.writeCommitLog(cluster.get(1), true);
        return cluster;
    }

    static void createTable(Cluster cluster)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int) WITH compaction = " +
                                          "{'class': 'SizeTieredCompactionStrategy', 'enabled': 'false'}"));
        cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX ON %s.t(v) USING '" + HookIndex.class.getName() + '\''));
        cluster.get(1).runOnInstance(IndexCommitHookCrashTest::stopSystemCompactions);
    }

    // their transactions reach the point after the COMMIT record too
    private static void stopSystemCompactions()
    {
        List<ColumnFamilyStore> tables = new ArrayList<>();
        Keyspace.system().forEach(keyspace -> tables.addAll(keyspace.getColumnFamilyStores()));
        for (String name : SchemaConstants.REPLICATED_SYSTEM_KEYSPACE_NAMES)
        {
            if (Schema.instance.getKeyspaceMetadata(name) != null)
                tables.addAll(Keyspace.open(name).getColumnFamilyStores());
        }
        tables.forEach(ColumnFamilyStore::disableAutoCompaction);
        CompactionManager.instance.interruptCompactionForCFs(tables, sstable -> true, true, TableOperation.StopTrigger.UNIT_TESTS);
        CompactionManager.instance.waitForCessation(tables, sstable -> true);
    }

    static void initialize(ClassLoader classLoader, int node)
    {
        NodeCrash.initialize(classLoader);
        FaultPointInjector.of(SecondaryIndexManager.class)
                          .before("onSSTablesCommitting", "before the commit hook on node " + node)
                          .after("onSSTablesCommitting", "after the commit hook on node " + node)
                          .install(classLoader);
        FaultPointInjector.of("org.apache.cassandra.db.lifecycle.LogFile")
                          .after("commit", "after the COMMIT record of a transaction on node " + node)
                          .install(classLoader);
    }

    private List<String> transactionLogs() throws IOException
    {
        return transactionLogs(root);
    }

    /** @return the content of the transaction logs of the table on the disk of the first node of a cluster */
    static List<String> transactionLogs(Path root) throws IOException
    {
        try (Stream<Path> files = Files.walk(root.resolve("node1")))
        {
            List<Path> logs = files.filter(file -> file.toString().contains('/' + KEYSPACE + "/t-") && file.toString().endsWith(".log"))
                                   .collect(Collectors.toList());
            List<String> contents = new ArrayList<>();
            for (Path log : logs)
                contents.add(new String(Files.readAllBytes(log), StandardCharsets.UTF_8));
            return contents;
        }
    }

    static void insert(Cluster cluster, int key)
    {
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, ?)"), ConsistencyLevel.ONE, key, key);
    }

    static long rows(Cluster cluster)
    {
        return (long) cluster.coordinator(1).execute(withKeyspace("SELECT count(*) FROM %s.t"), ConsistencyLevel.ONE)[0][0];
    }

    static Set<String> liveDataFiles(IInvokableInstance node)
    {
        String keyspace = KEYSPACE;
        return node.callOnInstance(() -> names(Keyspace.open(keyspace).getColumnFamilyStore("t").getLiveSSTables()));
    }

    /**
     * @return the inputs and the outputs of each call of the commit hook for an operation that the index of the table
     * saw
     */
    static List<List<Set<String>>> committingCalls(IInvokableInstance node, String operation)
    {
        String keyspace = KEYSPACE;
        return node.callOnInstance(() -> {
            ColumnFamilyStore table = Keyspace.open(keyspace).getColumnFamilyStore("t");
            StubIndexGroup group = (StubIndexGroup) table.indexManager.listIndexGroups().iterator().next();
            List<List<Set<String>>> calls = new ArrayList<>();
            for (List<Object> call : group.calls.to("onSSTablesCommitting"))
            {
                if (((OperationType) call.get(1)).name().equals(operation))
                    calls.add(List.of(names(call.get(3)), names(call.get(4))));
            }
            return calls;
        });
    }

    @SuppressWarnings("unchecked")
    private static Set<String> names(Object sstables)
    {
        Set<String> names = new TreeSet<>();
        for (SSTableReader sstable : (Collection<SSTableReader>) sstables)
            names.add(sstable.getDataFile().name());
        return names;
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
            registry.registerIndex(this, new Index.Group.Key(baseCfs.metadata().id), StubIndexGroup::new);
        }
    }
}
