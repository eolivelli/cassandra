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

package org.apache.cassandra.distributed.test.json;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;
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
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.TableOperation;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPointInjector;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.fault.FaultyFileSystem;
import org.apache.cassandra.index.json.fault.FileFaults;
import org.apache.cassandra.index.json.fault.NodeCrash;
import org.apache.cassandra.index.json.fault.TableScan;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;

import static org.apache.cassandra.config.CassandraRelevantProperties.COMMITLOG_IGNORE_REPLAY_ERRORS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Crashes of a node that has a table without index. */
public class NodeCrashTest extends TestBaseImpl
{
    private static final String BEFORE_COMMIT = "before a transaction commits on node 1";
    private static final String AFTER_COMMIT_RECORD = "after the COMMIT record of a transaction on node 1";
    private static final String AFTER_COMMIT = "after a transaction commits on node 1";

    private static WithProperties properties;

    @Rule
    public FaultRule faultRule = new FaultRule();

    private final FileFaults faults = new FileFaults();
    private final FaultyFileSystem disk = FaultyFileSystem.create(FileSystems.getDefault(), faults);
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
    public void testMachineCrashLosesTheUnsyncedCommitLogTail() throws Throwable
    {
        try (Cluster cluster = start(1))
        {
            writeSyncedAndUnsyncedRows(cluster);
            NodeCrash.crash(cluster, cluster.get(1), disk, CrashKind.MACHINE);
            cluster.get(1).startup();
            assertThat(scan(cluster.get(1))).containsOnlyKeys("k=0", "k=1", "k=2");
        }
    }

    @Test
    public void testProcessCrashLosesNothing() throws Throwable
    {
        try (Cluster cluster = start(1))
        {
            writeSyncedAndUnsyncedRows(cluster);
            TreeMap<String, String> rows = scan(cluster.get(1));
            NodeCrash.crash(cluster, cluster.get(1), disk, CrashKind.PROCESS);
            cluster.get(1).startup();
            assertThat(rows).hasSize(5);
            assertThat(scan(cluster.get(1))).isEqualTo(rows);
        }
    }

    @Test
    public void testTornCrashKeepsTheSyncedRows() throws Throwable
    {
        // a node refuses a commit log torn before its last segment
        try (WithProperties ignoreErrors = new WithProperties().set(COMMITLOG_IGNORE_REPLAY_ERRORS, true);
             Cluster cluster = start(1))
        {
            writeSyncedAndUnsyncedRows(cluster);
            TreeMap<String, String> rows = scan(cluster.get(1));
            NodeCrash.tornCrash(cluster, cluster.get(1), disk, FaultRule.seed());
            cluster.get(1).startup();
            TreeMap<String, String> left = scan(cluster.get(1));
            assertThat(left).containsKeys("k=0", "k=1", "k=2");
            assertThat(rows).containsAllEntriesOf(left);
        }
    }

    @Test
    public void testCrashOfOneNodeOfTwo() throws Throwable
    {
        try (Cluster cluster = start(2))
        {
            cluster.coordinator(2).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (0, 'v')"), ConsistencyLevel.ALL);
            assertThat(scan(cluster.get(1))).containsOnlyKeys("k=0");
            NodeCrash.crash(cluster, cluster.get(1), disk, CrashKind.MACHINE);
            assertThat(scan(cluster.get(2))).containsOnlyKeys("k=0");
            cluster.get(1).startup();
            assertThat(scan(cluster.get(1))).isEmpty();
            // the nodes hear each other again
            cluster.coordinator(2).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (1, 'v')"), ConsistencyLevel.ALL);
            assertThat(scan(cluster.get(1))).containsOnlyKeys("k=1");
        }
    }

    @Test
    public void testCrashAtAPoint() throws Throwable
    {
        try (Cluster cluster = start(1))
        {
            insert(cluster, 0);
            IInvokableInstance node = cluster.get(1);
            NodeCrash.writeCommitLog(node, true);

            Set<String> flushed;
            try (Fault stop = FaultPoints.stop(BEFORE_COMMIT))
            {
                CompletableFuture<Void> flush = CompletableFuture.runAsync(() -> node.flush(KEYSPACE));
                stop.awaitHit();
                flushed = dataFiles();
                // it is the flush of this table that is stopped
                assertThat(flushed).hasSize(1);
                assertThat(liveDataFiles(node)).isEmpty();
                NodeCrash.crash(cluster, node, disk, CrashKind.MACHINE, stop);
                flush.handle((result, failure) -> null).get(1, TimeUnit.MINUTES);
            }

            node.startup();
            assertThat(scan(node)).containsOnlyKeys("k=0");
            assertThat(dataFiles()).doesNotContainAnyElementsOf(flushed);
        }
    }

    @Test
    public void testCompletedFlushSurvivesAMachineCrash() throws Throwable
    {
        try (Cluster cluster = start(1))
        {
            IInvokableInstance node = cluster.get(1);
            insert(cluster, 0);
            try (Fault delay = FaultPoints.delay(AFTER_COMMIT, 1))
            {
                node.flush(KEYSPACE);
                assertThat(delay.hits()).isGreaterThan(0);
            }
            Set<String> flushed = liveDataFiles(node);
            assertThat(flushed).hasSize(1);
            // no commit log can bring the row back
            node.runOnInstance(() -> CommitLog.instance.forceRecycleAllSegments());
            // gives the new segment a durable header, as in start
            insert(cluster, 1);
            NodeCrash.writeCommitLog(node, true);

            NodeCrash.crash(cluster, node, disk, CrashKind.MACHINE);
            node.startup();
            assertThat(liveDataFiles(node)).containsAll(flushed);
            assertThat(scan(node)).containsOnlyKeys("k=0", "k=1");
        }
    }

    @Test
    public void testMachineCrashAfterTheCommitRecord() throws Throwable
    {
        try (Cluster cluster = start(1))
        {
            IInvokableInstance node = cluster.get(1);
            insert(cluster, 0);
            node.flush(KEYSPACE);
            insert(cluster, 1);
            node.flush(KEYSPACE);
            Set<String> compacted = liveDataFiles(node);
            assertThat(compacted).hasSize(2);

            try (Fault stop = FaultPoints.stop(AFTER_COMMIT_RECORD))
            {
                CompletableFuture<Void> compaction = CompletableFuture.runAsync(() -> node.forceCompact(KEYSPACE, "t"));
                stop.awaitHit();
                NodeCrash.crash(cluster, node, disk, CrashKind.MACHINE, stop);
                compaction.handle((result, failure) -> null).get(1, TimeUnit.MINUTES);
            }
            assertThat(transactionLogs()).anyMatch(log -> log.contains("COMMIT:"));

            node.startup();
            assertThat(liveDataFiles(node)).hasSize(1).doesNotContainAnyElementsOf(compacted);
            assertThat(scan(node)).containsOnlyKeys("k=0", "k=1");
        }
    }

    @Test
    public void testMachineCrashInACompaction() throws Throwable
    {
        testCrashInACompaction(CrashKind.MACHINE);
    }

    @Test
    public void testProcessCrashInACompaction() throws Throwable
    {
        testCrashInACompaction(CrashKind.PROCESS);
    }

    private void testCrashInACompaction(CrashKind kind) throws Throwable
    {
        try (Cluster cluster = start(1))
        {
            IInvokableInstance node = cluster.get(1);
            insert(cluster, 0);
            node.flush(KEYSPACE);
            insert(cluster, 1);
            node.flush(KEYSPACE);
            Set<String> compacted = liveDataFiles(node);
            assertThat(compacted).hasSize(2);

            try (Fault stop = FaultPoints.stop(BEFORE_COMMIT))
            {
                CompletableFuture<Void> compaction = CompletableFuture.runAsync(() -> node.forceCompact(KEYSPACE, "t"));
                stop.awaitHit();
                assertThat(dataFiles()).hasSize(3).containsAll(compacted);
                NodeCrash.crash(cluster, node, disk, kind, stop);
                compaction.handle((result, failure) -> null).get(1, TimeUnit.MINUTES);
            }

            node.startup();
            assertThat(liveDataFiles(node)).isEqualTo(compacted);
            assertThat(scan(node)).containsOnlyKeys("k=0", "k=1");
        }
    }

    @Test
    public void testCrashWithAStuckDisk() throws Throwable
    {
        try (Cluster cluster = start(1))
        {
            insert(cluster, 0);
            IInvokableInstance node = cluster.get(1);
            NodeCrash.writeCommitLog(node, true);
            insert(cluster, 1);

            // the write itself is held, so not even a process crash keeps the row
            try (Fault stuck = faults.blockDisk(name -> name.contains("commitlog")))
            {
                CompletableFuture<Void> sync = CompletableFuture.runAsync(() -> NodeCrash.writeCommitLog(node, true));
                stuck.awaitHit();
                NodeCrash.crash(cluster, node, disk, CrashKind.PROCESS, stuck);
                sync.handle((result, failure) -> null).get(1, TimeUnit.MINUTES);
            }

            node.startup();
            assertThat(scan(node)).containsOnlyKeys("k=0");
        }
    }

    @Test
    public void testPointOnAMethodThatIsNotDeclaredIsRefused()
    {
        FaultPointInjector injector = FaultPointInjector.of(LifecycleTransaction.class);
        // inherited
        assertThatThrownBy(() -> injector.before("commit", "a point")).isInstanceOf(IllegalArgumentException.class)
                                                                      .hasMessageContaining("does not declare a method commit");
        assertThatThrownBy(() -> injector.after("doComit", "a point")).isInstanceOf(IllegalArgumentException.class);
    }

    private Cluster start(int nodes) throws Exception
    {
        root = NodeCrash.createRoot(disk);
        Cluster cluster = Cluster.build(nodes)
                                 .withRoot(root)
                                 .withConfig(NodeCrash::configure)
                                 .withInstanceInitializer(NodeCrashTest::initialize)
                                 .start();
        init(cluster, nodes);
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v text) WITH compaction = " +
                                          "{'class': 'SizeTieredCompactionStrategy', 'enabled': 'false'}"));
        // their transactions reach the same points
        cluster.forEach(node -> node.runOnInstance(NodeCrashTest::stopSystemCompactions));
        // a node does not start when more than one segment has no durable header, as the active one before its first sync
        // and the next one
        cluster.forEach(node -> NodeCrash.writeCommitLog(node, true));
        return cluster;
    }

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

    private static void initialize(ClassLoader classLoader, int node)
    {
        NodeCrash.initialize(classLoader);
        FaultPointInjector.of(LifecycleTransaction.class)
                          .before("doCommit", "before a transaction commits on node " + node)
                          .after("doCommit", "after a transaction commits on node " + node)
                          .install(classLoader);
        FaultPointInjector.of("org.apache.cassandra.db.lifecycle.LogFile")
                          .after("commit", "after the COMMIT record of a transaction on node " + node)
                          .install(classLoader);
    }

    private static void writeSyncedAndUnsyncedRows(Cluster cluster)
    {
        insert(cluster, 0, 1, 2);
        NodeCrash.writeCommitLog(cluster.get(1), true);
        insert(cluster, 3, 4);
        NodeCrash.writeCommitLog(cluster.get(1), false);
    }

    private static void insert(Cluster cluster, int... keys)
    {
        for (int key : keys)
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, ?)"), ConsistencyLevel.ONE, key, "v" + key);
    }

    /** @return the names of the data files of the table that are on the disk of the first node, live or not */
    private Set<String> dataFiles() throws IOException
    {
        try (Stream<Path> files = Files.walk(root.resolve("node1")))
        {
            return files.filter(file -> file.toString().contains('/' + KEYSPACE + "/t-") && file.toString().endsWith("-Data.db"))
                        .map(file -> file.getFileName().toString())
                        .collect(Collectors.toCollection(TreeSet::new));
        }
    }

    /** @return the content of the transaction logs of the table on the disk of the first node */
    private List<String> transactionLogs() throws IOException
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

    private static Set<String> liveDataFiles(IInvokableInstance node)
    {
        String keyspace = KEYSPACE;
        return node.callOnInstance(() -> {
            ColumnFamilyStore table = Keyspace.open(keyspace).getColumnFamilyStore("t");
            return table.getLiveSSTables().stream().map(sstable -> sstable.getDataFile().name()).collect(Collectors.toCollection(TreeSet::new));
        });
    }

    private static TreeMap<String, String> scan(IInvokableInstance node)
    {
        String keyspace = KEYSPACE;
        return node.callOnInstance(() -> new TableScan(keyspace, "t").scan());
    }
}
