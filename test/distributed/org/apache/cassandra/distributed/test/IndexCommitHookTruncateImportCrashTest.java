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

import java.nio.file.FileSystems;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.fault.FaultyFileSystem;
import org.apache.cassandra.index.json.fault.FileFaults;
import org.apache.cassandra.index.json.fault.NodeCrash;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.apache.cassandra.distributed.test.IndexCommitHookCrashTest.AFTER_COMMIT_RECORD;
import static org.apache.cassandra.distributed.test.IndexCommitHookCrashTest.AFTER_HOOK;
import static org.apache.cassandra.distributed.test.IndexCommitHookCrashTest.BEFORE_HOOK;
import static org.apache.cassandra.distributed.test.IndexCommitHookCrashTest.committingCalls;
import static org.apache.cassandra.distributed.test.IndexCommitHookCrashTest.insert;
import static org.apache.cassandra.distributed.test.IndexCommitHookCrashTest.liveDataFiles;
import static org.apache.cassandra.distributed.test.IndexCommitHookCrashTest.start;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Crashes a node around the call that tells the index groups of a table that a truncate removes sstables or that an
 * import adds some: after the restart the sstables are those of the transaction log of the truncate, or for an import,
 * which has none, those of the directory of the table, and the index saw the call only when the crash came after it.
 * The crash is that of the machine, which also loses what was not synced: the crash of the process gives the same
 * result at each of these points. In a class of its own: a process holds the nodes of a limited number of crash tests.
 */
public class IndexCommitHookTruncateImportCrashTest extends TestBaseImpl
{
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
    public void testMachineCrashOfATruncateBeforeTheHook() throws Throwable
    {
        testTruncateCrash(BEFORE_HOOK);
    }

    @Test
    public void testMachineCrashOfATruncateAfterTheHook() throws Throwable
    {
        testTruncateCrash(AFTER_HOOK);
    }

    @Test
    public void testMachineCrashOfATruncateAfterTheCommitRecord() throws Throwable
    {
        testTruncateCrash(AFTER_COMMIT_RECORD);
    }

    @Test
    public void testMachineCrashOfAnImportAfterTheHook() throws Throwable
    {
        testImportCrash();
    }

    private void testTruncateCrash(String point) throws Throwable
    {
        root = NodeCrash.createRoot(disk);
        try (Cluster cluster = start(root))
        {
            IInvokableInstance node = cluster.get(1);
            insert(cluster, 0);
            node.flush(KEYSPACE);
            insert(cluster, 1);
            node.flush(KEYSPACE);
            Set<String> truncated = liveDataFiles(node);
            assertThat(truncated).hasSize(2);

            List<List<Set<String>>> told;
            try (Fault stop = FaultPoints.stop(point))
            {
                String keyspace = KEYSPACE;
                CompletableFuture<Void> truncate = CompletableFuture.runAsync(() -> node.runOnInstance(() -> {
                    Keyspace.open(keyspace).getColumnFamilyStore("t").truncateBlocking();
                }));
                stop.awaitHit();
                told = committingCalls(node, "TRUNCATE_TABLE");
                // the held thread is the truncate; a flush of a system table reaching the point after the COMMIT record
                // first makes the test fail here rather than pass wrongly
                List<String> logs = IndexCommitHookCrashTest.transactionLogs(root);
                if (point.equals(AFTER_COMMIT_RECORD))
                    assertThat(logs).anyMatch(log -> log.contains("COMMIT:"));
                else if (point.equals(AFTER_HOOK))
                    assertThat(logs).isNotEmpty().noneMatch(log -> log.contains("COMMIT:"));
                NodeCrash.crash(cluster, node, disk, CrashKind.MACHINE, stop);
                truncate.handle((result, failure) -> null).get(1, TimeUnit.MINUTES);
            }
            node.startup();

            Set<String> live = liveDataFiles(node);
            if (point.equals(BEFORE_HOOK))
            {
                assertThat(told).isEmpty();
            }
            else
            {
                assertThat(told).hasSize(1);
                assertThat(told.get(0).get(0)).isEqualTo(truncated);
                assertThat(told.get(0).get(1)).isEmpty();
            }
            // after the restart the live sstables tell which side won; the commit log may replay the truncated rows
            // into new sstables, as the truncation record comes after the removal
            if (point.equals(AFTER_COMMIT_RECORD))
                assertThat(live).doesNotContainAnyElementsOf(truncated);
            else
                assertThat(live).isEqualTo(truncated);
            assertThat(committingCalls(node, "TRUNCATE_TABLE")).isEmpty();
        }
    }

    private void testImportCrash() throws Throwable
    {
        root = NodeCrash.createRoot(disk);
        try (Cluster cluster = start(root))
        {
            IInvokableInstance node = cluster.get(1);
            insert(cluster, 0);
            node.flush(KEYSPACE);
            String keyspace = KEYSPACE;
            // the sstable leaves the view, and the import finds it in the directory of the table
            node.runOnInstance(() -> {
                ColumnFamilyStore table = Keyspace.open(keyspace).getColumnFamilyStore("t");
                Set<SSTableReader> sstables = table.getLiveSSTables();
                table.clearUnsafe();
                sstables.forEach(sstable -> sstable.selfRef().release());
            });
            assertThat(liveDataFiles(node)).isEmpty();

            List<List<Set<String>>> told;
            try (Fault stop = FaultPoints.stop(AFTER_HOOK))
            {
                CompletableFuture<Void> load = CompletableFuture.runAsync(() -> node.runOnInstance(() -> {
                    Keyspace.open(keyspace).getColumnFamilyStore("t")
                            .importNewSSTables(Collections.emptySet(), false, false, false, false, false, false);
                }));
                stop.awaitHit();
                told = committingCalls(node, "UNKNOWN");
                NodeCrash.crash(cluster, node, disk, CrashKind.MACHINE, stop);
                load.handle((result, failure) -> null).get(1, TimeUnit.MINUTES);
            }
            node.startup();

            assertThat(told).hasSize(1);
            assertThat(told.get(0).get(0)).isEmpty();
            assertThat(told.get(0).get(1)).hasSize(1);
            // an import has no transaction: its sstable is in the directory of the table, and live after the restart
            assertThat(liveDataFiles(node)).hasSize(1);
            assertThat(committingCalls(node, "UNKNOWN")).isEmpty();
            assertThat(IndexCommitHookCrashTest.rows(cluster)).isEqualTo(1L);
        }
    }
}
