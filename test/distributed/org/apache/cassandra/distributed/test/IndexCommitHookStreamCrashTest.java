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
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.fault.FaultyFileSystem;
import org.apache.cassandra.index.json.fault.FileFaults;
import org.apache.cassandra.index.json.fault.NodeCrash;

import static org.apache.cassandra.distributed.test.IndexCommitHookCrashTest.AFTER_COMMIT_RECORD;
import static org.apache.cassandra.distributed.test.IndexCommitHookCrashTest.AFTER_HOOK;
import static org.apache.cassandra.distributed.test.IndexCommitHookCrashTest.BEFORE_HOOK;
import static org.apache.cassandra.distributed.test.IndexCommitHookCrashTest.committingCalls;
import static org.apache.cassandra.distributed.test.IndexCommitHookCrashTest.createTable;
import static org.apache.cassandra.distributed.test.IndexCommitHookCrashTest.liveDataFiles;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Crashes the node that receives the stream of a repair around the call that tells the index groups of its table that
 * the stream commits: after the restart the sstables are those of the transaction log, and the index saw the call only
 * when the crash came after it. The crash is that of the machine, which also loses what was not synced: the crash of
 * the process gives the same result at each of these points. In a class of its own: each test starts two nodes.
 */
public class IndexCommitHookStreamCrashTest extends TestBaseImpl
{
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
    public void testMachineCrashBeforeTheHook() throws Throwable
    {
        testCrash(BEFORE_HOOK);
    }

    @Test
    public void testMachineCrashAfterTheHook() throws Throwable
    {
        testCrash(AFTER_HOOK);
    }

    @Test
    public void testMachineCrashAfterTheCommitRecord() throws Throwable
    {
        testCrash(AFTER_COMMIT_RECORD);
    }

    private void testCrash(String point) throws Throwable
    {
        root = NodeCrash.createRoot(disk);
        try (Cluster cluster = Cluster.build(2)
                                      .withRoot(root)
                                      .withConfig(config -> {
                                          NodeCrash.configure(config);
                                          config.with(Feature.NETWORK, Feature.GOSSIP);
                                      })
                                      .withInstanceInitializer(IndexCommitHookCrashTest::initialize)
                                      .start())
        {
            init(cluster, 2);
            createTable(cluster);
            IInvokableInstance node = cluster.get(1);
            // the rows are only on the second node, which the repair streams them from
            for (int key = 0; key < ROWS; key++)
                cluster.get(2).executeInternal(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, ?)"), key, key);
            cluster.get(2).flush(KEYSPACE);
            NodeCrash.writeCommitLog(node, true);
            assertThat(liveDataFiles(node)).isEmpty();

            List<List<Set<String>>> told;
            try (Fault stop = FaultPoints.stop(point))
            {
                CompletableFuture<Void> repair =
                    CompletableFuture.runAsync(() -> node.nodetoolResult("repair", "--full", KEYSPACE, "t"));
                stop.awaitHit();
                told = committingCalls(node, "STREAM");
                List<String> logs = IndexCommitHookCrashTest.transactionLogs(root);
                if (point.equals(AFTER_COMMIT_RECORD))
                    assertThat(logs).anyMatch(log -> log.contains("COMMIT:"));
                else if (point.equals(AFTER_HOOK))
                    assertThat(logs).isNotEmpty().noneMatch(log -> log.contains("COMMIT:"));
                NodeCrash.crash(cluster, node, disk, CrashKind.MACHINE, stop);
                repair.handle((result, failure) -> null).get(1, TimeUnit.MINUTES);
            }
            node.startup();

            Set<String> live = liveDataFiles(node);
            if (point.equals(BEFORE_HOOK))
            {
                assertThat(told).isEmpty();
                assertThat(live).isEmpty();
            }
            else
            {
                assertThat(told).hasSize(1);
                assertThat(told.get(0).get(0)).isEmpty();
                Set<String> received = told.get(0).get(1);
                assertThat(received).isNotEmpty();
                // after the restart the live sstables tell which side won
                assertThat(live).isEqualTo(point.equals(AFTER_COMMIT_RECORD) ? received : Set.of());
            }
            assertThat(committingCalls(node, "STREAM")).isEmpty();
            long rows = (long) node.executeInternal(withKeyspace("SELECT count(*) FROM %s.t"))[0][0];
            assertThat(rows).isEqualTo(point.equals(AFTER_COMMIT_RECORD) ? ROWS : 0L);
        }
    }
}
