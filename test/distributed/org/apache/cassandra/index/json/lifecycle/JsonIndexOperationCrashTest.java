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
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;

import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.NodeCrash;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A node that crashes while an operation changes the sstables of the table: the restart neither misses rows nor builds
 * a shard again, whichever side of the operation it finds.
 */
public class JsonIndexOperationCrashTest extends JsonIndexCrashTester
{
    @Test
    public void testScrub() throws Throwable
    {
        try (Cluster cluster = start(1, 1))
        {
            IInvokableInstance node = cluster.get(1);
            createRows(cluster, node);
            crash(cluster, node, COMPACTION_RECORDED, CrashKind.PROCESS,
                  () -> node.nodetoolResult("scrub", "--no-snapshot", KEYSPACE, "docs"));
            node.startup();
            assertAnswers(cluster);
            assertNoRebuild(node);
        }
    }

    /** The rows of the import are in the table or not: a file that was moved before the crash is an sstable. */
    @Test
    public void testImport() throws Throwable
    {
        try (Cluster cluster = start(1, 1))
        {
            IInvokableInstance node = cluster.get(1);
            cluster.schemaChange(CREATE_INDEX);
            awaitBuilt(cluster);
            insert(cluster, 0, ROWS);
            node.flush(KEYSPACE);
            Map<Integer, Integer> imported = new TreeMap<>(rows);
            String directory = node.callOnInstance(JsonIndexOperationCrashTest::copySSTables);
            cluster.schemaChange("TRUNCATE " + TABLE);
            rows.clear();
            insert(cluster, ROWS, ROWS + 100);
            node.flush(KEYSPACE);
            insert(cluster, ROWS + 100, ROWS + 150);
            NodeCrash.writeCommitLog(node, true);
            crash(cluster, node, COMPACTION_RECORDED, CrashKind.PROCESS,
                  () -> node.nodetoolResult("import", KEYSPACE, "docs", directory));
            node.startup();
            if (cluster.coordinator(1).execute("SELECT k FROM " + TABLE + " WHERE k = 0", ALL).length > 0)
                rows.putAll(imported);
            assertAnswers(cluster);
            assertNoRebuild(node);
        }
    }

    /** @return the directory of a copy of the sstables of the table, to import */
    static String copySSTables()
    {
        try
        {
            Path directory = null;
            for (SSTableReader sstable : Keyspace.open(KEYSPACE).getColumnFamilyStore("docs").getLiveSSTables())
            {
                if (directory == null)
                {
                    Path data = sstable.descriptor.directory.toPath().getParent().getParent();
                    directory = Files.createDirectories(data.resolveSibling("import").resolve(KEYSPACE)
                                                            .resolve("docs"));
                }
                for (Component component : sstable.components())
                {
                    Path file = sstable.descriptor.fileFor(component).toPath();
                    Files.copy(file, directory.resolve(file.getFileName()));
                }
            }
            assertThat(directory).isNotNull();
            return directory.toString();
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    @Test
    public void testCleanup() throws Throwable
    {
        try (Cluster cluster = start(2, 2))
        {
            IInvokableInstance node = cluster.get(2);
            createRows(cluster, node);
            cluster.schemaChange("ALTER KEYSPACE " + KEYSPACE +
                                 " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            crash(cluster, node, COMPACTION_RECORDED, CrashKind.MACHINE,
                  () -> node.nodetoolResult("cleanup", KEYSPACE, "docs"));
            node.startup();
            assertAnswers(cluster, 2, ONE);
            assertNoRebuild(node);
        }
    }
}
