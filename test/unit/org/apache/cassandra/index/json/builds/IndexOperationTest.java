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

package org.apache.cassandra.index.json.builds;

import java.util.Collections;
import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.compaction.TableOperation;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.NonThrowingCloseable;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class IndexOperationTest extends CQLTester
{
    /**
     * An operation of an index is listed with its own type and bytes, reserves its space in the data directory of its
     * shard, is neither stopped nor waited for by the operations on the sstables of its table, and stops on a request
     * of the user, by type or by id.
     */
    @Test
    public void testIndexOperationTracking() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, a int)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        File dataDirectory = cfs.getDirectories().getDirectoryForNewSSTables();
        File shard = new File(dataDirectory, "json_index/shard");
        TestIndexOperation first = new TestIndexOperation(cfs, dataDirectory, shard);
        TestIndexOperation second = new TestIndexOperation(cfs, dataDirectory, shard);
        first.setProgress(40, 100);
        try (NonThrowingCloseable c1 = CompactionManager.instance.active.onOperationStart(first);
             NonThrowingCloseable c2 = CompactionManager.instance.active.onOperationStart(second))
        {
            TableOperation.Progress progress = first.getProgress();
            assertEquals(OperationType.INDEX_MAINTENANCE, progress.operationType());
            assertEquals(TableOperation.Unit.BYTES, progress.unit());
            assertEquals(40, progress.completed());
            assertEquals(100, progress.total());
            assertEquals(60, progress.estimatedRemainingWriteBytes());
            assertTrue(progress.sstables().isEmpty());
            // the shard is shown, canonical, and the space is reserved in the data directory, which exists
            assertEquals(shard.canonicalPath(), progress.targetDirectory());
            assertEquals(Collections.singletonList(dataDirectory), progress.getTargetDirectories());
            Map<File, Long> reserved = CompactionManager.instance.active.estimatedRemainingWriteBytes();
            assertEquals(Long.valueOf(60), reserved.get(dataDirectory));
            assertTrue(CompactionManager.instance.active.getTableOperations().contains(first));

            // a truncate, a major compaction or a cleanup interrupts the operations on all the sstables of the table,
            // and waits for them
            CompactionManager.instance.interruptCompactionForCFs(Collections.singleton(cfs), sstable -> true, true,
                                                                 TableOperation.StopTrigger.TRUNCATE);
            assertTrue(CompactionManager.instance.getCompactionsMatching(Collections.singleton(cfs.metadata()),
                                                                         sstable -> true, p -> true).isEmpty());
            assertEquals(Boolean.TRUE, cfs.runWithCompactionsDisabled(() -> Boolean.TRUE, OperationType.P0, true, true,
                                                                      TableOperation.StopTrigger.TRUNCATE));
            assertFalse(first.isStopRequested());
            assertFalse(second.isStopRequested());

            CompactionManager.instance.stopCompaction(OperationType.INDEX_MAINTENANCE.name());
            assertTrue(first.isStopRequested());
            assertTrue(second.isStopRequested());
            assertEquals(TableOperation.StopTrigger.USER_STOP, first.trigger());
        }

        TestIndexOperation byId = new TestIndexOperation(cfs, dataDirectory, shard);
        TestIndexOperation other = new TestIndexOperation(cfs, dataDirectory, shard);
        try (NonThrowingCloseable c1 = CompactionManager.instance.active.onOperationStart(byId);
             NonThrowingCloseable c2 = CompactionManager.instance.active.onOperationStart(other))
        {
            CompactionManager.instance.stopCompactionById(byId.getProgress().operationId().toString());
            assertTrue(byId.isStopRequested());
            assertEquals(TableOperation.StopTrigger.USER_STOP, byId.trigger());
            assertFalse(other.isStopRequested());
        }
    }

    private static class TestIndexOperation extends IndexOperation
    {
        TestIndexOperation(ColumnFamilyStore cfs, File dataDirectory, File shard)
        {
            super(cfs.metadata, dataDirectory, shard, 0);
        }

        void setProgress(long completedBytes, long totalBytes)
        {
            progress(completedBytes, totalBytes);
        }
    }
}
