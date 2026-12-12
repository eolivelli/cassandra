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

package org.apache.cassandra.db.commitlog;

import java.util.ArrayList;
import java.util.List;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * In the DSE 6 mode the commit log segments are of version 6, their mutations at messaging version 11, as DSE 6
 * replays after a rollback; every other mode keeps the version of its storage messaging version.
 */
public class Dse6CommitLogVersionTest extends CQLTester
{
    private StorageCompatibilityMode modeBefore;

    @Before
    public void rememberMode()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreMode() throws Exception
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        CommitLog.instance.resetUnsafe(true);
    }

    @Test
    public void versionsPerMode()
    {
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            int expected = mode.isDse6() ? MessagingService.VERSION_3014 : mode.storageMessagingVersion();
            assertThat(mode.commitLogMessagingVersion()).as(mode.name()).isEqualTo(expected);
            assertThat(CommitLogDescriptor.currentStorageVersion())
                .as(mode.name())
                .isEqualTo(CommitLogDescriptor.currentVersion(expected));
        }
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_9);
        assertThat(CommitLogDescriptor.currentStorageVersion()).isEqualTo(CommitLogDescriptor.VERSION_30);
    }

    @Test
    public void segmentsWrittenInTheModeAreOfVersion6AndReplay() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        CommitLog.instance.resetUnsafe(true);
        for (int k = 0; k < 5; k++)
            execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", k, k, "v" + k);
        execute("DELETE FROM %s WHERE k = 3");
        CommitLog.instance.sync(true);

        List<File> segments = CommitLogReaderTest.getCommitLogs();
        assertThat(segments).isNotEmpty()
                            .allSatisfy(segment -> assertThat(segment.name()).startsWith("CommitLog-6-"));
        TableMetadata table = currentTableMetadata();
        CommitLogReaderTest.TestCLRHandler handler = new CommitLogReaderTest.TestCLRHandler(table);
        CommitLogReader reader = new CommitLogReader();
        for (File segment : segments)
            reader.readCommitLogSegment(handler, segment, CommitLogReader.ALL_MUTATIONS, false);
        List<Integer> keys = new ArrayList<>();
        for (Mutation mutation : handler.seenMutations)
            keys.add(Int32Type.instance.compose(mutation.getPartitionUpdate(table).partitionKey().getKey()));
        assertThat(keys).containsExactly(0, 1, 2, 3, 4, 3);
        PartitionUpdate deletion = handler.seenMutations.get(5).getPartitionUpdate(table);
        assertThat(deletion.partitionLevelDeletion().isLive()).isFalse();

        // outside the mode: version 7 again
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
        CommitLog.instance.resetUnsafe(true);
        execute("INSERT INTO %s (k, c, v) VALUES (0, 0, 'v')");
        CommitLog.instance.sync(true);
        assertThat(CommitLogReaderTest.getCommitLogs())
            .allSatisfy(segment -> assertThat(segment.name()).startsWith("CommitLog-7-"));
    }
}
