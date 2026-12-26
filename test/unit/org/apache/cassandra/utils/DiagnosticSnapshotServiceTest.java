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
package org.apache.cassandra.utils;

import java.util.Collections;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SnapshotCommand;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;

import static org.assertj.core.api.Assertions.assertThat;

public class DiagnosticSnapshotServiceTest extends CQLTester
{
    /**
     * The store of a dropped table goes before its metadata.
     */
    @Test
    public void testSnapshotDuringTheDropOfTheTable()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        TableMetadata table = currentTableMetadata();
        Keyspace keyspace = Keyspace.open(KEYSPACE);
        keyspace.dropCf(table.id, false);
        try
        {
            assertThat(Schema.instance.getTableMetadata(table.id)).isNotNull();
            // does not fail
            snapshot(KEYSPACE, table.name);
        }
        finally
        {
            keyspace.initCf(Schema.instance.getTableMetadataRef(table.id), false);
        }
    }

    @Test
    public void testSnapshotOfADroppedKeyspace()
    {
        snapshot("dropped_keyspace", "t");
    }

    private static void snapshot(String keyspace, String table)
    {
        String name = DiagnosticSnapshotService.getSnapshotName(
            DiagnosticSnapshotService.DUPLICATE_ROWS_DETECTED_SNAPSHOT_PREFIX);
        SnapshotCommand command = new SnapshotCommand(keyspace, table, name, false);
        new DiagnosticSnapshotService.DiagnosticSnapshotTask(command, Collections.emptyList(),
                                                             FBUtilities.getBroadcastAddressAndPort()).run();
    }
}
