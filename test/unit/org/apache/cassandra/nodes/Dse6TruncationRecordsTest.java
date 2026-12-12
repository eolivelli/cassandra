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

package org.apache.cassandra.nodes;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Collections;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.nodes.Dse6UpgradeNodesPersistence.ImportState;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The truncation records a node in the DSE 6 mode writes into DSE's {@code nodes/local} ({@link Dse6TruncationRecords}):
 * DSE's own keys untouched, an earlier record replaced and a later one kept, the import marker still matching.
 */
public class Dse6TruncationRecordsTest extends CQLTester
{
    // the record of the fixture local-after-truncate: [1790262194516, 1790256233261, 253237]
    private static final UUID TRUNCATED_BY_DSE = UUID.fromString("467ee541-b828-11f1-9f9f-754297a7ef99");

    private Path tempDir;
    private File originalMetadataDir;
    private StorageCompatibilityMode modeBefore;

    @Before
    public void setUp() throws Exception
    {
        tempDir = Files.createTempDirectory("dse6-truncation-test");
        originalMetadataDir = DatabaseDescriptor.getMetadataDirectory();
        DatabaseDescriptor.setMetadataDirectory(new File(tempDir));
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        NodesPersistence tables = new NodesPersistence();
        for (PeerInfo peer : tables.loadPeers().collect(Collectors.toList()))
            tables.deletePeer(peer.getPeerAddressAndPort());
    }

    @After
    public void tearDown()
    {
        try
        {
            Dse6UpgradeNodesPersistence.awaitPendingCompletion();
        }
        finally
        {
            DatabaseDescriptor.setMetadataDirectory(originalMetadataDir);
            DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
            new File(tempDir).deleteRecursive();
        }
    }

    private Path importedNodesDirectory() throws Exception
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_9);
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        Dse6UpgradeNodesPersistence persistence = new Dse6UpgradeNodesPersistence();
        persistence.loadLocal();
        persistence.loadPeers().collect(Collectors.toList());
        Dse6UpgradeNodesPersistence.awaitPendingCompletion();
        assertThat(Dse6UpgradeNodesPersistence.importState(false)).isEqualTo(ImportState.DONE);
        return nodes;
    }

    private static JsonNode tree(Path file) throws Exception
    {
        return CC4NodesFileReader.createCC4ObjectMapper().readTree(Files.readAllBytes(file));
    }

    @Test
    public void aRecordReachesDseFileAndOnlyItsMapChanges() throws Exception
    {
        Path nodes = importedNodesDirectory();
        Path local = nodes.resolve("local");
        JsonNode before = tree(local);
        UUID table = UUID.randomUUID();
        TruncationRecord record = new TruncationRecord(new CommitLogPosition(1790300000000L, 42), 1790300000123L);

        assertThat(Dse6TruncationRecords.mirror(Collections.singletonMap(table, record))).isTrue();

        JsonNode after = tree(local);
        assertThat(after.get(Dse6TruncationRecords.TRUNCATED_AT).get(table.toString()).toString())
            .isEqualTo("[1790300000123,1790300000000,42]");
        ObjectNode withoutRecords = ((ObjectNode) after.deepCopy());
        withoutRecords.set(Dse6TruncationRecords.TRUNCATED_AT, before.get(Dse6TruncationRecords.TRUNCATED_AT));
        assertThat(withoutRecords).isEqualTo(before);
        // read back as an import of DSE's file reads it, and the marker follows the new file: no new import
        assertThat(CC4NodesFileReader.tryReadLocalInfo().getTruncationRecords()).containsEntry(table, record);
        assertThat(Dse6UpgradeNodesPersistence.importState(false)).isEqualTo(ImportState.DONE);
        assertThat(Files.exists(nodes.resolve("local.txn"))).isFalse();

        // nothing new: the file is not written again
        long modified = Files.getLastModifiedTime(local).toMillis();
        assertThat(Dse6TruncationRecords.mirror(Collections.singletonMap(table, record))).isFalse();
        assertThat(Files.getLastModifiedTime(local).toMillis()).isEqualTo(modified);
    }

    @Test
    public void onlyALaterRecordReplacesDseRecord() throws Exception
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        Path nodes = Files.createDirectories(tempDir.resolve("nodes"));
        Path local = nodes.resolve("local");
        Files.copy(DseFixtures.nodesLocalAfterTruncate(), local, StandardCopyOption.REPLACE_EXISTING);
        String dseRecord = "[1790262194516,1790256233261,253237]";

        TruncationRecord earlier = new TruncationRecord(new CommitLogPosition(1790256233261L, 253238), 1790262194515L);
        assertThat(Dse6TruncationRecords.mirror(Collections.singletonMap(TRUNCATED_BY_DSE, earlier))).isFalse();
        assertThat(tree(local).get(Dse6TruncationRecords.TRUNCATED_AT).get(TRUNCATED_BY_DSE.toString()).toString())
            .isEqualTo(dseRecord);

        TruncationRecord later = new TruncationRecord(new CommitLogPosition(1790256233261L, 253238), 1790262194516L);
        assertThat(Dse6TruncationRecords.mirror(Collections.singletonMap(TRUNCATED_BY_DSE, later))).isTrue();
        Map<UUID, TruncationRecord> read = CC4NodesFileReader.tryReadLocalInfo().getTruncationRecords();
        assertThat(read).containsExactly(Map.entry(TRUNCATED_BY_DSE, later));
        // no marker before (no import): none is written
        assertThat(Files.exists(nodes.resolve(Dse6UpgradeNodesPersistence.IMPORT_MARKER_NAME))).isFalse();
    }

    @Test
    public void saveTruncationRecordWritesDseFileInTheDse6ModeOnly() throws Exception
    {
        Path nodes = importedNodesDirectory();
        Path local = nodes.resolve("local");
        byte[] dseBytes = Files.readAllBytes(local);
        TableId outside = TableId.generate();
        TableId inside = TableId.generate();

        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.NONE,
                                                                            StorageCompatibilityMode.UPGRADING,
                                                                            StorageCompatibilityMode.DSE_5_1 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            SystemKeyspace.saveTruncationRecord(outside, 1790300000000L, new CommitLogPosition(1790300000000L, 1));
            assertThat(Files.readAllBytes(local)).as(mode.name()).isEqualTo(dseBytes);
        }

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_9);
        CommitLogPosition position = new CommitLogPosition(1790300000001L, 7);
        SystemKeyspace.saveTruncationRecord(inside, 1790300000100L, position);
        Map<UUID, TruncationRecord> read = CC4NodesFileReader.tryReadLocalInfo().getTruncationRecords();
        assertThat(read).containsEntry(inside.asUUID(), new TruncationRecord(position, 1790300000100L));
        // every record of the node is written, also those saved outside the mode
        assertThat(read).containsKey(outside.asUUID());
        assertThat(Dse6UpgradeNodesPersistence.importState(false)).isEqualTo(ImportState.DONE);
    }
}
