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
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.utils.CassandraVersion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The CC4 node-metadata reader against files written by real DSE 6.8.65 and 6.9.26 nodes (fixtures of
 * stage 0), and the import behaviour in {@code internode_compatibility_mode: DSE_6}: DSE's files stay in
 * place for a rollback and the import happens once.
 */
public class CC4NodesFileReaderDseTest extends CQLTester
{
    private Path tempDir;
    private File originalMetadataDir;
    private InternodeCompatibilityMode modeBefore;

    @Before
    public void setUp() throws Exception
    {
        tempDir = Files.createTempDirectory("dse-nodes-test");
        originalMetadataDir = DatabaseDescriptor.getMetadataDirectory();
        DatabaseDescriptor.setMetadataDirectory(new File(tempDir));
        modeBefore = DatabaseDescriptor.getInternodeCompatibilityMode();
    }

    @After
    public void tearDown()
    {
        DatabaseDescriptor.setMetadataDirectory(originalMetadataDir);
        DatabaseDescriptor.setInternodeCompatibilityMode(modeBefore);
    }

    private static InetAddressAndPort address(String host, int port) throws Exception
    {
        return InetAddressAndPort.getByNameOverrideDefaults(host, port);
    }

    @Test
    public void readsLocalOf6926() throws Exception
    {
        DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        LocalInfo info = CC4NodesFileReader.tryReadLocalInfo();
        assertThat(info).isNotNull();
        assertThat(info.getHostId()).isEqualTo(UUID.fromString("55771b40-b5c1-4123-94e5-8af8ce644811"));
        assertThat(info.getDataCenter()).isEqualTo("Cassandra");
        assertThat(info.getRack()).isEqualTo("rack1");
        assertThat(info.getReleaseVersion()).isEqualTo(new CassandraVersion("4.0.0.6926"));
        // the two-node cluster of A28, not the single node of A27
        assertThat(info.getSchemaVersion()).isEqualTo(UUID.fromString("1a50fe72-f814-3069-b1f3-46399971119e"));
        assertThat(info.getTokens()).hasSize(8);
        assertThat(info.getClusterName()).isEqualTo("Test Cluster");
        assertThat(info.getBootstrapState()).isEqualTo(SystemKeyspace.BootstrapState.COMPLETED);
        assertThat(info.getPartitionerClass()).isEqualTo(org.apache.cassandra.dht.Murmur3Partitioner.class);
        // DSE keys: addresses with their own port keys
        assertThat(info.getBroadcastAddressAndPort()).isEqualTo(address("127.0.0.1", 7000));
        assertThat(info.getListenAddressAndPort()).isEqualTo(address("127.0.0.1", 7000));
        assertThat(info.getNativeTransportAddressAndPort()).isEqualTo(address("127.0.0.1", 9042));
    }

    @Test
    public void readsLocalOf6865() throws Exception
    {
        DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_8_65, false);
        LocalInfo info = CC4NodesFileReader.tryReadLocalInfo();
        assertThat(info.getHostId()).isEqualTo(UUID.fromString("0c646ff5-7983-460a-9aad-b0cdd24df296"));
        assertThat(info.getDataCenter()).isEqualTo("dc1");
        assertThat(info.getRack()).isEqualTo("rack1");
        assertThat(info.getReleaseVersion()).isEqualTo(new CassandraVersion("4.0.0.6865"));
        assertThat(info.getClusterName()).isEqualTo("dse-lab");
        assertThat(info.getTokens()).hasSize(8);
        assertThat(info.getBroadcastAddressAndPort()).isEqualTo(address("192.168.57.11", 7000));
        assertThat(info.getListenAddressAndPort()).isEqualTo(address("192.168.57.11", 7000));
        assertThat(info.getNativeTransportAddressAndPort()).isEqualTo(address("192.168.57.11", 9042));
    }

    @Test
    public void readsPeersOfBothVersions() throws Exception
    {
        DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_8_65, false);
        List<PeerInfo> peers = CC4NodesFileReader.tryReadPeers().collect(Collectors.toList());
        assertThat(peers).hasSize(2);
        int storagePort = DatabaseDescriptor.getStoragePort();
        assertThat(peers).extracting(PeerInfo::getPeerAddressAndPort)
                         .containsExactlyInAnyOrder(address("192.168.57.12", storagePort), address("192.168.57.13", storagePort));
        for (PeerInfo peer : peers)
        {
            assertThat(peer.getHostId()).isNotNull();
            assertThat(peer.getDataCenter()).isEqualTo("dc1");
            assertThat(peer.getRack()).startsWith("rack");
            assertThat(peer.getReleaseVersion()).isEqualTo(new CassandraVersion("4.0.0.6865"));
            assertThat(peer.getTokens()).hasSize(8);
            assertThat(peer.getPreferredAddressAndPort()).isNull(); // nil in the file
            assertThat(peer.getNativeTransportAddressAndPort().getPort()).isEqualTo(9042);
            assertThat(peer.getNativeTransportAddressAndPort().getAddress()).isEqualTo(peer.getPeerAddressAndPort().getAddress());
        }

        DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        peers = CC4NodesFileReader.tryReadPeers().collect(Collectors.toList());
        assertThat(peers).hasSize(1);
        assertThat(peers.get(0).getPeerAddressAndPort()).isEqualTo(address("127.0.0.2", storagePort));
        assertThat(peers.get(0).getHostId()).isEqualTo(UUID.fromString("c7285630-7be5-42e6-b839-1e318e32db74"));
        // the second node of the A28 run listened on 9043
        assertThat(peers.get(0).getNativeTransportAddressAndPort()).isEqualTo(address("127.0.0.2", 9043));
    }

    @Test
    public void emptyPeersMapMeansNoPeers() throws Exception
    {
        DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, true);
        try (Stream<PeerInfo> peers = CC4NodesFileReader.tryReadPeers())
        {
            assertThat(peers.collect(Collectors.toList())).isEmpty();
        }
    }

    @Test
    public void peersMapWithEntriesIsRefusedClearly() throws Exception
    {
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, true);
        // fixmap with one entry: key "a" -> nil
        Files.write(nodes.resolve("peers"), new byte[]{ (byte) 0x81, (byte) 0xa1, 'a', (byte) 0xc0 });
        assertThatThrownBy(CC4NodesFileReader::tryReadPeers)
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("Failed to read CC4 peers metadata")
        .hasCauseInstanceOf(IllegalStateException.class);
    }

    @Test
    public void readsTruncationRecordOf6926() throws Exception
    {
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, true);
        Files.copy(DseFixtures.nodesLocalAfterTruncate(), nodes.resolve("local"), StandardCopyOption.REPLACE_EXISTING);
        LocalInfo info = CC4NodesFileReader.tryReadLocalInfo();
        UUID tableId = UUID.fromString("467ee541-b828-11f1-9f9f-754297a7ef99");
        assertThat(info.getTruncationRecords()).containsKey(tableId);
        TruncationRecord record = info.getTruncationRecords().get(tableId);
        assertThat(record.position).isEqualTo(new CommitLogPosition(1790256233261L, 253237));
        assertThat(record.truncatedAt).isEqualTo(1790262194516L);
    }

    @Test
    public void dse6ModeKeepsTheFilesAndImportsOnce() throws Exception
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);

        CC4UpgradeNodesPersistence persistence = new CC4UpgradeNodesPersistence();
        LocalInfo local = persistence.loadLocal();
        assertThat(local.getHostId()).isEqualTo(UUID.fromString("55771b40-b5c1-4123-94e5-8af8ce644811"));
        List<PeerInfo> peers = persistence.loadPeers().collect(Collectors.toList());
        assertThat(peers).hasSize(1);

        // the DSE files are untouched, no nodes.migrated, and a marker records the import
        assertThat(Files.isDirectory(nodes)).isTrue();
        assertThat(Files.exists(nodes.resolve("local"))).isTrue();
        assertThat(Files.exists(nodes.resolve("peers"))).isTrue();
        assertThat(Files.exists(tempDir.resolve("nodes.migrated"))).isFalse();
        assertThat(Files.exists(nodes.resolve(CC4UpgradeNodesPersistence.IMPORT_MARKER_PREFIX + "55771b40-b5c1-4123-94e5-8af8ce644811"))).isTrue();
        assertThat(CC4UpgradeNodesPersistence.importAlreadyDone()).isTrue();

        // a second start: the files are still there but the import is skipped
        CC4UpgradeNodesPersistence again = new CC4UpgradeNodesPersistence();
        LocalInfo fromSystemTables = again.loadLocal();
        assertThat(fromSystemTables.getHostId()).isEqualTo(local.getHostId());
        assertThat(CC4NodesFileReader.hasCC4NodesDirectory()).isTrue();
    }

    @Test
    public void noneModeArchivesAsBefore() throws Exception
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_8_65, false);
        CC4UpgradeNodesPersistence persistence = new CC4UpgradeNodesPersistence();
        persistence.loadLocal();
        persistence.loadPeers().collect(Collectors.toList());
        assertThat(Files.exists(nodes)).isFalse();
        assertThat(Files.isDirectory(tempDir.resolve("nodes.migrated"))).isTrue();
        assertThat(CC4UpgradeNodesPersistence.importAlreadyDone()).isFalse();
    }
}
