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

import java.io.OutputStream;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileTime;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.DseDialectVersions;
import org.apache.cassandra.net.EndpointMessagingVersions;
import org.apache.cassandra.nodes.CC4UpgradeNodesPersistence.ImportState;
import org.apache.cassandra.utils.CassandraVersion;
import org.msgpack.jackson.dataformat.MessagePackFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The CC4 node-metadata reader against files written by real DSE 6.8.65 and 6.9.26 nodes (fixtures of
 * stage 0), and the import behaviour in {@code internode_compatibility_mode: DSE_6}: DSE's files stay in
 * place for a rollback, the import happens once per version of DSE's files, and the marker recording it is
 * bound to the host id and to the size and modification time of the files it covers.
 */
public class CC4NodesFileReaderDseTest extends CQLTester
{
    private static final UUID HOST_6926 = UUID.fromString("55771b40-b5c1-4123-94e5-8af8ce644811");
    private static final UUID HOST_6865 = UUID.fromString("0c646ff5-7983-460a-9aad-b0cdd24df296");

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
        // the system tables are shared by the tests of this class: start every test without peers
        NodesPersistence tables = new NodesPersistence();
        for (PeerInfo peer : tables.loadPeers().collect(Collectors.toList()))
            tables.deletePeer(peer.getPeerAddressAndPort());
    }

    @After
    public void tearDown()
    {
        try
        {
            // the marker of an import is written asynchronously into tempDir: let it end before the directory goes
            CC4UpgradeNodesPersistence.awaitPendingCompletion();
        }
        finally
        {
            CC4UpgradeNodesPersistence.resetPendingCompletion();
            DatabaseDescriptor.setMetadataDirectory(originalMetadataDir);
            DatabaseDescriptor.setInternodeCompatibilityMode(modeBefore);
            new File(tempDir).deleteRecursive();
        }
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
        assertThat(info.getHostId()).isEqualTo(HOST_6926);
        assertThat(info.getDataCenter()).isEqualTo("Cassandra");
        assertThat(info.getRack()).isEqualTo("rack1");
        assertThat(info.getReleaseVersion()).isEqualTo(new CassandraVersion("4.0.0.6926"));
        // the two-node cluster of A28, not the single node of A27
        assertThat(info.getSchemaVersion()).isEqualTo(UUID.fromString("1a50fe72-f814-3069-b1f3-46399971119e"));
        assertThat(info.getTokens()).hasSize(8).contains(new LongToken(0x03a792a7aae0319fL));
        assertThat(info.getClusterName()).isEqualTo("Test Cluster");
        assertThat(info.getBootstrapState()).isEqualTo(SystemKeyspace.BootstrapState.COMPLETED);
        assertThat(info.getPartitionerClass()).isEqualTo(org.apache.cassandra.dht.Murmur3Partitioner.class);
        // DSE keys: addresses with their own port keys
        assertThat(info.getBroadcastAddressAndPort()).isEqualTo(address("127.0.0.1", 7000));
        assertThat(info.getListenAddressAndPort()).isEqualTo(address("127.0.0.1", 7000));
        assertThat(info.getNativeTransportAddressAndPort()).isEqualTo(address("127.0.0.1", 9042));
        assertThat(CC4NodesFileReader.readLocalHostId()).isEqualTo(HOST_6926);
    }

    @Test
    public void readsLocalOf6865() throws Exception
    {
        DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_8_65, false);
        LocalInfo info = CC4NodesFileReader.tryReadLocalInfo();
        assertThat(info).isNotNull();
        assertThat(info.getHostId()).isEqualTo(HOST_6865);
        assertThat(info.getDataCenter()).isEqualTo("dc1");
        assertThat(info.getRack()).isEqualTo("rack1");
        assertThat(info.getReleaseVersion()).isEqualTo(new CassandraVersion("4.0.0.6865"));
        assertThat(info.getClusterName()).isEqualTo("dse-lab");
        assertThat(info.getTokens()).hasSize(8).contains(new LongToken(0xd1007c20b359779dL));
        assertThat(info.getBroadcastAddressAndPort()).isEqualTo(address("192.168.57.11", 7000));
        assertThat(info.getListenAddressAndPort()).isEqualTo(address("192.168.57.11", 7000));
        assertThat(info.getNativeTransportAddressAndPort()).isEqualTo(address("192.168.57.11", 9042));
    }

    /**
     * The peers imported from DSE's {@code nodes/peers} carry DSE's release ({@code 4.0.0.<build>}): all of them are
     * first connected to in the pre-4.0 dialect ({@code DseDialectVersions}), so that no DSE node gets the 4.0-style
     * probe from an upgraded node.
     */
    @Test
    public void importedDsePeersAreSeededAtTheDialect() throws Exception
    {
        for (DseVersion version : DseVersion.values())
        {
            DseFixtures.installNodesDirectory(tempDir, version, false);
            List<PeerInfo> peers = CC4NodesFileReader.tryReadPeers().collect(Collectors.toList());
            assertThat(peers).as(version.name()).isNotEmpty();
            EndpointMessagingVersions versions = new EndpointMessagingVersions();
            assertThat(DseDialectVersions.seed(peers.stream(), versions))
            .as(version.name())
            .containsExactlyInAnyOrderElementsOf(peers.stream().map(PeerInfo::getPeerAddressAndPort).collect(Collectors.toList()));
            for (PeerInfo peer : peers)
            {
                assertThat(peer.getReleaseVersion()).isEqualTo(new CassandraVersion(version.releaseVersion));
                assertThat(versions.getRaw(peer.getPeerAddressAndPort())).isEqualTo(DseCompat.DSE_DIALECT);
            }
        }
    }

    @Test
    public void readsPeersOfBothVersions() throws Exception
    {
        DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_8_65, false);
        List<PeerInfo> peers = CC4NodesFileReader.tryReadPeers().collect(Collectors.toList());
        assertThat(peers).hasSize(2);
        // the peer address takes the storage_port of the DSE entry (7000), not the configured storage port
        assertThat(DatabaseDescriptor.getStoragePort()).isNotEqualTo(7000);
        assertThat(peers).extracting(PeerInfo::getPeerAddressAndPort)
                         .containsExactlyInAnyOrder(address("192.168.57.12", 7000), address("192.168.57.13", 7000));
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
            LongToken first = peer.getPeerAddressAndPort().equals(address("192.168.57.12", 7000))
                              ? new LongToken(0x63402ca0cd42d970L)
                              : new LongToken(0xde12b3ab406fd975L);
            assertThat(peer.getTokens()).contains(first);
        }

        DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        peers = CC4NodesFileReader.tryReadPeers().collect(Collectors.toList());
        assertThat(peers).hasSize(1);
        assertThat(peers.get(0).getPeerAddressAndPort()).isEqualTo(address("127.0.0.2", 7000));
        assertThat(peers.get(0).getHostId()).isEqualTo(UUID.fromString("c7285630-7be5-42e6-b839-1e318e32db74"));
        assertThat(peers.get(0).getPreferredAddressAndPort()).isNull(); // nil in the file
        assertThat(peers.get(0).getTokens()).hasSize(8).contains(new LongToken(0xf7afd9899d503f91L));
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

    // ---- DSE address keys not covered by the fixtures ----

    @Test
    public void nativeAddressWithoutPortTakesTheConfiguredPort() throws Exception
    {
        writeLocal(Collections.singletonMap("native_transport_address", new byte[]{ 10, 0, 0, 1 }));
        LocalInfo info = CC4NodesFileReader.tryReadLocalInfo();
        assertThat(info.getNativeTransportAddressAndPort()).isEqualTo(address("10.0.0.1", DatabaseDescriptor.getNativeTransportPort()));
    }

    @Test
    public void readsSixteenByteIPv6Address() throws Exception
    {
        Map<String, Object> local = new LinkedHashMap<>();
        local.put("native_transport_address", InetAddress.getByName("2001:db8::1").getAddress());
        local.put("native_transport_port", 9042);
        local.put("broadcast_address", InetAddress.getByName("2001:db8::2").getAddress());
        local.put("storage_port", 7000);
        writeLocal(local);
        LocalInfo info = CC4NodesFileReader.tryReadLocalInfo();
        assertThat(info.getNativeTransportAddressAndPort()).isEqualTo(address("2001:db8::1", 9042));
        assertThat(info.getBroadcastAddressAndPort()).isEqualTo(address("2001:db8::2", 7000));
    }

    @Test
    public void readsTextualAddress() throws Exception
    {
        Map<String, Object> local = new LinkedHashMap<>();
        local.put("native_transport_address", "10.0.0.2");
        local.put("native_transport_port", 9042);
        writeLocal(local);
        assertThat(CC4NodesFileReader.tryReadLocalInfo().getNativeTransportAddressAndPort()).isEqualTo(address("10.0.0.2", 9042));

        // a textual peer address goes through the address-and-port deserializer
        Map<String, Object> peer = new LinkedHashMap<>();
        peer.put("peer", "10.0.0.6");
        peer.put("storage_port", 7000);
        writeMsgpack(tempDir.resolve("nodes").resolve("peers"), Collections.singletonList(peer));
        assertThat(CC4NodesFileReader.tryReadPeers().map(PeerInfo::getPeerAddressAndPort)).containsExactly(address("10.0.0.6", 7000));
    }

    @Test
    public void rpcAddressIsTheLastFallbackForTheNativeAddress() throws Exception
    {
        Map<String, Object> local = new LinkedHashMap<>();
        local.put("rpc_address", new byte[]{ 10, 0, 0, 3 });
        local.put("native_transport_port", 9142);
        writeLocal(local);
        assertThat(CC4NodesFileReader.tryReadLocalInfo().getNativeTransportAddressAndPort()).isEqualTo(address("10.0.0.3", 9142));

        local.put("native_transport_address", new byte[]{ 10, 0, 0, 4 });
        writeLocal(local);
        assertThat(CC4NodesFileReader.tryReadLocalInfo().getNativeTransportAddressAndPort()).isEqualTo(address("10.0.0.4", 9142));
    }

    @Test
    public void dsePeerWithoutStoragePortTakesTheConfiguredPort() throws Exception
    {
        Map<String, Object> peer = new LinkedHashMap<>();
        peer.put("peer", new byte[]{ 10, 0, 0, 5 });
        peer.put("native_transport_address", new byte[]{ 10, 0, 0, 5 });
        peer.put("preferred_ip", new byte[]{ 10, 1, 0, 5 });
        Path nodes = Files.createDirectories(tempDir.resolve("nodes"));
        writeMsgpack(nodes.resolve("peers"), Collections.singletonList(peer));
        List<PeerInfo> peers = CC4NodesFileReader.tryReadPeers().collect(Collectors.toList());
        int storagePort = DatabaseDescriptor.getStoragePort();
        assertThat(peers).hasSize(1);
        assertThat(peers.get(0).getPeerAddressAndPort()).isEqualTo(address("10.0.0.5", storagePort));
        assertThat(peers.get(0).getPreferredAddressAndPort()).isEqualTo(address("10.1.0.5", storagePort));

        // with storage_port, the preferred address takes it too
        peer.put("storage_port", 7000);
        writeMsgpack(nodes.resolve("peers"), Collections.singletonList(peer));
        peers = CC4NodesFileReader.tryReadPeers().collect(Collectors.toList());
        assertThat(peers.get(0).getPeerAddressAndPort()).isEqualTo(address("10.0.0.5", 7000));
        assertThat(peers.get(0).getPreferredAddressAndPort()).isEqualTo(address("10.1.0.5", 7000));
    }

    // ---- the import in DSE_6 mode ----

    @Test
    public void dse6ModeKeepsTheFilesAndImportsOnce() throws Exception
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);

        CC4UpgradeNodesPersistence persistence = new CC4UpgradeNodesPersistence();
        LocalInfo local = persistence.loadLocal();
        assertThat(local.getHostId()).isEqualTo(HOST_6926);
        List<PeerInfo> peers = persistence.loadPeers().collect(Collectors.toList());
        assertThat(peers).extracting(PeerInfo::getPeerAddressAndPort).containsExactly(address("127.0.0.2", 7000));
        CC4UpgradeNodesPersistence.awaitPendingCompletion();

        // the DSE files are untouched, no nodes.migrated, and a marker records the import and the files it covers
        assertThat(Files.isDirectory(nodes)).isTrue();
        assertThat(Files.exists(nodes.resolve("local"))).isTrue();
        assertThat(Files.exists(nodes.resolve("peers"))).isTrue();
        assertThat(Files.exists(tempDir.resolve("nodes.migrated"))).isFalse();
        Path marker = nodes.resolve(CC4UpgradeNodesPersistence.IMPORT_MARKER_PREFIX + HOST_6926);
        assertThat(Files.exists(marker)).isTrue();
        assertThat(new String(Files.readAllBytes(marker), StandardCharsets.UTF_8)).contains("local=739:", "peers=483:");
        assertThat(CC4UpgradeNodesPersistence.importState()).isEqualTo(ImportState.DONE);

        // what this node learns afterwards lands in the system tables only
        persistence.saveLocal(local.setRack("rack-cc5"));
        persistence.savePeer(new PeerInfo().setPeerAddressAndPort(address("127.0.0.9", 7000)).setHostId(UUID.randomUUID()));

        // a second start (and Nodes.reload()): the files are still there but the import is skipped
        CC4UpgradeNodesPersistence again = new CC4UpgradeNodesPersistence();
        assertThat(again.loadLocal().getRack()).isEqualTo("rack-cc5");
        assertThat(again.loadPeers().map(PeerInfo::getPeerAddressAndPort))
        .containsExactlyInAnyOrder(address("127.0.0.2", 7000), address("127.0.0.9", 7000));
        assertThat(CC4NodesFileReader.hasCC4NodesDirectory()).isTrue();
    }

    @Test
    public void dseRunningAfterTheImportMakesItRunAgain() throws Exception
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        importBoth();
        CC4UpgradeNodesPersistence persistence = new CC4UpgradeNodesPersistence();
        persistence.saveLocal(persistence.loadLocal().setRack("rack-cc5"));
        persistence.savePeer(new PeerInfo().setPeerAddressAndPort(address("127.0.0.9", 7000)).setHostId(UUID.randomUUID()));

        // rollback: DSE rewrote nodes/local with the same content (new modification time only)
        Path local = nodes.resolve("local");
        Files.setLastModifiedTime(local, FileTime.fromMillis(Files.getLastModifiedTime(local).toMillis() + 10_000));
        assertThat(CC4UpgradeNodesPersistence.importState()).isEqualTo(ImportState.STALE);
        CC4UpgradeNodesPersistence second = new CC4UpgradeNodesPersistence();
        assertThat(second.loadLocal().getRack()).isEqualTo("rack1");
        // DSE's peers file is authoritative: the peer learnt on CC5 and absent from it is gone
        assertThat(second.loadPeers().map(PeerInfo::getPeerAddressAndPort)).containsExactly(address("127.0.0.2", 7000));
        assertThat(new NodesPersistence().loadPeers().map(PeerInfo::getPeerAddressAndPort)).containsExactly(address("127.0.0.2", 7000));
        CC4UpgradeNodesPersistence.awaitPendingCompletion();
        assertThat(CC4UpgradeNodesPersistence.importState()).isEqualTo(ImportState.DONE);

        // rollback again: DSE truncated a table meanwhile (a different nodes/local)
        Files.copy(DseFixtures.nodesLocalAfterTruncate(), local, StandardCopyOption.REPLACE_EXISTING);
        assertThat(CC4UpgradeNodesPersistence.importState()).isEqualTo(ImportState.STALE);
        LocalInfo third = new CC4UpgradeNodesPersistence().loadLocal();
        assertThat(third.getHostId()).isEqualTo(HOST_6926);
        assertThat(third.getTruncationRecords()).containsKey(UUID.fromString("467ee541-b828-11f1-9f9f-754297a7ef99"));
        new CC4UpgradeNodesPersistence().loadPeers().collect(Collectors.toList());
        CC4UpgradeNodesPersistence.awaitPendingCompletion();
        assertThat(new String(Files.readAllBytes(nodes.resolve(CC4UpgradeNodesPersistence.IMPORT_MARKER_PREFIX + HOST_6926)), StandardCharsets.UTF_8))
        .contains("local=801:");
        assertThat(new NodesPersistence().loadLocal().getTruncationRecords()).containsKey(UUID.fromString("467ee541-b828-11f1-9f9f-754297a7ef99"));
    }

    @Test
    public void validMarkerWithLostSystemTablesImportsAgain() throws Exception
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        importBoth();
        assertThat(CC4UpgradeNodesPersistence.importState()).isEqualTo(ImportState.DONE);

        // the system keyspace is lost while metadata_directory survives: no new identity, DSE's is imported again
        QueryProcessor.executeInternal("DELETE FROM system.local WHERE key = 'local'");
        assertThat(new NodesPersistence().loadLocal()).isNull();
        CC4UpgradeNodesPersistence restart = new CC4UpgradeNodesPersistence();
        assertThat(restart.loadLocal().getHostId()).isEqualTo(HOST_6926);
        assertThat(restart.loadPeers().map(PeerInfo::getPeerAddressAndPort)).containsExactly(address("127.0.0.2", 7000));
        assertThat(new NodesPersistence().loadLocal().getHostId()).isEqualTo(HOST_6926);

        // the tables hold another identity (another node's system keyspace): same outcome, and that node's
        // truncation records, whose positions refer to its own commit log, are not merged in
        NodesPersistence tables = new NodesPersistence();
        UUID foreignTable = UUID.randomUUID();
        TruncationRecord foreignRecord = new TruncationRecord(new CommitLogPosition(1790300000000L, 42), 1790300000123L);
        tables.saveLocal(tables.loadLocal().setHostId(UUID.randomUUID()).setTruncationRecords(Collections.singletonMap(foreignTable, foreignRecord)));
        LocalInfo reimported = new CC4UpgradeNodesPersistence().loadLocal();
        assertThat(reimported.getHostId()).isEqualTo(HOST_6926);
        assertThat(reimported.getTruncationRecords()).doesNotContainKey(foreignTable);
        assertThat(new NodesPersistence().loadLocal().getHostId()).isEqualTo(HOST_6926);
        assertThat(new NodesPersistence().loadLocal().getTruncationRecords()).doesNotContainKey(foreignTable);
    }

    @Test
    public void staleImportWithoutPeersFileKeepsThePeers() throws Exception
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        importBoth();
        new NodesPersistence().savePeer(new PeerInfo().setPeerAddressAndPort(address("127.0.0.9", 7000)).setHostId(UUID.randomUUID()));

        Files.delete(nodes.resolve("peers"));
        assertThat(CC4UpgradeNodesPersistence.importState()).isEqualTo(ImportState.STALE);
        importBoth();
        assertThat(new NodesPersistence().loadPeers().map(PeerInfo::getPeerAddressAndPort))
        .containsExactlyInAnyOrder(address("127.0.0.2", 7000), address("127.0.0.9", 7000));
        assertThat(CC4UpgradeNodesPersistence.importState()).isEqualTo(ImportState.DONE);
    }

    @Test
    public void staleImportKeepsTheLaterTruncationRecord() throws Exception
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        importBoth();
        UUID truncatedByDse = UUID.fromString("467ee541-b828-11f1-9f9f-754297a7ef99");
        UUID truncatedOnCC5 = UUID.randomUUID();
        TruncationRecord laterOnCC5 = new TruncationRecord(new CommitLogPosition(1790300000000L, 42), 1790300000123L);
        TruncationRecord onlyOnCC5 = new TruncationRecord(new CommitLogPosition(1790300000000L, 7), 1790300000100L);
        Map<UUID, TruncationRecord> records = new HashMap<>();
        records.put(truncatedByDse, laterOnCC5);
        records.put(truncatedOnCC5, onlyOnCC5);
        NodesPersistence tables = new NodesPersistence();
        tables.saveLocal(tables.loadLocal().setTruncationRecords(records));

        // rollback: DSE's nodes/local now holds its own, earlier, record for the first table
        Files.copy(DseFixtures.nodesLocalAfterTruncate(), nodes.resolve("local"), StandardCopyOption.REPLACE_EXISTING);
        LocalInfo local = new CC4UpgradeNodesPersistence().loadLocal();
        assertThat(local.getTruncationRecords()).containsEntry(truncatedByDse, laterOnCC5).containsEntry(truncatedOnCC5, onlyOnCC5);
        assertThat(new NodesPersistence().loadLocal().getTruncationRecords())
        .containsEntry(truncatedByDse, laterOnCC5).containsEntry(truncatedOnCC5, onlyOnCC5);

        // a record of DSE later than the one of the tables wins
        TruncationRecord earlierOnCC5 = new TruncationRecord(new CommitLogPosition(1790200000000L, 1), 1790200000000L);
        tables.saveLocal(tables.loadLocal().setTruncationRecords(Collections.singletonMap(truncatedByDse, earlierOnCC5)));
        Files.setLastModifiedTime(nodes.resolve("local"), FileTime.fromMillis(Files.getLastModifiedTime(nodes.resolve("local")).toMillis() + 10_000));
        assertThat(new CC4UpgradeNodesPersistence().loadLocal().getTruncationRecords().get(truncatedByDse))
        .isEqualTo(new TruncationRecord(new CommitLogPosition(1790256233261L, 253237), 1790262194516L));
    }

    @Test
    public void markerOfAnotherHostIdIsNotTrusted() throws Exception
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_8_65, false);
        // a nodes/ directory restored from another node's backup: its marker even fingerprints these files
        Path foreign = nodes.resolve(CC4UpgradeNodesPersistence.markerName(HOST_6926));
        Files.write(foreign, CC4UpgradeNodesPersistence.fingerprint(nodes).getBytes());
        assertThat(CC4UpgradeNodesPersistence.importState()).isEqualTo(ImportState.STALE);

        assertThat(importBoth().getHostId()).isEqualTo(HOST_6865);
        assertThat(Files.exists(foreign)).isFalse();
        assertThat(Files.exists(nodes.resolve(CC4UpgradeNodesPersistence.markerName(HOST_6865)))).isTrue();
        assertThat(CC4UpgradeNodesPersistence.importState()).isEqualTo(ImportState.DONE);
    }

    @Test
    public void crashBeforeTheMarkerMeansAnIdempotentReimport() throws Exception
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        // the first start dies after the local import, before the peers and the marker
        new CC4UpgradeNodesPersistence().loadLocal();
        assertThat(CC4UpgradeNodesPersistence.importState()).isEqualTo(ImportState.NOT_IMPORTED);
        assertThat(new NodesPersistence().loadLocal().getHostId()).isEqualTo(HOST_6926);

        CC4UpgradeNodesPersistence restart = new CC4UpgradeNodesPersistence();
        assertThat(restart.loadLocal().getHostId()).isEqualTo(HOST_6926);
        assertThat(restart.loadPeers().map(PeerInfo::getPeerAddressAndPort)).containsExactly(address("127.0.0.2", 7000));
        assertThat(new NodesPersistence().loadPeers().map(PeerInfo::getPeerAddressAndPort)).containsExactly(address("127.0.0.2", 7000));
        CC4UpgradeNodesPersistence.awaitPendingCompletion();
        assertThat(Files.exists(nodes.resolve(CC4UpgradeNodesPersistence.markerName(HOST_6926)))).isTrue();
    }

    @Test
    public void theLoadsNeverFlushAndTheMarkerFollowsTheFlush() throws Exception
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        Path marker = nodes.resolve(CC4UpgradeNodesPersistence.markerName(HOST_6926));
        // the loads run while Nodes is initialised, when no flush can end: they must return without one
        DeferredSyncPersistence persistence = new DeferredSyncPersistence(() -> Files.exists(marker));
        try
        {
            assertThat(persistence.loadLocal().getHostId()).isEqualTo(HOST_6926);
            assertThat(persistence.loadPeers().map(PeerInfo::getPeerAddressAndPort)).containsExactly(address("127.0.0.2", 7000));

            // the flush waits for the loads to return: until then no marker, and a crash here means an idempotent re-import
            assertThat(Files.exists(marker)).isFalse();
            assertThat(CC4UpgradeNodesPersistence.importState()).isEqualTo(ImportState.NOT_IMPORTED);
        }
        finally
        {
            persistence.loadsReturned();
        }
        CC4UpgradeNodesPersistence.awaitPendingCompletion();
        assertThat(persistence.flushes).containsExactly("local+peers flushed before the certification");
        assertThat(Files.exists(marker)).isTrue();
        assertThat(CC4UpgradeNodesPersistence.importState()).isEqualTo(ImportState.DONE);
    }

    @Test
    public void aFailedFlushWritesNoMarkerAndFailsTheReload() throws Exception
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        CC4UpgradeNodesPersistence failing = new CC4UpgradeNodesPersistence()
        {
            @Override
            protected void flushImported(boolean local, boolean peers)
            {
                throw new IllegalStateException("flush refused by the test");
            }
        };
        assertThat(failing.loadLocal().getHostId()).isEqualTo(HOST_6926);
        assertThat(failing.loadPeers().map(PeerInfo::getPeerAddressAndPort)).containsExactly(address("127.0.0.2", 7000));

        // the reload of the start waits for the completion and fails with it
        assertThatThrownBy(() -> new CC4UpgradeNodesPersistence().loadLocal())
        .hasMessage("Failed to complete the node metadata import: flushing the system tables, then writing the import marker " +
                    nodes.resolve(CC4UpgradeNodesPersistence.markerName(HOST_6926)))
        .hasRootCauseMessage("flush refused by the test");
        assertThat(Files.exists(nodes.resolve(CC4UpgradeNodesPersistence.markerName(HOST_6926)))).isFalse();
        assertThat(CC4UpgradeNodesPersistence.importState()).isEqualTo(ImportState.NOT_IMPORTED);
        CC4UpgradeNodesPersistence.resetPendingCompletion();
    }

    @Test
    public void aFailedMarkerWriteFailsTheReload() throws Exception
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        // a directory where the temporary marker goes: opening it for writing fails whoever runs the test
        Files.createDirectory(nodes.resolve(".cc5-import-marker.tmp"));
        Path marker = nodes.resolve(CC4UpgradeNodesPersistence.markerName(HOST_6926));
        importBothWithoutWaiting();

        assertThatThrownBy(() -> new CC4UpgradeNodesPersistence().loadLocal())
        .hasMessage("Failed to complete the node metadata import: flushing the system tables, then writing the import marker " + marker)
        .hasCauseInstanceOf(RuntimeException.class)
        .cause().hasMessage("Failed to write the import marker " + marker);
        assertThat(Files.exists(marker)).isFalse();
        assertThat(CC4UpgradeNodesPersistence.importState()).isEqualTo(ImportState.NOT_IMPORTED);
        CC4UpgradeNodesPersistence.resetPendingCompletion();
    }

    @Test
    public void markerWithoutLocalFileNamesUnknown() throws Exception
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        Files.delete(nodes.resolve("local"));
        importBoth();
        Path marker = nodes.resolve(CC4UpgradeNodesPersistence.IMPORT_MARKER_PREFIX + "unknown");
        assertThat(Files.exists(marker)).isTrue();
        assertThat(new String(Files.readAllBytes(marker), StandardCharsets.UTF_8)).contains("local=absent", "peers=483:");
        assertThat(CC4UpgradeNodesPersistence.importState()).isEqualTo(ImportState.DONE);
    }

    @Test
    public void noneModeArchivesAsBefore() throws Exception
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_8_65, false);
        CC4UpgradeNodesPersistence persistence = new CC4UpgradeNodesPersistence();
        persistence.loadLocal();
        persistence.loadPeers().collect(Collectors.toList());
        CC4UpgradeNodesPersistence.awaitPendingCompletion();
        assertThat(Files.exists(nodes)).isFalse();
        assertThat(Files.isDirectory(tempDir.resolve("nodes.migrated"))).isTrue();
        assertThat(CC4UpgradeNodesPersistence.importState()).isEqualTo(ImportState.NOT_IMPORTED);
        try (Stream<Path> migrated = Files.list(tempDir.resolve("nodes.migrated")))
        {
            assertThat(migrated.map(p -> p.getFileName().toString())).containsExactlyInAnyOrder("local", "peers");
        }
    }

    @Test
    public void droppingTheFlagArchivesAnImportedDirectory() throws Exception
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        importBoth();
        CC4UpgradeNodesPersistence persistence = new CC4UpgradeNodesPersistence();
        persistence.saveLocal(persistence.loadLocal().setRack("rack-cc5"));

        // the flag is dropped: the import is not repeated, the directory moves to nodes.migrated with its marker
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
        CC4UpgradeNodesPersistence flagDropped = new CC4UpgradeNodesPersistence();
        assertThat(flagDropped.loadLocal().getRack()).isEqualTo("rack-cc5");
        assertThat(flagDropped.loadPeers().map(PeerInfo::getPeerAddressAndPort)).containsExactly(address("127.0.0.2", 7000));
        assertThat(Files.exists(tempDir.resolve("nodes"))).isFalse();
        Path migrated = tempDir.resolve("nodes.migrated");
        assertThat(Files.exists(migrated.resolve("local"))).isTrue();
        assertThat(Files.exists(migrated.resolve(CC4UpgradeNodesPersistence.markerName(HOST_6926)))).isTrue();
        assertThat(CC4NodesFileReader.hasCC4NodesDirectory()).isFalse();
    }

    // ---- helpers ----

    private static void importBothWithoutWaiting()
    {
        CC4UpgradeNodesPersistence persistence = new CC4UpgradeNodesPersistence();
        persistence.loadLocal();
        persistence.loadPeers().collect(Collectors.toList());
    }

    private static LocalInfo importBoth()
    {
        CC4UpgradeNodesPersistence persistence = new CC4UpgradeNodesPersistence();
        LocalInfo local = persistence.loadLocal();
        persistence.loadPeers().collect(Collectors.toList());
        CC4UpgradeNodesPersistence.awaitPendingCompletion();
        return local;
    }

    private void writeLocal(Map<String, Object> local) throws Exception
    {
        Path nodes = Files.createDirectories(tempDir.resolve("nodes"));
        writeMsgpack(nodes.resolve("local"), local);
    }

    private static void writeMsgpack(Path path, Object value) throws Exception
    {
        MessagePackFactory factory = new MessagePackFactory();
        factory.disable(JsonGenerator.Feature.AUTO_CLOSE_TARGET);
        ObjectMapper mapper = new ObjectMapper(factory); // checkstyle: permit this instantiation
        try (OutputStream out = Files.newOutputStream(path))
        {
            mapper.writeValue(out, value);
        }
    }
}
