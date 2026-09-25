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

package org.apache.cassandra.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.EndpointMessagingVersions;
import org.apache.cassandra.net.MessagingService;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The record of DSE 6 peers: maintained from the messaging versions the node records (the dialect from a
 * handshake, DSE's own gossip values), loaded from the previous run at startup, persisted for the startup checks,
 * and untouched with {@code internode_compatibility_mode: NONE}.
 */
public class DsePeersRecordTest
{
    private static InetAddressAndPort dsePeer;
    private static InetAddressAndPort otherDsePeer;
    private static InetAddressAndPort upgradedPeer;
    private InternodeCompatibilityMode modeBefore;

    @BeforeClass
    public static void init() throws Exception
    {
        DatabaseDescriptor.daemonInitialization();
        dsePeer = InetAddressAndPort.getByName("127.0.0.44:7000");
        otherDsePeer = InetAddressAndPort.getByName("127.0.0.45:7000");
        upgradedPeer = InetAddressAndPort.getByName("127.0.0.46:7000");
    }

    @Before
    public void setUp() throws IOException
    {
        modeBefore = DatabaseDescriptor.getInternodeCompatibilityMode();
        DsePeersRecord.clear();
    }

    @After
    public void tearDown() throws IOException
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        for (InetAddressAndPort peer : new InetAddressAndPort[]{ dsePeer, otherDsePeer, upgradedPeer })
            MessagingService.instance().versions.reset(peer);
        DatabaseDescriptor.setInternodeCompatibilityMode(modeBefore);
        DsePeersRecord.clear();
    }

    private static void set(InetAddressAndPort peer, int version) throws Exception
    {
        MessagingService.instance().versions.set(peer, version);
        DsePeersRecord.awaitPersisted();
    }

    private static void reset(InetAddressAndPort peer) throws Exception
    {
        MessagingService.instance().versions.reset(peer);
        DsePeersRecord.awaitPersisted();
    }

    @Test
    public void pre40VersionsAreRecordedAndPersistedInDse6Mode() throws Exception
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        set(dsePeer, MessagingService.VERSION_3014);
        set(upgradedPeer, MessagingService.current_version);

        assertThat(DsePeersRecord.peers()).containsExactly(dsePeer);
        assertThat(DsePeersRecord.path()).exists();
        assertThat(DsePeersRecord.persistedPeers()).containsExactly("127.0.0.44:7000");
        String content = Files.readString(DsePeersRecord.path(), StandardCharsets.UTF_8);
        assertThat(content).startsWith("# peers known to speak the pre-4.0 dialect").endsWith("127.0.0.44:7000\n");

        set(otherDsePeer, MessagingService.VERSION_30);
        assertThat(DsePeersRecord.persistedPeers()).containsExactly("127.0.0.44:7000", "127.0.0.45:7000");
    }

    @Test
    public void dseGossipValuesAreRecordedAsDsePeers() throws Exception
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        // NET_VERSION as DSE 6.8 and 6.9.7+ gossip it (relative version << 8, A04), as stored raw before stage 8 maps it
        set(dsePeer, 1024);
        set(otherDsePeer, 1536);
        assertThat(DsePeersRecord.peers()).containsExactly(dsePeer, otherDsePeer);
        assertThat(DsePeersRecord.persistedPeers()).containsExactly("127.0.0.44:7000", "127.0.0.45:7000");
        // the handshake then records the dialect: still the same peer, nothing changes
        set(dsePeer, MessagingService.VERSION_3014);
        assertThat(DsePeersRecord.peers()).containsExactly(dsePeer, otherDsePeer);
    }

    @Test
    public void copiesOfTheVersionMapDoNotTouchTheRecord() throws Exception
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        set(dsePeer, MessagingService.VERSION_3014);
        // an outbound connection works from a copy taken while the peer was still at the dialect
        EndpointMessagingVersions copy = MessagingService.instance().versions.copy();
        // the peer is upgraded: the node's own map sees it at 4.0 or later and it leaves the record
        set(dsePeer, MessagingService.current_version);
        assertThat(DsePeersRecord.peers()).isEmpty();
        // the stale copy records the dialect again (a reconnect from the old value): the record is not affected
        copy.set(dsePeer, MessagingService.VERSION_3014);
        copy.reset(otherDsePeer);
        DsePeersRecord.awaitPersisted();
        assertThat(DsePeersRecord.peers()).isEmpty();
        assertThat(DsePeersRecord.path()).doesNotExist();
        // nor does a map that is not the node's own
        new EndpointMessagingVersions().set(otherDsePeer, MessagingService.VERSION_3014);
        assertThat(DsePeersRecord.peers()).isEmpty();
    }

    @Test
    public void aPeerLeavesTheRecordWhenSeenAt40OrForgotten() throws Exception
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        set(dsePeer, MessagingService.VERSION_3014);
        set(otherDsePeer, MessagingService.VERSION_3014);
        assertThat(DsePeersRecord.persistedPeers()).hasSize(2);

        // the peer was upgraded: it now handshakes at 4.0 or later
        set(dsePeer, MessagingService.VERSION_40);
        assertThat(DsePeersRecord.peers()).containsExactly(otherDsePeer);
        assertThat(DsePeersRecord.persistedPeers()).containsExactly("127.0.0.45:7000");

        // the peer left the ring: its version is forgotten, and the empty record is deleted
        reset(otherDsePeer);
        assertThat(DsePeersRecord.peers()).isEmpty();
        assertThat(DsePeersRecord.path()).doesNotExist();
        assertThat(DsePeersRecord.persistedPeers()).isEmpty();
    }

    @Test
    public void thePersistedRecordIsLoadedAtStartupAndOnlyLeftWhenSeenAgain() throws Exception
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        Files.createDirectories(DsePeersRecord.path().getParent());
        Files.write(DsePeersRecord.path(), "# from the previous run\n127.0.0.44:7000\n127.0.0.45:7000\n127.0.0.99:not-a-port\n".getBytes(StandardCharsets.UTF_8));
        DsePeersRecord.loadAtStartup();
        assertThat(DsePeersRecord.peers()).containsExactly(dsePeer, otherDsePeer);

        // a DSE peer that stays down during this run (127.0.0.45) is not forgotten when another peer is recorded,
        // and a line that does not parse is kept in the file
        set(upgradedPeer, MessagingService.current_version);
        set(dsePeer, MessagingService.VERSION_3014);
        assertThat(DsePeersRecord.peers()).containsExactly(dsePeer, otherDsePeer);
        assertThat(DsePeersRecord.persistedPeers()).containsExactly("127.0.0.44:7000", "127.0.0.45:7000", "127.0.0.99:not-a-port");

        // a peer upgraded while this node was down leaves the record when it is seen at 4.0 or later
        set(dsePeer, MessagingService.VERSION_40);
        assertThat(DsePeersRecord.peers()).containsExactly(otherDsePeer);
        assertThat(DsePeersRecord.persistedPeers()).containsExactly("127.0.0.45:7000", "127.0.0.99:not-a-port");

        // loaded once per process
        Files.write(DsePeersRecord.path(), "127.0.0.46:7000\n".getBytes(StandardCharsets.UTF_8));
        DsePeersRecord.loadAtStartup();
        assertThat(DsePeersRecord.peers()).containsExactly(otherDsePeer);
    }

    @Test
    public void persistedFileIgnoresCommentsAndBlankLines() throws IOException
    {
        Files.createDirectories(DsePeersRecord.path().getParent());
        Files.write(DsePeersRecord.path(), "# a comment\n\n 127.0.0.45:7000 \n127.0.0.44:7000\n".getBytes(StandardCharsets.UTF_8));
        assertThat(DsePeersRecord.persistedPeers()).containsExactly("127.0.0.44:7000", "127.0.0.45:7000");
    }

    @Test
    public void nothingIsRecordedOrLoadedInNoneMode() throws Exception
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
        Files.createDirectories(DsePeersRecord.path().getParent());
        Files.write(DsePeersRecord.path(), "127.0.0.45:7000\n".getBytes(StandardCharsets.UTF_8));
        DsePeersRecord.loadAtStartup();
        assertThat(DsePeersRecord.peers()).isEmpty();
        Files.delete(DsePeersRecord.path());

        set(dsePeer, MessagingService.VERSION_3014);
        set(otherDsePeer, 1536);
        assertThat(DsePeersRecord.peers()).isEmpty();
        assertThat(DsePeersRecord.path()).doesNotExist();
        assertThat(DsePeersRecord.persistedPeers()).isEmpty();
        reset(dsePeer);
        assertThat(DsePeersRecord.path()).doesNotExist();
    }
}
