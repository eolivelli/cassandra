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

package org.apache.cassandra.tools.nodetool;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.lang.reflect.UndeclaredThrowableException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import javax.management.AttributeNotFoundException;

import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

import org.apache.cassandra.auth.AllowAllAuthorizer;
import org.apache.cassandra.auth.CassandraAuthorizer;
import org.apache.cassandra.auth.IAuthorizer;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.EndpointMessagingVersions;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tools.NodeProbe;
import org.apache.cassandra.tools.ToolRunner;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class CompatStatusTest extends CQLTester
{
    @BeforeClass
    public static void setup() throws Exception
    {
        requireAuthentication();
        requireNetwork();
        startJMXServer();
    }

    @Test
    public void helpIsListed()
    {
        ToolRunner.ToolResult tool = ToolRunner.invokeNodetool("help", "compatstatus");
        tool.assertOnCleanExit();
        assertThat(tool.getStdout()).contains("compatstatus").contains("compatibility");
    }

    @Test
    public void printsModesAndPeerVersions() throws Exception
    {
        EndpointMessagingVersions versions = MessagingService.instance().versions;
        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.42:7000");
        InetAddressAndPort dsePeer = InetAddressAndPort.getByName("127.0.0.43:7000");
        boolean localKnown = versions.knows(local);
        // the local endpoint first, so that removing the peers afterwards recomputes minClusterVersion from it
        if (!localKnown)
            versions.set(local, MessagingService.current_version);
        versions.set(peer, MessagingService.current_version);
        versions.set(dsePeer, MessagingService.VERSION_3014);
        try
        {
            ToolRunner.ToolResult tool = ToolRunner.invokeNodetool("compatstatus");
            tool.assertOnCleanExit();
            String out = tool.getStdout();
            assertThat(out).contains("Internode compatibility mode : " + DatabaseDescriptor.getInternodeCompatibilityMode().name());
            assertThat(out).contains("Storage compatibility mode   : " + DatabaseDescriptor.getStorageCompatibilityMode().name());
            SSTableFormat<?, ?> format = DatabaseDescriptor.getSelectedSSTableFormat();
            assertThat(out).contains("SSTable format written       : " + format.name() + '-' + format.getLatestVersion().version);
            List<String> lines = Arrays.asList(out.split("\\R"));
            assertThat(lines).contains(String.format("  %-45s %d", "127.0.0.42:7000", MessagingService.current_version));
            assertThat(lines).contains(String.format("  %-45s %d  (pre-4.0 dialect)", "127.0.0.43:7000", MessagingService.VERSION_3014));
            assertThat(out).contains("(1 speaking the pre-4.0 dialect)");
            assertThat(out).contains("DSE peers                    : 0");
        }
        finally
        {
            versions.reset(dsePeer);
            versions.reset(peer);
            if (!localKnown)
                versions.reset(local);
        }
        assertThat(versions.minClusterVersion).isEqualTo(MessagingService.current_version);
    }

    @Test
    public void printsTheRefusalsByReason()
    {
        DseCompatRefusals.reset();
        try
        {
            ToolRunner.ToolResult none = ToolRunner.invokeNodetool("compatstatus");
            none.assertOnCleanExit();
            assertThat(none.getStdout()).contains("Requests refused (upgrade)   : 0");

            DseCompatRefusals.refused("verb PING_REQ to a DSE 6 peer");
            DseCompatRefusals.refused("verb PING_REQ to a DSE 6 peer");
            DseCompatRefusals.refused("read with an index hint");
            ToolRunner.ToolResult tool = ToolRunner.invokeNodetool("compatstatus");
            tool.assertOnCleanExit();
            List<String> lines = Arrays.asList(tool.getStdout().split("\\R"));
            assertThat(lines).contains("Requests refused (upgrade)   : 3");
            // the peer versions, then the DSE peers, then the refusals
            String out = tool.getStdout();
            assertThat(out.indexOf("Peers with a known version")).isNotNegative()
                                                                  .isLessThan(out.indexOf("DSE peers                    :"));
            assertThat(out.indexOf("DSE peers                    :")).isLessThan(out.indexOf("Requests refused (upgrade)"));
            assertThat(lines).contains(String.format("  %-45s %d", "read with an index hint", 1));
            assertThat(lines).contains(String.format("  %-45s %d", "verb PING_REQ to a DSE 6 peer", 2));
        }
        finally
        {
            DseCompatRefusals.reset();
        }
    }

    @Test
    public void dsePeersOfAServerWithoutTheAttributeAreUnknown()
    {
        NodeProbe probe = Mockito.mock(NodeProbe.class);
        Mockito.when(probe.getDsePeers()).thenThrow(new UndeclaredThrowableException(new AttributeNotFoundException("DsePeers")));
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (PrintStream out = new PrintStream(bytes, true, StandardCharsets.UTF_8))
        {
            CompatStatus.printDsePeers(probe, out);
        }
        assertThat(bytes.toString(StandardCharsets.UTF_8)).isEqualTo(String.format("DSE peers                    : unknown (this node does not report them)%n"));

        // any other failure is not hidden
        UndeclaredThrowableException other = new UndeclaredThrowableException(new IOException("connection lost"));
        Mockito.doThrow(other).when(probe).getDsePeers();
        assertThatThrownBy(() -> CompatStatus.printDsePeers(probe, new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8)))
        .isSameAs(other);
    }

    @Test
    public void refusalsOfAServerWithoutTheAttributeAreUnknown()
    {
        NodeProbe probe = Mockito.mock(NodeProbe.class);
        Mockito.when(probe.getDseCompatRefusals()).thenThrow(new UndeclaredThrowableException(new AttributeNotFoundException("DseCompatRefusals")));
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (PrintStream out = new PrintStream(bytes, true, StandardCharsets.UTF_8))
        {
            CompatStatus.printDseCompatRefusals(probe, out);
        }
        assertThat(bytes.toString(StandardCharsets.UTF_8)).isEqualTo(String.format("Requests refused (upgrade)   : unknown (this node does not report them)%n"));

        // any other failure is not hidden
        UndeclaredThrowableException other = new UndeclaredThrowableException(new IOException("connection lost"));
        Mockito.doThrow(other).when(probe).getDseCompatRefusals();
        assertThatThrownBy(() -> CompatStatus.printDseCompatRefusals(probe, new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8)))
        .isSameAs(other);
    }

    @Test
    public void dseLoneWriteGrantsOfAServerWithoutTheAttributeAreUnknown()
    {
        NodeProbe probe = Mockito.mock(NodeProbe.class);
        Mockito.when(probe.getDseLoneWriteGrantsSource()).thenThrow(new UndeclaredThrowableException(new AttributeNotFoundException("DseLoneWriteGrantsSource")));
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (PrintStream out = new PrintStream(bytes, true, StandardCharsets.UTF_8))
        {
            CompatStatus.printDseLoneWriteGrants(probe, out);
        }
        assertThat(bytes.toString(StandardCharsets.UTF_8)).isEqualTo(String.format("DSE UPDATE/TRUNCATE alone    : unknown (this node does not report them)%n"));

        // any other failure is not hidden
        UndeclaredThrowableException other = new UndeclaredThrowableException(new IOException("connection lost"));
        Mockito.doThrow(other).when(probe).getDseLoneWriteGrantsSource();
        assertThatThrownBy(() -> CompatStatus.printDseLoneWriteGrants(probe, new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8)))
        .isSameAs(other);
    }

    @Test
    public void listsTheDsePeersSeenInGossip() throws Exception
    {
        InetAddressAndPort dsePeer = InetAddressAndPort.getByName("127.0.0.44:7000");
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        states.put(ApplicationState.NET_VERSION, VersionedValue.unsafeMakeVersionedValue("1024", 1));
        states.put(ApplicationState.RELEASE_VERSION, VersionedValue.unsafeMakeVersionedValue("4.0.0.6865", 4));
        states.put(ApplicationState.X_11_PADDING, VersionedValue.unsafeMakeVersionedValue("{\"dse_version\":\"6.8.65\",\"workload\":\"Cassandra\"}", 808));
        // a ring member: gossip evicts an endpoint without tokens ("fat client") after a second of silence
        StorageService.instance.getTokenMetadata().updateNormalToken(DatabaseDescriptor.getPartitioner().getRandomToken(), dsePeer);
        Gossiper.instance.endpointStateMap.put(dsePeer, new EndpointState(new HeartBeatState(1, 1), states));
        InternodeCompatibilityMode modeBefore = DatabaseDescriptor.getInternodeCompatibilityMode();
        // the DSE peers are listed in DSE 6 compatibility mode only
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        try
        {
            ToolRunner.ToolResult tool = ToolRunner.invokeNodetool("compatstatus");
            tool.assertOnCleanExit();
            List<String> lines = Arrays.asList(tool.getStdout().split("\\R"));
            assertThat(lines).contains("DSE peers                    : 1")
                             .contains(String.format("  %-45s %s", "127.0.0.44:7000",
                                                     "release 4.0.0.6865, NET_VERSION 1024, DSE 6.8.65, gossip ordinals: this software's (not identified as DSE yet)"));
        }
        finally
        {
            DatabaseDescriptor.setInternodeCompatibilityMode(modeBefore);
            Gossiper.instance.endpointStateMap.remove(dsePeer);
            StorageService.instance.getTokenMetadata().removeEndpoint(dsePeer);
        }
    }

    @Test
    public void printsDseLoneWriteGrants() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String resource = "data/" + KEYSPACE + '/' + table;
        // what DSE leaves for a role granted UPDATE alone, and for one granted MODIFY (the pair, read as MODIFY: not listed)
        execute(String.format("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('compat_lone', '%s', {'SELECT', 'UPDATE'})", resource));
        execute(String.format("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('compat_pair', '%s', {'UPDATE', 'TRUNCATE'})", resource));
        String source = "(the rows read since startup; no startup scan with internode_compatibility_mode NONE)";
        CassandraAuthorizer.resetLoneDseWriteGrants();
        ToolRunner.ToolResult tool = ToolRunner.invokeNodetool("compatstatus");
        tool.assertOnCleanExit();
        assertThat(tool.getStdout().split("\\R")).contains("DSE UPDATE/TRUNCATE alone    : 0 dropped, as last read on this node " + source);

        // the cache warm-up reads every row; without the mode there is no startup scan
        ((CassandraAuthorizer) DatabaseDescriptor.getAuthorizer()).bulkLoader().get();
        tool = ToolRunner.invokeNodetool("compatstatus");
        tool.assertOnCleanExit();
        List<String> lines = Arrays.asList(tool.getStdout().split("\\R"));
        assertThat(lines).containsSequence("DSE UPDATE/TRUNCATE alone    : 1 dropped, as last read on this node " + source,
                                           "  role 'compat_lone' on " + resource + ": UPDATE");
        // after the peer versions and the DSE peers, before the refusals
        String out = tool.getStdout();
        assertThat(out.indexOf("Peers with a known version")).isNotNegative()
                                                              .isLessThan(out.indexOf("DSE peers                    :"));
        assertThat(out.indexOf("DSE peers                    :")).isLessThan(out.indexOf("DSE UPDATE/TRUNCATE alone    :"));
        assertThat(out.indexOf("DSE UPDATE/TRUNCATE alone    :")).isLessThan(out.indexOf("Requests refused (upgrade)"));
        CassandraAuthorizer.resetLoneDseWriteGrants();

        IAuthorizer authorizer = DatabaseDescriptor.getAuthorizer();
        DatabaseDescriptor.setAuthorizer(new AllowAllAuthorizer());
        try
        {
            tool = ToolRunner.invokeNodetool("compatstatus");
            tool.assertOnCleanExit();
            assertThat(tool.getStdout()).contains("DSE UPDATE/TRUNCATE alone    : not tracked (the authorizer is not CassandraAuthorizer)");
        }
        finally
        {
            DatabaseDescriptor.setAuthorizer(authorizer);
        }
    }
}
