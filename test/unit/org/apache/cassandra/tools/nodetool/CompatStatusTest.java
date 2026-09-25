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

import java.util.Arrays;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.EndpointMessagingVersions;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.Dse6AccessControlCheck;
import org.apache.cassandra.service.DsePeersRecord;
import org.apache.cassandra.tools.ToolRunner;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;

public class CompatStatusTest extends CQLTester
{
    @BeforeClass
    public static void setup() throws Exception
    {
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
            // NONE: nothing is on record and nothing was refused
            assertThat(out).contains("DSE 6 peers on record        : 0\n");
            assertThat(out).contains("DSE access controls ignored  : 0\n");
            assertThat(out).contains("Requests refused (upgrade)   : 0\n");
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
            assertThat(lines).contains(String.format("  %-45s %d", "read with an index hint", 1));
            assertThat(lines).contains(String.format("  %-45s %d", "verb PING_REQ to a DSE 6 peer", 2));
        }
        finally
        {
            DseCompatRefusals.reset();
        }
    }

    @Test
    public void printsTheRecordAndTheRefusalsInDse6Mode() throws Exception
    {
        InetAddressAndPort dsePeer = InetAddressAndPort.getByName("127.0.0.44:7000");
        InternodeCompatibilityMode modeBefore = DatabaseDescriptor.getInternodeCompatibilityMode();
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        try
        {
            // before any check of the DSE access controls: unknown, not 0
            Dse6AccessControlCheck.resetLastCheck();
            assertThat(ToolRunner.invokeNodetool("compatstatus").getStdout()).contains("DSE access controls ignored  : unknown (not checked yet)\n");

            // DSE's own gossip value, as stored before the handshake records the dialect
            MessagingService.instance().versions.set(dsePeer, 1536);
            DsePeersRecord.awaitPersisted();
            DseCompatRefusals.refused("repair");
            DseCompatRefusals.refused("repair");
            DseCompatRefusals.refused("schema change");
            ToolRunner.ToolResult tool = ToolRunner.invokeNodetool("compatstatus");
            tool.assertOnCleanExit();
            String out = tool.getStdout();
            assertThat(out).contains("Internode compatibility mode : DSE_6");
            assertThat(Arrays.asList(out.split("\\R"))).contains(String.format("  %-45s %d  (pre-4.0 dialect)", "127.0.0.44:7000", 1536));
            assertThat(out).contains("(1 speaking the pre-4.0 dialect)");
            assertThat(out).contains("DSE 6 peers on record        : 1 [127.0.0.44:7000]");
            assertThat(out).contains("Requests refused (upgrade)   : 3");
            assertThat(out).containsPattern("repair +2");
            assertThat(out).containsPattern("schema change +1");

            // a check that found a DSE control: the count, how it was found, one line per control
            execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('analyst', 'rows/top_secret/data/ks1/table1', {'SELECT'})");
            try
            {
                Dse6AccessControlCheck.recheck();
                String found = ToolRunner.invokeNodetool("compatstatus").getStdout();
                assertThat(found).contains("DSE access controls ignored  : 1 (found by ");
                assertThat(found).contains("\n  row-level grant role 'analyst' on rows/top_secret/data/ks1/table1: [SELECT]\n");
            }
            finally
            {
                execute("DELETE FROM system_auth.role_permissions WHERE role = 'analyst'");
            }
        }
        finally
        {
            MessagingService.instance().versions.reset(dsePeer);
            DseCompatRefusals.reset();
            DatabaseDescriptor.setInternodeCompatibilityMode(modeBefore);
            DsePeersRecord.clear();
            Dse6AccessControlCheck.resetLastCheck();
        }
    }
}
