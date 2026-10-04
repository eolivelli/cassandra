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

import org.apache.cassandra.auth.AllowAllAuthorizer;
import org.apache.cassandra.auth.CassandraAuthorizer;
import org.apache.cassandra.auth.IAuthorizer;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.EndpointMessagingVersions;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.tools.ToolRunner;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;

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
        // after the peer versions, before the refusals
        String out = tool.getStdout();
        assertThat(out.indexOf("Peers with a known version")).isNotNegative()
                                                              .isLessThan(out.indexOf("DSE UPDATE/TRUNCATE alone    :"));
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
