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

import java.util.EnumMap;
import java.util.Map;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tools.ToolRunner;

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
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.42:7000");
        InetAddressAndPort dsePeer = InetAddressAndPort.getByName("127.0.0.43:7000");
        MessagingService.instance().versions.set(peer, MessagingService.current_version);
        MessagingService.instance().versions.set(dsePeer, MessagingService.VERSION_3014);
        try
        {
            ToolRunner.ToolResult tool = ToolRunner.invokeNodetool("compatstatus");
            tool.assertOnCleanExit();
            String out = tool.getStdout();
            assertThat(out).contains("Internode compatibility mode : " + DatabaseDescriptor.getInternodeCompatibilityMode().name());
            assertThat(out).contains("Storage compatibility mode   : " + DatabaseDescriptor.getStorageCompatibilityMode().name());
            assertThat(out).contains("127.0.0.42:7000").contains(String.valueOf(MessagingService.current_version));
            assertThat(out).contains("127.0.0.43:7000").contains("11  (DSE 6 dialect)");
            assertThat(out).contains("(1 speaking the pre-4.0 dialect)");
            assertThat(out).contains("DSE peers seen in gossip     : 0");
        }
        finally
        {
            MessagingService.instance().versions.reset(peer);
            MessagingService.instance().versions.reset(dsePeer);
        }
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
        try
        {
            ToolRunner.ToolResult tool = ToolRunner.invokeNodetool("compatstatus");
            tool.assertOnCleanExit();
            assertThat(tool.getStdout()).contains("DSE peers seen in gossip     : 1")
                                        .contains("127.0.0.44:7000")
                                        .contains("release 4.0.0.6865, NET_VERSION 1024, DSE 6.8.65");
        }
        finally
        {
            Gossiper.instance.endpointStateMap.remove(dsePeer);
            StorageService.instance.getTokenMetadata().removeEndpoint(dsePeer);
        }
    }
}
