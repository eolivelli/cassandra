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

package org.apache.cassandra.distributed.test.dsecompat;

import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

import org.junit.Ignore;
import org.junit.Test;

import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.INTERNODE_COMPATIBILITY_MODE_ALLOW_DDL;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Gossip between nodes of this software in {@code DSE_6} mode: they publish the {@code NET_VERSION} DSE can
 * parse (12) and still negotiate their real messaging version with each other, through a restart and a
 * schema change. Gossip with a node speaking the DSE dialect is covered by {@code DseGossipTest} and the lab.
 */
public class Dse6GossipTest extends DseDialectTestBase
{
    private static final String PUBLISHED_NET_VERSION = "12";

    @Test
    public void dse6NodesGossipTheDseVersionAndNegotiateTheirOwn() throws Throwable
    {
        // the DSE_6 mode sets the trie sstable version as a system property the in-JVM instances share: restored at the end
        // a subnet of its own: in-JVM clusters of other suites on 127.0.0.x must not reach these nodes
        try (WithProperties trieVersion = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION);
             Cluster cluster = formerDseNodes(Cluster.build(3)
                                                     .withSubnet(8)
                                                     .withConfig(config -> formerDseNode(config.with(GOSSIP).with(NETWORK).with(NATIVE_PROTOCOL)))))
        {
            // the schema is frozen in DSE_6 mode (stage 9): the property lifts the freeze for the schema changes of the test
            try (WithProperties ddl = new WithProperties().set(INTERNODE_COMPATIBILITY_MODE_ALLOW_DDL, true))
            {
                cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".t (k int PRIMARY KEY, v text)");
            }
            for (int node = 1; node <= 3; node++)
            {
                assertGossipsPublishedNetVersion(cluster, node);
                awaitPeersAtCurrentVersion(cluster, node);
            }

            // a restarted node gossips 12 again to peers that had negotiated the current version with it, and
            // the peers negotiate it again
            cluster.get(3).shutdown().get();
            cluster.get(3).startup();
            awaitNewGeneration(cluster, 3);
            for (int node = 1; node <= 3; node++)
            {
                assertGossipsPublishedNetVersion(cluster, node);
                awaitPeersAtCurrentVersion(cluster, node);
            }
            ClusterUtils.awaitGossipSchemaMatch(cluster);
            try (WithProperties ddl = new WithProperties().set(INTERNODE_COMPATIBILITY_MODE_ALLOW_DDL, true))
            {
                cluster.schemaChange("ALTER TABLE " + KEYSPACE + ".t ADD w int");
            }
            ClusterUtils.awaitGossipSchemaMatch(cluster);
            cluster.coordinator(3).execute("INSERT INTO " + KEYSPACE + ".t (k, v, w) VALUES (1, 'one', 1)", ConsistencyLevel.ALL);
            assertThat(cluster.coordinator(1).execute("SELECT v, w FROM " + KEYSPACE + ".t WHERE k = 1", ConsistencyLevel.ALL))
            .isEqualTo(new Object[][]{ { "one", 1 } });

            // peers of this software are not DSE peers, whatever they gossip
            for (int node = 1; node <= 3; node++)
                assertThat(compatStatus(cluster, node)).contains("DSE peers                    : 0");
        }
    }

    /** The settings of the {@code DSE_6} mode without the mode itself: the storage a DSE 6 node can read. */
    private static void formerDseNode(IInstanceConfig config)
    {
        configureDse6(config);
        config.set("internode_compatibility_mode", InternodeCompatibilityMode.NONE.name());
    }

    /**
     * As on a real upgrade, the nodes enter the mode on a restart, on data they wrote before: the operational guards of the
     * mode (stage 9) refuse a node that has not completed its bootstrap. The nodes of {@code builder}, configured with
     * {@link #formerDseNode}, first start without the mode, with the trie sstable version DSE reads, and the test keyspace
     * is created; then each node restarts in {@code DSE_6} mode.
     */
    private static Cluster formerDseNodes(Cluster.Builder builder) throws Throwable
    {
        Cluster cluster = builder.createWithoutStarting();
        try
        {
            try (WithProperties bb = new WithProperties().set(TRIE_INDEX_FORMAT_VERSION, InternodeCompatibilityMode.DSE_6_TRIE_INDEX_FORMAT_VERSION))
            {
                cluster.startup();
                init(cluster);
            }
            for (IInvokableInstance instance : cluster)
            {
                instance.shutdown().get();
                configureDse6(instance.config());
                instance.startup();
            }
            return cluster;
        }
        catch (Throwable t)
        {
            cluster.close();
            throw t;
        }
    }

    /** Every node of the cluster is seen by {@code node} with {@code NET_VERSION} 12 in gossip. */
    private static void assertGossipsPublishedNetVersion(Cluster cluster, int node)
    {
        String gossip = cluster.get(node).nodetoolResult("gossipinfo").getStdout();
        for (int peer = 1; peer <= cluster.size(); peer++)
        {
            String address = cluster.get(peer).broadcastAddress().getAddress().getHostAddress();
            int start = gossip.indexOf('/' + address);
            assertThat(start).as("state of " + address + " in gossipinfo of node " + node + ":\n" + gossip).isNotNegative();
            int end = gossip.indexOf("\n/", start + 1);
            String state = gossip.substring(start, end < 0 ? gossip.length() : end);
            assertThat(state).as("NET_VERSION gossiped by " + address).containsPattern("NET_VERSION:\\d+:" + PUBLISHED_NET_VERSION + "\\b");
        }
    }

    /** Waits until every node has the state of {@code restarted} of its current generation, that is after its restart. */
    private static void awaitNewGeneration(Cluster cluster, int restarted)
    {
        int generation = cluster.get(restarted).callOnInstance(() -> Gossiper.instance.getCurrentGenerationNumber(FBUtilities.getBroadcastAddressAndPort()));
        String address = cluster.get(restarted).broadcastAddress().getAddress().getHostAddress();
        await().atMost(1, TimeUnit.MINUTES).pollInterval(1, TimeUnit.SECONDS).untilAsserted(() -> {
            for (int node = 1; node <= cluster.size(); node++)
            {
                String gossip = cluster.get(node).nodetoolResult("gossipinfo").getStdout();
                int start = gossip.indexOf('/' + address);
                assertThat(start).as("state of " + address + " in gossipinfo of node " + node).isNotNegative();
                int end = gossip.indexOf("\n/", start + 1);
                String state = gossip.substring(start, end < 0 ? gossip.length() : end);
                assertThat(state).as("generation of " + address + " seen by node " + node).contains("generation:" + generation + '\n');
            }
        });
    }

    /** The messaging version {@code node} records for each peer converges to the current one once they have talked. */
    private static void awaitPeersAtCurrentVersion(Cluster cluster, int node)
    {
        int current = cluster.get(node).callOnInstance(() -> MessagingService.current_version);
        await().atMost(1, TimeUnit.MINUTES).pollInterval(1, TimeUnit.SECONDS).untilAsserted(() -> {
            String status = compatStatus(cluster, node);
            assertThat(status).contains("(0 speaking the pre-4.0 dialect)");
            for (int peer = 1; peer <= cluster.size(); peer++)
            {
                if (peer == node)
                    continue;
                IInvokableInstance instance = cluster.get(peer);
                String address = instance.callOnInstance(() -> FBUtilities.getBroadcastAddressAndPort().getHostAddressAndPort());
                assertThat(status).containsPattern(Pattern.quote(address) + "\\s+" + current + "\\b");
            }
        });
    }

    /**
     * The plan's "HCD 1.2 node at version 11 joins the DSE_6 nodes". HCD 1.2 started at version 11 exchanges its own 4.0
     * application-state ordinals without translation; the upgraded nodes never identify it as a DSE node (its first
     * handshake message is a plain one at 11, its answer to theirs is 11 and it gossips NET_VERSION 11), so they exchange
     * this software's ordinals with it too (unit test {@code DsePeerGossipTest}).
     * <p>
     * It still cannot run: the cluster starts as three HCD 1.2 nodes at version 11, which gossip needs to connect over
     * real sockets, and HCD 1.2 forced to version 11 refuses an inbound pre-4.0 connection from a peer requesting 11 (its
     * inbound handshake asserts "cndb-6.8 peer with bad requestMessagingVersion: 11 == 10": with its messaging version
     * overridden it accepts only its minimum, 10), so the first node's shadow round fails with "Unable to gossip with any
     * peers". The other tests of the harness run without the network, with the in-JVM message delivery. Gossip with a
     * real DSE node is covered by the unit tests against the captured DSE states and by the lab (milestone M1).
     */
    @Test
    @Ignore("HCD 1.2 at version 11 refuses inbound pre-4.0 connections requesting 11, so an HCD 1.2 cluster with gossip never forms (see javadoc)")
    public void hcd12PeerAtTheDialectJoinsDse6Nodes() throws Throwable
    {
        dse6TestCase(3, config -> config.with(GOSSIP).with(NETWORK))
        // a subnet of its own: in-JVM clusters of other suites on 127.0.0.x must not reach these nodes
        .withBuilder(builder -> builder.withSubnet(9))
        .nodesToUpgrade(1, 2)
        .setup(cluster -> cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".t (k int PRIMARY KEY, v text)"))
        .runAfterClusterUpgrade(cluster -> {
            // the two upgraded nodes see each other at the current version and the HCD 1.2 node at the dialect
            for (int node = 1; node <= 2; node++)
            {
                String status = compatStatus(cluster, node);
                assertThat(status).contains("Peers with a known version   : 2 (1 speaking the pre-4.0 dialect)");
                assertThat(status).contains("DSE peers                    : 0"); // HCD 1.2 gossips 11, not a DSE version
            }
            // the HCD 1.2 node sees the upgraded nodes at 12, the version DSE parses, and still UN
            String gossip = cluster.get(3).nodetoolResult("gossipinfo").getStdout();
            assertThat(gossip).containsPattern("NET_VERSION:\\d+:" + PUBLISHED_NET_VERSION + "\\b");
            assertThat(cluster.get(3).nodetoolResult("status").getStdout()).doesNotContain("DN");
            // the peers table of an upgraded node keeps the 4.0-line release version of the HCD 1.2 node
            Object[][] rows = cluster.get(1).executeInternal("SELECT release_version FROM system.peers_v2 WHERE peer = ? AND peer_port = ?",
                                                             cluster.get(3).broadcastAddress().getAddress(), cluster.get(3).broadcastAddress().getPort());
            assertThat(rows).hasNumberOfRows(1);
            assertThat((String) rows[0][0]).startsWith("4.0.");
            cluster.coordinator(1).execute("INSERT INTO " + KEYSPACE + ".t (k, v) VALUES (1, 'one')", ConsistencyLevel.ALL);
            assertThat(cluster.get(3).executeInternal("SELECT v FROM " + KEYSPACE + ".t WHERE k = 1")[0][0]).isEqualTo("one");
        })
        .run();
    }
}
