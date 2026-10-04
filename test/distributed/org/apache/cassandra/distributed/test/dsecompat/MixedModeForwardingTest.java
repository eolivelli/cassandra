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

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Writes forwarded across datacenters between HCD 1.2 nodes at messaging version 11 and nodes of this software in
 * {@code DSE_6} mode. Two datacenters of two nodes, one of each version in each (nodes 1 and 3 upgraded), and a keyspace
 * with two replicas in each datacenter: a write coordinated in one datacenter reaches the other through one of its nodes,
 * which the mutation names with the {@code FWD_TO} param; that node forwards it to its neighbour with the {@code FWD_FRM}
 * param, and the neighbour answers the coordinator directly. With writes at ALL coordinated by every node, the forwarder
 * and its neighbour are of either version in turn: both params are then written and read by both versions.
 */
public class MixedModeForwardingTest extends DseDialectTestBase
{
    private static final String TABLE = "ks_dc.kv";
    /** Per coordinator: with a random forwarder, the chance that one of the two is never chosen is 2^-(KEYS-1). */
    private static final int KEYS = 30;

    @Test
    public void forwardingAcrossDatacentersInBothDirections() throws Throwable
    {
        // the routes (sender->receiver) of the mutations of the writes of each coordinator
        Map<Integer, Set<String>> routes = new ConcurrentHashMap<>();
        AtomicInteger currentCoordinator = new AtomicInteger();
        dse6TestCase(4)
        .withBuilder(builder -> builder.withRacks(2, 1, 2))
        .nodesToUpgrade(1, 3)
        .setup(cluster -> {
            cluster.schemaChange("CREATE KEYSPACE ks_dc WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 2, 'datacenter2': 2}");
            cluster.schemaChange("CREATE TABLE " + TABLE + " (k int PRIMARY KEY, v int)");
        })
        .runAfterClusterUpgrade(cluster -> {
            assertPeersAtDialect(cluster, 1, 2);
            assertPeersAtDialect(cluster, 3, 2);
            // record the route of every mutation as it is sent, dropping none (on receipt the in-JVM message names the
            // coordinator as its sender, a forwarded one included)
            IMessageFilters.Filter recorder = cluster.filters().outbound()
                                                     .verbs(Verb.MUTATION_REQ.id)
                                                     .messagesMatching((from, to, message) -> {
                                                         routes.computeIfAbsent(currentCoordinator.get(), c -> ConcurrentHashMap.newKeySet()).add(from + "->" + to);
                                                         return false;
                                                     })
                                                     .drop();
            try
            {
                for (int coordinator = 1; coordinator <= 4; coordinator++)
                {
                    currentCoordinator.set(coordinator);
                    // at ALL the write returns once every replica acknowledged it, so its mutations have all been sent
                    writeAtAll(cluster, coordinator);
                }
            }
            finally
            {
                recorder.off();
            }

            // datacenter 1 is nodes 1 (upgraded) and 2, datacenter 2 nodes 3 (upgraded) and 4. A coordinator names either node
            // of the other datacenter as the forwarder (FWD_TO), which forwards to its neighbour (FWD_FRM): for a coordinator
            // in datacenter 1 the mutations inside datacenter 2 are all forwarded ones, and the other way round
            assertThat(routes.get(1)).as("upgraded coordinator 1: FWD_TO to both versions, FWD_FRM both ways in datacenter 2")
                                     .contains("1->3", "1->4", "3->4", "4->3");
            assertThat(routes.get(2)).as("HCD 1.2 coordinator 2: FWD_TO to both versions").contains("2->3", "2->4");
            assertThat(routes.get(3)).as("upgraded coordinator 3: FWD_TO to both versions, FWD_FRM both ways in datacenter 1")
                                     .contains("3->1", "3->2", "1->2", "2->1");
            assertThat(routes.get(4)).as("HCD 1.2 coordinator 4: FWD_TO to both versions").contains("4->1", "4->2");
        })
        .run();
    }

    private static void writeAtAll(UpgradeableCluster cluster, int coordinator)
    {
        int base = coordinator * 1000;
        for (int k = base; k < base + KEYS; k++)
            cluster.coordinator(coordinator).execute("INSERT INTO " + TABLE + " (k, v) VALUES (?, ?)", ALL, k, coordinator);
        // at ALL every replica acknowledged, forwarded ones included; the rows are on every node
        for (int node = 1; node <= cluster.size(); node++)
            assertRows(cluster.get(node).executeInternal("SELECT count(*) FROM " + TABLE + " WHERE k >= ? AND k < ? ALLOW FILTERING", base, base + KEYS),
                       row((long) KEYS));
    }
}
