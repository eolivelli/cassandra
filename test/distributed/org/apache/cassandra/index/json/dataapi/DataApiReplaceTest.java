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

package org.apache.cassandra.index.json.dataapi;

import java.util.List;

import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * One of three nodes is down and another one replaces it, which receives all its rows. The new node refuses every
 * search of its JSON index until it has indexed them, and the two other replicas serve all the ranges meanwhile.
 */
public class DataApiReplaceTest extends DataApiTopologyTester
{
    @Test
    public void testJsonIndex() throws Throwable
    {
        test(IndexType.JSON);
    }

    @Test
    public void testStorageAttachedIndex() throws Throwable
    {
        test(IndexType.SAI);
    }

    private void test(IndexType type) throws Throwable
    {
        TokenSupplier tokens = TokenSupplier.evenlyDistributedTokens(3, 8);
        // the nodes gossip the address that a node replaces without its port, and take their own: all need the same
        // one, which is free on addresses that no other test uses
        try (Cluster cluster = startWithPorts(3, 4, node -> tokens.tokens(node == 4 ? 3 : node),
                                              builder -> builder.withSubnet(42)))
        {
            IInvokableInstance replaced = cluster.get(3);
            test(cluster, type, 2,
                 () -> {
                     ClusterUtils.stopUnchecked(replaced);
                     awaitSeen(cluster, 3, "Down");
                 },
                 () -> {
                     // it serves reads some seconds before its start returns: it still indexes its rows then
                     IInvokableInstance added = ClusterUtils.addInstance(cluster, replaced.config(), config ->
                         config.set("auto_bootstrap", true).set("compaction_throughput", "32KiB/s"));
                     String address = replaced.config().broadcastAddress().getAddress().getHostAddress();
                     ClusterUtils.start(added, properties -> {
                         properties.set(CassandraRelevantProperties.REPLACE_ADDRESS_FIRST_BOOT, address);
                         // the new node waits as long for gossip about the other one
                         properties.set(CassandraRelevantProperties.BROADCAST_INTERVAL_MS, 30000);
                     });
                     if (type != IndexType.JSON)
                         return;
                     // not only the ranges received
                     assertThat(indexStatus(added)).isEqualTo("FULL_REBUILD_STARTED");
                     assertThat(answers(added)).isFalse();
                 },
                 all -> List.of(all.get(4)));
        }
    }
}
