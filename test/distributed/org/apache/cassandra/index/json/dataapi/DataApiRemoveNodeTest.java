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
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.service.StorageService;

/**
 * One of four nodes is down and is removed: the three others all receive rows from each other. While they index them
 * each JSON index refuses only the ranges it has received, which the two other replicas serve: no search fails.
 * <p>
 * Conditional writes may time out until the ring of every node shows that the node is gone, with either index. This was
 * observed, not traced: such a write needs the pending replica of the range, as only two of the others are left, and
 * that one may not know of its new range for the first seconds.
 * <p>
 * The SAI index is there to compare: its timeouts, also of searches, are only counted and logged. When the test of the
 * JSON index fails, they tell whether the index is the cause.
 */
public class DataApiRemoveNodeTest extends DataApiTopologyTester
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

    @Override
    boolean mayTimeOut(Outcome outcome)
    {
        return type == IndexType.SAI || outcome.isWrite() && outcome.isDuring("change");
    }

    private void test(IndexType type) throws Throwable
    {
        try (Cluster cluster = startCluster(4, 4, TokenSupplier.evenlyDistributedTokens(4, 8)))
        {
            IInvokableInstance removed = cluster.get(4);
            String host = removed.callOnInstance(() -> StorageService.instance.getLocalHostId().toString());
            test(cluster, type, 3,
                 () -> {
                     ClusterUtils.stopUnchecked(removed);
                     awaitSeen(cluster, 4, "Down");
                 },
                 () -> {
                     cluster.get(1).nodetoolResult("removenode", host).asserts().success();
                     Awaitility.await().atMost(1, TimeUnit.MINUTES)
                               .until(() -> cluster.stream().filter(node -> !node.isShutdown())
                                                   .allMatch(node -> !isInRing(node, removed)));
                 },
                 all -> List.of(all.get(1), all.get(2), all.get(3)));
        }
    }

    private static boolean isInRing(IInvokableInstance observer, IInvokableInstance node)
    {
        String address = node.config().broadcastAddress().getAddress().getHostAddress();
        return ClusterUtils.ring(observer).stream().anyMatch(entry -> entry.getAddress().equals(address));
    }
}
