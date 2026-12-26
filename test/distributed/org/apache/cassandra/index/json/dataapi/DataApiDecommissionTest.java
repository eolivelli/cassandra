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

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.TokenSupplier;

/**
 * One of four nodes leaves: the three others all receive rows. While they all index them each JSON index refuses only
 * the ranges it has received, which the two other replicas serve.
 */
public class DataApiDecommissionTest extends DataApiTopologyTester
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
        try (Cluster cluster = startCluster(4, 4, TokenSupplier.evenlyDistributedTokens(4, 8)))
        {
            test(cluster, type, 3, () -> cluster.get(4).nodetoolResult("decommission").asserts().success(),
                 all -> List.of(all.get(1), all.get(2), all.get(3)));
        }
    }
}
