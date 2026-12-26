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
import org.apache.cassandra.distributed.shared.ClusterUtils;

/**
 * A fourth node joins: its index refuses until it is built, and the replicas that were there serve.
 */
public class DataApiBootstrapTest extends DataApiTopologyTester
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
        try (Cluster cluster = startCluster(3, 4, TokenSupplier.evenlyDistributedTokens(4, 8)))
        {
            test(cluster, type, 3,
                 () -> ClusterUtils.addInstance(cluster, "datacenter0", "rack0", config -> {
                     config.set("auto_bootstrap", true);
                     // it receives three quarters of the table
                     config.set("compaction_throughput", "512KiB/s");
                 }).startup(),
                 all -> List.of(all.get(4)),
                 false, false);
        }
    }
}
