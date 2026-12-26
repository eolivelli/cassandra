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

package org.apache.cassandra.index.json.read;

import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Sorted queries on a cluster of several nodes, which this release refuses.
 */
public class JsonSortedQueryTest extends TestBaseImpl
{
    private static final String INDEX = "docs_index";

    @Test
    public void testSeveralNodesAreRefused() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("storage_compatibility_mode", "NONE")
                                                                       .set("json_index", Map.of("allow_create", true)))
                                           .start(), 1))
        {
            String table = KEYSPACE + ".docs";
            cluster.schemaChange("CREATE TABLE " + table + " (k int PRIMARY KEY, doc text)");
            cluster.schemaChange("CREATE CUSTOM INDEX " + INDEX + " ON " + table + " (doc) USING 'JsonIndex' " +
                                 "WITH OPTIONS = {'sort_paths': 'n'}");
            assertRefused(cluster, table);
            // each node has every row, but not alone
            cluster.schemaChange("ALTER KEYSPACE " + KEYSPACE + " WITH replication = " +
                                 "{'class': 'SimpleStrategy', 'replication_factor': 2}");
            assertRefused(cluster, table);
        }
    }

    private static void assertRefused(Cluster cluster, String table)
    {
        String query = "SELECT k FROM " + table + " WHERE expr(" + INDEX + ", '{\"sort\": {\"n\": 1}}') LIMIT 5";
        for (int node = 1; node <= 2; node++)
        {
            ICoordinator coordinator = cluster.coordinator(node);
            for (ConsistencyLevel level : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.ALL })
                assertThatThrownBy(() -> coordinator.execute(query, level))
                    .hasMessageContaining("the only replica of all the rows of the keyspace " + KEYSPACE);
        }
    }
}
