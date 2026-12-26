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
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.LOCAL_ONE;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.LOCAL_QUORUM;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.LOCAL_SERIAL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.NODE_LOCAL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.SERIAL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.TWO;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The consistency levels of sorted queries, by the number of replicas of the rows.
 */
public class JsonSortedQueryTest extends TestBaseImpl
{
    private static final String INDEX = "docs_index";

    @Test
    public void testLevels() throws Throwable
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
            for (int k = 0; k < 50; k++)
                cluster.coordinator(1).execute("INSERT INTO " + table + " (k, doc) VALUES (?, ?)", ConsistencyLevel.ALL,
                                               k, "{\"n\": " + (49 - k) + '}');
            String query = "SELECT k FROM " + table + " WHERE expr(" + INDEX + ", '{\"sort\": {\"n\": 1}}') LIMIT 5";

            // each row is on one node: the rows of a query are on both
            for (int node = 1; node <= 2; node++)
            {
                ICoordinator coordinator = cluster.coordinator(node);
                for (ConsistencyLevel level : new ConsistencyLevel[]{ ONE, LOCAL_ONE, QUORUM, LOCAL_QUORUM, ALL })
                    awaitFirstRows(coordinator, query, level);
                for (ConsistencyLevel level : new ConsistencyLevel[]{ SERIAL, LOCAL_SERIAL, NODE_LOCAL })
                    assertThatThrownBy(() -> coordinator.execute(query, level)).as(level.name()).isNotNull();
            }

            cluster.schemaChange("ALTER KEYSPACE " + KEYSPACE + " WITH replication = " +
                                 "{'class': 'SimpleStrategy', 'replication_factor': 2}");
            for (int node = 1; node <= 2; node++)
            {
                ICoordinator coordinator = cluster.coordinator(node);
                for (ConsistencyLevel level : new ConsistencyLevel[]{ ONE, LOCAL_ONE, TWO })
                    assertThatThrownBy(() -> coordinator.execute(query, level))
                        .hasMessageContaining("only at QUORUM, LOCAL_QUORUM, EACH_QUORUM and ALL when the rows of the " +
                                              "keyspace " + KEYSPACE + " have several replicas, not at " + level);
            }
        }
    }

    /** The index shows the rows some time after they are written. */
    private static void awaitFirstRows(ICoordinator coordinator, String query, ConsistencyLevel level)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                  .untilAsserted(() -> assertRows(coordinator.execute(query, level),
                                                  row(49), row(48), row(47), row(46), row(45)));
    }
}
