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

import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Queries that wait for the refresh, on the replica of the coordinator and on the others.
 */
public class JsonReadYourWritesTest extends TestBaseImpl
{
    private static final int ROWS = 15;

    /**
     * A query with {@code "refresh": "wait_for"} sees every write acknowledged before it, when the replicas of the two
     * overlap, whatever coordinators they have: also a write of a lightweight transaction, and on every page.
     */
    @Test
    public void testReadYourWritesAtQuorum() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3).withTokenCount(4)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("storage_compatibility_mode", "NONE")
                                                                       .set("json_index", Map.of("allow_create", true)))
                                           .start(), 3))
        {
            String table = KEYSPACE + ".docs";
            cluster.schemaChange("CREATE TABLE " + table + " (k int PRIMARY KEY, doc text)");
            cluster.schemaChange("CREATE CUSTOM INDEX docs_index ON " + table + " (doc) USING 'JsonIndex'");
            String query = "SELECT k FROM " + table + " WHERE expr(docs_index, '{\"filter\": {\"a\": 1}, " +
                           "\"refresh\": \"wait_for\"}')";
            for (IInvokableInstance node : cluster)
            {
                Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                          .until(() -> cluster.coordinator(node.config().num()).execute(query, QUORUM).length == 0);
            }

            Set<Integer> written = new HashSet<>();
            for (int k = 0; k < ROWS; k++)
            {
                String condition = k % 3 == 2 ? " IF NOT EXISTS" : "";
                cluster.coordinator(k % 3 + 1).execute("INSERT INTO " + table + " (k, doc) VALUES (?, '{\"a\": 1}')" +
                                                       condition, QUORUM, k);
                written.add(k);
                ICoordinator reader = cluster.coordinator((k + 1) % 3 + 1);
                Iterator<Object[]> rows = k % 2 == 0 ? reader.executeWithPaging(query, QUORUM, 2)
                                                     : List.of(reader.execute(query, QUORUM)).iterator();
                Set<Integer> read = new HashSet<>();
                while (rows.hasNext())
                    read.add((Integer) rows.next()[0]);
                assertThat(read).isEqualTo(written);
            }
        }
    }
}
