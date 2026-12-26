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

package org.apache.cassandra.index.json.lifecycle;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import com.google.common.base.Throwables;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Queries sent from the creation of a JSON index on, while some replicas do not know it, or build it, and others
 * answer: each one is answered or refused at once, and none waits for its timeout because of a replica that refuses.
 */
public class JsonIndexCreationTest extends TestBaseImpl
{
    /** Each creation meets the replicas at other moments. */
    private static final int CREATIONS = 15;
    private static final int TIMEOUT_SECONDS = 30;

    @Test
    public void testQueriesDuringTheCreationDoNotTimeOut() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("storage_compatibility_mode", "NONE")
                                                                       .set("range_request_timeout",
                                                                            TIMEOUT_SECONDS + "s")
                                                                       // the other limit of a read
                                                                       .set("native_transport_timeout",
                                                                            TIMEOUT_SECONDS + "s")
                                                                       .set("json_index", Map.of("allow_create", true)))
                                           .start()))
        {
            for (int i = 0; i < CREATIONS; i++)
            {
                String table = KEYSPACE + ".docs" + i;
                cluster.schemaChange("CREATE TABLE " + table + " (k int PRIMARY KEY, doc text)");
                // not schemaChange: the queries start before the other nodes know the index
                cluster.coordinator(1).execute("CREATE CUSTOM INDEX docs_index" + i + " ON " + table +
                                               " (doc) USING 'JsonIndex'", ALL);
                cluster.coordinator(1).execute("INSERT INTO " + table + " (k, doc) VALUES (1, '{\"a\": 1}')", QUORUM);
                awaitRow(cluster, "SELECT k FROM " + table + " WHERE expr(docs_index" + i +
                                  ", '{\"filter\": {\"a\": 1}}')");
                cluster.schemaChange("DROP TABLE " + table);
            }
        }
    }

    private static void awaitRow(Cluster cluster, String query)
    {
        long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
        int rows = 0;
        String refusal = "none";
        while (rows == 0)
        {
            long start = System.nanoTime();
            assertThat(start - deadline).as("The row is not found: %s, last refusal: %s", query, refusal).isNegative();
            try
            {
                rows = cluster.coordinator(1).execute(query, QUORUM).length;
            }
            catch (Throwable t)
            {
                refusal = Throwables.getStackTraceAsString(t);
                assertThat(refusal).as(query).containsAnyOf("INDEX_NOT_AVAILABLE",
                                                                              "INDEX_BUILD_IN_PROGRESS",
                                                                              "IndexNotAvailableException",
                                                                              "IndexBuildInProgressException");
            }
            assertThat(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start))
            .as("Seconds of %s, last refusal: %s", query, refusal)
            .isLessThan(TIMEOUT_SECONDS / 2);
        }
        assertThat(rows).isEqualTo(1);
    }
}
