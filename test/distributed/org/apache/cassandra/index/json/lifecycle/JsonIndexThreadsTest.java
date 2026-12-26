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

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.junit.Test;

import org.awaitility.Awaitility;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * No thread of the JSON indexes outlives the node that started it.
 */
public class JsonIndexThreadsTest extends TestBaseImpl
{
    private static final String TABLE = KEYSPACE + ".docs";
    private static final int ROUNDS = 2;

    @Test
    public void testThreadsStopWithTheNode() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withDynamicPortAllocation(true)
                                           .withConfig(config -> config.set("storage_compatibility_mode", "NONE")
                                                                       .set("json_index",
                                                                            Map.of("allow_create", true,
                                                                                   "refresh_interval_ms", 100)))
                                           .start()))
        {
            cluster.schemaChange("CREATE TABLE " + TABLE + " (k int PRIMARY KEY, doc text)");
            IInvokableInstance node = cluster.get(1);
            for (int round = 0; round < ROUNDS; round++)
            {
                if (round > 0)
                    cluster.schemaChange("DROP INDEX " + KEYSPACE + ".docs_index");
                cluster.schemaChange("CREATE CUSTOM INDEX docs_index ON " + TABLE + " (doc) USING 'JsonIndex'");
                Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                          .until(() -> cluster.coordinator(1).execute("SELECT k FROM " + TABLE +
                                                                      " WHERE expr(docs_index, '{\"filter\": {}}')",
                                                                      ConsistencyLevel.ONE) != null);
                // refreshed several times meanwhile, so that there are segments to merge
                for (int k = 0; k < 2000; k++)
                    cluster.coordinator(1).execute("INSERT INTO " + TABLE + " (k, doc) VALUES (?, ?)",
                                                   ConsistencyLevel.ONE, k, "{\"a\": " + k + '}');
                assertThat(threads()).anyMatch(thread -> thread.contains("JsonIndexer"))
                                     .anyMatch(thread -> thread.contains("JsonIndexMerge"));

                if (round % 2 == 0)
                    ClusterUtils.stopUnchecked(node);
                else
                    ClusterUtils.stopAbrupt(cluster, node);
                assertThat(threads()).isEmpty();
                node.startup();
            }
        }
    }

    /** @return the names of the live threads of the JSON indexes, of any node */
    private static List<String> threads()
    {
        return Thread.getAllStackTraces().keySet().stream()
                     .map(Thread::getName)
                     .filter(name -> name.contains("JsonIndex"))
                     .collect(Collectors.toList());
    }
}
