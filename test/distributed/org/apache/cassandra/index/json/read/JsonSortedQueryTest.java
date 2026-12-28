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

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.net.Verb;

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
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The consistency levels of sorted queries, by the number of replicas of the rows, and the filters whose cost a node
 * limits.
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

    /**
     * The strings that match a pattern and the members with a value, whichever node has the rows, and the failure of a
     * node that may not read the strings, which no other replica is asked to help.
     */
    @Test
    public void testPatternsAndMembers() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("storage_compatibility_mode", "NONE")
                                                                       .set("json_index", Map.of("allow_create", true)))
                                           .start(), 1))
        {
            cluster.schemaChange("CREATE KEYSPACE copies WITH replication = " +
                                 "{'class': 'SimpleStrategy', 'replication_factor': 2}");
            String pattern = "{\"s\": {\"$wildcard\": \"*5e\"}}";
            String member = "{\"m\": {\"$hasValue\": 3.0}}";
            for (String keyspace : List.of(KEYSPACE, "copies"))
            {
                createWithRows(cluster, keyspace);
                for (int node = 1; node <= 2; node++)
                {
                    ICoordinator coordinator = cluster.coordinator(node);
                    Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions().untilAsserted(() -> {
                        assertRows(coordinator.execute(count(keyspace, pattern), QUORUM), row(20L));
                        assertRows(coordinator.execute(count(keyspace, member), QUORUM), row(50L));
                    });
                    assertThat(coordinator.execute(find(keyspace, pattern), QUORUM)).hasDimensions(20, 1);
                    assertThat(coordinator.execute(find(keyspace, member), QUORUM)).hasDimensions(50, 1);
                    assertRows(coordinator.execute(sorted(keyspace, pattern), QUORUM), row(195), row(185));
                    assertRows(coordinator.execute(sorted(keyspace, member), QUORUM), row(199), row(195));
                }
            }

            cluster.get(2).runOnInstance(() -> DatabaseDescriptor.getRawConfig().json_index.max_pattern_terms = 3);
            // each row is on one node
            for (String query : List.of(find(KEYSPACE, pattern), count(KEYSPACE, pattern), sorted(KEYSPACE, pattern)))
                assertTooManyTerms(cluster, 1, query);
            // a find reads both replicas of each row, and one refuses
            assertTooManyTerms(cluster, 1, find("copies", pattern));

            // the node that coordinates has every row
            AtomicInteger requests = new AtomicInteger();
            cluster.filters().verbs(Verb.JSON_INDEX_SEARCH_REQ.id).from(2).to(1)
                   .messagesMatching((from, to, message) -> {
                       requests.incrementAndGet();
                       return false;
                   }).drop();
            for (String query : List.of(count("copies", pattern), sorted("copies", pattern)))
                assertTooManyTerms(cluster, 2, query);
            assertThat(requests).hasValue(0);
        }
    }

    private static void createWithRows(Cluster cluster, String keyspace)
    {
        cluster.schemaChange("CREATE TABLE " + keyspace + ".docs (k int PRIMARY KEY, doc text)");
        cluster.schemaChange("CREATE CUSTOM INDEX " + INDEX + " ON " + keyspace + ".docs (doc) USING 'JsonIndex' " +
                             "WITH OPTIONS = {'sort_paths': 'n', 'value_paths': 'm'}");
        for (int k = 0; k < 200; k++)
            cluster.coordinator(1).execute("INSERT INTO " + keyspace + ".docs (k, doc) VALUES (?, ?)", ALL, k,
                                           "{\"n\": " + k + ", \"s\": \"x" + k + "e\", \"m\": {\"a" + k + "\": " +
                                           k % 4 + "}}");
    }

    private static String find(String keyspace, String filter)
    {
        return "SELECT k FROM " + keyspace + ".docs WHERE expr(" + INDEX + ", '{\"filter\": " + filter + "}')";
    }

    private static String count(String keyspace, String filter)
    {
        return "SELECT json_index_count(doc) FROM " + keyspace + ".docs WHERE expr(" + INDEX + ", '{\"filter\": " +
               filter + "}')";
    }

    private static String sorted(String keyspace, String filter)
    {
        return "SELECT k FROM " + keyspace + ".docs WHERE expr(" + INDEX + ", '{\"filter\": " + filter +
               ", \"sort\": {\"n\": -1}}') LIMIT 2";
    }

    private static void assertTooManyTerms(Cluster cluster, int coordinator, String query)
    {
        assertThatThrownBy(() -> cluster.coordinator(coordinator).execute(query, QUORUM))
        .as(query)
        .satisfies(e -> assertThat(e.getClass().getName()).isEqualTo(InvalidRequestException.class.getName()))
        .hasMessageStartingWith("The query of the JSON index " + INDEX + " is too expensive: ")
        .hasMessageContaining("json_index.max_pattern_terms allows (" + (coordinator == 1 ? 10_000_000 : 3) +
                              " on the coordinator, a replica can have less)");
    }

    /** The index shows the rows some time after they are written. */
    private static void awaitFirstRows(ICoordinator coordinator, String query, ConsistencyLevel level)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                  .untilAsserted(() -> assertRows(coordinator.execute(query, level),
                                                  row(49), row(48), row(47), row(46), row(45)));
    }
}
