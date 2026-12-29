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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.SimpleQueryResult;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A cluster whose nodes stop and start again, with a JSON index.
 */
abstract class ReturningNodeTestBase extends TestBaseImpl
{
    protected static final String INDEX = "docs_index";
    protected static final String TABLE = KEYSPACE + ".docs";
    protected static final String COUNT =
        "SELECT json_index_count(doc) FROM " + TABLE + " WHERE expr(" + INDEX + ", '{\"filter\": {\"a\": 1}}')";
    protected static final String SORT =
        "SELECT k FROM " + TABLE + " WHERE expr(" + INDEX + ", '{\"sort\": {\"n\": -1}}') LIMIT 3";
    protected static final String STATUS =
        "SELECT state, queryable, reason FROM system_views.json_index_status " +
        "WHERE keyspace_name = '" + KEYSPACE + "' AND table_name = 'docs'";
    protected static final String AWAITS_HINTS = "Awaits hints since ";
    protected static final String SEARCHED_AGAIN = "search this node again";
    protected static final String LEFT_OUT = "search other replicas than this node until its hints are delivered";

    protected static Cluster start(int nodes) throws Throwable
    {
        return init(build(nodes).start(), nodes);
    }

    protected static Cluster.Builder build(int nodes)
    {
        return build(nodes, Map.of());
    }

    protected static Cluster.Builder build(int nodes, Map<String, Object> settings)
    {
        return Cluster.build(nodes)
                      .withConfig(config -> {
                          config.with(NETWORK, GOSSIP)
                                .set("storage_compatibility_mode", "NONE")
                                .set("json_index", Map.of("allow_create", true));
                          settings.forEach(config::set);
                      });
    }

    protected static void createTable(Cluster cluster)
    {
        cluster.schemaChange("CREATE TABLE " + TABLE + " (k int PRIMARY KEY, doc text)");
        cluster.schemaChange("CREATE CUSTOM INDEX " + INDEX + " ON " + TABLE + " (doc) USING 'JsonIndex' " +
                             "WITH OPTIONS = {'sort_paths': 'n'}");
    }

    protected static void write(Cluster cluster, int coordinator, int first, int end, ConsistencyLevel level)
    {
        write(cluster, coordinator, first, end, level, "");
    }

    protected static void write(Cluster cluster, int coordinator, int first, int end, ConsistencyLevel level, String text)
    {
        for (int k = first; k < end; k++)
            cluster.coordinator(coordinator).execute("INSERT INTO " + TABLE + " (k, doc) VALUES (?, ?)", level, k,
                                                     "{\"a\": 1, \"n\": " + k + ", \"text\": \"" + text + "\"}");
    }

    protected static void stop(Cluster cluster, int node)
    {
        ClusterUtils.stopUnchecked(cluster.get(node));
        awaitSeen(cluster, node, "Down");
    }

    /** Waits until the others ask the node again, and its index can be searched. */
    protected static void startAgain(Cluster cluster, int node)
    {
        cluster.get(node).startup();
        awaitSeen(cluster, node, "Up");
        awaitQueryable(cluster, node);
    }

    protected static void awaitQueryable(Cluster cluster, int node)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions().until(() -> {
            Object[][] rows = cluster.get(node).executeInternal(STATUS);
            return rows.length == 1 && (boolean) rows[0][1];
        });
    }

    protected static void awaitSeen(Cluster cluster, int node, String status)
    {
        for (int other = 1; other <= cluster.size(); other++)
        {
            if (other == node || cluster.get(other).isShutdown())
                continue;
            ClusterUtils.awaitRingStatus(cluster.get(other), cluster.get(node), status);
            if (status.equals("Up"))
                ClusterUtils.awaitRingStatus(cluster.get(node), cluster.get(other), status);
        }
    }

    protected static String reason(Cluster cluster, int node)
    {
        return (String) cluster.get(node).executeInternal(STATUS)[0][2];
    }

    /** The index shows the rows some time after they are written. */
    protected static void awaitCount(Cluster cluster, int coordinator, long count)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                  .untilAsserted(() -> assertRows(cluster.coordinator(coordinator).execute(COUNT, ONE), row(count)));
    }

    protected static void assertAnswer(Cluster cluster, int coordinator, String query, ConsistencyLevel level,
                                     Object[]... rows)
    {
        assertAnswer(cluster, coordinator, query, level, List.of(), rows);
    }

    protected static void assertAnswer(Cluster cluster, int coordinator, String query, ConsistencyLevel level,
                                     List<String> warnings, Object[]... rows)
    {
        SimpleQueryResult result = cluster.coordinator(coordinator).executeWithResult(query, level);
        assertThat(result.toObjectArrays()).as("%s, coordinator %s", query, coordinator).isEqualTo(rows);
        assertThat(new ArrayList<>(result.warnings())).as(query).isEqualTo(warnings);
    }
}
