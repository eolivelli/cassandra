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

package org.apache.cassandra.index.json.status;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.awaitility.Awaitility;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code nodetool json_index} in a cluster: a command acts on the node it is sent to.
 */
public class JsonIndexAdminTest extends TestBaseImpl
{
    private static final String TABLE = KEYSPACE + ".docs";
    private static final String IN = "SELECT k FROM " + TABLE + " WHERE expr(docs_index, " +
                                     "'{\"filter\": {\"a\": {\"$in\": [1, 2, 3]}}}')";

    private static Cluster cluster;

    @BeforeClass
    public static void startCluster() throws Throwable
    {
        cluster = init(Cluster.build(2)
                              .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                          .set("storage_compatibility_mode", "NONE")
                                                          .set("json_index", Map.of("allow_create", true,
                                                                                    "max_in_values", 5)))
                              .start());
        cluster.schemaChange("CREATE TABLE " + TABLE + " (k int PRIMARY KEY, doc text)");
        cluster.schemaChange("CREATE CUSTOM INDEX docs_index ON " + TABLE + " (doc) USING 'JsonIndex'");
        cluster.coordinator(1).execute("INSERT INTO " + TABLE + " (k, doc) VALUES (1, '{\"a\": 1}')", ALL);
        awaitRow(1);
        awaitRow(2);
    }

    @AfterClass
    public static void stopCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    private static String run(int node, String... args)
    {
        String[] command = new String[args.length + 1];
        command[0] = "json_index";
        System.arraycopy(args, 0, command, 1, args.length);
        NodeToolResult result = cluster.get(node).nodetoolResult(command);
        result.asserts().success();
        return result.getStdout();
    }

    private static Object[][] query(int coordinator)
    {
        return cluster.coordinator(coordinator).execute(IN, ONE);
    }

    private static void awaitRow(int coordinator)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions().until(() -> query(coordinator).length == 1);
    }

    @Test
    public void testASettingChangesOnOneNodeUntilItIsReset()
    {
        assertThat(run(1, "get", "max_in_values")).containsPattern("max_in_values +5 +yaml +5");
        assertThat(run(1, "set", "max_in_values", "2")).contains("max_in_values was 5 and is 2 on this node");
        assertThat(run(1, "get", "max_in_values")).containsPattern("max_in_values +2 +runtime +5");
        assertThat(run(2, "get", "max_in_values")).containsPattern("max_in_values +5 +yaml +5");

        assertThatThrownBy(() -> query(1)).hasMessageContaining("$in");
        assertThat(query(2)).hasNumberOfRows(1);

        assertThat(run(1, "set", "max_in_values", "--reset")).contains("max_in_values was 2 and is 5 on this node");
        assertThat(run(1, "get", "max_in_values")).containsPattern("max_in_values +5 +yaml +5");
        assertThat(query(1)).hasNumberOfRows(1);
    }

    @Test
    public void testAnotherReplicaAnswersForANodeWhoseReadsAreDisabled() throws Throwable
    {
        assertThat(run(1, "disable_reads", TABLE)).contains(TABLE + ": reads disabled");
        assertThat(run(1, "status", TABLE)).containsPattern("queryable +: false")
                                               .contains("reads disabled by an operator since 20");
        assertThat(run(2, "status", TABLE)).containsPattern("queryable +: true");
        assertThat(query(1)).hasNumberOfRows(1);
        // it survives a restart
        cluster.get(1).shutdown().get(1, TimeUnit.MINUTES);
        cluster.get(1).startup();
        assertThat(run(1, "status", TABLE)).containsPattern("queryable +: false")
                                               .contains("reads disabled by an operator before the index opened at");
        awaitRow(1);

        run(2, "disable_reads");
        assertThatThrownBy(() -> query(2)).hasStackTraceContaining("INDEX_BUILD_IN_PROGRESS");
        assertThatThrownBy(() -> query(1)).hasStackTraceContaining("INDEX_BUILD_IN_PROGRESS");
        run(2, "enable_reads");
        run(1, "enable_reads", TABLE);
        awaitRow(1);
        awaitRow(2);
    }
}
