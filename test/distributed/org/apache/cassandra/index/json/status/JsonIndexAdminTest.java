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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.awaitility.Awaitility;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPointInjector;
import org.apache.cassandra.index.json.fault.FaultPoints;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code nodetool json_index} in a cluster: a command acts on the node it is sent to.
 */
public class JsonIndexAdminTest extends TestBaseImpl
{
    private static final String TABLE = KEYSPACE + ".docs";
    private static final String FILTER = "SELECT k FROM " + TABLE +
                                         " WHERE expr(docs_index, '{\"filter\": {\"a\": 1}}')";
    private static final String COUNT = "SELECT json_index_count(doc) FROM " + TABLE +
                                        " WHERE expr(docs_index, '{\"filter\": {\"a\": 1}}')";
    private static final String SORT = "SELECT k FROM " + TABLE + " WHERE expr(docs_index, '{\"sort\": {\"a\": 1}}') " +
                                       "LIMIT 5";
    private static final String KEY = "SELECT k FROM " + TABLE + " WHERE k = 1 AND " +
                                      "expr(docs_index, '{\"filter\": {\"a\": 1}}')";

    /** Before the query is listed among those that run, and after, on the node with this number. */
    private static final String FILTER_STARTS = "filter starts on ";
    private static final String FILTER_RUNS = "filter runs on ";
    private static final String SEARCH_STARTS = "sort or count starts on ";
    private static final String SEARCH_RUNS = "sort or count runs on ";

    private static final String IN = "SELECT k FROM " + TABLE + " WHERE expr(docs_index, " +
                                     "'{\"filter\": {\"a\": {\"$in\": [1, 2, 3]}}}')";

    private static Cluster cluster;

    @BeforeClass
    public static void startCluster() throws Throwable
    {
        cluster = init(Cluster.build(2)
                              .withDynamicPortAllocation(true)
                              .withInstanceInitializer(JsonIndexAdminTest::addFaultPoints)
                              .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                          .set("storage_compatibility_mode", "NONE")
                                                          // a coordinator reads its own replica first
                                                          .set("dynamic_snitch", false)
                                                          .set("json_index", Map.of("allow_create", true,
                                                                                    "max_in_values", 5)))
                              .start());
        cluster.schemaChange("CREATE TABLE " + TABLE + " (k int PRIMARY KEY, doc text) " +
                             "WITH speculative_retry = 'NEVER'");
        cluster.schemaChange("CREATE CUSTOM INDEX docs_index ON " + TABLE + " (doc) USING 'JsonIndex' " +
                             "WITH OPTIONS = {'sort_paths': 'a'}");
        cluster.coordinator(1).execute("INSERT INTO " + TABLE + " (k, doc) VALUES (1, '{\"a\": 1}')", ALL);
        awaitRowOfEveryReplica();
    }

    private static void addFaultPoints(ClassLoader loader, int node)
    {
        String read = "org.apache.cassandra.index.json.read.";
        FaultPointInjector.of(read + "JsonSearcher").before("search", FILTER_STARTS + node).install(loader);
        FaultPointInjector.of(read + "JsonSearcher$Matches").before("readIfMatches", FILTER_RUNS + node)
                          .install(loader);
        FaultPointInjector.of(read + "ReplicaSearch").before("addParts", SEARCH_STARTS + node)
                          .before("isStarting", SEARCH_RUNS + node).install(loader);
    }

    @AfterClass
    public static void stopCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    /** What a test that failed left behind does not fail the next one. */
    @After
    public void restoreNodes()
    {
        for (int i = 1; i <= 2; i++)
        {
            int node = i;
            if (cluster.get(node).isShutdown())
                cluster.get(node).startup();
            run(node, "set", "max_in_values", "--reset");
            // refused while the index opens
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> cluster.get(node).nodetoolResult("json_index", "enable_reads").getRc() == 0);
        }
        awaitRowOfEveryReplica();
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

    /** At ALL: each coordinator knows then that the index of both nodes serves. */
    private static void awaitRowOfEveryReplica()
    {
        for (int node = 1; node <= 2; node++)
        {
            int coordinator = node;
            Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                      .until(() -> cluster.coordinator(coordinator).execute(FILTER, ALL).length == 1);
        }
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
        for (int coordinator = 1; coordinator <= 2; coordinator++)
        {
            int node = coordinator;
            assertThatThrownBy(() -> query(node)).hasStackTraceContaining("INDEX_BUILD_IN_PROGRESS");
            // it reads the row without the index
            assertThat(cluster.coordinator(node).execute(KEY, ONE)).hasNumberOfRows(1);
        }
        run(2, "enable_reads");
        run(1, "enable_reads", TABLE);
        awaitRowOfEveryReplica();
    }

    /** A query that runs when the reads are disabled gets its answer from another replica. */
    @Test
    public void testDisabledReadsEndTheQueriesThatRun() throws Throwable
    {
        assertAnsweredByTheOtherReplica(FILTER, ONE, FILTER_RUNS);
        assertAnsweredByTheOtherReplica(COUNT, ONE, SEARCH_RUNS);
        assertAnsweredByTheOtherReplica(SORT, QUORUM, SEARCH_RUNS);
    }

    /** So does one that has found the index queryable, and is not among those that run yet. */
    @Test
    public void testDisabledReadsRefuseTheQueriesThatStart() throws Throwable
    {
        assertAnsweredByTheOtherReplica(FILTER, ONE, FILTER_STARTS);
        assertAnsweredByTheOtherReplica(COUNT, ONE, SEARCH_STARTS);
        assertAnsweredByTheOtherReplica(SORT, QUORUM, SEARCH_STARTS);
    }

    /**
     * Holds the query at the point of the first node, which coordinates it and searches its own index, and disables the
     * reads of that node meanwhile.
     */
    private static void assertAnsweredByTheOtherReplica(String query, ConsistencyLevel level, String point)
    throws Throwable
    {
        Object[][] expected = { { query.equals(COUNT) ? (Object) 1L : (Object) 1 } };
        Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions().untilAsserted(
            () -> assertRows(cluster.coordinator(1).execute(query, level), expected));
        ExecutorService client = Executors.newSingleThreadExecutor();
        try (Fault onOther = FaultPoints.delay(point + 2, 0))
        {
            Future<Object[][]> result;
            try (Fault onFirst = FaultPoints.stop(point + 1))
            {
                result = client.submit(() -> cluster.coordinator(1).execute(query, level));
                onFirst.awaitHit();
                run(1, "disable_reads", TABLE);
                assertThat(onOther.hits()).isZero();
            }
            assertRows(result.get(1, TimeUnit.MINUTES), expected);
            assertThat(onOther.hits()).isPositive();
        }
        finally
        {
            client.shutdown();
            run(1, "enable_reads", TABLE);
        }
    }
}
