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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DurationSpec;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.SimpleQueryResult;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;

import static org.apache.cassandra.config.CassandraRelevantProperties.JOIN_RING;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Counts and sorts, which search one replica of each range, while a node that was down waits for its hints.
 */
public class JsonIndexReturningNodeTest extends TestBaseImpl
{
    private static final String INDEX = "docs_index";
    private static final String TABLE = KEYSPACE + ".docs";
    private static final String COUNT =
        "SELECT json_index_count(doc) FROM " + TABLE + " WHERE expr(" + INDEX + ", '{\"filter\": {\"a\": 1}}')";
    private static final String SORT =
        "SELECT k FROM " + TABLE + " WHERE expr(" + INDEX + ", '{\"sort\": {\"n\": -1}}') LIMIT 3";
    private static final String STATUS =
        "SELECT state, queryable, reason FROM system_views.json_index_status " +
        "WHERE keyspace_name = '" + KEYSPACE + "' AND table_name = 'docs'";
    private static final String AWAITS_HINTS = "Awaits hints since ";
    private static final String LEFT_OUT = "search other replicas than this node until its hints are delivered";

    @Test
    public void testOthersAreSearchedUntilTheHintsAreDelivered() throws Throwable
    {
        try (Cluster cluster = start(3))
        {
            createTable(cluster);
            write(cluster, 1, 0, 100, ALL);
            for (int node = 1; node <= 3; node++)
                awaitCount(cluster, node, 100);
            assertThat(reason(cluster, 3)).isNull();

            stop(cluster, 3);
            write(cluster, 1, 100, 130, QUORUM);
            write(cluster, 2, 130, 150, QUORUM);
            for (int node = 1; node <= 2; node++)
                awaitCount(cluster, node, 150);

            IMessageFilters.Filter hints = cluster.filters().verbs(Verb.HINT_REQ.id).to(3).drop();
            startAgain(cluster, 3);
            for (int i = 0; i < 5; i++)
            {
                for (int node = 1; node <= 3; node++)
                {
                    assertAnswer(cluster, node, COUNT, QUORUM, row(150L));
                    assertAnswer(cluster, node, SORT, QUORUM, row(149), row(148), row(147));
                }
            }
            assertThat(reason(cluster, 3)).startsWith(AWAITS_HINTS);
            assertThat(reason(cluster, 1)).isNull();
            // a sort repairs the rows that it reads
            assertThat(cluster.get(3).executeInternal("SELECT k FROM " + TABLE)).hasDimensions(103, 1);

            hints.off();
            Awaitility.await().atMost(3, TimeUnit.MINUTES)
                      .until(() -> cluster.get(3).executeInternal("SELECT k FROM " + TABLE).length == 150);
            Awaitility.await().atMost(3, TimeUnit.MINUTES).until(() -> reason(cluster, 3) == null);
            // the node answers for all of them
            cluster.filters().verbs(Verb.JSON_INDEX_SEARCH_REQ.id).from(3).drop();
            awaitCount(cluster, 3, 150);
            assertAnswer(cluster, 3, SORT, QUORUM, row(149), row(148), row(147));
        }
    }

    /** The node that was down is the only one left, and then it may not be left out any more. */
    @Test
    public void testNoOtherReplicaIsLeft() throws Throwable
    {
        try (Cluster cluster = start(2))
        {
            createTable(cluster);
            write(cluster, 1, 0, 100, ALL);
            awaitCount(cluster, 2, 100);

            stop(cluster, 2);
            write(cluster, 1, 100, 150, ONE);
            cluster.filters().verbs(Verb.HINT_REQ.id).to(2).drop();
            startAgain(cluster, 2);
            stop(cluster, 1);
            String warning = "The answer of the JSON index " + INDEX + " can miss rows written while a replica was " +
                             "down, until its hints are delivered";
            assertAnswer(cluster, 2, COUNT, ONE, List.of(warning), row(100L));

            cluster.get(2).runOnInstance(JsonIndexReturningNodeTest::searchReturningNodes);
            assertAnswer(cluster, 2, COUNT, ONE, row(100L));
            assertThat(reason(cluster, 2)).isNull();
        }
    }

    /** The others could not reach the node, which did not stop. Its hints tell it. */
    @Test
    public void testNodeThatWasUnreachable() throws Throwable
    {
        try (Cluster cluster = start(3))
        {
            createTable(cluster);
            write(cluster, 1, 0, 100, ALL);
            awaitCount(cluster, 3, 100);

            IMessageFilters.Filter to = cluster.filters().allVerbs().to(3).drop();
            IMessageFilters.Filter from = cluster.filters().allVerbs().from(3).drop();
            awaitSeen(cluster, 3, "Down");
            write(cluster, 1, 100, 150, QUORUM);
            long written = nanoTime();
            for (int node = 1; node <= 2; node++)
                awaitCount(cluster, node, 150);
            // the hints of a write that only timed out are younger
            Awaitility.await().atMost(2, TimeUnit.MINUTES)
                      .until(() -> nanoTime() - written > TimeUnit.SECONDS.toNanos(65));
            assertThat(reason(cluster, 3)).isNull();
            to.off();
            from.off();
            Awaitility.await().atMost(3, TimeUnit.MINUTES).pollInterval(100, TimeUnit.MILLISECONDS)
                      .until(() -> reason(cluster, 3) != null);
            assertThat(reason(cluster, 3)).startsWith(AWAITS_HINTS);
            awaitSeen(cluster, 3, "Up");
            for (int i = 0; i < 5; i++)
                assertAnswer(cluster, 3, COUNT, QUORUM, row(150L));
        }
    }

    /** Nobody sends hints to a node before it joins the ring, so that time does not count. */
    @Test
    public void testNodeThatJoinsTheRingLater() throws Throwable
    {
        try (Cluster cluster = start(2))
        {
            createTable(cluster);
            stop(cluster, 2);
            ClusterUtils.start(cluster.get(2), properties -> properties.set(JOIN_RING, false));
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> reason(cluster, 2) != null);
            for (int i = 0; i < 3; i++)
            {
                String before = reason(cluster, 2);
                assertThat(before).startsWith(AWAITS_HINTS);
                Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> !before.equals(reason(cluster, 2)));
            }
            // nodetool join refuses a node that has its tokens from an earlier start
            cluster.get(2).runOnInstance(JsonIndexReturningNodeTest::joinRing);
            Awaitility.await().atMost(3, TimeUnit.MINUTES).until(() -> reason(cluster, 2) == null);
        }
    }

    /** It gets the rows and the writes of its ranges: nobody has hints for it. */
    @Test
    public void testNewNode() throws Throwable
    {
        try (Cluster cluster = init(build(2).withTokenSupplier(TokenSupplier.evenlyDistributedTokens(3)).start(), 2))
        {
            createTable(cluster);
            write(cluster, 1, 0, 100, ALL);
            IInvokableInstance joined = ClusterUtils.addInstance(cluster, "datacenter0", "rack0",
                                                                 config -> config.set("auto_bootstrap", true));
            joined.startup();
            awaitSeen(cluster, 3, "Up");
            awaitQueryable(cluster, 3);
            assertThat(reason(cluster, 3)).isNull();
            assertThat(joined.logs().grep(LEFT_OUT).getResult()).isEmpty();

            // nor does the first restart look like a new node
            stop(cluster, 3);
            startAgain(cluster, 3);
            assertThat(reason(cluster, 3)).startsWith(AWAITS_HINTS);
            assertThat(joined.logs().grep(LEFT_OUT).getResult()).hasSize(1);
        }
    }

    private static void joinRing()
    {
        try
        {
            StorageService.instance.joinRing();
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    private static void searchReturningNodes()
    {
        DatabaseDescriptor.getRawConfig().json_index.search_returning_node_after =
            new DurationSpec.LongMillisecondsBound("0s");
    }

    private static Cluster start(int nodes) throws Throwable
    {
        return init(build(nodes).start(), nodes);
    }

    private static Cluster.Builder build(int nodes)
    {
        return Cluster.build(nodes)
                      .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                  .set("storage_compatibility_mode", "NONE")
                                                  .set("json_index", Map.of("allow_create", true)));
    }

    private static void createTable(Cluster cluster)
    {
        cluster.schemaChange("CREATE TABLE " + TABLE + " (k int PRIMARY KEY, doc text)");
        cluster.schemaChange("CREATE CUSTOM INDEX " + INDEX + " ON " + TABLE + " (doc) USING 'JsonIndex' " +
                             "WITH OPTIONS = {'sort_paths': 'n'}");
    }

    private static void write(Cluster cluster, int coordinator, int first, int end, ConsistencyLevel level)
    {
        for (int k = first; k < end; k++)
            cluster.coordinator(coordinator).execute("INSERT INTO " + TABLE + " (k, doc) VALUES (?, ?)", level, k,
                                                     "{\"a\": 1, \"n\": " + k + '}');
    }

    private static void stop(Cluster cluster, int node)
    {
        ClusterUtils.stopUnchecked(cluster.get(node));
        awaitSeen(cluster, node, "Down");
    }

    /** Waits until the others ask the node again, and its index can be searched. */
    private static void startAgain(Cluster cluster, int node)
    {
        cluster.get(node).startup();
        awaitSeen(cluster, node, "Up");
        awaitQueryable(cluster, node);
    }

    private static void awaitQueryable(Cluster cluster, int node)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions().until(() -> {
            Object[][] rows = cluster.get(node).executeInternal(STATUS);
            return rows.length == 1 && (boolean) rows[0][1];
        });
    }

    private static void awaitSeen(Cluster cluster, int node, String status)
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

    private static String reason(Cluster cluster, int node)
    {
        return (String) cluster.get(node).executeInternal(STATUS)[0][2];
    }

    /** The index shows the rows some time after they are written. */
    private static void awaitCount(Cluster cluster, int coordinator, long count)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                  .untilAsserted(() -> assertRows(cluster.coordinator(coordinator).execute(COUNT, ONE), row(count)));
    }

    private static void assertAnswer(Cluster cluster, int coordinator, String query, ConsistencyLevel level,
                                     Object[]... rows)
    {
        assertAnswer(cluster, coordinator, query, level, List.of(), rows);
    }

    private static void assertAnswer(Cluster cluster, int coordinator, String query, ConsistencyLevel level,
                                     List<String> warnings, Object[]... rows)
    {
        SimpleQueryResult result = cluster.coordinator(coordinator).executeWithResult(query, level);
        assertThat(result.toObjectArrays()).as("%s, coordinator %s", query, coordinator).isEqualTo(rows);
        assertThat(new ArrayList<>(result.warnings())).as(query).isEqualTo(warnings);
    }
}
