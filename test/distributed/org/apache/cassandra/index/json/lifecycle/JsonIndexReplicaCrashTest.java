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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.NodeCrash;
import org.awaitility.Awaitility;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The JSON index of a replica that crashes with a build that the queries do not all wait for: it refuses the same ones
 * after the restart, and the other replica answers them.
 */
public class JsonIndexReplicaCrashTest extends JsonIndexCrashTester
{
    /**
     * A node that has not built what it took from one that left refuses only those tokens after the restart too, and
     * the other replica answers for them.
     */
    @Test
    public void testCrashBeforeTheBuildOfADecommission() throws Throwable
    {
        try (Cluster cluster = start(3, 2))
        {
            cluster.schemaChange(CREATE_INDEX);
            awaitBuilt(cluster);
            insert(cluster, 0, ROWS);
            IInvokableInstance node = cluster.get(2);
            try (Fault build = FaultPoints.stop(BUILD_ROW + 2))
            {
                cluster.get(3).nodetoolResult("decommission", "--force").asserts().success();
                build.awaitHit();
                assertThat(unindexedRanges(node)).isPositive();
                NodeCrash.writeCommitLog(node, true);
                NodeCrash.crash(cluster, node, disk, CrashKind.PROCESS, build);
            }
            try (Fault build = FaultPoints.stop(BUILD_ROW + 2))
            {
                node.startup();
                build.awaitHit();
                assertThat(unindexedRanges(node)).isPositive();
                // it answers for its other tokens
                boolean isBuilt = node.callOnInstance(() -> index().lifecycle().shards().builds().isDone());
                assertThat(isBuilt).isTrue();
                for (int coordinator = 1; coordinator <= 2; coordinator++)
                {
                    int from = coordinator;
                    assertThat(keys(awaitAnswer(() -> cluster.coordinator(from).execute(FILTERED, ONE))))
                    .containsExactlyInAnyOrderElementsOf(expected());
                    assertThat(keys(awaitAnswer(() -> sorted(cluster, from, "n", ALL)))).isEqualTo(expected());
                }
            }
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> unindexedRanges(node) == 0);
            assertThat(keys(cluster.coordinator(2).execute(FILTERED, ALL)))
            .containsExactlyInAnyOrderElementsOf(expected());
            assertThat(keys(sorted(cluster, 2, "n", ALL))).isEqualTo(expected());
            assertNoRebuild(node);
        }
    }

    private static int unindexedRanges(IInvokableInstance node)
    {
        return node.callOnInstance(() -> index().lifecycle().shards().unindexedRanges());
    }

    /**
     * The path index is built once the node has started, and the document index answers meanwhile. The node itself
     * refuses the sorts on the path until then: a coordinator that has not heard of the build asks the other one.
     */
    @Test
    public void testCrashDuringTheBuildOfAPathIndex() throws Throwable
    {
        try (Cluster cluster = start(3, 2))
        {
            IInvokableInstance node = cluster.get(2);
            cluster.schemaChange(CREATE_INDEX);
            awaitBuilt(cluster);
            insert(cluster, 0, ROWS);
            node.flush(KEYSPACE);
            insert(cluster, ROWS, ROWS + 50);
            try (Fault build = FaultPoints.stop(BUILD_ROW + 2))
            {
                cluster.schemaChange("CREATE CUSTOM INDEX by_m ON " + TABLE + " (doc) USING 'JsonIndex' " +
                                     "WITH OPTIONS = {'path': 'm', 'sortable': 'true'}");
                build.awaitHit();
                insert(cluster, ROWS + 50, ROWS + 60);
                NodeCrash.writeCommitLog(node, true);
                NodeCrash.crash(cluster, node, disk, CrashKind.PROCESS, build);
            }
            List<Integer> ascending = new ArrayList<>(expected());
            Collections.reverse(ascending);
            try (Fault build = FaultPoints.stop(BUILD_ROW + 2))
            {
                node.startup();
                long mark = node.logs().mark();
                build.awaitHit();
                assertThat(keys(awaitAnswer(() -> cluster.coordinator(2).execute(FILTERED, ONE))))
                .containsExactlyInAnyOrderElementsOf(expected());
                assertThat(keys(awaitAnswer(() -> sorted(cluster, 2, "n", ALL)))).isEqualTo(expected());

                String refusal = "IndexBuildInProgressException: The secondary index 'by_m'";
                assertThat(node.logs().grep(mark, refusal).getResult()).isEmpty();
                for (int i = 0; i < 10; i++)
                {
                    cluster.get(1).runOnInstance(() -> {
                        synchronized (IndexStatusManager.instance)
                        {
                            IndexStatusManager.instance.peerIndexStatus.clear();
                        }
                    });
                    assertThat(keys(sorted(cluster, 1, "m", ALL))).isEqualTo(ascending);
                }
                assertThat(node.logs().grep(mark, refusal).getResult()).isNotEmpty();
                assertThatThrownBy(() -> sorted(cluster, 2, "m", ALL))
                .hasStackTraceContaining("INDEX_BUILD_IN_PROGRESS");
            }
            assertThat(keys(awaitAnswer(() -> sorted(cluster, 2, "m", ALL)))).isEqualTo(ascending);
            assertNoRebuild(node);
            assertThat(rowsRead(node)).isZero();
        }
    }
}
