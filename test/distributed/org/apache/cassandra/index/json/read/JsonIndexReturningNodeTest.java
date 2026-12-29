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
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DurationSpec;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Counts and sorts, which search one replica of each range, while a node that was down waits for its hints.
 */
public class JsonIndexReturningNodeTest extends ReturningNodeTestBase
{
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

    private static void searchReturningNodes()
    {
        DatabaseDescriptor.getRawConfig().json_index.search_returning_node_after =
            new DurationSpec.LongMillisecondsBound("0s");
    }
}
