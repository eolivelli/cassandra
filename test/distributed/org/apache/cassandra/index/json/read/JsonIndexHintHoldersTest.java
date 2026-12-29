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
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.hints.HintsService;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.TWO;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * What a node that was down learns from those that hold its hints, or can hold some.
 */
public class JsonIndexHintHoldersTest extends ReturningNodeTestBase
{
    /** Hints are sent to one node after the other, and the last one waits for its own although none comes for long. */
    @Test
    public void testNodesThatComeBackTogether() throws Throwable
    {
        try (Cluster cluster = init(build(5, Map.of("max_hints_delivery_threads", 1)).start(), 5))
        {
            createTable(cluster);
            write(cluster, 1, 0, 100, ALL);
            for (int node = 3; node <= 5; node++)
                stop(cluster, node);
            // each other node has a quarter of the throttle of 1 MiB per second: a minute for each node that was down
            write(cluster, 1, 100, 500, TWO, "x".repeat(40 * 1024));
            for (int node = 1; node <= 2; node++)
                awaitCount(cluster, node, 500);
            for (int node = 3; node <= 5; node++)
                startAgain(cluster, node);

            Set<Integer> awaiting = new HashSet<>(Set.of(3, 4, 5));
            long start = nanoTime();
            while (!awaiting.isEmpty())
            {
                assertThat(nanoTime() - start).isLessThan(TimeUnit.MINUTES.toNanos(8));
                for (int node = 3; node <= 5; node++)
                {
                    if (awaiting.contains(node) && reason(cluster, node) == null)
                    {
                        assertThat(cluster.get(node).executeInternal("SELECT k FROM " + TABLE)).hasDimensions(500, 1);
                        awaitCount(cluster, node, 500);
                        awaiting.remove(node);
                    }
                    else
                    {
                        assertAnswer(cluster, node, COUNT, ONE, row(500L));
                    }
                }
            }
        }
    }

    /** It counts as one without hints. When it is back, its hints start the wait again. */
    @Test
    public void testHolderThatIsDown() throws Throwable
    {
        try (Cluster cluster = start(3))
        {
            createTable(cluster);
            stop(cluster, 3);
            write(cluster, 1, 0, 50, QUORUM);
            awaitCount(cluster, 2, 50);
            stop(cluster, 1);
            startAgain(cluster, 3);
            assertAnswer(cluster, 3, COUNT, ONE, row(50L));
            Awaitility.await().atMost(3, TimeUnit.MINUTES).until(() -> reason(cluster, 3) == null);
            assertThat(cluster.get(3).logs().grep(SEARCHED_AGAIN).getResult())
            .singleElement().asString().contains("no hint of an old write has come", "127.0.0.1")
            .doesNotContain("127.0.0.2");

            startAgain(cluster, 1);
            Awaitility.await().atMost(3, TimeUnit.MINUTES)
                      .until(() -> cluster.get(3).logs().grep(LEFT_OUT).getResult().size() == 2);
            Awaitility.await().atMost(3, TimeUnit.MINUTES).until(() -> reason(cluster, 3) == null);
            assertThat(cluster.get(3).executeInternal("SELECT k FROM " + TABLE)).hasDimensions(50, 1);
        }
    }

    @Test
    public void testHolderWhoseDeliveryIsPaused() throws Throwable
    {
        try (Cluster cluster = start(3))
        {
            createTable(cluster);
            stop(cluster, 3);
            write(cluster, 1, 0, 50, QUORUM);
            for (int node = 1; node <= 2; node++)
                awaitCount(cluster, node, 50);
            cluster.get(1).runOnInstance(() -> HintsService.instance.pauseDispatch());
            startAgain(cluster, 3);
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> reason(cluster, 3).contains("127.0.0.1"));
            assertThat(reason(cluster, 3)).startsWith(AWAITS_HINTS).contains("resumehandoff")
                                          .doesNotContain("127.0.0.2");
            // longer than no hint may come for nodes that cannot be asked
            long start = nanoTime();
            while (nanoTime() - start < TimeUnit.SECONDS.toNanos(65))
                assertAnswer(cluster, 3, COUNT, ONE, row(50L));
            assertThat(reason(cluster, 3)).startsWith(AWAITS_HINTS);
            assertThat(cluster.get(3).logs().grep("their delivery is paused").getResult()).hasSize(1);

            cluster.get(1).runOnInstance(() -> HintsService.instance.resumeDispatch());
            Awaitility.await().atMost(3, TimeUnit.MINUTES).until(() -> reason(cluster, 3) == null);
            assertThat(cluster.get(3).executeInternal("SELECT k FROM " + TABLE)).hasDimensions(50, 1);
        }
    }
}
