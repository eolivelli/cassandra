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

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.TWO;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Several nodes that were down together and wait for their hints.
 */
public class JsonIndexNodesBackTogetherTest extends ReturningNodeTestBase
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
            // each other node has a quarter of the throttle of 1 MiB per second: 47 seconds for each node that was down
            write(cluster, 1, 100, 400, TWO, "x".repeat(40 * 1024));
            for (int node = 1; node <= 2; node++)
                awaitCount(cluster, node, 400);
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
                        assertThat(cluster.get(node).executeInternal("SELECT k FROM " + TABLE)).hasDimensions(400, 1);
                        awaitCount(cluster, node, 400);
                        awaiting.remove(node);
                    }
                    else
                    {
                        assertAnswer(cluster, node, COUNT, ONE, row(400L));
                    }
                }
            }
        }
    }
}
