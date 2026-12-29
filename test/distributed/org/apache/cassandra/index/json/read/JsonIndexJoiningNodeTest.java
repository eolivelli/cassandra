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
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.service.StorageService;

import static org.apache.cassandra.config.CassandraRelevantProperties.JOIN_RING;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Whether a node waits for hints when it joins the ring, for the first time or later.
 */
public class JsonIndexJoiningNodeTest extends ReturningNodeTestBase
{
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
            cluster.get(2).runOnInstance(JsonIndexJoiningNodeTest::joinRing);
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

            // a restart without hints does not look like a new node, and its wait is short
            stop(cluster, 3);
            startAgain(cluster, 3);
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> reason(cluster, 3) == null);
            assertThat(joined.logs().grep(LEFT_OUT).getResult()).hasSize(1);
            assertThat(joined.logs().grep(SEARCHED_AGAIN).getResult())
            .singleElement().asString().contains("the other nodes hold no hints for it");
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
}
