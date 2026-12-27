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

import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.index.json.space.SearchSpace;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What the sorted queries and the counts hold on the nodes of a cluster.
 */
public final class SortsInProgress
{
    private SortsInProgress()
    {
    }

    /** No statement, search or memory is left on the nodes that run, once the last cancellations have come. */
    public static void assertNone(Cluster cluster)
    {
        for (IInvokableInstance node : cluster)
        {
            if (!node.isShutdown())
                Awaitility.await().atMost(1, TimeUnit.MINUTES)
                          .untilAsserted(() -> assertThat(node.callOnInstance(SortsInProgress::onThisNode))
                                               .isEqualTo("0 statements, 0 searches, 0 bytes"));
        }
    }

    private static String onThisNode()
    {
        return SortStatements.node().running() + SortStatements.counts().running() + " statements, " +
               NodeSearches.node().size() + " searches, " + SearchSpace.node().reserved() + " bytes";
    }
}
