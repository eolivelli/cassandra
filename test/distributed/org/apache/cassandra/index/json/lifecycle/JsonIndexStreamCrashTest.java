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

import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.awaitility.Awaitility;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.NodeCrash;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A node that crashes before a stream of a repair commits, so that its sstables are gone after the restart; the next
 * repair brings the rows.
 */
public class JsonIndexStreamCrashTest extends JsonIndexCrashTester
{
    @Test
    public void testCrashBeforeTheRecord() throws Throwable
    {
        testCrash(COMPACTION, false);
    }

    /** The journal cannot tell that nothing has read the sstables: the shards that they meet are built again. */
    @Test
    public void testCrashBetweenTheRecordAndTheCommit() throws Throwable
    {
        testCrash(COMPACTION_RECORDED, true);
    }

    private void testCrash(String point, boolean isBuiltAgain) throws Throwable
    {
        try (Cluster cluster = start(2, 2))
        {
            IInvokableInstance node = cluster.get(2);
            createRows(cluster, node);
            IMessageFilters.Filter lost = cluster.filters().verbs(Verb.MUTATION_REQ.id).from(1).to(2).drop();
            for (int key = ROWS; key < ROWS + 100; key++)
            {
                cluster.coordinator(1).execute("INSERT INTO " + TABLE + " (k, doc) VALUES (?, ?)", ONE, key,
                                               document(key, key % 2));
                rows.put(key, key % 2);
            }
            lost.off();
            NodeCrash.writeCommitLog(node, true);
            crash(cluster, node, point, CrashKind.PROCESS,
                  () -> cluster.get(1).nodetoolResult("repair", "--full", KEYSPACE, "docs"));
            node.startup();
            cluster.get(1).nodetoolResult("repair", "--full", KEYSPACE, "docs").asserts().success();
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> node.callOnInstance(() -> index().lifecycle().shards().pending().isEmpty()));
            assertAnswers(cluster, 2, ONE);
            if (isBuiltAgain)
                assertThat(rebuilds(node)).isPositive();
            else
                assertNoRebuild(node);
        }
    }
}
