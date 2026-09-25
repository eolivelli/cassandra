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

package org.apache.cassandra.distributed.test.dsecompat;

import org.junit.Ignore;
import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

/**
 * Hinted handoff between HCD 1.2 nodes at messaging version 11 and a node of this software in {@code DSE_6} mode.
 * Three nodes, RF 3, node 1 upgraded. A replica is stopped, rows are written at ONE by a coordinator of the other
 * version, which stores hints for the stopped replica when the mutations time out, and the replica is restarted:
 * the hints must then reach it across the version boundary.
 */
public class MixedModeHintsTest extends DseDialectTestBase
{
    private static final int UPGRADED = 1;
    private static final int HCD = 2;
    private static final int KEYS = 20;

    /**
     * This software coordinates while the HCD 1.2 node is down. Its hints files are written at its own messaging
     * version, so every hint is decoded and sent again as a HINT_REQ at 11. To a peer at 11 a hint counts as delivered
     * once sent, as DSE 6 does not acknowledge hints (HintsDispatcher); HCD 1.2 acknowledges it anyway, and the
     * acknowledgement, which no callback waits for, is skipped.
     */
    @Test
    public void hintsFromUpgradedNodeToHcd() throws Throwable
    {
        testCase()
        .runAfterClusterUpgrade(cluster -> {
            assertPeersAtDialect(cluster, UPGRADED, 2);
            hintsFor(cluster, HCD, UPGRADED);
            assertPeersAtDialect(cluster, UPGRADED, 2);
        })
        .run();
    }

    /**
     * An HCD 1.2 node coordinates while the upgraded node is down; the upgraded node then restarts in {@code DSE_6}
     * mode among HCD 1.2 peers.
     */
    @Ignore("HCD 1.2, like Cassandra 3.0 to 4.0 and so presumably DSE 6, dispatches hints only to a peer that gossips its own " +
            "schema version (HintsDispatchTrigger, HintsEndpointProvider.isSameSchemaVersion), and a node of this software in " +
            "DSE_6 mode computes a different schema version for the same schema (checked with nodetool describecluster); the " +
            "plan expects two schema versions for the whole mixed period (compat-mode-design.md, section 6), so these hints " +
            "stay on the HCD 1.2 node until the versions agree. This software has no such check, hence the other direction works.")
    @Test
    public void hintsFromHcdToUpgradedNode() throws Throwable
    {
        testCase()
        .runAfterClusterUpgrade(cluster -> {
            assertPeersAtDialect(cluster, UPGRADED, 2);
            hintsFor(cluster, UPGRADED, HCD);
            assertPeersAtDialect(cluster, UPGRADED, 2);
        })
        .run();
    }

    private static TestCase testCase()
    {
        return dse6TestCase(3, config -> config.set("hinted_handoff_enabled", true)
                                               .set("hints_flush_period_in_ms", 1000))
               .nodesToUpgrade(UPGRADED)
               .setup(cluster -> cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".t (k int PRIMARY KEY, v text)"));
    }

    private static void hintsFor(UpgradeableCluster cluster, int down, int coordinator) throws Exception
    {
        String table = KEYSPACE + ".t";
        cluster.get(down).shutdown().get();
        // the nodes run without gossip, so the coordinator keeps sending to the stopped replica; each mutation it
        // sends there times out and is hinted
        for (int k = 0; k < KEYS; k++)
            cluster.coordinator(coordinator).execute("INSERT INTO " + table + " (k, v) VALUES (?, ?)", ONE, k, "v" + k);
        // the third replica got the writes directly
        int other = 6 - down - coordinator;
        awaitAsserted(() -> assertRows(cluster.get(other).executeInternal("SELECT count(*) FROM " + table), row((long) KEYS)));

        cluster.get(down).startup();
        assertRows(cluster.get(down).executeInternal("SELECT count(*) FROM " + table), row(0L));
        // the dispatch of the in-JVM nodes is off without gossip: start it on the coordinator, once
        startHintsDispatch(coordinator);
        // the coordinator's hints reach the restarted replica; nothing else sends it these rows (the dispatcher looks
        // for hints every ten seconds)
        awaitAsserted(120, () -> assertRows(cluster.get(down).executeInternal("SELECT count(*) FROM " + table), row((long) KEYS)));
        for (int k = 0; k < KEYS; k++)
            assertRows(cluster.get(down).executeInternal("SELECT v FROM " + table + " WHERE k = ?", k), row("v" + k));
    }
}
