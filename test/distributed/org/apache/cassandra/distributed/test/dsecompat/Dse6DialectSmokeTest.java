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

import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.Test;

import org.apache.cassandra.distributed.api.ConsistencyLevel;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The harness itself: an HCD 1.2 cluster at messaging version 11 writing trie {@code bb}, one node upgraded
 * in place to this software in {@code DSE_6} mode. The first test checks the upgraded node starts on the HCD 1.2
 * files, reports the mode and reads the data; the second that it exchanges messages with the peer at version 11.
 */
public class Dse6DialectSmokeTest extends DseDialectTestBase
{
    @Test
    public void upgradedNodeStartsOnHcd12FilesInDse6Mode() throws Throwable
    {
        dse6TestCase(2)
        .nodesToUpgrade(1)
        .setup(cluster -> {
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".t (k int PRIMARY KEY, v text)");
            for (int i = 0; i < 20; i++)
                cluster.coordinator(1).execute("INSERT INTO " + KEYSPACE + ".t (k, v) VALUES (?, ?)", ConsistencyLevel.ALL, i, "v" + i);
            cluster.get(1).flush(KEYSPACE);
            cluster.get(2).flush(KEYSPACE);
            // both HCD 1.2 nodes gossip the DSE dialect as their messaging version
            String gossip = cluster.get(1).nodetoolResult("gossipinfo").getStdout();
            assertThat(countMatches(gossip, "NET_VERSION:\\d+:" + DSE_DIALECT + "\\b")).isEqualTo(2);
        })
        .runAfterNodeUpgrade((cluster, node) -> {
            String status = compatStatus(cluster, node);
            assertThat(status).contains("Internode compatibility mode : DSE_6");
            assertThat(status).contains("Storage compatibility mode   : HCD_1");
            // the handshake with the HCD 1.2 peer completed at the dialect, so it is recorded at version 11
            assertThat(status).contains("(1 speaking the pre-4.0 dialect)");
            // the schema and the data written before the upgrade are on disk and readable
            Object[][] rows = cluster.get(node).executeInternal("SELECT k, v FROM " + KEYSPACE + ".t WHERE k = 7");
            assertThat(rows).hasNumberOfRows(1);
            assertThat(rows[0][1]).isEqualTo("v7");
        })
        .run();
    }

    @Test
    public void upgradedNodeTalksToTheHcd12Peer() throws Throwable
    {
        dse6TestCase(2)
        .nodesToUpgrade(1)
        .setup(cluster -> cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".t (k int PRIMARY KEY, v text)"))
        .runAfterNodeUpgrade((cluster, node) -> {
            assertThat(compatStatus(cluster, node)).contains("(1 speaking the pre-4.0 dialect)");
            // a write coordinated by the upgraded node reaches the HCD 1.2 replica at version 11 ...
            cluster.coordinator(node).execute("INSERT INTO " + KEYSPACE + ".t (k, v) VALUES (1, 'one')", ConsistencyLevel.ALL);
            assertThat(cluster.get(2).executeInternal("SELECT v FROM " + KEYSPACE + ".t WHERE k = 1")[0][0]).isEqualTo("one");
            // ... and a read coordinated by the HCD 1.2 node reaches the upgraded replica
            cluster.get(node).executeInternal("INSERT INTO " + KEYSPACE + ".t (k, v) VALUES (2, 'two')");
            Object[][] rows = cluster.coordinator(2).execute("SELECT v FROM " + KEYSPACE + ".t WHERE k = 2", ConsistencyLevel.ALL);
            assertThat(rows).hasNumberOfRows(1);
            assertThat(rows[0][0]).isEqualTo("two");
        })
        .run();
    }

    static int countMatches(String text, String regex)
    {
        Matcher matcher = Pattern.compile(regex).matcher(text);
        int count = 0;
        while (matcher.find())
            count++;
        return count;
    }
}
