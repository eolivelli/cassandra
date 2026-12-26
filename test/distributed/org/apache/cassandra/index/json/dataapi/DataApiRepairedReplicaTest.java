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

package org.apache.cassandra.index.json.dataapi;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.Test;

import com.datastax.driver.core.ConsistencyLevel;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.net.Verb;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The index of a replica that missed writes and gets them later, from the hints or from the repair of a read.
 */
public class DataApiRepairedReplicaTest extends DataApiClusterTester
{
    private static final int ROWS = 60;
    private static final int[] WRITES = { Verb.MUTATION_REQ.id, Verb.PAXOS_PREPARE_REQ.id, Verb.PAXOS_PROPOSE_REQ.id,
                                          Verb.PAXOS_COMMIT_REQ.id };

    /** The documents, by id, and the value of each. */
    private final Map<String, Integer> model = new TreeMap<>();

    @Test
    public void testHintsAndReadRepair() throws Throwable
    {
        // each coordinator asks itself first; the writes that a node misses expire soon, and become hints
        try (Cluster cluster = startCluster(config -> config.set("dynamic_snitch", false)
                                                            .set("write_request_timeout", "1000ms")))
        {
            List<Client> clients = connect(cluster);
            try
            {
                createCollection(clients);
                for (int i = 0; i < ROWS; i++)
                {
                    assertThat(clients.get(i % NODES).insert("d" + i, "'v': " + i % 4)).isTrue();
                    model.put("d" + i, i % 4);
                }
                for (Client client : clients)
                    assertFinds(client, ConsistencyLevel.LOCAL_QUORUM);
                awaitFinds(clients.get(2));

                // hints
                missWrites(cluster, clients, 1);
                Awaitility.await().atMost(90, TimeUnit.SECONDS).until(() -> hasEveryRow(cluster.get(3)));
                assertFinds(clients.get(2), ConsistencyLevel.LOCAL_ONE);
                assertThat(indexStatus(cluster.get(3))).isEqualTo("BUILD_SUCCEEDED");

                // read repair
                for (IInvokableInstance node : cluster)
                    node.nodetoolResult("disablehandoff").asserts().success();
                missWrites(cluster, clients, 2);
                assertThat(hasEveryRow(cluster.get(3))).isFalse();
                Client client = clients.get(0);
                for (int i = 0; i < ROWS; i++)
                    client.session.execute(client.bind(READ, client.key("d" + i))
                                                 .setConsistencyLevel(ConsistencyLevel.ALL)).all();
                assertThat(hasEveryRow(cluster.get(3))).isTrue();
                assertFinds(clients.get(2), ConsistencyLevel.LOCAL_ONE);
                assertThat(indexStatus(cluster.get(3))).isEqualTo("BUILD_SUCCEEDED");
                assertNoErrorLogged(cluster);
            }
            finally
            {
                close(clients);
            }
        }
    }

    /** Writes to every document, without node 3, and finds them through each node before node 3 has the writes. */
    private void missWrites(Cluster cluster, List<Client> clients, int turn)
    {
        IMessageFilters.Filter lost = cluster.filters().verbs(WRITES).to(3).drop();
        for (int i = 0; i < ROWS; i++)
        {
            Client client = clients.get(i % 2);
            String id = "d" + i;
            if (!model.containsKey(id))
            {
                assertThat(client.insert(id, "'v': " + i % 4)).isTrue();
                model.put(id, i % 4);
            }
            else if (i % 5 == turn)
            {
                assertThat(client.delete(id, client.version(id))).isTrue();
                model.remove(id);
            }
            else
            {
                int value = (model.get(id) + 1) % 4;
                assertThat(client.update(id, "'v': " + value, client.version(id))).isTrue();
                model.put(id, value);
            }
        }
        for (Client client : clients)
            assertFinds(client, ConsistencyLevel.LOCAL_QUORUM);
        // the replica of the node alone does not have them
        assertThat(finds(clients.get(2), ConsistencyLevel.LOCAL_ONE)).isNotEqualTo(model);
        lost.off();
    }

    /** @return whether the node has the last version of every document, and none that is deleted */
    private boolean hasEveryRow(IInvokableInstance node)
    {
        Object[][] rows = node.executeInternal("SELECT doc_json FROM " + TABLE);
        List<String> documents = new ArrayList<>();
        for (Object[] row : rows)
            documents.add((String) row[0]);
        List<String> expected = new ArrayList<>();
        model.forEach((id, value) -> expected.add(document(id, "'v': " + value)));
        return documents.size() == expected.size() && documents.containsAll(expected);
    }

    /** A write is acknowledged before the third replica has it. */
    private void awaitFinds(Client client)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .untilAsserted(() -> assertFinds(client, ConsistencyLevel.LOCAL_ONE));
    }

    private void assertFinds(Client client, ConsistencyLevel level)
    {
        assertThat(finds(client, level)).as("through node %s at %s", client.node, level).isEqualTo(model);
    }

    private static Map<String, Integer> finds(Client client, ConsistencyLevel level)
    {
        Map<String, Integer> found = new TreeMap<>();
        for (int value = 0; value < 4; value++)
        {
            for (String id : client.findAt(level, fresh("{'v': " + value + '}')))
                assertThat(found.put(id, value)).as(id).isNull();
        }
        return found;
    }
}
