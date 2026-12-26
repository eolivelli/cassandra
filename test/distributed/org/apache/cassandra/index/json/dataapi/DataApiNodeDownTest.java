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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.exceptions.ReadFailureException;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.exceptions.RequestFailureReason;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Writes and finds while a node is down, and after it is back.
 */
public class DataApiNodeDownTest extends DataApiClusterTester
{
    private static final Logger logger = LoggerFactory.getLogger(DataApiNodeDownTest.class);
    private static final int ROWS = 120;

    /** The documents, by id, and the value of each. */
    private final Map<String, Integer> model = new TreeMap<>();

    @Test
    public void testNodeDownAndBack() throws Throwable
    {
        try (Cluster cluster = startCluster(config -> {}))
        {
            List<Client> clients = connect(cluster);
            try
            {
                createCollection(clients);
                for (int i = 0; i < ROWS; i++)
                    insert(clients.get(i % NODES), "d" + i, i % 4);
                for (Client client : clients)
                    assertFinds(client);

                clients.remove(2).close();
                ClusterUtils.stopUnchecked(cluster.get(3));
                ClusterUtils.awaitRingStatus(cluster.get(1), cluster.get(3), "Down");
                ClusterUtils.awaitRingStatus(cluster.get(2), cluster.get(3), "Down");
                for (int i = 0; i < ROWS; i++)
                {
                    Client writer = clients.get(i % 2);
                    write(writer, i);
                    if (i % 4 == 0)
                        assertFinds(clients.get((i / 4) % 2));
                }

                cluster.get(3).startup();
                clients.add(new Client(cluster, 3));
                for (int i = 0; i < 2; i++)
                    ClusterUtils.awaitRingStatus(cluster.get(i + 1), cluster.get(3), "Up");
                ClusterUtils.awaitRingStatus(cluster.get(3), cluster.get(1), "Up");
                ClusterUtils.awaitRingStatus(cluster.get(3), cluster.get(2), "Up");
                logger.info("The index of the node that is back: {}", indexStatus(cluster.get(3)));
                for (int i = 0; i < ROWS; i++)
                {
                    write(clients.get(i % NODES), i);
                    if (i % 4 == 0)
                        assertFinds(clients.get((i / 4) % NODES));
                }
                // the hints
                Awaitility.await().atMost(1, TimeUnit.MINUTES)
                          .until(() -> rows(cluster.get(3)) == model.size());
                for (Client client : clients)
                    assertFinds(client);
                logger.info("The index of the node that is back: {}", indexStatus(cluster.get(3)));

                // only one replica serves now, unless the index of the third node is built
                clients.remove(1).close();
                ClusterUtils.stopUnchecked(cluster.get(2));
                ClusterUtils.awaitRingStatus(cluster.get(1), cluster.get(2), "Down");
                ClusterUtils.awaitRingStatus(cluster.get(3), cluster.get(2), "Down");
                for (int i = 0; i < 10; i++)
                {
                    for (Client client : clients)
                    {
                        assertThat(client.findAt(ConsistencyLevel.LOCAL_ONE, fresh("{'v': 1}")))
                        .containsExactlyInAnyOrderElementsOf(expected(1));
                        try
                        {
                            assertThat(client.find(fresh("{'v': 1}")))
                            .containsExactlyInAnyOrderElementsOf(expected(1));
                        }
                        catch (ReadFailureException e)
                        {
                            assertThat(e.getFailuresMap().values())
                            .containsOnly(RequestFailureReason.INDEX_BUILD_IN_PROGRESS.code);
                        }
                        // the reads by key need no index
                        String id = model.keySet().iterator().next();
                        String filter = "{'v': " + model.get(id) + '}';
                        assertThat(ids(client.execute(FIND_BY_KEY, client.key(id), filter(filter))))
                        .containsExactly(id);
                    }
                }
                assertNoErrorLogged(cluster);
            }
            finally
            {
                close(clients);
            }
        }
    }

    private static int rows(IInvokableInstance node)
    {
        return node.executeInternal("SELECT key FROM " + TABLE).length;
    }

    private void insert(Client client, String id, int value)
    {
        assertThat(client.insert(id, "'v': " + value)).isTrue();
        model.put(id, value);
    }

    /** Inserts, updates or deletes a document. */
    private void write(Client client, int i)
    {
        String id = "d" + i;
        Integer value = model.get(id);
        if (value == null)
        {
            insert(client, id, i % 4);
        }
        else if (i % 5 == 0)
        {
            assertThat(client.delete(id, client.version(id))).isTrue();
            model.remove(id);
        }
        else
        {
            int next = (value + 1) % 4;
            assertThat(client.update(id, "'v': " + next, client.version(id))).isTrue();
            model.put(id, next);
        }
    }

    private void assertFinds(Client client)
    {
        for (int value = 0; value < 4; value++)
            assertThat(client.find(fresh("{'v': " + value + '}'))).as("value %s through node %s", value, client.node)
                                                                  .containsExactlyInAnyOrderElementsOf(expected(value));
    }

    private List<String> expected(int value)
    {
        List<String> ids = new ArrayList<>();
        model.forEach((id, v) -> {
            if (v == value)
                ids.add(id);
        });
        return ids;
    }
}
