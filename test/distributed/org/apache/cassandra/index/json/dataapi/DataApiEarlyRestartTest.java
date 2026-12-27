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

import java.util.List;

import org.junit.Test;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.exceptions.ReadFailureException;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.exceptions.RequestFailureReason;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Two nodes restart without the journal of their index, the second one before the index of the first is built again,
 * which the operator must not do: the finds that need two replicas are refused until one of the two indexes is built.
 */
public class DataApiEarlyRestartTest extends DataApiClusterTester
{
    private static final int GROUPS = 200;
    private static final int GROUP_SIZE = 50;

    @Test
    public void testSecondRestartBeforeTheIndexIsBuilt() throws Throwable
    {
        try (Cluster cluster = startCluster(config -> {}))
        {
            List<Client> clients = connect(cluster);
            try
            {
                createCollection(clients);
                load(cluster, clients.get(0), GROUPS, GROUP_SIZE);
                // until every replica finds the documents, also without waiting for a refresh
                assertThat(clients.get(0).findAt(ConsistencyLevel.ALL, fresh("{'group': 0}"))).hasSize(GROUP_SIZE);
                assertServes(clients.get(0));

                for (int node = 2; node <= NODES; node++)
                    slowBuilds(cluster.get(node));
                clients.remove(2).close();
                ClusterUtils.stopUnchecked(cluster.get(3));
                awaitSeen(cluster, 3, "Down");
                startWithoutJournal(cluster.get(3));
                awaitSeen(cluster, 3, "Up");
                assertThat(indexStatus(cluster.get(3))).isEqualTo("FULL_REBUILD_STARTED");
                clients.add(new Client(cluster, 3));
                for (Client client : clients)
                    assertServes(client);

                clients.remove(1).close();
                ClusterUtils.stopUnchecked(cluster.get(2));
                awaitSeen(cluster, 2, "Down");
                for (Client client : clients)
                    assertRefuses(client);

                startWithoutJournal(cluster.get(2));
                awaitSeen(cluster, 2, "Up");
                clients.add(new Client(cluster, 2));
                for (Client client : clients)
                    assertRefuses(client);
                for (int node = 2; node <= NODES; node++)
                    assertThat(indexStatus(cluster.get(node))).isEqualTo("FULL_REBUILD_STARTED");

                // one of the two is enough
                endBuild(cluster.get(3));
                for (Client client : clients)
                    awaitBuilt(client, cluster.get(3));
                for (Client client : clients)
                    assertServes(client);
                assertThat(indexStatus(cluster.get(2))).isEqualTo("FULL_REBUILD_STARTED");
                endBuild(cluster.get(2));
                awaitBuilt(clients.get(0), cluster.get(2));
                assertNoErrorLogged(cluster);
            }
            finally
            {
                close(clients);
            }
        }
    }

    private static void assertServes(Client client)
    {
        for (int group = 0; group < 10; group++)
        {
            String filter = "{'group': " + group + '}';
            for (String expression : new String[]{ fresh(filter), filter(filter) })
                assertThat(client.find(expression)).as("through node %s", client.node)
                                                   .doesNotHaveDuplicates().hasSize(GROUP_SIZE);
        }
    }

    /** At {@code LOCAL_ONE} the first node, whose index is built, serves the clients of all the nodes. */
    private static void assertRefuses(Client client)
    {
        for (int group = 0; group < 10; group++)
        {
            String expression = filter("{'group': " + group + '}');
            assertThatThrownBy(() -> client.find(expression))
            .isInstanceOfSatisfying(ReadFailureException.class,
                                    e -> assertThat(e.getFailuresMap().values())
                                         .containsOnly(RequestFailureReason.INDEX_BUILD_IN_PROGRESS.code));
            assertThat(client.findAt(ConsistencyLevel.LOCAL_ONE, expression)).as("through node %s", client.node)
                                                                            .doesNotHaveDuplicates()
                                                                            .hasSize(GROUP_SIZE);
        }
        // the reads by key need no index
        assertThat(ids(client.execute(FIND_BY_KEY, client.key("loaded1"), filter("{'group': 1}")))).hasSize(1);
    }
}
