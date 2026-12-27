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
import java.util.Map;
import java.util.concurrent.TimeUnit;

import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Collections with the option {@code indexing} of the Data API, whose list is an option of the index.
 */
public class DataApiIndexingTest extends DataApiClusterTester
{
    private static final String COUNT = "SELECT json_index_count(doc_json) FROM " + TABLE + " WHERE expr(\"" + INDEX +
                                        "\", ?)";
    private static final String STREET = "{'address': {'street': '1 banana street'}}";

    private Cluster cluster;
    private List<Client> clients;

    @Before
    public void startCluster() throws Throwable
    {
        cluster = startCluster(config -> config.set("json_index", Map.of("allow_create", true)));
        clients = connect(cluster);
    }

    @After
    public void stopCluster()
    {
        close(clients);
        cluster.close();
    }

    private void createCollection(String options)
    {
        clients.get(0).session.execute(CREATE_TABLE);
        clients.get(0).session.execute(CREATE_INDEX + " WITH OPTIONS = {" + options + ", 'id_format': 'data_api'}");
        clients.forEach(Client::awaitServing);
    }

    private void assertFound(String filter, String... ids)
    {
        for (Client client : clients)
        {
            assertThat(client.find(fresh(filter))).as("%s through node %d", filter, client.node)
                                                  .containsExactlyInAnyOrder(ids);
            assertThat(client.execute(COUNT, fresh(filter)).one().getLong(0)).as("%s through node %d", filter,
                                                                                  client.node)
                                                                              .isEqualTo(ids.length);
        }
    }

    private void assertRefused(String expression, String message)
    {
        for (Client client : clients)
            assertThatThrownBy(() -> client.find(expression.replace('\'', '"')))
            .isInstanceOf(InvalidQueryException.class)
            .hasMessage("The expression of the JSON index " + INDEX + ": " + message);
    }

    /** What the node has itself, of the rows that are not flushed and of the others. */
    private static void assertFoundByNode(IInvokableInstance node)
    {
        assertThat(rows(node, "{'address': {'street': '3 kiwi street'}}")).isEqualTo(1);
        assertThat(rows(node, "{'address': {}}")).isEqualTo(1);
        assertThat(rows(node, STREET)).isEqualTo(2);
        assertThat(rows(node, "{'address': {'street': '2 orange street'}}")).isEqualTo(1);
    }

    private static int rows(IInvokableInstance node, String filter)
    {
        return node.executeInternal("SELECT key FROM " + TABLE + " WHERE expr(\"" + INDEX + "\", '" + fresh(filter) +
                                    "')").length;
    }

    private void assertDenied()
    {
        // the object without its denied member, as the index has it
        assertFound(STREET, "1", "2");
        assertFound("{'address': {'$in': [{'street': '1 banana street'}]}}", "1", "2");
        assertFound("{'address': {'$ne': {'street': '1 banana street'}}}", "3", "4");
        assertFound("{'address.street': '2 orange street'}", "3");
        assertFound("{'address': {'$exists': true}, 'name': {'$gte': 'c'}}", "3");
    }

    @Test
    public void testDeny() throws Throwable
    {
        createCollection("'excluded_paths': 'address.city', 'sort_paths': 'name'");
        Client client = clients.get(0);
        assertThat(client.insert("1", "'name': 'a', 'address': {'street': '1 banana street', 'city': 'monkey town'}"))
        .isTrue();
        assertThat(client.insert("2", "'name': 'b', 'address': {'street': '1 banana street'}")).isTrue();
        assertThat(client.insert("3", "'name': 'c', 'address': {'city': 'x', 'street': '2 orange street'}")).isTrue();
        assertThat(client.insert("4", "'name': 'd'")).isTrue();
        assertDenied();

        assertRefused(filter("{'address.city': 'monkey town'}"),
                      "Path that is not indexed, at path 'filter.address&.city'");
        assertRefused(filter("{'address.city': {'$exists': true}}"),
                      "Path that is not indexed, at path 'filter.address&.city'");
        assertRefused(filter("{'address': {'$in': [{'street': '1 banana street', 'city': 'monkey town'}]}}"),
                      "Member that is not indexed, at path 'filter.address.$in.0.city'");
        assertRefused("{'sort': {'address.city': 1}}", "Path that is not indexed, at path 'sort.address&.city'");
        String sorted = "{'refresh': 'wait_for', 'sort': {'name': -1}, 'filter': " + STREET + '}';
        assertThat(ids(client.execute(FIND + " LIMIT 10", sorted.replace('\'', '"')))).containsExactly("2", "1");

        // the node keeps its index, and writes again from the commit log the rows that were not flushed
        IInvokableInstance node = cluster.get(3);
        node.flush(KEYSPACE);
        assertThat(client.insert("5", "'name': 'e', 'address': {'city': [1], 'street': '3 kiwi street'}")).isTrue();
        assertThat(client.update("4", "'name': 'd', 'address': {'city': 'y'}", client.version("4"))).isTrue();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).untilAsserted(() -> assertFoundByNode(node));
        clients.remove(2).close();
        long stop = node.logs().mark();
        ClusterUtils.stopAbrupt(cluster, node);
        awaitSeen(cluster, 3, "Down");
        node.startup();
        awaitSeen(cluster, 3, "Up");
        Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions().untilAsserted(() -> assertFoundByNode(node));
        assertThat(node.logs().grep(stop, "with what they held at the last stop").getResult()).isNotEmpty();
        assertThat(node.logs().grep(stop, "Building the JSON index|is built again from").getResult()).isEmpty();
        clients.add(new Client(cluster, 3));
        Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                  .untilAsserted(() -> assertFound("{'address': {'street': '3 kiwi street'}}", "5"));
        assertThat(client.delete("5", client.version("5"))).isTrue();
        assertThat(client.update("4", "'name': 'd'", client.version("4"))).isTrue();
        assertDenied();
        assertNoErrorLogged(cluster);
    }

    @Test
    public void testAllow()
    {
        createCollection("'indexed_paths': '_id, name, value, indexed'");
        Client client = clients.get(0);
        assertThat(client.insert("1", "'name': 'a', 'indexed': {'x': 1}, 'notIndexed': {'y': 1}")).isTrue();
        String bigArray = "[" + "'x', ".repeat(1009) + "'x']";
        assertThat(client.update("1", "'name': 'a', 'indexed': {'x': 1}, 'notIndexed': {'bigArray': " + bigArray + '}',
                                 client.version("1"))).isTrue();
        assertThatThrownBy(() -> client.update("1", "'name': 'a', 'indexed': {'bigArray': " + bigArray + '}',
                                               client.version("1")))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessage("Invalid document for the JSON index " + INDEX + ": Array of 1010 elements, more than 1000 at " +
                    "path 'indexed.bigArray'");

        assertFound("{'indexed': {'x': 1}}", "1");
        assertFound("{'name': 'a', 'value': {'$exists': false}}", "1");
        assertRefused(filter("{'notIndexed': {'$exists': true}}"),
                      "Path that is not indexed, at path 'filter.notIndexed'");
        assertRefused("{'sort': {'notIndexed.y': 1}}",
                      "Path that is not indexed, at path 'sort.notIndexed&.y'");
        assertNoErrorLogged(cluster);
    }
}
