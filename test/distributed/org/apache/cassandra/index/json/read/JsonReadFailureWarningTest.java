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
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.transport.Message;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.SimpleClient;
import org.apache.cassandra.transport.messages.ErrorMessage;
import org.apache.cassandra.transport.messages.QueryMessage;
import org.apache.cassandra.transport.messages.ResultMessage;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * What a client of the native protocol gets when the index of a replica is being built. The coordinators of the test
 * API do not give the warnings of a statement that fails, so the statements are sent to the port of the clients.
 */
public class JsonReadFailureWarningTest extends TestBaseImpl
{
    private static final String INDEX = "docs_index";
    private static final String TABLE = KEYSPACE + ".docs";
    private static final String FILTER = "SELECT k FROM " + TABLE + " WHERE expr(" + INDEX + ", '{}')";
    private static final String COUNT = "SELECT json_index_count(doc) FROM " + TABLE + " WHERE expr(" + INDEX +
                                        ", '{}')";
    private static final String SORT = "SELECT k FROM " + TABLE + " WHERE expr(" + INDEX +
                                       ", '{\"sort\": {\"n\": 1}}') LIMIT 5";

    @BeforeClass
    public static void initializeClient()
    {
        DatabaseDescriptor.clientInitialization();
    }

    @Test
    public void testReplicaThatBuildsItsIndex() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withDynamicPortAllocation(true)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP, NATIVE_PROTOCOL)
                                                                       .set("storage_compatibility_mode", "NONE")
                                                                       .set("json_index",
                                                                            Map.of("allow_create", true,
                                                                                   "sort_searches_quorum", true)))
                                           .start()))
        {
            cluster.schemaChange("CREATE TABLE " + TABLE + " (k int PRIMARY KEY, doc text)");
            cluster.schemaChange("CREATE CUSTOM INDEX " + INDEX + " ON " + TABLE + " (doc) USING 'JsonIndex' " +
                                 "WITH OPTIONS = {'sort_paths': 'n'}");
            IInvokableInstance coordinator = cluster.get(1);
            InetSocketAddress replica = cluster.get(2).config().broadcastAddress();
            awaitStatus(coordinator, replica, Index.Status.BUILD_SUCCEEDED);
            Awaitility.await().atMost(1, TimeUnit.MINUTES).untilAsserted(() -> {
                for (String query : List.of(FILTER, COUNT, SORT))
                    for (Message.Response response : execute(coordinator, query))
                        assertThat(response).as(query).isInstanceOf(ResultMessage.class);
            });

            cluster.get(2).runOnInstance(() -> {
                SecondaryIndexManager indexes = Keyspace.open(KEYSPACE).getColumnFamilyStore("docs").indexManager;
                indexes.reportIndexBuilding(indexes.getIndexByName(INDEX));
            });
            // the coordinator knows, and asks nobody
            awaitStatus(coordinator, replica, Index.Status.FULL_REBUILD_STARTED);
            for (String query : List.of(FILTER, COUNT, SORT))
                assertRefused(coordinator, query);

            // it does not know, and the replica refuses; a count needs no second replica
            coordinator.runOnInstance(() -> forgetStatus(replica));
            for (String query : List.of(FILTER, SORT))
                assertRefused(coordinator, query);
            awaitStatus(coordinator, replica, Index.Status.UNKNOWN);
        }
    }

    private static void assertRefused(IInvokableInstance coordinator, String query)
    {
        List<Message.Response> responses = execute(coordinator, query);
        for (Message.Response response : responses)
        {
            assertThat(response).as(query).isInstanceOf(ErrorMessage.class);
            assertThat(((ErrorMessage) response).error).as(query).isInstanceOf(ReadFailureException.class);
            assertThat(response.getWarnings()).as(query)
                .containsExactly("The read of the JSON index " + INDEX + " failed: INDEX_BUILD_IN_PROGRESS");
        }
        assertThat(reasons(responses.get(0))).as(query).isEmpty();
        assertThat(reasons(responses.get(1))).as(query).containsExactly(RequestFailureReason.INDEX_BUILD_IN_PROGRESS);
    }

    private static Collection<RequestFailureReason> reasons(Message.Response response)
    {
        return ((ReadFailureException) ((ErrorMessage) response).error).failureReasonByEndpoint.values();
    }

    /** @return the responses to a client of version 4 and to one of version 5 */
    private static List<Message.Response> execute(IInvokableInstance coordinator, String query)
    {
        String address = coordinator.config().broadcastAddress().getAddress().getHostAddress();
        int port = coordinator.config().getInt("native_transport_port");
        List<Message.Response> responses = new ArrayList<>();
        for (ProtocolVersion version : List.of(ProtocolVersion.V4, ProtocolVersion.V5))
        {
            try (SimpleClient client = SimpleClient.builder(address, port).protocolVersion(version).build()
                                                   .connect(false))
            {
                QueryOptions options = QueryOptions.forInternalCalls(ConsistencyLevel.QUORUM, List.of());
                responses.add(client.execute(new QueryMessage(query, options), false));
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }
        return responses;
    }

    private static void awaitStatus(IInvokableInstance on, InetSocketAddress of, Index.Status status)
    {
        String expected = status.name();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> expected.equals(on.callOnInstance(
            () -> IndexStatusManager.instance.getIndexStatus(InetAddressAndPort.getByAddress(of), KEYSPACE, INDEX)
                                             .name())));
    }

    private static void forgetStatus(InetSocketAddress replica)
    {
        IndexStatusManager manager = IndexStatusManager.instance;
        synchronized (manager)
        {
            manager.peerIndexStatus.get(InetAddressAndPort.getByAddress(replica)).remove(KEYSPACE + '.' + INDEX);
        }
    }
}
