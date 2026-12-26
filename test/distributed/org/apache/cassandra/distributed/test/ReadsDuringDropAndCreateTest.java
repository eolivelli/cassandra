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

package org.apache.cassandra.distributed.test;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.awaitility.Awaitility;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.datastax.driver.core.BoundStatement;
import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.SocketOptions;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import com.datastax.driver.core.exceptions.NoHostAvailableException;
import com.datastax.driver.core.exceptions.ReadFailureException;
import com.datastax.driver.core.policies.FallthroughRetryPolicy;
import com.datastax.driver.core.policies.RoundRobinPolicy;
import com.datastax.driver.core.policies.WhiteListPolicy;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.exceptions.RequestFailureReason;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Reads through every node while a table and its index are dropped and created again. A read returns rows, or fails
 * because the table or the index does not exist: a server error would make a driver close its connection.
 */
public class ReadsDuringDropAndCreateTest extends TestBaseImpl
{
    private static final Logger logger = LoggerFactory.getLogger(ReadsDuringDropAndCreateTest.class);
    private static final int NODES = 3;
    private static final int ROUNDS = 8;
    private static final int ROWS = 20;
    protected static final String TABLE = KEYSPACE + ".t";

    protected void configure(IInstanceConfig config)
    {
    }

    protected String createIndex()
    {
        return "CREATE CUSTOM INDEX t_v_idx ON " + TABLE + " (v) USING 'StorageAttachedIndex'";
    }

    /** @return the value of the indexed column of every row */
    protected String value()
    {
        return "a";
    }

    /** @return a query through the index, with a bind marker */
    protected String indexQuery()
    {
        return "SELECT k, v FROM " + TABLE + " WHERE v = ?";
    }

    /** @return the bound value with which the index query finds every row */
    protected String indexQueryValue()
    {
        return "a";
    }

    @Test
    public void testReadsDuringDropAndCreate() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(NODES)
                                           .withDynamicPortAllocation(true)
                                           .withTokenCount(8)
                                           .withConfig(config -> {
                                               config.with(NETWORK, GOSSIP, NATIVE_PROTOCOL);
                                               configure(config);
                                           })
                                           .start()))
        {
            List<Client> clients = connect(cluster);
            // a driver closes a connection after some errors: the threads that read have sessions of their own
            List<Client> readers = connect(cluster);
            ExecutorService executor = Executors.newFixedThreadPool(NODES);
            AtomicBoolean stop = new AtomicBoolean();
            Map<String, Integer> outcomes = new ConcurrentHashMap<>();
            Map<String, Integer> unexpected = new ConcurrentHashMap<>();
            try
            {
                create(clients);
                List<Future<?>> reads = new ArrayList<>();
                for (Client reader : readers)
                    reads.add(executor.submit(() -> readUntil(stop, reader, outcomes, unexpected)));

                for (int round = 0; round < ROUNDS; round++)
                {
                    Client client = clients.get(round % NODES);
                    for (int i = 0; i < ROWS; i++)
                        client.execute("INSERT INTO " + TABLE + " (k, v) VALUES (?, ?)", i, value());
                    client.session.execute("DROP TABLE " + TABLE);
                    create(clients);
                }
                stop.set(true);
                for (Future<?> read : reads)
                    read.get();

                assertThat(unexpected).isEmpty();
                assertThat(outcomes).containsKey("rows");
                assertThat(errors(cluster)).isEmpty();
            }
            finally
            {
                stop.set(true);
                executor.shutdown();
                logger.info("Reads: {}, unexpected: {}", outcomes, unexpected);
                clients.forEach(Client::close);
                readers.forEach(Client::close);
            }
        }
    }

    private void create(List<Client> clients)
    {
        Session session = clients.get(0).session;
        session.execute("CREATE TABLE " + TABLE + " (k int PRIMARY KEY, v text)");
        session.execute(createIndex());
        // until every replica serves the index
        for (Client client : clients)
            Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                      .until(() -> client.executeAt(ConsistencyLevel.ALL, indexQuery(), indexQueryValue()) != null);
    }

    private void readUntil(AtomicBoolean stop, Client client, Map<String, Integer> outcomes,
                           Map<String, Integer> unexpected)
    {
        for (int i = 0; !stop.get(); i++)
        {
            try
            {
                ResultSet rows = i % 4 == 0
                                 ? client.execute("SELECT k, v FROM " + TABLE + " WHERE k = ?", i % ROWS)
                                 : client.execute(indexQuery(), indexQueryValue());
                int count = rows.all().size();
                add(count <= ROWS ? outcomes : unexpected, count == 0 ? "no rows" : count <= ROWS ? "rows" : "duplicates");
            }
            catch (ReadFailureException e)
            {
                Collection<Integer> reasons = e.getFailuresMap().values();
                add(reasons.contains(RequestFailureReason.UNKNOWN.code) ? unexpected : outcomes, "failure " + reasons);
            }
            catch (InvalidQueryException e)
            {
                add(outcomes, e.getMessage());
            }
            catch (NoHostAvailableException e)
            {
                // a driver prepares a statement again when the schema changes, and hides the error that it got
                add(e.getMessage().contains("got ERROR INVALID") ? outcomes : unexpected, e.getMessage());
            }
            catch (Throwable t)
            {
                add(unexpected, t.toString());
            }
        }
    }

    private static void add(Map<String, Integer> counts, String what)
    {
        counts.merge(what, 1, Integer::sum);
    }

    /** A client does not see every error of a node. */
    private static List<String> errors(Cluster cluster)
    {
        List<String> errors = new ArrayList<>();
        for (IInvokableInstance node : cluster)
            errors.addAll(node.logs().grep("^ERROR").getResult());
        return errors;
    }

    private static List<Client> connect(Cluster cluster)
    {
        List<Client> clients = new ArrayList<>();
        for (IInvokableInstance node : cluster)
            clients.add(new Client(node.config()));
        return clients;
    }

    /** A driver that sends everything to one node, and retries nothing. */
    private static final class Client
    {
        private final com.datastax.driver.core.Cluster driver;
        private final Session session;
        private final Map<String, PreparedStatement> prepared = new ConcurrentHashMap<>();

        private Client(IInstanceConfig config)
        {
            InetAddress address = config.broadcastAddress().getAddress();
            InetSocketAddress node = new InetSocketAddress(address, config.getInt("native_transport_port"));
            // the reasons of the failures need the protocol V5
            driver = com.datastax.driver.core.Cluster.builder()
                                                     .addContactPointsWithPorts(node)
                                                     .withoutJMXReporting()
                                                     .allowBetaProtocolVersion()
                                                     .withRetryPolicy(FallthroughRetryPolicy.INSTANCE)
                                                     .withSocketOptions(new SocketOptions().setReadTimeoutMillis(60000))
                                                     .withLoadBalancingPolicy(
                                                         new WhiteListPolicy(new RoundRobinPolicy(), List.of(node)))
                                                     .build();
            session = driver.connect();
        }

        private ResultSet execute(String query, Object... values)
        {
            return executeAt(ConsistencyLevel.QUORUM, query, values);
        }

        private ResultSet executeAt(ConsistencyLevel level, String query, Object... values)
        {
            BoundStatement statement = prepared.computeIfAbsent(query, session::prepare).bind(values);
            return session.execute(statement.setConsistencyLevel(level));
        }

        private void close()
        {
            driver.close();
        }
    }
}
