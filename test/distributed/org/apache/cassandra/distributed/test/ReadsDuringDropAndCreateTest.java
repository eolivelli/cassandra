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
import java.util.regex.Pattern;

import org.awaitility.Awaitility;
import org.junit.AfterClass;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.datastax.driver.core.BoundStatement;
import com.datastax.driver.core.CloseFuture;
import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.SocketOptions;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import com.datastax.driver.core.exceptions.NoHostAvailableException;
import com.datastax.driver.core.exceptions.QueryConsistencyException;
import com.datastax.driver.core.exceptions.ReadFailureException;
import com.datastax.driver.core.exceptions.WriteFailureException;
import com.datastax.driver.core.policies.FallthroughRetryPolicy;
import com.datastax.driver.core.policies.RoundRobinPolicy;
import com.datastax.driver.core.policies.WhiteListPolicy;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.StorageProxy;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Reads and conditional writes through every node while a table and its index are dropped and created again, alone or
 * with their keyspace. A request succeeds, or fails because the keyspace, the table or the index does not exist: a
 * server error would make a driver close its connection.
 */
public class ReadsDuringDropAndCreateTest extends TestBaseImpl
{
    private static final Logger logger = LoggerFactory.getLogger(ReadsDuringDropAndCreateTest.class);
    private static final int NODES = 3;
    private static final int ROUNDS = 5;
    private static final int ROWS = 20;
    protected static final String TABLE = KEYSPACE + ".t";
    private static final String CREATE_KEYSPACE = "CREATE KEYSPACE " + KEYSPACE + " WITH replication = " +
                                                  "{'class': 'SimpleStrategy', 'replication_factor': " + NODES + '}';
    private static final String READ = "SELECT k, v FROM " + TABLE + " WHERE k = ?";
    // what a request can find during a round
    private static final Pattern DROPPED = Pattern.compile("(keyspace|table) \\S+ does not exist|" +
                                                           "Cannot find table, it may have been dropped|" +
                                                           "Could not find a keyspace " + KEYSPACE + '|' +
                                                           "index t_v_idx not found|The index t_v_idx was dropped");

    private static Cluster cluster;

    @AfterClass
    public static void closeCluster()
    {
        if (cluster != null)
            cluster.close();
    }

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

    /** @return whether the message is the one of the index query on a table without its index */
    protected boolean isRefusalWithoutIndex(String message)
    {
        return message.contains("use ALLOW FILTERING");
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

    /** @return the bound value with which the index query also finds the rows written just before it */
    protected String indexQueryValueAfterWrites()
    {
        return indexQueryValue();
    }

    @Test
    public void testDropTable() throws Throwable
    {
        testDropAndCreate(Config.PaxosVariant.v1, false);
    }

    @Test
    public void testDropTableWithPaxosV2() throws Throwable
    {
        testDropAndCreate(Config.PaxosVariant.v2, false);
    }

    @Test
    public void testDropKeyspace() throws Throwable
    {
        testDropAndCreate(Config.PaxosVariant.v1, true);
    }

    private void testDropAndCreate(Config.PaxosVariant paxos, boolean dropKeyspace) throws Throwable
    {
        // the cluster is started once, by the first test
        if (cluster == null)
            cluster = init(Cluster.build(NODES)
                                  .withDynamicPortAllocation(true)
                                  .withTokenCount(8)
                                  .withConfig(config -> {
                                      config.with(NETWORK, GOSSIP, NATIVE_PROTOCOL);
                                      configure(config);
                                  })
                                  .start());
        String variant = paxos.name();
        cluster.forEach(() -> StorageProxy.instance.setPaxosVariant(variant));

        List<Client> clients = connect(cluster);
        // a driver closes a connection after some errors: the threads that read have sessions of their own
        List<Client> readers = connect(cluster);
        ExecutorService executor = Executors.newFixedThreadPool(NODES);
        AtomicBoolean stop = new AtomicBoolean();
        Map<String, Integer> outcomes = new ConcurrentHashMap<>();
        Map<String, Integer> unexpected = new ConcurrentHashMap<>();
        try
        {
            // the table of the previous test
            clients.get(0).session.execute("DROP TABLE IF EXISTS " + TABLE);
            awaitDropped();
            create(clients);
            long[] marks = new long[NODES];
            for (int i = 0; i < NODES; i++)
                marks[i] = cluster.get(i + 1).logs().mark();
            List<Future<?>> reads = new ArrayList<>();
            for (Client reader : readers)
                reads.add(executor.submit(() -> requestUntil(stop, reader, outcomes, unexpected)));

            for (int round = 0; round < ROUNDS; round++)
            {
                Client client = clients.get(round % NODES);
                for (int i = 0; i < ROWS; i++)
                    client.execute("INSERT INTO " + TABLE + " (k, v) VALUES (?, ?)", i, value());
                // the index has rows to return when it is dropped
                assertThat(client.execute(indexQuery(), indexQueryValueAfterWrites()).all()).hasSize(ROWS);
                if (dropKeyspace)
                {
                    client.session.execute("DROP KEYSPACE " + KEYSPACE);
                    awaitDropped();
                    clients.get(0).session.execute(CREATE_KEYSPACE);
                }
                else
                {
                    client.session.execute("DROP TABLE " + TABLE);
                    awaitDropped();
                }
                create(clients);
            }
            stop.set(true);
            for (Future<?> read : reads)
                read.get();

            assertThat(unexpected).isEmpty();
            assertThat(outcomes).containsKeys("rows of INDEX", "rows of KEY", "rows of SERIAL", "rows of UPDATE");
            assertThat(errors(cluster, marks)).isEmpty();
        }
        finally
        {
            stop.set(true);
            executor.shutdown();
            logger.info("Requests: {}, unexpected: {}", outcomes, unexpected);
            // all at once: a driver waits for a while when it closes
            List<CloseFuture> closes = new ArrayList<>();
            clients.forEach(client -> closes.add(client.driver.closeAsync()));
            readers.forEach(reader -> closes.add(reader.driver.closeAsync()));
            for (CloseFuture close : closes)
                close.get();
        }
    }

    /**
     * Waits until no node has the table, so that any of them can create it again: the agreement that a driver waits for
     * after the drop can be that on the schema before it.
     */
    private static void awaitDropped()
    {
        for (IInvokableInstance node : cluster)
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> node.callOnInstance(() -> Schema.instance.getTableMetadata(KEYSPACE, "t") == null));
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

    private enum Kind
    {
        INDEX, KEY, SERIAL, UPDATE;

        /**
         * The clients contend for the same rows, so that a proposal can be accepted by some replicas only, with or
         * without a drop. The first version of Paxos also waits for the timeout when the replicas refuse a round.
         */
        boolean isPaxos()
        {
            return this == SERIAL || this == UPDATE;
        }
    }

    private ResultSet execute(Client client, Kind kind, int key)
    {
        switch (kind)
        {
            case INDEX:
                return client.execute(indexQuery(), indexQueryValue());
            case KEY:
                return client.execute(READ, key);
            case SERIAL:
                return client.executeAt(ConsistencyLevel.SERIAL, READ, key);
            default:
                return client.execute("UPDATE " + TABLE + " SET v = ? WHERE k = ? IF EXISTS", value(), key);
        }
    }

    private void requestUntil(AtomicBoolean stop, Client client, Map<String, Integer> outcomes,
                              Map<String, Integer> unexpected)
    {
        Kind[] kinds = Kind.values();
        for (int i = 0; !stop.get(); i++)
        {
            Kind kind = kinds[i % kinds.length];
            String of = " of " + kind;
            try
            {
                ResultSet result = execute(client, kind, i % ROWS);
                int count = result.all().size();
                int most = kind == Kind.INDEX ? ROWS : 1;
                // a conditional update returns a row also when there is nothing to update
                boolean found = kind == Kind.UPDATE ? result.wasApplied() : count > 0;
                add(count <= most ? outcomes : unexpected, (found ? "rows" : "no rows") + of);
            }
            catch (ReadFailureException e)
            {
                addFailure(outcomes, unexpected, e.getFailuresMap().values(), of);
            }
            catch (WriteFailureException e)
            {
                addFailure(outcomes, unexpected, e.getFailuresMap().values(), of);
            }
            catch (QueryConsistencyException e)
            {
                // a timeout, or a proposal whose result is unknown
                add(kind.isPaxos() ? outcomes : unexpected, e.getClass().getSimpleName() + of);
            }
            catch (InvalidQueryException | NoHostAvailableException e)
            {
                // a driver prepares a statement again when the schema changes, and hides the class of the error
                String message = e.getMessage();
                boolean invalid = e instanceof InvalidQueryException || message.contains("got ERROR INVALID");
                boolean expected = DROPPED.matcher(message).find()
                                   || kind == Kind.INDEX && isRefusalWithoutIndex(message);
                add(invalid && expected ? outcomes : unexpected, message.replaceAll("[0-9a-f-]{36}", "ID") + of);
            }
            catch (Throwable t)
            {
                add(unexpected, t + of);
            }
        }
    }

    private static void addFailure(Map<String, Integer> outcomes, Map<String, Integer> unexpected,
                                   Collection<Integer> reasons, String of)
    {
        add(reasons.contains(RequestFailureReason.UNKNOWN.code) ? unexpected : outcomes, "failure " + reasons + of);
    }

    private static void add(Map<String, Integer> counts, String what)
    {
        counts.merge(what, 1, Integer::sum);
    }

    /** A client does not see every error of a node. */
    private static List<String> errors(Cluster cluster, long[] marks)
    {
        List<String> errors = new ArrayList<>();
        for (int i = 0; i < NODES; i++)
            errors.addAll(cluster.get(i + 1).logs().grep(marks[i], "^ERROR").getResult());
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
    }
}
