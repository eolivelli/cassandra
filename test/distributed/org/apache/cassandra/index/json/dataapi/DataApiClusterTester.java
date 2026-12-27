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

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Stream;

import org.awaitility.Awaitility;

import com.datastax.driver.core.BoundStatement;
import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.PagingState;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.ResultSetFuture;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.SocketOptions;
import com.datastax.driver.core.TupleValue;
import com.datastax.driver.core.policies.FallthroughRetryPolicy;
import com.datastax.driver.core.policies.RoundRobinPolicy;
import com.datastax.driver.core.policies.WhiteListPolicy;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusFormat;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.io.util.PathUtils;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A cluster of three nodes with virtual nodes and three replicas, a collection of the Data API, and a client per node
 * that sends the statements of the Data API: prepared, at {@code LOCAL_QUORUM} and {@code LOCAL_SERIAL}.
 */
public abstract class DataApiClusterTester extends TestBaseImpl
{
    static final int NODES = 3;
    static final String INDEX = "Coll_doc_json";
    static final String TABLE = KEYSPACE + ".\"Coll\"";
    private static final String EXPR = "expr(\"" + INDEX + "\", ?)";
    static final String CREATE_TABLE = "CREATE TABLE IF NOT EXISTS " + TABLE + " (key frozen<tuple<tinyint, text>> " +
                                       "PRIMARY KEY, tx_id timeuuid, doc_json text)";
    static final String CREATE_INDEX = "CREATE CUSTOM INDEX IF NOT EXISTS \"" + INDEX + "\" ON " + TABLE +
                                       " (doc_json) USING 'JsonIndex'";
    static final String INSERT = "INSERT INTO " + TABLE + " (key, tx_id, doc_json) VALUES (?, now(), ?) IF NOT EXISTS";
    static final String UPDATE = "UPDATE " + TABLE + " SET tx_id = now(), doc_json = ? WHERE key = ? IF tx_id = ?";
    static final String DELETE = "DELETE FROM " + TABLE + " WHERE key = ? IF tx_id = ?";
    static final String READ = "SELECT key, tx_id, doc_json FROM " + TABLE + " WHERE key = ?";
    static final String FIND = "SELECT key, tx_id, doc_json FROM " + TABLE + " WHERE " + EXPR;
    static final String FIND_BY_KEY = "SELECT key, tx_id, doc_json FROM " + TABLE + " WHERE key = ? AND " + EXPR;
    static final String FIND_BY_KEYS = "SELECT key, tx_id, doc_json FROM " + TABLE + " WHERE key IN ? AND " + EXPR;

    static Cluster startCluster(Consumer<IInstanceConfig> settings) throws Throwable
    {
        return startCluster(Cluster.build(NODES).withTokenCount(8), settings);
    }

    static Cluster startCluster(Cluster.Builder builder, Consumer<IInstanceConfig> settings) throws Throwable
    {
        return startWithPorts(builder.withDynamicPortAllocation(true), settings);
    }

    /** Starts a cluster on the ports of the builder. */
    static Cluster startWithPorts(Cluster.Builder builder, Consumer<IInstanceConfig> settings) throws Throwable
    {
        Cluster cluster = init(builder.withConfig(config -> {
                                          config.with(NETWORK, GOSSIP, NATIVE_PROTOCOL)
                                                .set("storage_compatibility_mode", "NONE")
                                                .set("json_index", Map.of("allow_create", true));
                                          settings.accept(config);
                                      })
                                      .start());
        cluster.schemaChange("ALTER KEYSPACE " + KEYSPACE + " WITH replication = " +
                             "{'class': 'NetworkTopologyStrategy', 'datacenter0': 3}");
        return cluster;
    }

    static void createCollection(List<Client> clients)
    {
        clients.get(0).session.execute(CREATE_TABLE);
        clients.get(0).session.execute(CREATE_INDEX);
        clients.forEach(Client::awaitServing);
    }

    static List<Client> connect(Cluster cluster)
    {
        List<Client> clients = new ArrayList<>();
        for (int node = 1; node <= NODES; node++)
            clients.add(new Client(cluster, node));
        return clients;
    }

    static void close(List<Client> clients)
    {
        clients.forEach(Client::close);
    }

    /** @return the status of the index that the node reports for itself */
    static String indexStatus(IInvokableInstance node)
    {
        return node.callOnInstance(
        () -> String.valueOf(IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(),
                                                                        KEYSPACE, INDEX)));
    }

    /**
     * Inserts documents {@code {"group": g, "tag": "group<g>", ...}}, as many in each group,
     * without conditions, and flushes them.
     */
    static void load(Cluster cluster, Client client, int groups, int groupSize)
    {
        load(cluster, client, groups, groupSize, 300);
    }

    static void load(Cluster cluster, Client client, int groups, int groupSize, int textBytes)
    {
        Random random = new Random(1);
        String insert = "INSERT INTO " + TABLE + " (key, tx_id, doc_json) VALUES (?, now(), ?)";
        Queue<ResultSetFuture> pending = new ArrayDeque<>();
        for (int i = 0; i < groups * groupSize; i++)
        {
            byte[] text = new byte[textBytes];
            random.nextBytes(text);
            String id = "loaded" + i;
            int group = i % groups;
            String members = "'group': " + group + ", 'tag': 'group" + group + "', 'kind': 'document', " +
                             "'text': '" + Base64.getEncoder().encodeToString(text) + '\'';
            pending.add(client.session.executeAsync(client.bind(insert, client.key(id), document(id, members))));
            if (pending.size() > 100)
                pending.remove().getUninterruptibly();
        }
        for (ResultSetFuture write : pending)
            write.getUninterruptibly();
        cluster.forEach(node -> node.flush(KEYSPACE));
    }

    static void awaitSeen(Cluster cluster, int node, String status)
    {
        for (int other = 1; other <= NODES; other++)
        {
            if (other != node && !cluster.get(other).isShutdown())
                ClusterUtils.awaitRingStatus(cluster.get(other), cluster.get(node), status);
        }
    }

    /**
     * Waits as an operator can, with the statuses of the indexes that a node has from gossip, until that node knows
     * that the index of another one is built. {@code nodetool gossipinfo} shows the same.
     */
    static void awaitBuilt(Client observer, IInvokableInstance node)
    {
        InetAddress address = node.config().broadcastAddress().getAddress();
        Awaitility.await().atMost(2, TimeUnit.MINUTES).pollInterval(100, TimeUnit.MILLISECONDS).until(() -> {
            for (Row row : observer.session.execute("SELECT address, index_status FROM system_views.gossip_info"))
            {
                String statuses = row.getString("index_status");
                if (row.getInet("address").equals(address) && statuses != null)
                    return IndexStatusFormat.fromSerializedFormat(statuses)
                                            .get(KEYSPACE + '.' + INDEX) == Index.Status.BUILD_SUCCEEDED;
            }
            return false;
        });
    }

    /**
     * Makes the next builds of the node, which share the throughput of its compactions, last a minute or more, until
     * {@link #endBuild}.
     */
    static void slowBuilds(IInvokableInstance node)
    {
        node.config().set("compaction_throughput", "32KiB/s");
    }

    /**
     * Starts a node that lost the journal of its index while it was down: only a build of the whole table then makes
     * its index whole, as it does not know what its shards have.
     */
    static void startWithoutJournal(IInvokableInstance node) throws IOException
    {
        List<Path> journals = new ArrayList<>();
        for (String data : (String[]) node.config().get("data_file_directories"))
        {
            try (Stream<Path> files = Files.walk(Path.of(data)))
            {
                files.filter(file -> file.getFileName().toString().equals("journal")
                                     && file.getParent().getParent().getFileName().toString().equals("json_index"))
                     .forEach(journals::add);
            }
        }
        assertThat(journals).isNotEmpty();
        for (Path journal : journals)
            PathUtils.deleteRecursive(journal);
        node.startup();
        assertThat(node.logs().grep("WARN.*is built again from the whole table").getResult()).isNotEmpty();
    }

    static void endBuild(IInvokableInstance node)
    {
        node.nodetoolResult("setcompactionthroughput", "0").asserts().success();
    }

    /** The clients do not see every error of a node. */
    static void assertNoErrorLogged(Cluster cluster)
    {
        List<String> errors = new ArrayList<>();
        for (IInvokableInstance node : cluster)
        {
            if (!node.isShutdown())
                errors.addAll(node.logs().grep("^ERROR").getResult());
        }
        assertThat(errors).as("errors in the logs").isEmpty();
    }

    static String document(String id, String members)
    {
        return "{\"_id\": \"" + id + "\", " + members.replace('\'', '"') + '}';
    }

    static String filter(String filter)
    {
        return "{\"filter\": " + filter.replace('\'', '"') + '}';
    }

    /** A filter whose query sees the writes acknowledged before it. */
    static String fresh(String filter)
    {
        return "{\"filter\": " + filter.replace('\'', '"') + ", \"refresh\": \"wait_for\"}";
    }

    static List<String> ids(Iterable<Row> rows)
    {
        List<String> ids = new ArrayList<>();
        for (Row row : rows)
            ids.add(id(row));
        return ids;
    }

    static String id(Row row)
    {
        return row.getTupleValue("key").getString(1);
    }

    /** A driver session that sends everything to one node. */
    static final class Client implements AutoCloseable
    {
        final int node;
        final com.datastax.driver.core.Cluster driver;
        final Session session;
        private final Map<String, PreparedStatement> prepared = new ConcurrentHashMap<>();

        Client(Cluster cluster, int node)
        {
            this.node = node;
            IInstanceConfig config = cluster.get(node).config();
            InetAddress address = config.broadcastAddress().getAddress();
            InetSocketAddress coordinator = new InetSocketAddress(address, config.getInt("native_transport_port"));
            // a retry of the driver would hide an error
            driver = com.datastax.driver.core.Cluster.builder()
                                                     .addContactPointsWithPorts(coordinator)
                                                     .withoutJMXReporting()
                                                     .allowBetaProtocolVersion()
                                                     .withRetryPolicy(FallthroughRetryPolicy.INSTANCE)
                                                     .withSocketOptions(new SocketOptions().setReadTimeoutMillis(60000))
                                                     .withLoadBalancingPolicy(
                                                         new WhiteListPolicy(new RoundRobinPolicy(),
                                                                             List.of(coordinator)))
                                                     .build();
            session = driver.connect();
        }

        TupleValue key(String id)
        {
            return driver.getMetadata().newTupleType(DataType.tinyint(), DataType.text()).newValue((byte) 1, id);
        }

        BoundStatement bind(String query, Object... values)
        {
            BoundStatement statement = prepared.computeIfAbsent(query, session::prepare).bind(values);
            statement.setConsistencyLevel(ConsistencyLevel.LOCAL_QUORUM);
            statement.setSerialConsistencyLevel(ConsistencyLevel.LOCAL_SERIAL);
            return statement;
        }

        ResultSet execute(String query, Object... values)
        {
            return session.execute(bind(query, values));
        }

        boolean insert(String id, String members)
        {
            return execute(INSERT, key(id), document(id, members)).wasApplied();
        }

        boolean update(String id, String members, UUID version)
        {
            return execute(UPDATE, document(id, members), key(id), version).wasApplied();
        }

        boolean delete(String id, UUID version)
        {
            return execute(DELETE, key(id), version).wasApplied();
        }

        /** @return the version of a row, or null when there is none */
        UUID version(String id)
        {
            Row row = execute(READ, key(id)).one();
            return row == null ? null : row.getUUID("tx_id");
        }

        List<String> find(String expression)
        {
            return ids(execute(FIND, expression));
        }

        List<String> findAt(ConsistencyLevel level, String expression)
        {
            return ids(session.execute(bind(FIND, expression).setConsistencyLevel(level)));
        }

        /** Adds the rows of one page to {@code rows}. @return the state for the next page, or null after the last */
        String page(String query, int size, String expression, String state, List<Row> rows)
        {
            BoundStatement statement = bind(query, expression);
            statement.setFetchSize(size);
            if (state != null)
                statement.setPagingState(PagingState.fromString(state));
            ResultSet result = session.execute(statement);
            for (int i = result.getAvailableWithoutFetching(); i > 0; i--)
                rows.add(result.one());
            PagingState next = result.getExecutionInfo().getPagingState();
            return next == null ? null : next.toString();
        }

        /** Waits as a client can, until all the replicas serve. */
        void awaitServing()
        {
            Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                      .until(() -> findAt(ConsistencyLevel.ALL, filter("{}")) != null);
        }

        @Override
        public void close()
        {
            driver.close();
        }
    }

    /** Counts what the rounds of a test found. */
    static final class Counts
    {
        private final Map<String, Integer> counts = new HashMap<>();

        synchronized void add(String what)
        {
            counts.merge(what, 1, Integer::sum);
        }

        synchronized int get(String what)
        {
            return counts.getOrDefault(what, 0);
        }

        @Override
        public synchronized String toString()
        {
            return counts.toString();
        }
    }
}
