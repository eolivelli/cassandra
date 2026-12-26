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

package org.apache.cassandra.index.json;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.Test;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.PagingState;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.policies.RoundRobinPolicy;
import com.datastax.driver.core.policies.WhiteListPolicy;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The statements of the Data API sent to different coordinators, at {@code LOCAL_QUORUM}: conditional writes on one
 * node and queries on another, and pages of one query read through several nodes.
 */
public class DataApiCoordinatorsTest extends TestBaseImpl
{
    private static final int ROWS = 60;
    private static final String TABLE = KEYSPACE + ".docs";
    private static final String INSERT = "INSERT INTO " + TABLE + " (key, tx_id, doc_json) " +
                                         "VALUES ((1, ?), now(), ?) IF NOT EXISTS";
    private static final String UPDATE = "UPDATE " + TABLE + " SET tx_id = now(), doc_json = ? " +
                                         "WHERE key = (1, ?) IF tx_id = ?";
    private static final String DELETE = "DELETE FROM " + TABLE + " WHERE key = (1, ?) IF tx_id = ?";
    private static final String FIND = "SELECT key, tx_id, doc_json FROM " + TABLE + " WHERE expr(docs_doc_json, ?)";

    @Test
    public void testCoordinators() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withDynamicPortAllocation(true)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP, NATIVE_PROTOCOL)
                                                                       .set("storage_compatibility_mode", "NONE")
                                                                       .set("json_index",
                                                                            Map.of("allow_create", true,
                                                                                   "refresh_interval_ms", 100,
                                                                                   "refresh_max_interval_ms", 200)))
                                           .start());
             com.datastax.driver.core.Cluster driver1 = connect(cluster, 1);
             com.datastax.driver.core.Cluster driver2 = connect(cluster, 2);
             com.datastax.driver.core.Cluster driver3 = connect(cluster, 3))
        {
            // two replicas of three nodes: no node has every row
            cluster.schemaChange("ALTER KEYSPACE " + KEYSPACE + " WITH replication = " +
                                 "{'class': 'NetworkTopologyStrategy', 'datacenter0': 2}");
            List<Session> sessions = List.of(driver1.connect(), driver2.connect(), driver3.connect());
            execute(sessions.get(0), "CREATE TABLE " + TABLE + " (key frozen<tuple<tinyint, text>> PRIMARY KEY, " +
                                     "tx_id timeuuid, doc_json text)");
            execute(sessions.get(0), "CREATE CUSTOM INDEX docs_doc_json ON " + TABLE + " (doc_json) USING 'JsonIndex'");
            for (Session session : sessions)
                awaitRows(session, 1, 0);

            for (int i = 0; i < ROWS; i++)
                assertThat(execute(sessions.get(i % 3), INSERT, "d" + i, "{\"v\": 1}").wasApplied()).isTrue();
            for (Session session : sessions)
                awaitRows(session, 1, ROWS);
            assertThat(execute(sessions.get(1), INSERT, "d0", "{\"v\": 2}").wasApplied()).isFalse();

            List<String> all = ids(execute(sessions.get(0), FIND, filter(1)));
            assertThat(all).doesNotHaveDuplicates();
            assertThat(pages(sessions, FIND, null)).isEqualTo(all);
            assertThat(pages(sessions, FIND + " LIMIT 25", null)).isEqualTo(all.subList(0, 25));

            // rows that change after the first page, read through another node
            ResultSet first = page(sessions.get(0), FIND, null);
            assertThat(rowsOfPage(first)).isEqualTo(all.subList(0, 7));
            String state = first.getExecutionInfo().getPagingState().toString();
            UUID version = version(sessions.get(1), all.get(10));
            assertThat(execute(sessions.get(1), UPDATE, "{\"v\": 2}", all.get(10), version).wasApplied()).isTrue();
            assertThat(execute(sessions.get(1), UPDATE, "{\"v\": 3}", all.get(10), version).wasApplied()).isFalse();
            assertThat(execute(sessions.get(1), DELETE, all.get(20), version(sessions.get(2), all.get(20)))
                       .wasApplied()).isTrue();
            List<String> left = new ArrayList<>(all.subList(7, ROWS));
            left.removeAll(Arrays.asList(all.get(10), all.get(20)));
            assertThat(pages(sessions, FIND, state)).isEqualTo(left);
            for (Session session : sessions)
            {
                awaitRows(session, 1, ROWS - 2);
                awaitRows(session, 2, 1);
                awaitRows(session, 3, 0);
            }
        }
    }

    /** The rows are found again after a restart, from sstables and from the commit log. */
    @Test
    public void testRestart() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withDynamicPortAllocation(true)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("storage_compatibility_mode", "NONE")
                                                                       .set("json_index",
                                                                            Map.of("allow_create", true,
                                                                                   "refresh_interval_ms", 100,
                                                                                   "refresh_max_interval_ms", 200)))
                                           .start(), 1))
        {
            cluster.schemaChange("CREATE TABLE " + TABLE + " (key frozen<tuple<tinyint, text>> PRIMARY KEY, " +
                                 "tx_id timeuuid, doc_json text)");
            cluster.schemaChange("CREATE CUSTOM INDEX docs_doc_json ON " + TABLE + " (doc_json) USING 'JsonIndex'");
            for (int i = 0; i < ROWS; i++)
            {
                cluster.coordinator(1).execute("INSERT INTO " + TABLE + " (key, tx_id, doc_json) VALUES " +
                                               "((1, 'd" + i + "'), now(), '{\"v\": 1}')",
                                               org.apache.cassandra.distributed.api.ConsistencyLevel.ONE);
                if (i == ROWS / 2)
                    cluster.get(1).flush(KEYSPACE);
            }
            cluster.get(1).shutdown().get(1, TimeUnit.MINUTES);
            cluster.get(1).startup();
            Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                      .until(() -> cluster.coordinator(1)
                                          .execute(FIND, org.apache.cassandra.distributed.api.ConsistencyLevel.ONE,
                                                   filter(1)).length == ROWS);
        }
    }

    private static com.datastax.driver.core.Cluster connect(Cluster cluster, int node)
    {
        InetAddress address = cluster.get(node).config().broadcastAddress().getAddress();
        int port = cluster.get(node).config().getInt("native_transport_port");
        InetSocketAddress coordinator = new InetSocketAddress(address, port);
        return com.datastax.driver.core.Cluster.builder()
                                               .addContactPointsWithPorts(coordinator)
                                               .withoutJMXReporting()
                                               .withLoadBalancingPolicy(new WhiteListPolicy(new RoundRobinPolicy(),
                                                                                            List.of(coordinator)))
                                               .build();
    }

    private static String filter(int value)
    {
        return "{\"filter\": {\"v\": {\"$eq\": " + value + "}}}";
    }

    private static ResultSet execute(Session session, String query, Object... values)
    {
        SimpleStatement statement = new SimpleStatement(query, values);
        statement.setConsistencyLevel(ConsistencyLevel.LOCAL_QUORUM);
        statement.setSerialConsistencyLevel(ConsistencyLevel.LOCAL_SERIAL);
        return session.execute(statement);
    }

    private static UUID version(Session session, String id)
    {
        return execute(session, "SELECT tx_id FROM " + TABLE + " WHERE key = (1, ?)", id).one().getUUID("tx_id");
    }

    /** Waits until the index is built, and has the rows, on the replicas that the coordinator asks. */
    private static void awaitRows(Session session, int value, int rows)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                  .until(() -> execute(session, FIND, filter(value)).all().size() == rows);
    }

    private static ResultSet page(Session session, String query, String state)
    {
        SimpleStatement statement = new SimpleStatement(query, filter(1));
        statement.setConsistencyLevel(ConsistencyLevel.LOCAL_QUORUM);
        statement.setFetchSize(7);
        if (state != null)
            statement.setPagingState(PagingState.fromString(state));
        return session.execute(statement);
    }

    /** Reads each page through the next session. */
    private static List<String> pages(List<Session> sessions, String query, String state)
    {
        List<String> ids = new ArrayList<>();
        int page = 1;
        do
        {
            ResultSet result = page(sessions.get(page++ % sessions.size()), query, state);
            ids.addAll(rowsOfPage(result));
            PagingState next = result.getExecutionInfo().getPagingState();
            state = next == null ? null : next.toString();
        }
        while (state != null);
        return ids;
    }

    private static List<String> rowsOfPage(ResultSet page)
    {
        List<Row> rows = new ArrayList<>();
        for (int i = page.getAvailableWithoutFetching(); i > 0; i--)
            rows.add(page.one());
        return ids(rows);
    }

    private static List<String> ids(Iterable<Row> rows)
    {
        List<String> ids = new ArrayList<>();
        for (Row row : rows)
            ids.add(row.getTupleValue("key").getString(1));
        return ids;
    }
}
