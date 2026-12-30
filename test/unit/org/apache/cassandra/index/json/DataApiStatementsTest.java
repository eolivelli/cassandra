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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;

import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.codahale.metrics.Meter;
import com.datastax.driver.core.BoundStatement;
import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.PagingState;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.TupleValue;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import com.datastax.driver.core.exceptions.OverloadedException;
import com.datastax.driver.core.exceptions.ReadFailureException;
import com.datastax.driver.core.utils.UUIDs;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.exceptions.ExceptionCode;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.exceptions.TransportException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.json.builds.UnbuiltRanges;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.write.RefreshScheduler;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.transport.CBUtil;
import org.apache.cassandra.transport.Message;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.SimpleClient;
import org.apache.cassandra.transport.messages.ErrorMessage;
import org.apache.cassandra.transport.messages.QueryMessage;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The statements of the Data API on a collection stored as a table with one JSON column and a JSON index, sent through
 * the native protocol as the Data API sends them: prepared, at {@code LOCAL_QUORUM} and {@code LOCAL_SERIAL}.
 */
public class DataApiStatementsTest extends CQLTester
{
    private static final long INTERVAL_MS = TimeUnit.HOURS.toMillis(1);
    private static final String INDEX = "MyColl_doc_json";
    private static final String EXPR = "expr(\"" + INDEX + "\", ?)";
    private static final String TABLE = "(key frozen<tuple<tinyint, text>> PRIMARY KEY, tx_id timeuuid, doc_json text)";
    private static final String INSERT = "INSERT INTO %s (key, tx_id, doc_json) VALUES (?, now(), ?) IF NOT EXISTS";
    private static final String UPDATE = "UPDATE %s SET tx_id = now(), doc_json = ? WHERE key = ? IF tx_id = ?";
    private static final String DELETE = "DELETE FROM %s WHERE key = ? IF tx_id = ?";
    private static final String FIND = "SELECT key, tx_id, doc_json FROM %s WHERE " + EXPR;
    private static final String INVALID_DOCUMENT = "Invalid document for the JSON index " + INDEX + ": ";
    private static final String INVALID_EXPRESSION = "The expression of the JSON index " + INDEX + ": ";

    private static final int PAGE_SIZE = 7;

    /** The time of the last tick that the test made. */
    private static long lastTick;

    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private Integer maxIndexedTables;
    private DataStorageSpec.LongBytesBound queueSpace;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization(() -> {
            Config config = DatabaseDescriptor.loadConfig();
            config.json_index.refresh_interval_ms = (int) INTERVAL_MS;
            config.json_index.refresh_max_interval_ms = (int) INTERVAL_MS;
            // the default of a node, which bounds the size of a mutation and of a message at 16 MiB
            config.commitlog_segment_size = new DataStorageSpec.IntMebibytesBound(32);
            return config;
        });
        CQLTester.setUpClass();
        requireNetwork();
    }

    @Before
    public void allowCreate()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        JsonIndexOptions settings = settings();
        allowCreate = settings.allow_create;
        maxIndexedTables = settings.max_indexed_tables;
        queueSpace = settings.queue_space;
        settings.allow_create = true;
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        JsonIndexOptions settings = settings();
        settings.allow_create = allowCreate;
        settings.max_indexed_tables = maxIndexedTables;
        settings.queue_space = queueSpace;
    }

    private static JsonIndexOptions settings()
    {
        return DatabaseDescriptor.getRawConfig().json_index;
    }

    private void createCollection(String options)
    {
        createTable("CREATE TABLE IF NOT EXISTS %s " + TABLE);
        createJsonIndex(options);
        awaitServing();
    }

    private void createCollection()
    {
        createCollection("");
    }

    private void createJsonIndex(String options)
    {
        execute("CREATE CUSTOM INDEX IF NOT EXISTS \"" + INDEX + "\" ON %s (doc_json) USING 'JsonIndex'" + options);
    }

    /** Waits as a client can: with a query, which fails until the index serves. */
    private void awaitServing()
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> {
            try
            {
                net("SELECT key FROM %s WHERE " + EXPR + " LIMIT 1", "{}");
                return true;
            }
            catch (ReadFailureException e)
            {
                assertThat(e.getFailuresMap().values()).containsOnly(RequestFailureReason.INDEX_BUILD_IN_PROGRESS.code);
                return false;
            }
        });
    }

    private JsonIndex index()
    {
        return (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(INDEX);
    }

    private Index.Status status()
    {
        return IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(), KEYSPACE, INDEX);
    }

    /** Makes the rows written so far visible: the timer of the refreshes ticks once an hour here. */
    private void refresh() throws Exception
    {
        awaitIndexed();
        lastTick = Math.max(nanoTime(), lastTick) + TimeUnit.MILLISECONDS.toNanos(INTERVAL_MS);
        RefreshScheduler.node().tick(lastTick).get(1, TimeUnit.MINUTES);
    }

    private void awaitIndexed() throws Exception
    {
        for (ShardQueue queue : index().lifecycle().shards().queues().queues())
            assertThat(queue.barrier().await(1, TimeUnit.MINUTES)).isTrue();
    }

    /** A key of the Data API: the code of the type of {@code _id}, and its text. */
    private TupleValue key(int type, String id)
    {
        return sessionNet().getCluster().getMetadata().newTupleType(DataType.tinyint(), DataType.text())
                           .newValue((byte) type, id);
    }

    private TupleValue key(String id)
    {
        return key(1, id);
    }

    private ResultSet net(String query, Object... values)
    {
        PreparedStatement prepared = sessionNet().prepare(formatQuery(query));
        prepared.setConsistencyLevel(ConsistencyLevel.LOCAL_QUORUM);
        prepared.setSerialConsistencyLevel(ConsistencyLevel.LOCAL_SERIAL);
        return sessionNet().execute(prepared.bind(values));
    }

    private void insert(TupleValue key, String document)
    {
        assertThat(net(INSERT, key, json(document)).wasApplied()).isTrue();
    }

    private void insert(String id, String document)
    {
        insert(key(id), document);
    }

    /** The documents and the filters are written with single quotes. */
    private static String json(String text)
    {
        return text.replace('\'', '"');
    }

    private static String filter(String filter)
    {
        return "{\"filter\": " + json(filter) + '}';
    }

    private List<String> find(String filter)
    {
        return ids(net(FIND, filter(filter)));
    }

    private static List<String> ids(Iterable<Row> rows)
    {
        List<String> ids = new ArrayList<>();
        for (Row row : rows)
            ids.add(row.getTupleValue("key").getString(1));
        return ids;
    }

    private UUID transaction(String id)
    {
        return net("SELECT tx_id FROM %s WHERE key = ?", key(id)).one().getUUID("tx_id");
    }

    // ---- the table and the conditional writes ----

    @Test
    public void testConditionalWrites() throws Throwable
    {
        createCollection();
        insert("a", "{'_id': 'a', 'v': 1}");
        insert("b", "{'_id': 'b', 'v': 1}");
        refresh();
        assertThat(find("{'v': 1}")).containsExactlyInAnyOrder("a", "b");
        Row found = net(FIND, "{\"filter\": {\"_id\": \"(1, 'a')\", \"v\": 1}}").one();
        assertThat(found.getUUID("tx_id")).isEqualTo(transaction("a"));
        assertThat(found.getString("doc_json")).isEqualTo(json("{'_id': 'a', 'v': 1}"));

        // the key exists: nothing changes, and the row that is there comes back
        ResultSet existing = net(INSERT, key("a"), json("{'_id': 'a', 'v': 2}"));
        assertThat(existing.wasApplied()).isFalse();
        assertThat(existing.one().getUUID("tx_id")).isEqualTo(transaction("a"));
        refresh();
        assertThat(find("{'v': 1}")).containsExactlyInAnyOrder("a", "b");
        assertThat(find("{'v': 2}")).isEmpty();

        // applied: gone from the old content at once, found by the new one after a refresh
        UUID before = transaction("a");
        assertThat(net(UPDATE, json("{'_id': 'a', 'v': 2}"), key("a"), before).wasApplied()).isTrue();
        assertThat(transaction("a")).isNotEqualTo(before);
        assertThat(find("{'v': 1}")).containsExactly("b");
        refresh();
        assertThat(find("{'v': 1}")).containsExactly("b");
        assertThat(find("{'v': 2}")).containsExactly("a");

        // not applied
        assertThat(net(UPDATE, json("{'_id': 'a', 'v': 3}"), key("a"), before).wasApplied()).isFalse();
        assertThat(net(DELETE, key("a"), before).wasApplied()).isFalse();
        refresh();
        assertThat(find("{'v': 2}")).containsExactly("a");
        assertThat(find("{'v': 3}")).isEmpty();

        // the upsert
        assertThat(net(UPDATE, json("{'_id': 'c', 'v': 3}"), key("c"), null).wasApplied()).isTrue();
        refresh();
        assertThat(find("{'v': 3}")).containsExactly("c");

        assertThat(net(DELETE, key("a"), transaction("a")).wasApplied()).isTrue();
        assertThat(find("{'v': 2}")).isEmpty();
        refresh();
        assertThat(find("{'v': 2}")).isEmpty();
        assertThat(find("{}")).containsExactlyInAnyOrder("b", "c");

        // a deleted document inserted again
        insert("a", "{'_id': 'a', 'v': 4}");
        refresh();
        assertThat(find("{'v': 4}")).containsExactly("a");
    }

    @Test
    public void testReads() throws Throwable
    {
        createCollection();
        for (int i = 0; i < 10; i++)
            insert("d" + i, "{'_id': 'd" + i + "', 'v': " + i % 2 + '}');

        // by key: the expression evaluates the rows, which need no refresh
        String odd = filter("{'v': 1}");
        String byKey = "SELECT key, tx_id, doc_json FROM %s WHERE key = ? AND " + EXPR;
        assertThat(ids(net(byKey, key("d1"), odd))).containsExactly("d1");
        assertThat(ids(net(byKey, key("d2"), odd))).isEmpty();
        assertThat(ids(net(byKey, key("none"), odd))).isEmpty();
        String byKeys = "SELECT key, tx_id, doc_json FROM %s WHERE key IN ? AND " + EXPR;
        List<TupleValue> keys = Arrays.asList(key("d1"), key("d2"), key("d3"), key("none"));
        assertThat(ids(net(byKeys, keys, odd))).containsExactlyInAnyOrder("d1", "d3");
        assertThat(ids(net(byKeys, keys, odd))).hasSize(2);
        assertThat(ids(net(byKeys + " LIMIT 1", keys, odd))).hasSize(1);

        assertThat(find("{'v': 1}")).isEmpty();
        refresh();
        assertThat(find("{'v': 1}")).containsExactlyInAnyOrder("d1", "d3", "d5", "d7", "d9");
        assertThat(ids(net(FIND + " LIMIT 3", odd))).hasSize(3);
        assertThat(ids(net("SELECT key, tx_id FROM %s WHERE " + EXPR, odd))).hasSize(5);
        assertThat(ids(net("SELECT key FROM %s WHERE " + EXPR + " LIMIT ?", odd, 2))).hasSize(2);
    }

    /** The top-level {@code _id} of a document is its data, which the index neither checks nor finds. */
    @Test
    public void testIdOfTheDocumentIsNotIndexed() throws Throwable
    {
        createCollection();
        insert(key(1, "a"), "{'_id': 'a', 'v': 1}");
        insert(key(2, "5"), "{'_id': 5, 'v': 1}");
        insert(key(5, "1672531200000"), "{'_id': {'$date': 1672531200000}, 'v': 1}");
        insert(key(1, "it's"), "{'_id': 'another', 'v': 1}");
        insert(key(1, "without"), "{'v': 1}");
        refresh();

        // the filter names the key of the row, with the literal of CQL
        String a = "\"(1, 'a')\"";
        String five = "\"(2, '5')\"";
        String quote = "\"(1, 'it''s')\"";
        assertThat(findRaw("{\"_id\": " + a + '}')).containsExactly("a");
        assertThat(findRaw("{\"_id\": " + quote + '}')).containsExactly("it's");
        assertThat(findRaw("{\"_id\": {\"$in\": [" + a + ", " + five + ", \"(2, 'a')\"]}}"))
        .containsExactlyInAnyOrder("a", "5");
        assertThat(findRaw("{\"_id\": {\"$ne\": " + a + "}}"))
        .containsExactlyInAnyOrder("5", "1672531200000", "it's", "without");
        assertThat(findRaw("{\"_id\": {\"$nin\": [" + a + ", " + five + "]}, \"v\": 1}"))
        .containsExactlyInAnyOrder("1672531200000", "it's", "without");
        assertThat(findRaw("{\"$or\": [{\"_id\": " + a + "}, {\"_id\": " + five + "}, {\"v\": 2}]}"))
        .containsExactlyInAnyOrder("a", "5");
        assertThat(findRaw("{\"$not\": {\"_id\": " + a + "}}")).hasSize(4);
        assertThat(findRaw("{\"_id\": {\"$exists\": true}}")).hasSize(5);

        // the value that the client of the Data API writes is not a key
        String notAKey = "Not a value of the partition key, of type tuple<tinyint, text>, at path ";
        for (String id : new String[]{ "\"a\"", "5", "true", "{\"$date\": 1672531200000}", "[1, \"a\"]" })
            assertRefusedFilter("{\"_id\": " + id + '}', notAKey + "'filter._id'");
        assertRefusedFilter("{\"_id\": {\"$in\": [" + a + ", \"a\"]}}", notAKey + "'filter._id.$in.1'");
        assertRefusedFilter("{\"_id\": {\"$ne\": \"a\"}}", notAKey + "'filter._id.$ne'");
        assertRefusedFilter("{\"_id\": null}", "null is not accepted on _id, at path 'filter._id'");
        for (String operator : new String[]{ "$gt", "$gte", "$lt", "$lte" })
            assertRefusedFilter("{\"_id\": {\"" + operator + "\": " + a + "}}",
                                "Partition keys of type tuple<tinyint, text> have no order: only equality is " +
                                "accepted, at path 'filter._id." + operator + '\'');

        // a private member with the value of _id is an ordinary path
        insert(key(2, "7"), "{'_id': 7, 'api_id': 7}");
        refresh();
        assertThat(find("{'api_id': {'$gt': 5}}")).containsExactly("7");
    }

    /** The {@code _id} of a collection, by value, with the option that says what the key holds. */
    @Test
    public void testRangesOnTheId() throws Throwable
    {
        createCollection(" WITH OPTIONS = {'id_format': 'data_api'}");
        for (String text : new String[]{ "a", "b", "it's" })
            insert(key(1, text), "{'v': 1}");
        for (String number : new String[]{ "9", "10", "1E+1", "23" })
            insert(key(2, number), "{'v': 2}");
        insert(key(3, "true"), "{'v': 3}");
        insert(key(4, "null"), "{'v': 4}");
        insert(key(5, "1672531200000"), "{'v': 5}");
        refresh();

        assertThat(findRaw("{\"_id\": {\"$gt\": \"(2, '9')\"}}")).containsExactlyInAnyOrder("10", "1E+1", "23");
        assertThat(findRaw("{\"_id\": {\"$gte\": \"(1, 'b')\"}}")).containsExactlyInAnyOrder("b", "it's");
        assertThat(findRaw("{\"_id\": {\"$lt\": \"(2, '23')\", \"$gte\": \"(2, '10')\"}, \"v\": 2}"))
        .containsExactlyInAnyOrder("10", "1E+1");
        assertThat(findRaw("{\"_id\": {\"$lte\": \"(1, 'it''s')\"}}")).containsExactlyInAnyOrder("a", "b", "it's");
        assertThat(findRaw("{\"_id\": {\"$gte\": \"(3, 'false')\"}}")).containsExactly("true");
        assertThat(findRaw("{\"_id\": {\"$lte\": \"(5, '1672531200000')\"}}")).containsExactly("1672531200000");
        assertThat(findRaw("{\"_id\": \"(2, '10')\"}")).containsExactly("10");
        assertThat(findRaw("{\"_id\": {\"$ne\": \"(2, '10')\"}, \"v\": 2}")).containsExactlyInAnyOrder("9", "23");
        assertRefusedFilter("{\"_id\": {\"$gt\": \"(4, 'null')\"}}",
                            "null has no order: only equality is accepted, at path 'filter._id.$gt'");
    }

    private List<String> findRaw(String filter)
    {
        return ids(net(FIND, "{\"filter\": " + filter + '}'));
    }

    // ---- paging and counts ----

    @Test
    public void testPaging() throws Throwable
    {
        createCollection();
        int rows = 60;
        for (int i = 0; i < rows; i++)
            insert("d" + i, "{'_id': 'd" + i + "', 'v': " + i % 3 + '}');
        refresh();
        String filter = filter("{'v': {'$in': [0, 1]}}");
        List<String> all = find("{'v': {'$in': [0, 1]}}");
        assertThat(all).hasSize(40).doesNotHaveDuplicates();
        for (int pageSize : new int[]{ 1, 7, 20, 40, 41 })
            assertThat(ids(executeNetWithPaging(FIND, pageSize, filter))).as("pages of " + pageSize).isEqualTo(all);
        assertThat(ids(executeNetWithPaging(FIND + " LIMIT 25", 7, filter))).isEqualTo(all.subList(0, 25));

        // the state of the first page, given back as a text on another connection
        ResultSet first = page(ProtocolVersion.V4, FIND, filter, null);
        List<String> found = ids(rowsOfPage(first));
        assertThat(found).isEqualTo(all.subList(0, 7));
        String state = first.getExecutionInfo().getPagingState().toString();

        // the state holds what is left of the limit
        ResultSet limited = page(ProtocolVersion.V4, FIND + " LIMIT 10", filter, null);
        assertThat(ids(rowsOfPage(limited))).isEqualTo(all.subList(0, 7));
        ResultSet last = page(ProtocolVersion.V5, FIND + " LIMIT 10", filter,
                              limited.getExecutionInfo().getPagingState().toString());
        assertThat(ids(rowsOfPage(last))).isEqualTo(all.subList(7, 10));
        assertThat(last.getExecutionInfo().getPagingState()).isNull();
        assertThat(ids(page(ProtocolVersion.V5, FIND + " LIMIT 7", filter, null))).isEqualTo(all.subList(0, 7));

        // the rows of a list of keys
        String keys = "SELECT key FROM %s WHERE key IN (" + list(11, i -> "(1, 'd" + i + "')") + ") AND " + EXPR;
        ResultSet named = page(ProtocolVersion.V4, keys, filter, null);
        List<String> ofKeys = ids(rowsOfPage(named));
        ofKeys.addAll(ids(page(ProtocolVersion.V5, keys, filter,
                               named.getExecutionInfo().getPagingState().toString())));
        assertThat(ofKeys).containsExactlyInAnyOrder("d0", "d1", "d3", "d4", "d6", "d7", "d9", "d10");

        // rows deleted and updated meanwhile: one returned already, the next one, a later one
        for (int deleted : new int[]{ 3, 7, 20 })
            assertThat(net(DELETE, key(all.get(deleted)), transaction(all.get(deleted))).wasApplied()).isTrue();
        assertThat(net(UPDATE, json("{'v': 2}"), key(all.get(30)), transaction(all.get(30))).wasApplied()).isTrue();
        List<String> left = new ArrayList<>(all.subList(7, 40));
        left.removeAll(Arrays.asList(all.get(7), all.get(20), all.get(30)));
        assertThat(rest(ProtocolVersion.V5, filter, state)).isEqualTo(left);
        // the state can be used again, also once the index has seen the changes
        refresh();
        assertThat(rest(ProtocolVersion.V4, filter, state)).isEqualTo(left);
    }

    private ResultSet page(ProtocolVersion version, String query, String filter, String state)
    {
        SimpleStatement statement = new SimpleStatement(formatQuery(query), filter);
        statement.setFetchSize(PAGE_SIZE);
        statement.setConsistencyLevel(ConsistencyLevel.LOCAL_QUORUM);
        if (state != null)
            statement.setPagingState(PagingState.fromString(state));
        return sessionNet(version).execute(statement);
    }

    private static List<Row> rowsOfPage(ResultSet page)
    {
        List<Row> rows = new ArrayList<>();
        for (int i = page.getAvailableWithoutFetching(); i > 0; i--)
            rows.add(page.one());
        return rows;
    }

    private List<String> rest(ProtocolVersion version, String filter, String state)
    {
        return ids(page(version, FIND, filter, state));
    }

    /** What the bulk commands do: read a page, change its rows so that they do not match any more, read the next. */
    @Test
    public void testChangesOfThePagesRead() throws Throwable
    {
        createCollection();
        for (int i = 0; i < 50; i++)
            insert("d" + i, "{'_id': 'd" + i + "', 'v': 1}");
        refresh();
        int changed = 0;
        for (Row row : executeNetWithPaging(FIND, 7, filter("{'v': 1}")))
        {
            TupleValue key = row.getTupleValue("key");
            boolean deletes = changed % 2 == 0;
            assertThat((deletes ? net(DELETE, key, row.getUUID("tx_id"))
                                : net(UPDATE, json("{'v': 2}"), key, row.getUUID("tx_id"))).wasApplied()).isTrue();
            changed++;
        }
        assertThat(changed).isEqualTo(50);
        assertThat(find("{'v': 1}")).isEmpty();
        refresh();
        assertThat(find("{'v': 2}")).hasSize(25);
    }

    @Test
    public void testCount() throws Throwable
    {
        createCollection();
        assertThat(settings().count_max_rows).isEqualTo(1000);
        for (int i = 0; i < 1010; i++)
            net("INSERT INTO %s (key, tx_id, doc_json) VALUES (?, now(), ?)", key("d" + i), json("{'v': 1}"));
        refresh();
        String filter = filter("{'v': 1}");
        String keys = "SELECT key FROM %s WHERE " + EXPR + " LIMIT 1001";
        assertThat(ids(net(keys, filter))).hasSize(1001);
        assertThat(ids(executeNetWithPaging(keys, 50, filter))).hasSize(1001).doesNotHaveDuplicates();
        assertThatThrownBy(() -> net("SELECT count(*) FROM %s WHERE " + EXPR, filter))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessageStartingWith("The aggregates read more than 1000 rows that match the expression of the JSON index " +
                                INDEX + " (count_max_rows)");
    }

    // ---- the statements as the Data API writes them ----

    /** The names are not quoted, there is no option, and the comment of the table belongs to the client. */
    @Test
    public void testCreateStatements() throws Throwable
    {
        String comment = "{\"collection\": {\"name\": \"docs\", \"schema_version\": 2}}";
        String create = "CREATE TABLE IF NOT EXISTS " + KEYSPACE + ".%s " + TABLE +
                        " WITH comment = '" + comment + '\'';
        String createIndex = "CREATE CUSTOM INDEX IF NOT EXISTS %s_doc_json ON " + KEYSPACE + ".%s (doc_json) " +
                             "USING '%s'";
        for (int i = 0; i < 2; i++)
        {
            net(String.format(create, "docs"));
            net(String.format(createIndex, "docs", "docs", "JsonIndex"));
        }
        net(String.format(create, "docs2"));
        net(String.format(createIndex, "docs2", "docs2", JsonIndex.class.getName()));
        assertThat(net("SELECT comment FROM system_schema.tables WHERE keyspace_name = ? AND table_name = 'docs'",
                       KEYSPACE).one().getString("comment")).isEqualTo(comment);
        // the class as the statement names it
        assertThat(indexClass("docs")).isEqualTo("JsonIndex");
        assertThat(indexClass("docs2")).isEqualTo("org.apache.cassandra.index.json.JsonIndex");

        // the name of an index belongs to the keyspace and, without quotes, to every case: the second is not created
        net(String.format(create, "\"Docs\""));
        net(String.format(createIndex, "Docs", "\"Docs\"", "JsonIndex"));
        assertThat(indexClass("Docs")).isNull();
        for (String table : new String[]{ "docs", "docs2", "\"Docs\"" })
            net("DROP TABLE " + KEYSPACE + '.' + table);
    }

    /** @return the class of the only index of the table, null without one */
    private String indexClass(String table)
    {
        Row index = net("SELECT options FROM system_schema.indexes WHERE keyspace_name = ? AND table_name = ?",
                        KEYSPACE, table).one();
        return index == null ? null : index.getMap("options", String.class, String.class).get("class_name");
    }

    /** An empty {@code $and} is true and an empty {@code $or} is false, wherever they are. */
    @Test
    public void testConstants() throws Throwable
    {
        createCollection();
        insert("a", "{'v': 1}");
        insert("b", "{'v': 2}");
        insert("c", "{}");
        refresh();
        String[] all = { "a", "b", "c" };
        String[] none = {};
        assertFound("{}", all);
        assertFound("{'$and': []}", all);
        assertFound("{'$or': []}", none);
        assertFound("{'$not': {'$and': []}}", none);
        assertFound("{'$not': {'$or': []}}", all);
        assertFound("{'$and': [{'$and': []}]}", all);
        assertFound("{'$and': [{'$or': []}]}", none);
        assertFound("{'$or': [{'$and': []}]}", all);
        assertFound("{'$or': [{'$or': []}]}", none);
        assertFound("{'$and': [{'$and': []}, {'v': {'$eq': 1}}]}", "a");
        assertFound("{'$and': [{'$or': []}, {'v': {'$eq': 1}}]}", none);
        assertFound("{'$or': [{'$and': []}, {'v': {'$eq': 1}}]}", all);
        assertFound("{'$or': [{'$or': []}, {'v': {'$eq': 1}}]}", "a");
        assertFound("{'$not': {'$and': [{'$and': []}, {'v': {'$eq': 1}}]}}", "b", "c");
        assertFound("{'$not': {'$or': [{'$or': []}, {'v': {'$eq': 1}}]}}", "b", "c");
        assertFound("{'$not': {'$or': [{'$and': []}, {'v': {'$eq': 1}}]}}", none);
        assertFound("{'$not': {'$and': [{'$or': []}, {'v': {'$eq': 1}}]}}", all);
        // beside other conditions
        assertFound("{'v': {'$eq': 1}, '$and': []}", "a");
        assertFound("{'v': {'$eq': 1}, '$or': []}", none);
        // no filter
        assertThat(ids(net(FIND, "{}"))).containsExactlyInAnyOrder(all);
    }

    /** Through the index, and for the rows that the statement names by key. */
    private void assertFound(String filter, String... ids)
    {
        assertThat(find(filter)).as(filter).containsExactlyInAnyOrder(ids);
        assertThat(ids(net("SELECT key FROM %s WHERE key IN (?, ?, ?) AND " + EXPR,
                           key("a"), key("b"), key("c"), filter(filter))))
        .as(filter + " by key").containsExactlyInAnyOrder(ids);
    }

    @Test
    public void testFilterForms() throws Throwable
    {
        createCollection();
        insert("a", "{'s': 'x', 'l': [1, 2, 3], 'o': {'x.y': [{'z': 1}]}, 'd': {'$date': 1000}, 'n': null}");
        insert("b", "{'s': 'y', 'l': [1], 'o': {'x': 1}, 'd': {'$date': 2000}}");
        insert("c", "{}");
        refresh();
        assertFound("{'s': {'$eq': 'x'}}", "a");
        assertFound("{'n': {'$eq': null}}", "a");
        assertFound("{'l': {'$eq': [1]}}", "b");
        assertFound("{'o': {'$eq': {'x': 1}}}", "b");
        assertFound("{'l': {'$all': [1, 2]}}", "a");
        assertFound("{'$not': {'l': {'$all': [1, 2]}}}", "b", "c");
        assertFound("{'l': {'$size': 1}}", "b");
        assertFound("{'$not': {'l': {'$size': 1}}}", "a", "c");
        assertFound("{'d': {'$eq': {'$date': 1000}}}", "a");
        assertFound("{'d': {'$gt': {'$date': 1000}}}", "b");
        assertFound("{'l.1': {'$eq': 2}}", "a");
        assertFound("{'o.x&.y.0.z': {'$eq': 1}}", "a");
    }

    // ---- the life of the index ----

    @Test
    public void testNamesAndStatus() throws Throwable
    {
        createTable("CREATE TABLE IF NOT EXISTS %s " + TABLE);
        createJsonIndex("");
        awaitServing();
        assertThat(status()).isEqualTo(Index.Status.BUILD_SUCCEEDED);

        // as often as the client wants
        createJsonIndex("");
        assertThat(currentTableMetadata().indexes.size()).isEqualTo(1);

        // without the quotes it is another index
        assertThatThrownBy(() -> net("SELECT key FROM %s WHERE expr(" + INDEX + ", ?)", "{}"))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessage("Invalid index expression, index mycoll_doc_json not found for " + currentTableMetadata());

        // no table shows the status yet
        assertThat(net("SELECT index_name FROM system.\"IndexInfo\" WHERE table_name = ?", KEYSPACE).all())
        .extracting(row -> row.getString("index_name")).doesNotContain(INDEX);
        assertThat(net("SELECT * FROM system_virtual_schema.tables WHERE keyspace_name = 'system_views'").all())
        .extracting(row -> row.getString("table_name")).noneMatch(name -> name.startsWith("json_index"));
    }

    /** The options as a driver reads them, complete and normalized. */
    @Test
    public void testOptionsInTheSchema() throws Throwable
    {
        createTable("CREATE TABLE IF NOT EXISTS %s " + TABLE);
        createJsonIndex(" WITH OPTIONS = {'dedicated_paths': ' status ,a&.b.c', 'max_paths': '100'}");
        Map<String, String> options = net("SELECT options FROM system_schema.indexes WHERE keyspace_name = ? AND " +
                                          "table_name = ? AND index_name = ?", KEYSPACE, currentTable(), INDEX)
                                      .one().getMap("options", String.class, String.class);
        assertThat(options).containsEntry("class_name", "JsonIndex")
                           .containsEntry("target", "doc_json")
                           .containsEntry("dedicated_paths", "status, a&.b.c")
                           .containsEntry("max_paths", "100")
                           .containsEntry("max_document_bytes", "4000000")
                           .containsKey("nonce");
        // the sort paths, as a client reads them back: one string, in the order of the statement
        execute("DROP INDEX " + KEYSPACE + ".\"" + INDEX + '"');
        net("CREATE CUSTOM INDEX other ON %s (doc_json) USING 'JsonIndex' WITH OPTIONS = {'sort_paths': 'age,name'}");
        options = net("SELECT options FROM system_schema.indexes WHERE keyspace_name = ? AND table_name = ? AND " +
                      "index_name = ?", KEYSPACE, currentTable(), "other")
                  .one().getMap("options", String.class, String.class);
        assertThat(options).containsEntry("sort_paths", "age, name");
    }

    /** The sort of a find, whose filter, skip and limit the Data API gives, without pages. */
    @Test
    public void testSort() throws Throwable
    {
        createCollection(" WITH OPTIONS = {'sort_paths': 'age, name.last'}");
        insert("a", "{'age': 30, 'name': {'last': 'Rossi'}}");
        insert("b", "{'age': 20, 'name': {'last': 'Verdi'}}");
        insert("c", "{'age': 30, 'name': {'last': 'Bianchi'}}");
        insert("d", "{'name': {'last': 'Neri'}}");
        refresh();
        String find = "SELECT key, tx_id, doc_json FROM %s WHERE " + EXPR + " LIMIT 50";
        assertThat(ids(net(find, json("{'sort': [{'age': -1}, {'name.last': 1}]}"))))
        .containsExactly("c", "a", "b", "d");
        assertThat(ids(net(find, json("{'filter': {'age': {'$gte': 20}}, 'sort': {'name.last': 1}, 'skip': 1}"))))
        .containsExactly("a", "b");
        Row first = net("SELECT key, tx_id, doc_json FROM %s WHERE " + EXPR + " LIMIT 1", json("{'sort': {'age': 1}}"))
                    .one();
        assertThat(first.getString("doc_json")).contains("Neri");
        assertThat(first.getUUID("tx_id")).isEqualTo(transaction("d"));
    }

    /** A find by the score of the reserved field, with the scores that the Data API asks for. */
    @Test
    public void testLexicalSort() throws Throwable
    {
        createCollection("");
        createIndex("CREATE CUSTOM INDEX ON %s (doc_json) USING 'JsonIndex' " +
                    "WITH OPTIONS = {'path': '$lexical', 'index_analyzer': 'standard'}");
        insert("a", "{'$lexical': 'red shoes', 'age': 30}");
        insert("b", "{'$lexical': 'red shoes and more red shoes', 'age': 20}");
        insert("c", "{'$lexical': 'a blue hat', 'age': 30}");
        refresh();
        String find = "SELECT key, tx_id, doc_json, json_index_score(doc_json) AS score FROM %s WHERE " + EXPR +
                      " LIMIT 50";
        List<Row> found = net(find, json("{'sort': {'$lexical': 'shoes hat'}}")).all();
        assertThat(ids(found)).containsExactlyInAnyOrder("a", "b", "c");
        float previous = Float.MAX_VALUE;
        for (Row row : found)
        {
            assertThat(row.getFloat("score")).isPositive().isLessThanOrEqualTo(previous);
            previous = row.getFloat("score");
        }
        assertThat(ids(net(find, json("{'filter': {'age': 30}, 'sort': {'$lexical': 'shoes'}}")))).containsExactly("a");
        assertThat(ids(net(find, json("{'filter': {'$lexical': {'$match': 'more shoes'}}, " +
                                      "'sort': {'$lexical': 'shoes'}}")))).containsExactly("b");
    }

    /** The refusals of a sort start as those of any expression, which a client recognises. */
    @Test
    public void testRefusedSorts() throws Throwable
    {
        createCollection(" WITH OPTIONS = {'sort_paths': 'age'}");
        String find = "SELECT key FROM %s WHERE " + EXPR;
        String beginning = "The expression of the JSON index " + INDEX + " has a sort: ";
        assertSortRefused(find + " LIMIT 5", "{'sort': {'age': 1}, 'after': [1, {'$hash': '" + "0".repeat(32) +
                                             "', '$token': '5'}]}", beginning);
        assertSortRefused(find + " LIMIT 5", "{'sort': {'age': 1}, 'skip': 9996}", beginning);
        assertSortRefused(find, "{'sort': {'age': 1}}", beginning);
    }

    private void assertSortRefused(String find, String expression, String beginning)
    {
        assertThatThrownBy(() -> net(find, json(expression)))
        .isInstanceOf(InvalidQueryException.class).hasMessageStartingWith(beginning);
    }

    /** The pages of 20 rows of a find, whose limit is that of a page, more, or less. */
    @Test
    public void testSortedPages() throws Throwable
    {
        createCollection(" WITH OPTIONS = {'sort_paths': 'age'}");
        List<String> expected = new ArrayList<>();
        for (int i = 10; i < 75; i++)
        {
            insert("d" + i, "{'age': " + i + '}');
            expected.add("d" + i);
        }
        refresh();
        for (int limit : new int[]{ 19, 20, 21, 40, 1000 })
        {
            List<String> found = new ArrayList<>();
            PagingState state = null;
            do
            {
                BoundStatement statement = sessionNet().prepare(formatQuery("SELECT key FROM %s WHERE " + EXPR + " LIMIT " +
                                                                            limit))
                                                       .bind(json("{'sort': {'age': 1}}"));
                statement.setFetchSize(20).setPagingState(state);
                ResultSet page = sessionNet().execute(statement);
                int size = page.getAvailableWithoutFetching();
                assertThat(size).isLessThanOrEqualTo(20);
                for (int i = 0; i < size; i++)
                    found.add(page.one().getTupleValue("key").getString(1));
                state = page.getExecutionInfo().getPagingState();
            }
            while (state != null);
            assertThat(found).as("LIMIT %s", limit).isEqualTo(expected.subList(0, Math.min(limit, expected.size())));
        }
    }

    /**
     * A write that comes before the index serves is found, whether the shards are open or not yet.
     */
    @Test
    public void testWriteBeforeTheIndexServes() throws Throwable
    {
        createTable("CREATE TABLE IF NOT EXISTS %s " + TABLE);
        insert("before", "{'v': 1}");
        // a write that runs holds the check of the opening back, whatever the speed of the machine is
        try (OpOrder.Group write = Keyspace.writeOrder.start())
        {
            createJsonIndex("");
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> index().lifecycle().shards() != null);
            insert("during", "{'v': 1}");
            assertThat(status()).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
            assertThatThrownBy(() -> find("{'v': 1}")).isInstanceOf(ReadFailureException.class);
            // a read by key works
            assertThat(ids(net("SELECT key FROM %s WHERE key = ? AND " + EXPR, key("during"), filter("{'v': 1}"))))
            .containsExactly("during");
        }
        awaitServing();
        insert("after", "{'v': 1}");
        refresh();
        assertThat(find("{'v': 1}")).containsExactlyInAnyOrder("before", "during", "after");
    }

    /** A collection that is created and written at once, without a wait between the statements. */
    @Test
    public void testWritesAtOnceAfterTheCreation() throws Throwable
    {
        for (int round = 0; round < 50; round++)
        {
            createTable("CREATE TABLE IF NOT EXISTS %s " + TABLE);
            createJsonIndex("");
            insert("a", "{'v': 1}");
            insert("b", "{'v': 1}");
            assertThat(net(UPDATE, json("{'v': 2}"), key("b"), transaction("b")).wasApplied()).isTrue();
            awaitServing();
            refresh();
            assertThat(find("{'v': 1}")).as("round %s", round).containsExactly("a");
            assertThat(find("{'v': 2}")).as("round %s", round).containsExactly("b");
            assertThat(index().lifecycle().shards().queues().droppedEntries()).isZero();
            net("DROP TABLE %s");
        }
    }

    @Test
    public void testTruncateAndDrop() throws Throwable
    {
        createCollection();
        insert("a", "{'_id': 'a', 'v': 1}");
        refresh();
        assertThat(find("{'v': 1}")).containsExactly("a");
        net("TRUNCATE TABLE %s");
        awaitServing();
        assertThat(find("{}")).isEmpty();
        insert("b", "{'_id': 'b', 'v': 1}");
        refresh();
        assertThat(find("{'v': 1}")).containsExactly("b");

        // the collection dropped and created again under its name
        String name = KEYSPACE + '.' + currentTable();
        net("DROP TABLE IF EXISTS " + name);
        net("CREATE TABLE IF NOT EXISTS " + name + ' ' + TABLE);
        createJsonIndex("");
        awaitServing();
        assertThat(find("{}")).isEmpty();
        insert("c", "{'_id': 'c', 'v': 1}");
        refresh();
        assertThat(find("{'v': 1}")).containsExactly("c");

        // the index dropped, and created again on the table with its row
        execute("DROP INDEX " + KEYSPACE + ".\"" + INDEX + '"');
        assertThatThrownBy(() -> find("{}")).isInstanceOf(InvalidQueryException.class);
        createJsonIndex("");
        awaitServing();
        assertThat(find("{'v': 1}")).containsExactly("c");
        insert("d", "{'_id': 'd', 'v': 1}");
        refresh();
        assertThat(find("{'v': 1}")).containsExactlyInAnyOrder("c", "d");
    }

    // ---- errors ----

    private void assertRefusedDocument(String document, String reason)
    {
        for (String statement : new String[]{ INSERT, "INSERT INTO %s (key, tx_id, doc_json) VALUES (?, now(), ?)" })
        {
            assertThatThrownBy(() -> net(statement, key("x"), document))
            .isInstanceOf(InvalidQueryException.class)
            .hasMessage(INVALID_DOCUMENT + reason);
        }
        assertThatThrownBy(() -> net(UPDATE, document, key("x"), null))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessage(INVALID_DOCUMENT + reason);
        // a document is checked when its condition holds
        assertThat(net(UPDATE, document, key("x"), UUIDs.timeBased()).wasApplied()).isFalse();
        assertThat(net(INSERT, key("present"), document).wasApplied()).isFalse();
    }

    private void assertRefusedFilter(String filter, String reason)
    {
        assertRefusedExpression("{\"filter\": " + filter + '}', INVALID_EXPRESSION + reason);
    }

    private void assertRefusedExpression(String expression, String message)
    {
        assertThatThrownBy(() -> net(FIND, expression)).as(expression.substring(0, Math.min(100, expression.length())))
                                                       .isInstanceOf(InvalidQueryException.class)
                                                       .hasMessage(message);
    }

    private static String list(int count, IntFunction<String> value)
    {
        StringJoiner list = new StringJoiner(", ");
        for (int i = 0; i < count; i++)
            list.add(value.apply(i));
        return list.toString();
    }

    @Test
    public void testRefusedDocuments() throws Throwable
    {
        createCollection();
        insert("present", "{}");
        // the limits, at their defaults
        assertRefusedDocument("{\"a\": \"" + "x".repeat(4_000_000) + "\"}",
                              "The document has 4000009 bytes, more than 4000000");
        assertRefusedDocument("{\"a\":".repeat(17) + 1 + "}".repeat(17),
                              "More than 16 nested containers at path '" + "a.".repeat(15) + "a'");
        assertRefusedDocument('{' + list(2001, i -> "\"p" + i + "\": 1") + '}',
                              "The document has more than 2000 object members");
        assertRefusedDocument("{\"a\": [" + list(1001, i -> "1") + "]}",
                              "Array of 1001 elements, more than 1000 at path 'a'");
        assertRefusedDocument("{\"" + "x".repeat(1001) + "\": 1}",
                              "Member whose path has more than 1000 characters at the root");
        assertRefusedDocument("{\"a\": 0." + "1".repeat(99) + '}',
                              "Number out of range, or with more than 100 characters at path 'a'");
        assertRefusedDocument("{\"a\": [" + list(10, i -> '[' + list(1000, j -> "1") + ']') + "]}",
                              "The document has more than 10000 values to index");
        assertRefusedDocument("{\"a\": [" + list(101, i -> '[' + list(1000, j -> "1") + ']') + "]}",
                              "The document has more than 100000 values");

        // the rules
        assertRefusedDocument("{\"a\": 1, \"b\": {\"c\": 1, \"c\": 2}}", "Duplicate member name at path 'b.c'");
        assertRefusedDocument("{\"$a\": 1}", "Member name that starts with $ at the root");
        assertRefusedDocument("{\"a\": {\"$b\": 1}}", "Member name that starts with $ at path 'a'");
        assertRefusedDocument("{\"a\": {\"$date\": \"x\"}}", "Object that is not a valid $date value at path 'a'");
        assertRefusedDocument("{\"a\": 1e400}", "Number out of range, or with more than 100 characters at path 'a'");
        assertRefusedDocument("{\"a\": \"\\ud800\"}", "String with a lone surrogate at path 'a'");
        assertRefusedDocument("[1]", "The root of the JSON is not an object");
        assertThatThrownBy(() -> insert("x", "{'a': "))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessageStartingWith(INVALID_DOCUMENT + "The text is not valid JSON");

        assertThat(ids(net("SELECT key FROM %s"))).containsExactly("present");
        // at the limits
        insert("size", "{'a': '" + "x".repeat(3_999_991) + "'}");
        insert("properties", '{' + list(2000, i -> "'p" + i + "': 1") + '}');
        insert("depth", "{'a':".repeat(16) + 1 + "}".repeat(16));
        // a string over the 8,000 bytes of the Data API
        insert("string", "{'a': '" + "y".repeat(10_000) + "'}");
        refresh();
        assertThat(find("{'a': '" + "y".repeat(10_000) + "'}")).containsExactly("string");
    }

    @Test
    public void testMemberNames() throws Throwable
    {
        createCollection();
        insert("empty", "{'': 1}");
        insert("emptyInside", "{'a': {'': 1}}");
        insert("dot", "{'a.b': 1}");
        insert("nested", "{'a': {'b': 1}}");
        insert("ampersand", "{'a&b': 1}");
        insert("star", "{'*': 1}");
        insert("digits", "{'0': 1}");
        insert("array", "{'a': [1]}");
        insert("digitsInside", "{'a': {'0': 1}}");
        insert("space", "{' a ': 1}");
        refresh();

        assertRefusedFilter("{\"\": 1}", "Empty path, at path 'filter.'");
        assertThat(find("{'a.': 1}")).containsExactly("emptyInside");
        assertThat(find("{'a&.b': 1}")).containsExactly("dot");
        assertThat(find("{'a.b': 1}")).containsExactly("nested");
        assertThat(find("{'a&&b': 1}")).containsExactly("ampersand");
        assertRefusedFilter("{\"a&b\": 1}",
                            "An ampersand must be followed by a dot or an ampersand, at path 'filter.a&&b'");
        assertThat(find("{'*': 1}")).containsExactly("star");
        assertThat(find("{'0': 1}")).containsExactly("digits");
        // a position and a name of digits are the same path
        assertThat(find("{'a.0': 1}")).containsExactlyInAnyOrder("array", "digitsInside");
        assertThat(find("{' a ': 1}")).containsExactly("space");
    }

    @Test
    public void testRefusedExpressions() throws Throwable
    {
        createCollection();
        String expression = "The expression of the JSON index " + INDEX;
        assertRefusedExpression("", expression + " is empty");
        assertThatThrownBy(() -> net(FIND, new Object[]{ null }))
        .isInstanceOf(InvalidQueryException.class).hasMessage(expression + " is null");
        assertThatThrownBy(() -> net(FIND, "{\"filter\": "))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessageStartingWith(INVALID_EXPRESSION + "The text is not valid JSON");
        assertRefusedExpression("{\"limit\": 1}", INVALID_EXPRESSION + "Unknown key, at path 'limit'");
        assertRefusedExpression("{\"sort\": {\"a\": 1}}",
                                INVALID_EXPRESSION + "Not a sort path of the table, at path 'sort.a'");
        assertRefusedFilter("{\"a\": {\"$near\": 1}}", "Unknown operator, at path 'filter.a.$near'");
        assertRefusedFilter("{\"a\": {\"$gt\": null}}", "Not a value with an order, at path 'filter.a.$gt'");
        assertRefusedFilter("{\"a\": {\"$in\": 1}}", "Not an array of values, at path 'filter.a.$in'");
        assertRefusedFilter("{\"a\": {\"$all\": [" + list(101, i -> "" + i) + "]}}",
                            "List of 101 values, more than 100, at path 'filter.a.$all'");
        assertRefusedFilter("{\"a\": {\"$in\": [" + list(101, i -> "" + i) + "]}}",
                            "List of 101 values, more than 100, at path 'filter.a.$in'");
        assertRefusedFilter('{' + list(65, i -> "\"p" + i + "\": 1") + '}',
                            "More than 64 operators, at path 'filter.p64'");
        assertRefusedFilter("{\"$not\": ".repeat(17) + "{\"a\": 1}" + "}".repeat(17),
                            "More than 16 nested $and, $or and $not, at path 'filter" + ".$not".repeat(17) + '\'');
        assertRefusedFilter("{\"$or\": [" + list(256, i -> "{}") + "]}",
                            "More than 256 filter objects, at path 'filter.$or.255'");

        // the size of the whole expression, which a list of long strings passes
        String longest = "{\"filter\": {\"a\": \"%s\"}}";
        assertThat(ids(net(FIND, String.format(longest, "x".repeat(65_501 - longest.length() + 2))))).isEmpty();
        assertRefusedExpression(String.format(longest, "x".repeat(65_502 - longest.length() + 2)),
                                INVALID_EXPRESSION + "The expression has 65502 bytes, more than 65501");
        String strings = "{\"filter\": {\"a\": {\"$in\": [" + list(100, i -> '"' + "x".repeat(8000) + '"') + "]}}}";
        assertRefusedExpression(strings, INVALID_EXPRESSION + "The expression has " + strings.length() +
                                         " bytes, more than 65501");
    }

    @Test
    public void testOverloadedWrites() throws Throwable
    {
        createCollection();
        try
        {
            pressure(settings().admission_high_mark);
            for (String statement : new String[]{ INSERT,
                                                  "INSERT INTO %s (key, tx_id, doc_json) VALUES (?, now(), ?)" })
            {
                assertThatThrownBy(() -> net(statement, key("a"), "{}"))
                .isInstanceOf(OverloadedException.class)
                .hasMessageContaining("The JSON index " + INDEX + " is overloaded, misses writes, has failed or is " +
                                      "down on more than half of the replicas of the key in the datacenter");
            }
        }
        finally
        {
            pressure(0);
        }
        insert("a", "{}");
    }

    /** Makes every shard of the table report at least this pressure. */
    private void pressure(int percent)
    {
        for (ShardQueue queue : index().lifecycle().shards().queues().queues())
            queue.setPressureFloor(percent);
    }

    /**
     * What a failed read has on the wire: the text of the message and a warning name the reason in every version, the
     * codes are sent from version 5 on only.
     */
    @Test
    public void testReadFailuresOnTheWire() throws Throwable
    {
        createCollection(" WITH OPTIONS = {'sort_paths': 'v'}");
        index().status().building();
        assertReadFailure(RequestFailureReason.INDEX_BUILD_IN_PROGRESS);
        index().status().failed("a test", null);
        assertReadFailure(RequestFailureReason.INDEX_NOT_AVAILABLE);

        // the reasons that no read of this release gives yet have the same form
        for (RequestFailureReason reason : new RequestFailureReason[]{ RequestFailureReason.INDEX_BUILD_IN_PROGRESS,
                                                                       RequestFailureReason.INDEX_OVERLOADED,
                                                                       RequestFailureReason.INDEX_RESULT_TOO_LARGE,
                                                                       RequestFailureReason.INDEX_RANGE_INCOMPLETE })
        {
            for (ProtocolVersion version : new ProtocolVersion[]{ ProtocolVersion.V4, ProtocolVersion.V5 })
                assertEncodedFailure(reason, version);
        }
    }

    /**
     * While a node has not indexed the rows of a small repair each response of a search has one warning, whose
     * beginning the clients know. A read by key does not use the index.
     */
    @Test
    public void testIncompleteAnswers() throws Throwable
    {
        createCollection(" WITH OPTIONS = {'sort_paths': 'v'}");
        for (int i = 0; i < 10; i++)
            insert("d" + i, "{'_id': 'd" + i + "', 'v': " + i + '}');
        refresh();
        flush();
        String warning = "The answer of the JSON index " + INDEX + " can miss rows received by an import or a repair " +
                         "until they are indexed";
        String ofAggregation = "Aggregation query used without partition key";
        String sorted = FIND + " LIMIT 5";
        String bySort = json("{'sort': {'v': 1}}");
        String byKey = "SELECT key FROM %s WHERE key = ? AND " + EXPR;
        Meter answers = index().reads().metrics().incompleteAnswers;
        UnbuiltRanges unbuilt = index().lifecycle().shards().reported();
        assertThat(warnings(net(FIND, "{}"))).isEmpty();
        assertThat(warnings(net(sorted, bySort))).isEmpty();
        assertThat(answers.getCount()).isZero();

        unbuilt.set(TokenIntervals.NONE, TokenIntervals.ALL);
        try
        {
            ResultSet found = net(FIND, "{}");
            assertThat(found.getAvailableWithoutFetching()).isEqualTo(10);
            assertThat(warnings(found)).containsExactly(warning);
            assertThat(warnings(net("SELECT COUNT(*) FROM %s WHERE " + EXPR, "{}")))
            .containsExactly(ofAggregation, warning);
            // reads several pages for one response
            Statement count = new SimpleStatement(formatQuery("SELECT COUNT(*) FROM %s WHERE " + EXPR), "{}")
                              .setFetchSize(3);
            assertThat(warnings(sessionNet().execute(count))).containsExactly(ofAggregation, warning);
            Statement paged = new SimpleStatement(formatQuery(FIND), "{}").setFetchSize(4);
            ResultSet pages = sessionNet().execute(paged);
            assertThat(pages.all()).hasSize(10);
            assertThat(pages.getAllExecutionInfo()).hasSize(3)
                                                   .allSatisfy(page -> assertThat(page.getWarnings())
                                                                       .containsExactly(warning));
            ResultSet first = net(sorted, bySort);
            assertThat(ids(first)).containsExactly("d0", "d1", "d2", "d3", "d4");
            assertThat(warnings(first)).containsExactly(warning);
            assertThat(answers.getCount()).isEqualTo(7);

            assertThat(warnings(net(byKey, key("d1"), "{}"))).isEmpty();
            assertThat(answers.getCount()).isEqualTo(7);
        }
        finally
        {
            unbuilt.set(TokenIntervals.NONE, TokenIntervals.NONE);
        }
        assertThat(warnings(net(FIND, "{}"))).isEmpty();
        assertThat(warnings(net(sorted, bySort))).isEmpty();
    }

    private static List<String> warnings(ResultSet result)
    {
        return result.getExecutionInfo().getWarnings();
    }

    private void assertReadFailure(RequestFailureReason reason) throws Exception
    {
        String where = " FROM %s WHERE " + EXPR;
        List<String> queries = List.of("SELECT key" + where.replace("?", "'{}'"),
                                       "SELECT COUNT(*)" + where.replace("?", "'{}'"),
                                       "SELECT json_index_count(doc_json)" + where.replace("?", "'{}'"),
                                       "SELECT key" + where.replace("?", "'{\"sort\": {\"v\": 1}}'") + " LIMIT 5");
        String warning = "The read of the JSON index " + INDEX + " failed: " + reason;
        for (ProtocolVersion version : new ProtocolVersion[]{ ProtocolVersion.V4, ProtocolVersion.V5 })
        {
            try (SimpleClient client = newSimpleClient(version))
            {
                for (String query : queries)
                {
                    Message.Response response = client.execute(
                        new QueryMessage(formatQuery(query), QueryOptions.forInternalCalls(
                            org.apache.cassandra.db.ConsistencyLevel.LOCAL_QUORUM, List.of())), false);
                    assertThat(response).as(query).isInstanceOf(ErrorMessage.class);
                    TransportException error = ((ErrorMessage) response).error;
                    assertThat(error).as(query)
                                     .isInstanceOf(org.apache.cassandra.exceptions.ReadFailureException.class);
                    Collection<RequestFailureReason> reasons =
                        ((org.apache.cassandra.exceptions.ReadFailureException) error).failureReasonByEndpoint.values();
                    if (version == ProtocolVersion.V4)
                        assertThat(reasons).as(query).isEmpty();
                    else
                        assertThat(reasons).as(query).containsExactly(reason);
                    assertThat(response.getWarnings()).as(query).filteredOn(w -> w.contains("JSON index"))
                                                      .containsExactly(warning);
                }
            }
        }
    }

    private static void assertEncodedFailure(RequestFailureReason reason, ProtocolVersion version)
    {
        InetAddressAndPort replica = FBUtilities.getBroadcastAddressAndPort();
        ErrorMessage message = ErrorMessage.fromException(
            new org.apache.cassandra.exceptions.ReadFailureException(
                org.apache.cassandra.db.ConsistencyLevel.LOCAL_QUORUM, 0, 1, false, Map.of(replica, reason)));
        ByteBuf body = Unpooled.buffer(ErrorMessage.codec.encodedSize(message, version));
        ErrorMessage.codec.encode(message, body, version);
        assertThat(body.readInt()).isEqualTo(ExceptionCode.READ_FAILURE.value);
        assertThat(CBUtil.readString(body)).isEqualTo("Operation failed - received 0 responses and 1 failures: " +
                                                      reason + " from " + replica);
        CBUtil.readConsistencyLevel(body);
        assertThat(body.readInt()).isZero();
        assertThat(body.readInt()).isEqualTo(1);
        assertThat(body.readInt()).isEqualTo(1);
        if (version == ProtocolVersion.V5)
        {
            assertThat(CBUtil.readInetAddr(body)).isEqualTo(replica.getAddress());
            assertThat(body.readUnsignedShort()).isEqualTo(reason.code);
        }
        assertThat(body.readableBytes()).isEqualTo(1);
    }

    // ---- limits ----

    /** The options that accept every document of at most 4,000,000 characters and 2,000 properties. */
    @Test
    public void testLimitsOfTheDataApi() throws Throwable
    {
        settings().queue_space = new DataStorageSpec.LongBytesBound("1GiB");
        createCollection(" WITH OPTIONS = {'max_document_bytes': '12000000', 'max_indexed_values': '250000', " +
                         "'max_parsed_values': '250000'}");
        String characters = "{'a': '" + "\u20ac".repeat(3_999_991) + "'}";
        assertThat(characters.length()).isEqualTo(4_000_000);
        insert("characters", characters);
        insert("values", "{'a': [" + list(200, i -> '[' + list(1000, j -> "1") + ']') + "]}");
        refresh();
        assertThat(find("{'a': {'$size': 200}}")).containsExactly("values");
        // 1,000 arrays of 1,000 elements are within the limits of the Data API: no value of the options accepts them
        assertThatThrownBy(() -> insert("more", "{'a': [" + list(251, i -> '[' + list(1000, j -> "1") + ']') + "]}"))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessage(INVALID_DOCUMENT + "The document has more than 250000 values");
    }

    /** The most documents of an indexed table that the queue of the node guarantees, over all the keyspaces. */
    @Test
    public void testIndexedTablesOfTheNode() throws Throwable
    {
        createCollection();
        settings().max_indexed_tables = 1;
        createTable("CREATE TABLE IF NOT EXISTS %s " + TABLE);
        assertThatThrownBy(() -> net("CREATE CUSTOM INDEX second ON %s (doc_json) USING 'JsonIndex'"))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessage("The cluster has 1 tables with a JSON index: json_index.max_indexed_tables (1) allows no more");
        settings().max_indexed_tables = 1000;
        settings().queue_space = new DataStorageSpec.LongBytesBound("15MiB");
        assertThatThrownBy(() -> net("CREATE CUSTOM INDEX second ON %s (doc_json) USING 'JsonIndex'"))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessage("The 2 tables with a JSON index would be guaranteed 8262144 bytes of json_index.queue_space, " +
                    "more than half of it (7864320): raise queue_space or lower max_document_bytes");
    }
}
