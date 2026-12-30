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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.exceptions.InvalidQueryException;
import com.datastax.driver.core.exceptions.ReadFailureException;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexBuildInProgressException;
import org.apache.cassandra.index.IndexExpressionUnavailableException;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.json.journal.JournalHeader;
import org.apache.cassandra.index.json.lifecycle.IndexLifecycle;
import org.apache.cassandra.index.json.lifecycle.IndexOptions;
import org.apache.cassandra.index.json.lifecycle.StatementRules;
import org.apache.cassandra.index.json.lifecycle.TableIndexes;
import org.apache.cassandra.index.json.query.IdFormat;
import org.apache.cassandra.index.json.space.ParseSpace;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.io.compress.EncryptorTest;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaUtils;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Indexes;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.MemtableParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.ViewMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.paxos.Paxos;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.OpOrder;
import org.awaitility.Awaitility;

import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The statements that create a JSON index or change its table, the rules that every node checks on its table, the
 * status that the index reports, and the validation of the documents of the writes.
 */
public class JsonIndexTest extends CQLTester
{
    private static final String CREATE = "CREATE CUSTOM INDEX %s ON %%s (doc) USING 'JsonIndex'";
    private static final String ENCRYPTED = "{'class': 'Encryptor', 'cipher_algorithm': 'AES/ECB/PKCS5Padding', " +
                                            "'secret_key_strength': 128, 'key_provider': '" +
                                            EncryptorTest.KeyProviderFactoryStub.class.getName() + "'}";

    private StorageCompatibilityMode mode;
    private JsonIndexOptions saved;

    /** The materialized views need the distributed system keyspaces. */
    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @Before
    public void allowCreate()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        JsonIndexOptions settings = settings();
        saved = new JsonIndexOptions();
        saved.allow_create = settings.allow_create;
        saved.skip_validation = settings.skip_validation;
        saved.max_indexed_tables = settings.max_indexed_tables;
        saved.max_path_indexes_per_table = settings.max_path_indexes_per_table;
        saved.queue_space = settings.queue_space;
        saved.allowed_analyzers = settings.allowed_analyzers;
        saved.allowed_tokenizers = settings.allowed_tokenizers;
        saved.allowed_token_filters = settings.allowed_token_filters;
        saved.allowed_char_filters = settings.allowed_char_filters;
        saved.gossip_status_max_bytes = settings.gossip_status_max_bytes;
        settings.allow_create = true;
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        JsonIndexOptions settings = settings();
        settings.allow_create = saved.allow_create;
        settings.skip_validation = saved.skip_validation;
        settings.max_indexed_tables = saved.max_indexed_tables;
        settings.max_path_indexes_per_table = saved.max_path_indexes_per_table;
        settings.queue_space = saved.queue_space;
        settings.allowed_analyzers = saved.allowed_analyzers;
        settings.allowed_tokenizers = saved.allowed_tokenizers;
        settings.allowed_token_filters = saved.allowed_token_filters;
        settings.allowed_char_filters = saved.allowed_char_filters;
        settings.gossip_status_max_bytes = saved.gossip_status_max_bytes;
        ClientWarn.instance.resetWarnings();
    }

    private static JsonIndexOptions settings()
    {
        return DatabaseDescriptor.getRawConfig().json_index;
    }

    private String createDocumentTable()
    {
        return createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text, other text)");
    }

    private void createDocumentIndex(String name, String with)
    {
        createIndexAsync(String.format(CREATE, name) + with);
    }

    private JsonIndex index(String name)
    {
        return (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(name);
    }

    private Index.Status status(String index)
    {
        return IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(), KEYSPACE, index);
    }

    private void awaitStatus(String index, Index.Status status)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> status(index) == status);
    }

    /**
     * Waits until the index serves: building, or built when it is the document index of a table that held no row when
     * its shards opened.
     */
    private void assertServing(String index)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> status(index) == Index.Status.FULL_REBUILD_STARTED
                               || status(index) == Index.Status.BUILD_SUCCEEDED);
        assertThat(index(index).status().failure()).isNull();
    }

    private void assertFailed(String index, String reason)
    {
        awaitStatus(index, Index.Status.BUILD_FAILED);
        assertThat(index(index).status().failure()).isEqualTo(reason);
    }

    /** The start of the messages of the rules that every schema change checks. */
    private String rulesOf(String index)
    {
        return "The JSON index " + index + " of " + KEYSPACE + '.' + currentTable() + ": ";
    }

    private void assertRefused(String statement, String message)
    {
        assertThatThrownBy(() -> execute(statement)).isInstanceOf(InvalidRequestException.class).hasMessage(message);
    }

    private List<String> warnings(String statement) throws Throwable
    {
        ClientWarn.instance.captureWarnings();
        try
        {
            execute(statement);
            List<String> warnings = ClientWarn.instance.getWarnings();
            return warnings == null ? List.of() : warnings;
        }
        finally
        {
            ClientWarn.instance.resetWarnings();
        }
    }

    /** Adds an index to the table without the checks of {@code CREATE INDEX}, as a concurrent statement can. */
    private IndexMetadata injectIndex(String name, String column, String... namesAndValues)
    {
        Map<String, String> options = new HashMap<>();
        options.put("class_name", "JsonIndex");
        for (int i = 0; i < namesAndValues.length; i += 2)
            options.put(namesAndValues[i], namesAndValues[i + 1]);
        TableMetadata table = currentTableMetadata();
        Map<String, String> completed = IndexOptions.complete(options, TableIndexes.of(table).documentLimits(),
                                                              Integer.MAX_VALUE);
        completed.put("target", column);
        IndexMetadata index = IndexMetadata.fromSchemaMetadata(name, IndexMetadata.Kind.CUSTOM, completed);
        injectTable(table.unbuild().indexes(table.indexes.with(index)).build());
        return index;
    }

    /** Replaces a table in the schema without validating it, as a schema that comes from another node. */
    private static void injectTable(TableMetadata table)
    {
        Schema.instance.transform(schema -> {
            KeyspaceMetadata keyspace = schema.getNullable(table.keyspace);
            return schema.withAddedOrUpdated(keyspace.withSwapped(keyspace.tables.withSwapped(table)));
        }, false);
    }

    @Test
    public void testCreateDocumentIndex() throws Throwable
    {
        createDocumentTable();
        createDocumentIndex("doc_idx", " WITH OPTIONS = {'dedicated_paths': ' b ,a&.x', 'max_paths': '100'}");

        Map<String, String> options = currentTableMetadata().indexes.get("doc_idx").get().options;
        assertThat(options.get("nonce")).matches("[0-9a-f]{32}");
        assertThat(options).containsEntry("dedicated_paths", "b, a&.x")
                           .containsEntry("max_paths", "100")
                           .containsEntry("max_document_bytes", "4000000")
                           .containsEntry("target", "doc");

        JsonIndex index = index("doc_idx");
        assertThat(index.view().nonce()).isEqualTo(options.get("nonce"));
        assertThat(index.view().definitionHash()).isEqualTo(JournalHeader.definitionHash(options));
        assertThat(index.view().options().number("max_paths")).isEqualTo(100);
        assertThat(index.ownsDirectory(IndexLifecycle.DIRECTORY)).isTrue();
        assertThat(index.ownsDirectory("other")).isFalse();
        assertThat(index.managesOwnBuildStatus()).isTrue();
        settings().gossip_status_max_bytes = 12345;
        assertThat(index.gossipStatusMaxBytes()).isEqualTo(12345);
        assertThat(index.dependsOn(currentTableMetadata().getColumn(ColumnIdentifier.getInterned("doc", true))))
        .isTrue();
        assertThat(index.dependsOn(currentTableMetadata().getColumn(ColumnIdentifier.getInterned("other", true))))
        .isFalse();

        // the document index of an empty table, once its shards are open
        awaitStatus("doc_idx", Index.Status.BUILD_SUCCEEDED);
        assertThat(index.status().failure()).isNull();
        assertThat(getCurrentColumnFamilyStore().indexManager.isIndexQueryable("doc_idx")).isTrue();

        // the same definition, written otherwise
        execute("CREATE CUSTOM INDEX IF NOT EXISTS other_name ON %s (doc) USING 'JsonIndex' " +
                "WITH OPTIONS = {'dedicated_paths': 'a&.x, b', 'max_paths': '100', 'max_depth': '16'}");
        assertThat(currentTableMetadata().indexes.size()).isEqualTo(1);
        assertRefused("CREATE CUSTOM INDEX other_name ON %s (doc) USING 'JsonIndex' " +
                      "WITH OPTIONS = {'dedicated_paths': 'a&.x, b', 'max_paths': '100'}",
                      "Index other_name is a duplicate of existing index doc_idx");

        // another definition
        assertRefused("CREATE CUSTOM INDEX second ON %s (doc) USING 'JsonIndex'",
                      "The table has the document index doc_idx already: a table has one document index, and path " +
                      "indexes");
        assertRefused("CREATE CUSTOM INDEX second ON %s (other) USING 'JsonIndex'",
                      "The table has the document index doc_idx already: a table has one document index, and path " +
                      "indexes");
    }

    @Test
    public void testOptionsAreChecked()
    {
        createDocumentTable();
        assertRefused(String.format(CREATE, "i") + " WITH OPTIONS = {'max_depth': '0'}",
                      "The option max_depth must be from 1 to 100, but is 0");
        assertRefused(String.format(CREATE, "i") + " WITH OPTIONS = {'unknown': '0'}",
                      "Unknown option of a JSON index: unknown");
        assertRefused(String.format(CREATE, "i") + " WITH OPTIONS = {'dedicated_paths': '_id'}",
                      "The option dedicated_paths accepts no path of _id, but has '_id'");
        assertRefused("CREATE CUSTOM INDEX i ON %s (doc, other) USING 'JsonIndex'", "A JSON index needs one column");
        assertRefused("CREATE CUSTOM INDEX i ON %s () USING 'JsonIndex'", "A JSON index needs one column");
        assertThat(currentTableMetadata().indexes.size()).isZero();
    }

    @Test
    public void testClassNames() throws Throwable
    {
        createDocumentTable();
        for (String className : new String[]{ "jsonindex", "JSONINDEX", JsonIndex.class.getName() })
        {
            createIndexAsync("CREATE CUSTOM INDEX i ON %s (doc) USING '" + className + '\'');
            assertServing("i");
            assertThat(index("i")).isInstanceOf(JsonIndex.class);
            execute("DROP INDEX " + KEYSPACE + ".i");
        }
    }

    @Test
    public void testDedicatedPathsCeiling() throws Throwable
    {
        createDocumentTable();
        String over = "The option dedicated_paths has %d paths, more than %d, the value of the system property " +
                      "cassandra.json_index.max_dedicated_paths";
        assertRefused(String.format(CREATE, "i") + " WITH OPTIONS = {'dedicated_paths': '" + paths(257) + "'}",
                      String.format(over, 257, 256));
        createDocumentIndex("i", " WITH OPTIONS = {'dedicated_paths': '" + paths(256) + "'}");
        assertServing("i");

        // only the coordinator of CREATE INDEX reads the ceiling: a lower one refuses no later statement
        try (WithProperties properties = new WithProperties())
        {
            properties.set(CassandraRelevantProperties.JSON_INDEX_MAX_DEDICATED_PATHS, 10);
            execute("ALTER TABLE %s ADD added text");
            execute("ALTER KEYSPACE " + KEYSPACE + " WITH durable_writes = true");

            createDocumentTable();
            assertRefused(String.format(CREATE, "j") + " WITH OPTIONS = {'dedicated_paths': '" + paths(11) + "'}",
                          String.format(over, 11, 10));
            createDocumentIndex("j", " WITH OPTIONS = {'dedicated_paths': '" + paths(10) + "'}");
            assertServing("j");
        }
        try (WithProperties properties = new WithProperties())
        {
            properties.set(CassandraRelevantProperties.JSON_INDEX_MAX_DEDICATED_PATHS, 300);
            createDocumentTable();
            createDocumentIndex("k", " WITH OPTIONS = {'dedicated_paths': '" + paths(300) + "'}");
            assertServing("k");
        }
    }

    private static String paths(int count)
    {
        StringJoiner paths = new StringJoiner(", ");
        for (int i = 0; i < count; i++)
            paths.add("p" + i);
        return paths.toString();
    }

    @Test
    public void testDescribeReplayed() throws Throwable
    {
        createDocumentTable();
        createDocumentIndex("i", " WITH OPTIONS = {'max_paths': '100'}");
        assertServing("i");
        String nonce = index("i").view().nonce();
        String described = executeNet("DESCRIBE INDEX " + KEYSPACE + ".i").one().getString("create_statement");
        assertThat(described).contains(nonce);

        // while the index exists, the statement finds it
        assertRefused(described.replace(" i ON ", " other ON "), "Index other is a duplicate of existing index i");

        // after a drop, the index gets a nonce of its own
        execute("DROP INDEX " + KEYSPACE + ".i");
        createIndexAsync(described);
        assertServing("i");
        assertThat(index("i").view().nonce()).matches("[0-9a-f]{32}").isNotEqualTo(nonce);
        assertThat(index("i").view().options().number("max_paths")).isEqualTo(100);
    }

    @Test
    public void testIdFormat() throws Throwable
    {
        String options = " WITH OPTIONS = {'id_format': 'data_api'}";
        for (String key : new String[]{ "k text PRIMARY KEY", "k frozen<tuple<tinyint, ascii>> PRIMARY KEY",
                                        "k frozen<tuple<tinyint, text, text>> PRIMARY KEY",
                                        "k frozen<tuple<tinyint, text>>, l int, PRIMARY KEY ((k, l))" })
        {
            createTable("CREATE TABLE %s (doc text, " + key + ')');
            assertThatThrownBy(() -> execute(String.format(CREATE, "i") + options))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("The option id_format needs a partition key of one column, of type " +
                                  "tuple<tinyint, text>");
            assertThat(currentTableMetadata().indexes.size()).isZero();
        }

        createTable("CREATE TABLE %s (k frozen<tuple<tinyint, text>> PRIMARY KEY, doc text)");
        createDocumentIndex("i", options);
        assertServing("i");
        String described = executeNet("DESCRIBE INDEX " + KEYSPACE + ".i").one().getString("create_statement");
        assertThat(described).contains("'id_format': 'data_api'");
        assertRefused(described.replace(" i ON ", " other ON "), "Index other is a duplicate of existing index i");
        execute("DROP INDEX " + KEYSPACE + ".i");
        createIndexAsync(described);
        assertServing("i");
        assertThat(index("i").view().options().idFormat()).isEqualTo(IdFormat.DATA_API);
    }

    /**
     * The type of the text accepts bytes that are not well-formed UTF-8: a key that has them is not an {@code _id}.
     */
    @Test
    public void testKeysThatAreNotAnId() throws Throwable
    {
        String insert = "INSERT INTO %%s (k, doc) VALUES ((%d, blob_as_text(%s)), '{\"a\": 1}')";
        createTable("CREATE TABLE %s (k frozen<tuple<tinyint, text>> PRIMARY KEY, doc text)");
        for (int type : new int[]{ 1, 2, 3, 5, 9 })
            execute(String.format(insert, type, "0xc080"));
        createDocumentIndex("i", " WITH OPTIONS = {'id_format': 'data_api'}");
        awaitStatus("i", Index.Status.BUILD_SUCCEEDED);
        for (int type : new int[]{ 1, 2, 3, 5, 9 })
            execute(String.format(insert, type, "0xeda080"));
        execute("INSERT INTO %s (k, doc) VALUES ((2, '7'), '{\"a\": 1}')");

        String count = "SELECT count(*) FROM %s WHERE expr(i, ?)";
        assertRowsNet(executeNet(count, "{\"filter\": {\"a\": 1}, \"refresh\": \"wait_for\"}"),
                      row(11L));
        assertRowsNet(executeNet(count, "{\"filter\": {\"_id\": {\"$ne\": \"(2, '7')\"}}}"), row(10L));
        // the matcher alone decides on the range
        assertRowsNet(executeNet(count, "{\"filter\": {\"$or\": [{\"_id\": {\"$gt\": \"(2, '1')\"}}, {\"b\": 1}]}}"),
                      row(1L));
        assertThat(index("i").status().failure()).isNull();
    }

    @Test
    public void testReleaseOfTheCluster() throws Throwable
    {
        createDocumentTable();
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.9");
        try
        {
            // a node of a release without the index
            Gossiper.instance.initializeNodeUnsafe(peer, UUID.randomUUID(), 1);
            Gossiper.instance.injectApplicationState(peer, ApplicationState.RELEASE_VERSION,
                                                     StorageService.instance.valueFactory.releaseVersion("5.0.6"));
            Gossiper.instance.clusterVersionProvider.reset();
            assertThatThrownBy(() -> execute(String.format(CREATE, "i")))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageStartingWith("A JSON index cannot be created while a node runs the release 5.0.6: the first " +
                                    "release with the JSON index is ");

            // a node whose release gossip does not know yet
            Gossiper.instance.endpointStateMap.put(peer, new EndpointState(new HeartBeatState(1, 1)));
            Gossiper.instance.clusterVersionProvider.reset();
            assertRefused(String.format(CREATE, "i"),
                          "A JSON index cannot be created now: gossip does not know the release of the node " + peer +
                          ": retry once this node has heard of it, or run the statement on another node");

            // gossip knows the release of every node, the time that the minimum version waits to be sure has not passed
            Gossiper.instance.injectApplicationState(peer, ApplicationState.RELEASE_VERSION,
                                                     StorageService.instance.valueFactory.releaseVersion());
            Gossiper.instance.clusterVersionProvider.reset();
            Gossiper.instance.getMinVersion();
            Gossiper.instance.setNotUpgradingSinceMillisUnsafe(currentTimeMillis() + TimeUnit.HOURS.toMillis(1));
            assertThat(Gossiper.instance.getMinVersion()).isEqualTo(CassandraVersion.NULL_VERSION);
            createDocumentIndex("quiet", "");
            assertServing("quiet");
            execute("DROP INDEX " + KEYSPACE + ".quiet");
        }
        finally
        {
            Gossiper.instance.endpointStateMap.remove(peer);
            Gossiper.instance.clusterVersionProvider.reset();
        }
        createDocumentIndex("i", "");
        assertServing("i");
    }

    @Test
    public void testLaterStatementsAcceptOptionsOfALaterRelease() throws Throwable
    {
        createDocumentTable();
        injectIndex("i", "doc");
        TableMetadata table = currentTableMetadata();
        IndexMetadata index = table.indexes.get("i").get();
        Map<String, String> options = new HashMap<>(index.options);
        options.put("max_something_new", "12");
        IndexMetadata later = IndexMetadata.fromSchemaMetadata("i", IndexMetadata.Kind.CUSTOM, options);
        injectTable(table.unbuild().indexes(table.indexes.replace(later)).build());

        execute("ALTER TABLE %s ADD added text");
        execute("ALTER KEYSPACE " + KEYSPACE + " WITH durable_writes = true");
        assertThat(currentTableMetadata().getColumn(ColumnIdentifier.getInterned("added", true))).isNotNull();
    }

    @Test
    public void testLaterStatementsOnATableThatBreaksARule() throws Throwable
    {
        DatabaseDescriptor.setDynamicDataMaskingEnabled(true);
        try
        {
            String masked = createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text MASKED WITH DEFAULT)");
            TableMetadata maskedTable = Schema.instance.getTableMetadata(KEYSPACE, masked);
            createDocumentTable();
            createDocumentIndex("i", "");
            assertServing("i");
            ColumnIdentifier doc = ColumnIdentifier.getInterned("doc", true);
            injectTable(currentTableMetadata().unbuild()
                                              .alterColumnMask(doc, maskedTable.getColumn(doc).getMask())
                                              .build());

            String message = rulesOf("i") + "A JSON index needs a column without a mask, but doc has one: drop the " +
                             "mask (ALTER TABLE ... ALTER doc DROP MASKED), or the index";
            assertRefused("ALTER TABLE %s ADD added text", message);
            assertRefused("ALTER KEYSPACE " + KEYSPACE + " WITH durable_writes = true", message);
            execute("ALTER TABLE %s ALTER doc DROP MASKED");
            execute("ALTER TABLE %s ADD added text");
        }
        finally
        {
            DatabaseDescriptor.setDynamicDataMaskingEnabled(false);
        }
    }

    @Test
    public void testQueriesOfAnIndexBuiltOnAnEmptyTable() throws Throwable
    {
        createDocumentTable();
        createDocumentIndex("i", "");
        awaitStatus("i", Index.Status.BUILD_SUCCEEDED);
        execute("INSERT INTO %s (k, doc) VALUES (1, '{\"a\": 1}')");

        // the index answers; the row is visible after the next refresh of its shard
        assertThat(execute("SELECT k FROM %s WHERE expr(i, '{\"filter\": {\"a\": 2}}')")).isEmpty();
        // a statement is checked before it is read
        assertThatThrownBy(() -> execute("SELECT * FROM %s WHERE expr(i, '{\"filter\": {\"a\": {\"$near\": 1}}}')"))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageStartingWith("The expression of the JSON index i: ");

        // the operators of the column are those of a column without an index
        assertThatThrownBy(() -> execute("SELECT * FROM %s WHERE doc = '{\"a\": 1}'"))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("ALLOW FILTERING");
        assertRows(execute("SELECT k FROM %s WHERE doc = '{\"a\": 1}' ALLOW FILTERING"), row(1));
        assertRows(execute("SELECT k FROM %s WHERE doc > '{' ALLOW FILTERING"), row(1));
    }

    /**
     * The drop of an index and the creation of another one with its name that arrive as one schema change, as in a
     * schema pulled after a partition.
     */
    @Test
    public void testClassReplacedUnderTheSameName() throws Throwable
    {
        createDocumentTable();
        createDocumentIndex("i", "");
        awaitStatus("i", Index.Status.BUILD_SUCCEEDED);
        execute("INSERT INTO %s (k, doc) VALUES (1, '{\"a\": 1}')");
        JsonIndex first = index("i");
        TableMetadata withJson = currentTableMetadata();
        assertThat(indexDirectories()).isNotEmpty();

        IndexMetadata sai = IndexMetadata.fromSchemaMetadata("i",
                                                             IndexMetadata.Kind.CUSTOM,
                                                             Map.of("class_name", "StorageAttachedIndex",
                                                                    "target", "doc"));
        injectTable(withJson.unbuild().indexes(Indexes.of(sai)).build());
        assertThat(getCurrentColumnFamilyStore().indexManager.getIndexByName("i"))
        .isInstanceOf(StorageAttachedIndex.class);
        first.lifecycle().closing().get(1, TimeUnit.MINUTES);
        assertThat(indexDirectories()).isEmpty();
        waitForIndexQueryable("i");
        assertRows(execute("SELECT k FROM %s WHERE doc = '{\"a\": 1}'"), row(1));

        execute("TRUNCATE %s");
        injectTable(withJson);
        assertThat(index("i")).isNotSameAs(first);
        awaitStatus("i", Index.Status.BUILD_SUCCEEDED);
        assertThat(indexDirectories()).isNotEmpty();
        assertThat(execute("SELECT k FROM %s WHERE expr(i, '{\"filter\": {\"a\": 2}}')")).isEmpty();
        execute("INSERT INTO %s (k, doc) VALUES (2, '{\"a\": 2}')");
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> !execute("SELECT k FROM %s WHERE expr(i, '{\"filter\": {\"a\": 2}}')").isEmpty());
        assertRows(execute("SELECT k FROM %s WHERE expr(i, '{\"filter\": {\"a\": 2}}')"), row(2));
    }

    /** The directories of the generations of the document index of the current table. */
    private List<File> indexDirectories()
    {
        List<File> directories = new ArrayList<>();
        for (File directory : getCurrentColumnFamilyStore().getDirectories().getCFDirectories())
        {
            File parent = new File(directory, Directories.JSON_INDEX_SUBDIR);
            if (parent.exists())
                directories.addAll(List.of(parent.tryList()));
        }
        return directories;
    }

    @Test
    public void testQueryArrivingAtAReplica() throws Throwable
    {
        createDocumentTable();
        // a write that does not end, so that the index stays building
        OpOrder.Group write = Keyspace.writeOrder.start();
        createDocumentIndex("i", "");
        assertServing("i");
        assertThat(status("i")).isEqualTo(Index.Status.FULL_REBUILD_STARTED);

        // as a coordinator of another release would send it
        TableMetadata table = currentTableMetadata();
        IndexMetadata index = table.indexes.get("i").get();
        RowFilter.CustomExpression expression = new RowFilter.CustomExpression(table, index,
                                                                               UTF8Type.instance.decompose("{}"));
        RowFilter filter = RowFilter.builder(false).add(expression).build();
        ReadCommand sent = PartitionRangeReadCommand.create(table, FBUtilities.nowInSeconds(), ColumnFilter.all(table),
                                                            filter, DataLimits.NONE,
                                                            DataRange.allData(table.partitioner));
        ReadCommand received;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            ReadCommand.serializer.serialize(sent, out, MessagingService.current_version);
            try (DataInputBuffer in = new DataInputBuffer(out.getData()))
            {
                received = ReadCommand.serializer.deserialize(in, MessagingService.current_version);
            }
        }

        // a value without the layout of a node is not read
        assertThat(received.indexQueryPlan()).isNotNull();
        received.maybeValidateIndexes();
        assertThatThrownBy(() -> received.indexQueryPlan().searcherFor(received))
        .isInstanceOf(IndexExpressionUnavailableException.class)
        .hasMessageContaining("does not start with a known layout");
        // the index is not queryable, so the read stops there, before it would scan the range
        try (ReadExecutionController controller = received.executionController())
        {
            assertThatThrownBy(() -> received.executeLocally(controller))
            .isInstanceOf(IndexBuildInProgressException.class);
        }
        finally
        {
            write.close();
        }

        // a built index reaches the searcher, which cannot read the value
        createDocumentTable();
        createDocumentIndex("j", "");
        awaitStatus("j", Index.Status.BUILD_SUCCEEDED);
        execute("INSERT INTO %s (k, doc) VALUES (1, '{\"a\": 1}')");
        ReadCommand built = received(currentTableMetadata(), "j", UTF8Type.instance.decompose("{}"));
        try (ReadExecutionController controller = built.executionController())
        {
            assertThatThrownBy(() -> built.executeLocally(controller))
            .isInstanceOf(IndexExpressionUnavailableException.class)
            .hasMessageContaining("does not start with a known layout")
            .satisfies(e -> assertThat(((IndexExpressionUnavailableException) e).getReason())
                            .isEqualTo(RequestFailureReason.INDEX_NOT_AVAILABLE));
        }
    }

    /**
     * The replicas whose status a coordinator does not know, as when it is left out of their gossip for its size, are
     * asked after those known to be built, and answer for themselves.
     */
    @Test
    public void testReplicaOfUnknownStatus() throws Throwable
    {
        createDocumentTable();
        createDocumentIndex("i", "");
        awaitStatus("i", Index.Status.BUILD_SUCCEEDED);
        InetAddressAndPort node = FBUtilities.getBroadcastAddressAndPort();
        Replica local = ReplicaUtils.full(node);
        Replica peer = ReplicaUtils.full(InetAddressAndPort.getByName("127.0.0.2"));
        EndpointsForRange replicas = EndpointsForRange.of(peer, local);
        String query = "SELECT k FROM %%s WHERE expr(%s, '{\"filter\": {\"a\": 1}}')";
        assertThat(filterForQuery(replicas, "i")).containsExactly(local, peer);
        assertThat(executeNet(String.format(query, "i")).all()).isEmpty();

        // an index that is building, on the coordinator too
        createDocumentTable();
        execute("INSERT INTO %s (k, doc) VALUES (1, '{\"a\": 1}')");
        // a write that does not end, so that the index stays building
        try (OpOrder.Group write = Keyspace.writeOrder.start())
        {
            createDocumentIndex("j", "");
            assertServing("j");
            // the end of the opening reports building again, which would put back the entry removed below; the manager
            // runs these tasks in order, and this one finds the shards open
            getCurrentColumnFamilyStore().indexManager.buildIndex(index("j")).get(1, TimeUnit.MINUTES);
            assertThat(filterForQuery(replicas, "j")).containsExactly(peer);

            // the same while its status is not known: the read reaches the replica, which has the row and refuses. The
            // two are one node here, so the replica does not find the reason in its own status
            Map<String, Index.Status> statuses = IndexStatusManager.instance.peerIndexStatus.get(node);
            Index.Status status = statuses.remove(KEYSPACE + ".j");
            assertThat(status).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
            try
            {
                assertThat(filterForQuery(replicas, "j")).containsExactly(peer, local);
                assertThatThrownBy(() -> executeNet(String.format(query, "j")))
                .isInstanceOf(ReadFailureException.class)
                .satisfies(e -> assertThat(((ReadFailureException) e).getFailuresMap().values())
                                .containsExactly(RequestFailureReason.INDEX_NOT_AVAILABLE.code));
            }
            finally
            {
                statuses.put(KEYSPACE + ".j", status);
            }

            // a replica that knows its own status gives the reason
            ReadCommand read = received(currentTableMetadata(), "j", UTF8Type.instance.decompose("{}"));
            try (ReadExecutionController controller = read.executionController())
            {
                assertThatThrownBy(() -> read.executeLocally(controller))
                .isInstanceOf(IndexBuildInProgressException.class);
            }
        }
    }

    /** @return the replicas that a read with the index of the current table asks, in their order */
    private EndpointsForRange filterForQuery(EndpointsForRange replicas, String index) throws IOException
    {
        ReadCommand read = received(currentTableMetadata(), index, UTF8Type.instance.decompose("{}"));
        return IndexStatusManager.instance.filterForQuery(replicas, Keyspace.open(KEYSPACE), read.indexQueryPlan(),
                                                          ConsistencyLevel.ONE);
    }

    /**
     * @return a range read of the whole table with the value as the expression of the index, as a replica receives it
     */
    private static ReadCommand received(TableMetadata table, String index, ByteBuffer value) throws IOException
    {
        RowFilter.CustomExpression expression = new RowFilter.CustomExpression(table, table.indexes.get(index).get(),
                                                                               value);
        RowFilter filter = RowFilter.builder(false).add(expression).build();
        ReadCommand sent = PartitionRangeReadCommand.create(table, FBUtilities.nowInSeconds(), ColumnFilter.all(table),
                                                            filter, DataLimits.NONE,
                                                            DataRange.allData(table.partitioner));
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            ReadCommand.serializer.serialize(sent, out, MessagingService.current_version);
            try (DataInputBuffer in = new DataInputBuffer(out.getData()))
            {
                return ReadCommand.serializer.deserialize(in, MessagingService.current_version);
            }
        }
    }

    @Test
    public void testTableRules()
    {
        createTable("CREATE TABLE %s (k int, c int, doc text, PRIMARY KEY (k, c))");
        assertRefused(String.format(CREATE, "i"),
                      rulesOf("i") + "A JSON index needs a table without clustering columns");

        createTable("CREATE TABLE %s (k int, c int, s text static, doc text, PRIMARY KEY (k, c))");
        assertRefused(String.format(CREATE, "i"), rulesOf("i") + "A JSON index needs a table without static columns");

        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc counter)");
        assertRefused(String.format(CREATE, "i"), "Secondary indexes on counter tables aren't supported");

        createTable("CREATE TABLE %s (k text PRIMARY KEY, doc int, l list<text>, f frozen<list<text>>)");
        assertRefused("CREATE CUSTOM INDEX i ON %s (doc) USING 'JsonIndex'",
                      rulesOf("i") + "A JSON index needs a column of type text, but doc is int");
        assertRefused("CREATE CUSTOM INDEX i ON %s (l) USING 'JsonIndex'",
                      rulesOf("i") + "A JSON index needs a column of type text, but l is list<text>");
        assertRefused("CREATE CUSTOM INDEX i ON %s (full(f)) USING 'JsonIndex'",
                      rulesOf("i") + "A JSON index indexes the values of its column, but has the target full(f)");

        createTable("CREATE TABLE %s (k text, k2 text, doc text, PRIMARY KEY ((k, k2)))");
        assertRefused("CREATE CUSTOM INDEX i ON %s (k) USING 'JsonIndex'",
                      rulesOf("i") + "A JSON index needs a regular column, but k is not");

        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text) WITH compression = " + ENCRYPTED);
        assertRefused(String.format(CREATE, "i"),
                      rulesOf("i") + "A JSON index needs a table without encryption at rest, but the table has the " +
                      "compressor Encryptor: change the compression of the table first (ALTER TABLE ... WITH " +
                      "compression), or drop the index");

        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text) WITH memtable = 'persistent_memory'");
        assertRefused(String.format(CREATE, "i"),
                      "A JSON index needs a memtable type that flushes and replays the commit log, but the memtable " +
                      "configuration persistent_memory does not");

        DatabaseDescriptor.setDynamicDataMaskingEnabled(true);
        try
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text MASKED WITH DEFAULT)");
            assertRefused(String.format(CREATE, "i"),
                          rulesOf("i") + "A JSON index needs a column without a mask, but doc has one: drop the mask " +
                          "(ALTER TABLE ... ALTER doc DROP MASKED), or the index");

            // a mask added while the index exists
            createDocumentTable();
            createDocumentIndex("unmasked", "");
            assertRefused("ALTER TABLE %s ALTER doc MASKED WITH DEFAULT",
                          rulesOf("unmasked") + "A JSON index needs a column without a mask, but doc has one: drop " +
                          "the mask (ALTER TABLE ... ALTER doc DROP MASKED), or the index");
            assertThat(currentTableMetadata().getColumn(ColumnIdentifier.getInterned("doc", true)).isMasked())
            .isFalse();
        }
        finally
        {
            DatabaseDescriptor.setDynamicDataMaskingEnabled(false);
        }

        createDocumentTable();
        createViewAsync("CREATE MATERIALIZED VIEW %s AS SELECT * FROM %s WHERE k IS NOT NULL AND doc IS NOT NULL " +
                   "PRIMARY KEY (doc, k)");
        assertRefused(String.format(CREATE, "i"), "A JSON index needs a table without materialized views");
    }

    @Test
    public void testNodeRules()
    {
        createDocumentTable();

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
        assertRefused(String.format(CREATE, "i"),
                      "A JSON index cannot be created while storage_compatibility_mode is HCD_1: move the cluster to " +
                      "UPGRADING or NONE first");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);

        settings().allow_create = false;
        assertRefused(String.format(CREATE, "i"),
                      "A JSON index can be created only once json_index.allow_create is true on the coordinator of " +
                      "the statement");
        settings().allow_create = true;

        try (WithProperties properties = new WithProperties())
        {
            properties.set(CassandraRelevantProperties.CUSTOM_INDEX_BUILD_DECIDER, "some.Decider");
            assertRefused(String.format(CREATE, "i"),
                          "A JSON index cannot be created with a custom index build decider " +
                          "(cassandra.custom_index_build_decider)");
        }

        createDocumentIndex("i", "");
        assertServing("i");
    }

    @Test
    public void testIndexedTables()
    {
        createDocumentTable();
        createDocumentIndex("first", "");
        String second = createDocumentTable();

        settings().max_indexed_tables = 1;
        assertRefused(String.format(CREATE, "second"),
                      "The cluster has 1 tables with a JSON index: json_index.max_indexed_tables (1) allows no more");

        // each table is guaranteed max_document_bytes and 128 KiB of the half of queue_space
        settings().max_indexed_tables = 100;
        settings().queue_space = new DataStorageSpec.LongBytesBound("8MiB");
        assertRefused(String.format(CREATE, "second") + " WITH OPTIONS = {'max_document_bytes': '1000000'}",
                      "The 2 tables with a JSON index would be guaranteed 6228224 bytes of json_index.queue_space, " +
                      "more than half of it (4194304): raise queue_space or lower max_document_bytes");
        execute("DROP INDEX " + KEYSPACE + ".first");
        assertThat(currentTable()).isEqualTo(second);
        createDocumentIndex("second", " WITH OPTIONS = {'max_document_bytes': '1000000'}");
        assertServing("second");
    }

    @Test
    public void testDefinitionsSize()
    {
        createDocumentTable();
        StringJoiner paths = new StringJoiner(", ");
        for (int i = 0; i < 70; i++)
            paths.add(String.valueOf((char) ('a' + i % 26)).repeat(3_990) + i);
        assertThatThrownBy(() -> execute(String.format(CREATE, "i") + " WITH OPTIONS = {'max_path_length': " +
                                         "'4000', 'dedicated_paths': '" + paths + "'}"))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageMatching("The definitions of the JSON indexes of the table would take 2\\d{5} bytes, more than " +
                            "262144: use shorter names or options");
        assertThat(currentTableMetadata().indexes.size()).isZero();
    }

    @Test
    public void testPathIndexes() throws Throwable
    {
        createDocumentTable();
        // what this release refuses comes before any other rule
        assertRefused("CREATE CUSTOM INDEX p ON %s (doc) USING 'JsonIndex' WITH OPTIONS = {'path': 'a', " +
                      "'dimension': '3'}",
                      "This release of the JSON index does not support vector indexes");

        assertRefused("CREATE CUSTOM INDEX p ON %s (doc) USING 'JsonIndex' WITH OPTIONS = {'path': 'a', " +
                      "'sortable': 'true'}",
                      "A path index needs the document index of the table, which must be created first");
        createDocumentIndex("d", "");
        assertRules(pathIndex("p", "other", "path", "a", "sortable", "true"),
                    "A path index must be on the column of the document index d");
        IndexMetadata accepted = pathIndex("p", "doc", "path", "a", "sortable", "true");
        StatementRules.checkIndexesOfTable(currentTableMetadata(), accepted);

        settings().max_path_indexes_per_table = 0;
        assertRules(pathIndex("p", "doc", "path", "a", "sortable", "true"),
                    "The table has 0 path indexes: json_index.max_path_indexes_per_table (0) allows no more");
    }

    /** A path index as {@code CREATE INDEX} would add it, with its completed options. */
    private IndexMetadata pathIndex(String name, String column, String... namesAndValues)
    {
        Map<String, String> options = new HashMap<>();
        options.put("class_name", "JsonIndex");
        for (int i = 0; i < namesAndValues.length; i += 2)
            options.put(namesAndValues[i], namesAndValues[i + 1]);
        TableMetadata table = currentTableMetadata();
        Map<String, String> completed = IndexOptions.complete(options, TableIndexes.of(table).documentLimits(),
                                                              Integer.MAX_VALUE);
        completed.put("target", column);
        return IndexMetadata.fromSchemaMetadata(name, IndexMetadata.Kind.CUSTOM, completed);
    }

    private void assertRules(IndexMetadata index, String message)
    {
        assertThatThrownBy(() -> StatementRules.checkIndexesOfTable(currentTableMetadata(), index))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage(message);
    }

    /** The rules of the sort paths of a statement, and what a client reads of them in the schema. */
    @Test
    public void testSortPaths() throws Throwable
    {
        String table = createDocumentTable();
        String create = "CREATE CUSTOM INDEX i ON %%s (doc) USING 'JsonIndex' WITH OPTIONS = {'sort_paths': '%s'}";
        assertRefused(String.format(create, "_id"), "The option sort_paths accepts no path of _id, but has '_id'");
        assertRefused(String.format(create, "a, b, a "), "The option sort_paths has the path 'a' twice");
        assertRefused(String.format(create, "a.*"), "The option sort_paths accepts no wildcard, but has 'a.*'");
        assertRefused(String.format(create, "a.0"),
                      "The option sort_paths accepts no all-digit segment, but has 'a.0'");
        assertRefused(String.format(create, "$vector"),
                      "The option sort_paths accepts no segment that starts with $, but has '$vector'");
        assertRefused(String.format(create, ""), "The option sort_paths has an empty entry");
        assertRefused(String.format(create, paths(65)), "The option sort_paths has 65 paths, more than 64");
        assertRefused(String.format(create, "a', 'dedicated_paths': 'b, a"),
                      "The path 'a' is in both sort_paths and dedicated_paths: a sort path is already dedicated");
        assertThat(currentTableMetadata().indexes.size()).isZero();

        String normalized = "price, address.city, a&.b, c&,d, e&*";
        executeNet(String.format(create, " price,address.city ,  a&.b, c&,d,e&*"));
        assertServing("i");
        assertThat(executeNet("SELECT options FROM system_schema.indexes WHERE keyspace_name = ? AND table_name = ? " +
                              "AND index_name = 'i'", KEYSPACE, table).one()
                                                                      .getMap("options", String.class, String.class))
        .containsEntry("sort_paths", normalized)
        .containsEntry("sort_key_bytes", "256");
        assertThat(sessionNet().getCluster().getMetadata().getKeyspace(KEYSPACE).getTable(table).getIndex("i")
                               .getOption("sort_paths")).isEqualTo(normalized);
        assertThat(executeNet("DESCRIBE INDEX " + KEYSPACE + ".i").one().getString("create_statement"))
        .contains("'sort_paths': '" + normalized + '\'');

        // the same paths in another order are the same definition, and the first order stays
        execute("CREATE CUSTOM INDEX IF NOT EXISTS other_name ON %s (doc) USING 'JsonIndex' " +
                "WITH OPTIONS = {'sort_paths': 'e&*, a&.b, c&,d, address.city, price'}");
        assertThat(currentTableMetadata().indexes.size()).isEqualTo(1);
        assertThat(currentTableMetadata().indexes.get("i").get().options).containsEntry("sort_paths", normalized);

        // the most paths that a table can have, and an index without any
        execute("DROP INDEX " + KEYSPACE + ".i");
        execute(String.format(create, paths(64)));
        assertServing("i");
        execute("DROP INDEX " + KEYSPACE + ".i");
        createDocumentIndex("i", "");
        assertThat(currentTableMetadata().indexes.get("i").get().options).doesNotContainKey("sort_paths");
    }

    @Test
    public void testAnalyzedPaths()
    {
        createDocumentTable();
        injectIndex("d", "doc", "excluded_paths", "secret, open.part");
        injectIndex("t", "doc", "path", "title, comments.*.text", "index_analyzer", "standard");

        String analyzed = "The index t analyzes the values at 'title, comments.*.text', which overlap '%s': a value " +
                          "cannot be analyzed twice";
        assertRules(pathIndex("u", "doc", "path", "title", "index_analyzer", "english"),
                    String.format(analyzed, "title"));
        assertRules(pathIndex("u", "doc", "path", "a, *.x.text", "index_analyzer", "standard"),
                    String.format(analyzed, "a, *.x.text"));
        assertThatThrownBy(() -> StatementRules.checkIndexesOfTable(currentTableMetadata(),
                                                                    pathIndex("u", "doc", "path", "secret.x",
                                                                              "index_analyzer", "standard")))
        .hasMessageContaining("secret.x");
        // some of the paths of a pattern are indexed, and one path can have an analyzer and be a sort path
        StatementRules.checkIndexesOfTable(currentTableMetadata(),
                                           pathIndex("u", "doc", "path", "open.*", "index_analyzer", "standard"));
        StatementRules.checkIndexesOfTable(currentTableMetadata(),
                                           pathIndex("u", "doc", "path", "title", "sortable", "true"));
    }

    @Test
    public void testSortAndVectorPaths()
    {
        createDocumentTable();
        StringJoiner sortPaths = new StringJoiner(", ").add("a");
        for (int i = 1; i < 64; i++)
            sortPaths.add("s" + (char) ('a' + i / 26) + (char) ('a' + i % 26));
        injectIndex("d", "doc", "sort_paths", sortPaths.toString());

        assertRules(pathIndex("v", "doc", "path", "a", "dimension", "3"),
                    "The path 'a' is a sort path of the index d: it cannot be the path of a vector index");
        assertRules(pathIndex("s", "doc", "path", "a", "sortable", "true"),
                    "The path 'a' is a sort path already, of the index d");
        assertRules(pathIndex("s", "doc", "path", "b", "sortable", "true"),
                    "The table would have 65 sort paths, more than 64");

        injectIndex("v", "doc", "path", "x", "dimension", "3");
        assertRules(pathIndex("s", "doc", "path", "x", "sortable", "true"),
                    "The path 'x' is the path of the vector index v: it cannot be a sort path");
    }

    @Test
    public void testIndexesFoundInTheSchema()
    {
        createDocumentTable();
        IndexMetadata first = injectIndex("doc_a", "doc");
        IndexMetadata second = injectIndex("doc_b", "doc");
        IndexMetadata winner = first.id.compareTo(second.id) < 0 ? first : second;
        IndexMetadata loser = winner == first ? second : first;

        // of two document indexes created at once, the lowest id wins on every node
        assertServing(winner.name);
        assertFailed(loser.name, "The table has the document index " + winner.name + ", created at the same time " +
                                 "with a lower id: drop this index");
        assertThat(index(winner.name).view().handlesDocuments()).isTrue();
        assertThat(index(loser.name).view().handlesDocuments()).isFalse();

        // a path index of a later release is registered, not queryable
        injectIndex("path", "doc", "path", "a", "dimension", "3");
        assertServing("path");
        assertThat(getCurrentColumnFamilyStore().indexManager.isIndexQueryable("path")).isFalse();
        assertThat(index("path").ownsDirectory(IndexLifecycle.DIRECTORY)).isTrue();

        // the losing index can be dropped
        execute("DROP INDEX " + KEYSPACE + '.' + loser.name);
        assertServing(winner.name);
    }

    @Test
    public void testAlterTable() throws Throwable
    {
        createDocumentTable();
        createDocumentIndex("i", "");
        assertServing("i");

        assertRefused("ALTER TABLE %s WITH compression = " + ENCRYPTED,
                      "A JSON index needs a table without encryption at rest, but the table has the compressor " +
                      "Encryptor");
        assertRefused("ALTER TABLE %s WITH memtable = 'persistent_memory'",
                      "A JSON index needs a memtable type that flushes and replays the commit log, but the memtable " +
                      "configuration persistent_memory does not");
        execute("ALTER TABLE %s WITH memtable = 'skiplist'");

        // lowering gc_grace_seconds below the hint window
        long hintWindowSeconds = DatabaseDescriptor.getMaxHintWindow() / 1000;
        assertThat(warnings("ALTER TABLE %s WITH gc_grace_seconds = " + (hintWindowSeconds - 1)))
        .containsExactly(String.format("gc_grace_seconds of %s (%d s) is below max_hint_window (%d s): a hint older " +
                                       "than it is not applied, so a write that a replica missed may stay missing " +
                                       "there, in the table and in its JSON index, until read repair or repair",
                                       currentTableMetadata(), hintWindowSeconds - 1, hintWindowSeconds));
        // raising it, or another option
        assertThat(warnings("ALTER TABLE %s WITH gc_grace_seconds = " + hintWindowSeconds)).isEmpty();
        assertThat(warnings("ALTER TABLE %s WITH comment = 'x'")).isEmpty();
        assertServing("i");
    }

    @Test
    public void testCreateIndexWarnings() throws Throwable
    {
        settings().queue_space = new DataStorageSpec.LongBytesBound("1GiB");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text) WITH gc_grace_seconds = 60");
        assertThat(warnings(String.format(CREATE, "i") +
                            " WITH OPTIONS = {'max_document_bytes': '16000000', 'max_parsed_values': '250000'}"))
        .hasSize(2)
        .anyMatch(w -> w.startsWith("gc_grace_seconds of " + currentTableMetadata() + " (60 s) is below"))
        .anyMatch(w -> w.matches("With these limits indexing one document can take up to \\d+ MiB of heap; " +
                                 "lower max_document_bytes, max_parsed_values or max_indexed_values to reduce it"));

        // of the document index, as it is with the analyzer
        assertThat(warnings(String.format(CREATE, "words") +
                            " WITH OPTIONS = {'path': 'a', 'index_analyzer': 'standard'}"))
        .anyMatch(w -> w.matches("With these limits indexing one document can take up to \\d+ MiB of heap; " +
                                 "lower max_document_bytes, max_parsed_values, max_indexed_values or " +
                                 "max_analyzed_tokens to reduce it"));

        // the tokens that are kept of a document take a part of the heap
        long few = heapOfTheWarning("100");
        assertThat(heapOfTheWarning("1000000")).isGreaterThan(few + 50);

        createDocumentTable();
        assertThat(warnings(String.format(CREATE, "j"))).isEmpty();
        assertThat(warnings(String.format(CREATE, "other_words") +
                            " WITH OPTIONS = {'path': 'a', 'index_analyzer': 'standard'}")).isEmpty();
    }

    /** The settings of the coordinator are asked for a new index only. */
    @Test
    public void testNamesOfAnalyzersThatAreNotAllowed() throws Throwable
    {
        createDocumentTable();
        createDocumentIndex("i", "");
        // of the documentation of the Data API
        String chain = "{\"tokenizer\": {\"name\": \"standard\", \"args\": {}}, \"filters\": [" +
                       "{\"name\": \"lowercase\"}, {\"name\": \"stop\"}, {\"name\": \"porterStem\"}, " +
                       "{\"name\": \"asciiFolding\"}], \"charFilters\": []}";
        String[] allowed = { "standard", "Simple", "WHITESPACE", "stop", "lowercase", "keyword", "english", chain,
                             chain.replace("porterStem", "porterstem").replace("asciiFolding", "ASCIIFOLDING"),
                             "{\"tokenizer\": {\"name\": \"Whitespace\"}}",
                             "{\"tokenizer\": {\"name\": \"keyword\"}}" };
        for (int i = 0; i < allowed.length; i++)
            createDocumentIndex("allowed" + i, analyzers("p" + i, allowed[i], null));

        String kStem = chain.replace("porterStem", "kStem");
        String withCharFilter = chain.replace("[]", "[{\"name\": \"cjkWidth\"}]");
        assertNotAllowed(analyzers("a", "French", null),
                         "The analyzer 'French' of the option index_analyzer is not allowed: " +
                         "json_index.allowed_analyzers on the coordinator of the statement has english, keyword, " +
                         "lowercase, simple, standard, stop, whitespace");
        assertNotAllowed(analyzers("a", chain.replace("standard", "nGram"), null),
                         "The tokenizer 'nGram' of the option index_analyzer is not allowed: " +
                         "json_index.allowed_tokenizers on the coordinator of the statement has keyword, standard, " +
                         "whitespace");
        assertNotAllowed(analyzers("a", "standard", kStem),
                         "The token filter 'kStem' of the option query_analyzer is not allowed: " +
                         "json_index.allowed_token_filters on the coordinator of the statement has asciifolding, " +
                         "lowercase, porterstem, stop");
        assertNotAllowed(analyzers("a", withCharFilter, null),
                         "The char filter 'cjkWidth' of the option index_analyzer is not allowed: " +
                         "json_index.allowed_char_filters on the coordinator of the statement has no name");

        settings().allowed_analyzers = "french";
        settings().allowed_tokenizers = "ngram";
        settings().allowed_token_filters = "lowercase, stop, KSTEM, asciifolding";
        settings().allowed_char_filters = "CJKWidth";
        createDocumentIndex("french", analyzers("a", "French", withCharFilter.replace("standard", "nGram")
                                                                             .replace("porterStem", "kStem")));
        assertNotAllowed(analyzers("b", "standard", null), "The analyzer 'standard' of the option");
        // a chain without a tokenizer has this one
        assertNotAllowed(analyzers("b", "{\"filters\": [{\"name\": \"lowercase\"}]}", null),
                         "The tokenizer 'keyword' of the option index_analyzer is not allowed");
        // the same index as one that exists is searched before
        execute(String.format(CREATE.replace("INDEX", "INDEX IF NOT EXISTS"), "allowed0") +
                analyzers("p0", "standard", null));

        execute("INSERT INTO %s (k, doc) VALUES (1, '{\"p7\": \"The Running shoes\"}')");
        for (int i = 0; i < allowed.length; i++)
            awaitStatus("allowed" + i, Index.Status.BUILD_SUCCEEDED);
        // the coordinator is the one that waits for the refresh
        assertRowsNet(executeNet("SELECT k FROM %s WHERE expr(i, '{\"filter\": {\"p7\": {\"$match\": " +
                                 "\"run SHOE\"}}, \"refresh\": \"wait_for\"}')"), row(1));
    }

    /** @return the MiB that the creation of an index with an analyzer warns of */
    private long heapOfTheWarning(String maxAnalyzedTokens) throws Throwable
    {
        createDocumentTable();
        createDocumentIndex("large" + maxAnalyzedTokens, " WITH OPTIONS = {'max_document_bytes': '16000000', " +
                                     "'max_parsed_values': '250000', 'max_analyzed_tokens': '" + maxAnalyzedTokens +
                                     "'}");
        List<String> warnings = warnings(String.format(CREATE, "tokens" + maxAnalyzedTokens) +
                                         analyzers("a", "standard", null));
        Matcher heap = Pattern.compile("can take up to (\\d+) MiB").matcher(String.join("", warnings));
        assertThat(heap.find()).as("%s", warnings).isTrue();
        return Long.parseLong(heap.group(1));
    }

    private static String analyzers(String path, String index, String query)
    {
        return " WITH OPTIONS = {'path': '" + path + "', 'index_analyzer': '" + index + '\'' +
               (query == null ? "" : ", 'query_analyzer': '" + query + '\'') + '}';
    }

    private void assertNotAllowed(String with, String message)
    {
        assertThatThrownBy(() -> execute(String.format(CREATE, "refused") + with))
        .isInstanceOf(InvalidRequestException.class).hasMessageStartingWith(message);
    }

    @Test
    public void testPatternsThatAreNotIndexed() throws Throwable
    {
        createDocumentTable();
        createDocumentIndex("i", " WITH OPTIONS = {'indexed_paths': 'a, c.d'}");
        String create = CREATE + " WITH OPTIONS = {'path': '%s', 'index_analyzer': 'standard'}";
        assertInvalidMessage("The option path has the path 'b.*', which the option indexed_paths leaves out of the " +
                             "index", String.format(create, "p", "a, b.*"));
        assertThat(warnings(String.format(create, "p", "a.*, c.*")))
        .containsExactly("The index p has only a part of the values at 'c.*': the option indexed_paths of the " +
                         "document index leaves out the others, which $match does not find");
        dropIndex("DROP INDEX %s.p");
        assertThat(warnings(String.format(create, "p", "a.*"))).isEmpty();
    }

    @Test
    public void testRulesBrokenWithoutChecks() throws Throwable
    {
        createDocumentTable();
        createDocumentIndex("i", "");
        assertServing("i");
        // the node has data of the table
        execute("INSERT INTO %s (k, doc) VALUES (1, '{}')");
        flush();
        TableMetadata accepted = currentTableMetadata();

        // an encrypting compressor, and a change of another option while it is there
        injectTable(accepted.unbuild().compression(CompressionParams.fromMap(Map.of(
            "class", "Encryptor", "cipher_algorithm", "AES/ECB/PKCS5Padding", "secret_key_strength", "128",
            "key_provider", EncryptorTest.KeyProviderFactoryStub.class.getName()))).build());
        assertFailed("i", "A JSON index needs a table without encryption at rest, but the table has the compressor " +
                          "Encryptor");
        execute("ALTER TABLE %s WITH comment = 'x'");
        assertFailed("i", "A JSON index needs a table without encryption at rest, but the table has the compressor " +
                          "Encryptor");
        execute("ALTER TABLE %s WITH compression = {'class': 'LZ4Compressor'}");
        assertServing("i");

        // a memtable type
        injectTable(currentTableMetadata().unbuild().memtable(MemtableParams.get("persistent_memory")).build());
        assertFailed("i", "A JSON index needs a memtable type that flushes and replays the commit log, but the " +
                          "memtable configuration persistent_memory does not");
        execute("ALTER TABLE %s WITH memtable = 'default'");
        assertServing("i");

        // a mask
        DatabaseDescriptor.setDynamicDataMaskingEnabled(true);
        try
        {
            String masked = createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text MASKED WITH DEFAULT)");
            TableMetadata maskedTable = Schema.instance.getTableMetadata(KEYSPACE, masked);
            ColumnIdentifier doc = ColumnIdentifier.getInterned("doc", true);
            TableMetadata withMask = Schema.instance.getTableMetadata(KEYSPACE, accepted.name);
            injectTable(withMask.unbuild().alterColumnMask(doc, maskedTable.getColumn(doc).getMask()).build());
            assertThat(Schema.instance.getTableMetadata(KEYSPACE, accepted.name).getColumn(doc).isMasked()).isTrue();
            JsonIndex index = (JsonIndex) Schema.instance.getColumnFamilyStoreInstance(accepted.id).indexManager
                                                         .getIndexByName("i");
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> "A JSON index needs a column without a mask, but doc has one"
                                   .equals(index.status().failure()));
            execute("ALTER TABLE " + KEYSPACE + '.' + accepted.name + " ALTER doc DROP MASKED");
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> index.status().failure() == null);
        }
        finally
        {
            DatabaseDescriptor.setDynamicDataMaskingEnabled(false);
        }
    }

    @Test
    public void testViews() throws Throwable
    {
        createDocumentTable();
        createDocumentIndex("i", "");
        assertServing("i");
        String query = "CREATE MATERIALIZED VIEW %s AS SELECT * FROM %s WHERE k IS NOT NULL AND other IS NOT NULL " +
                       "PRIMARY KEY (other, k)";
        assertThatThrownBy(() -> createViewAsync(query))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage("The table " + currentTableMetadata() + " has a JSON index: it cannot have a materialized view");

        // a view of a table that gets a JSON index at once
        String plain = createDocumentTable();
        String view = createViewAsync(query);
        KeyspaceMetadata keyspace = Schema.instance.getKeyspaceMetadata(KEYSPACE);
        ViewMetadata viewMetadata = keyspace.views.getNullable(view);
        execute("DROP MATERIALIZED VIEW " + KEYSPACE + '.' + view);
        injectIndex("j", "doc");
        assertServing("j");

        Schema.instance.transform(schema -> {
            KeyspaceMetadata current = schema.getNullable(KEYSPACE);
            return schema.withAddedOrUpdated(current.withSwapped(current.views.with(viewMetadata)));
        }, false);
        assertFailed("j", "The table has a materialized view");
        execute("DROP MATERIALIZED VIEW " + KEYSPACE + '.' + view);
        assertServing("j");
        assertThat(currentTable()).isEqualTo(plain);
    }

    @Test
    public void testValidation() throws Throwable
    {
        createDocumentTable();
        createDocumentIndex("i", " WITH OPTIONS = {'max_document_bytes': '1000', 'max_depth': '2'}");
        assertServing("i");

        execute("INSERT INTO %s (k, doc) VALUES (1, '{\"a\": {\"b\": 1}}')");
        execute("INSERT INTO %s (k, doc) VALUES (2, null)");
        execute("INSERT INTO %s (k, other) VALUES (3, 'not json')");
        execute("DELETE doc FROM %s WHERE k = 1");
        assertThatThrownBy(() -> execute("INSERT INTO %s (k, doc) VALUES (4, 'not json')"))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageStartingWith("Invalid document for the JSON index i: ");
        assertThatThrownBy(() -> execute("INSERT INTO %s (k, doc) VALUES (4, '{\"a\": {\"b\": {\"c\": 1}}}')"))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageStartingWith("Invalid document for the JSON index i: ");
        assertThatThrownBy(() -> execute("INSERT INTO %s (k, doc) VALUES (4, ?)", "\"" + "x".repeat(999) + '"'))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage("Invalid document for the JSON index i: The document has 1001 bytes, more than 1000");

        settings().skip_validation = true;
        execute("INSERT INTO %s (k, doc) VALUES (4, 'not json')");
    }

    @Test
    public void testValidationOfVectorPaths() throws Throwable
    {
        createDocumentTable();
        injectIndex("i", "doc", "max_array_length", "2");
        injectIndex("v", "doc", "path", "v", "dimension", "3");
        assertServing("i");

        // the limits do not apply to the value of a vector index, the other rules do
        execute("INSERT INTO %s (k, doc) VALUES (1, '{\"v\": [1, 2, 3]}')");
        assertThatThrownBy(() -> execute("INSERT INTO %s (k, doc) VALUES (2, '{\"w\": [1, 2, 3]}')"))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageStartingWith("Invalid document for the JSON index i: ");
        assertThatThrownBy(() -> execute("INSERT INTO %s (k, doc) VALUES (2, '{\"v\": [{\"$x\": 1}]}')"))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageStartingWith("Invalid document for the JSON index i: ")
        .hasMessageContaining("Member name that starts with $");
    }

    /** Clients tell the errors of the index apart by these beginnings of their messages, which must not change. */
    @Test
    public void testBeginningsOfTheMessagesThatClientsRead() throws Throwable
    {
        createDocumentTable();
        createDocumentIndex("i", "");
        assertServing("i");

        String document = "Invalid document for the JSON index i: ";
        for (String refused : List.of("not json", "[1]", "{\"a\": 1, \"a\": 2}", "{\"$a\": 1}"))
            assertThatThrownBy(() -> executeNet("INSERT INTO %s (k, doc) VALUES (1, ?)", refused))
            .isInstanceOf(InvalidQueryException.class)
            .hasMessageStartingWith(document);

        String query = "SELECT k FROM %s WHERE expr(i, ?)";
        String expression = "The expression of the JSON index i";
        for (String refused : List.of("not json", "{\"limit\": 1}", "{\"filter\": {\"a\": {\"$near\": 1}}}",
                                      "{\"filter\": {\"a\": \"" + "x".repeat(70_000) + "\"}}"))
            assertThatThrownBy(() -> executeNet(query, refused))
            .isInstanceOf(InvalidQueryException.class)
            .hasMessageStartingWith(expression + ": ");
        assertThatThrownBy(() -> executeNet(query, ""))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessage(expression + " is empty");
        assertThatThrownBy(() -> execute(query, (Object) null))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage(expression + " is null");
        assertThatThrownBy(() -> execute(query, unset()))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage(expression + " is unset");
    }

    @Test
    public void testValidationInBatchesAndConditionalWrites() throws Throwable
    {
        createDocumentTable();
        createDocumentIndex("i", "");
        assertServing("i");
        String invalid = "Invalid document for the JSON index i: ";

        assertThatThrownBy(() -> executeNet("BEGIN BATCH " +
                                            "INSERT INTO %1$s (k, doc) VALUES (1, '{}'); " +
                                            "INSERT INTO %1$s (k, doc) VALUES (2, 'not json'); " +
                                            "APPLY BATCH"))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessageStartingWith(invalid);
        assertRows(execute("SELECT k FROM %s"));

        Config.PaxosVariant variant = DatabaseDescriptor.getPaxosVariant();
        try
        {
            for (Config.PaxosVariant paxos : List.of(Config.PaxosVariant.v1, Config.PaxosVariant.v2))
            {
                Paxos.setPaxosVariant(paxos);
                assertThatThrownBy(() -> executeNet("INSERT INTO %s (k, doc) VALUES (3, 'not json') IF NOT EXISTS"))
                .isInstanceOf(InvalidQueryException.class)
                .hasMessageStartingWith(invalid);

                ParseSpace validation = ParseSpace.validation();
                try (ParseSpace.Permit all = validation.acquire(validation.capacity(), 0, TimeUnit.SECONDS))
                {
                    assertThat(all).isNotNull();
                    assertThatThrownBy(() -> executeNet("INSERT INTO %s (k, doc) VALUES (3, '{}') IF NOT EXISTS"))
                    .isInstanceOf(com.datastax.driver.core.exceptions.OverloadedException.class)
                    .hasMessageContaining("The JSON index i has no space to validate the document in time");
                }
                executeNet("INSERT INTO %s (k, doc) VALUES (3, '{}') IF NOT EXISTS");
                execute("DELETE FROM %s WHERE k = 3");
            }
        }
        finally
        {
            Paxos.setPaxosVariant(variant);
        }
    }

    @Test
    public void testValidationDeadline() throws Throwable
    {
        createDocumentTable();
        createDocumentIndex("i", "");
        assertServing("i");
        long timeout = DatabaseDescriptor.getWriteRpcTimeout(TimeUnit.MILLISECONDS);

        ParseSpace validation = ParseSpace.validation();
        try (ParseSpace.Permit all = validation.acquire(validation.capacity(), 0, TimeUnit.SECONDS))
        {
            assertThat(all).isNotNull();

            // the index waits until the deadline it is given, not the write timeout from its call
            PartitionUpdate update = new RowUpdateBuilder(currentTableMetadata(), 0, 1).add("doc", "{}")
                                                                                       .buildUpdate();
            long now = nanoTime();
            assertThatThrownBy(() -> index("i").validate(update, ClientState.forInternalCalls(), now))
            .isInstanceOf(OverloadedException.class);
            assertThat(nanoTime() - now).isLessThan(TimeUnit.MILLISECONDS.toNanos(timeout));

            // the updates of a batch share the deadline of the request
            DatabaseDescriptor.setWriteRpcTimeout(1000);
            long start = nanoTime();
            assertThatThrownBy(() -> execute("BEGIN UNLOGGED BATCH " +
                                             "INSERT INTO %1$s (k, doc) VALUES (1, '{}'); " +
                                             "INSERT INTO %1$s (k, doc) VALUES (2, '{}'); " +
                                             "INSERT INTO %1$s (k, doc) VALUES (3, '{}'); " +
                                             "APPLY BATCH"))
            .isInstanceOf(OverloadedException.class);
            assertThat(nanoTime() - start).isLessThan(TimeUnit.MILLISECONDS.toNanos(2000));
            // the batch counts once
            assertThat(index("i").writes().metrics().writesRefused.getCount()).isEqualTo(2);
        }
        finally
        {
            DatabaseDescriptor.setWriteRpcTimeout(timeout);
        }
    }

    @Test
    public void testValidationSpace() throws Throwable
    {
        createDocumentTable();
        createDocumentIndex("i", "");
        assertServing("i");
        long timeout = DatabaseDescriptor.getWriteRpcTimeout(TimeUnit.MILLISECONDS);

        // the indexer threads have their own space
        ParseSpace indexing = ParseSpace.indexing();
        try (ParseSpace.Permit all = indexing.acquire(indexing.capacity(), 0, TimeUnit.SECONDS))
        {
            assertThat(all).isNotNull();
            execute("INSERT INTO %s (k, doc) VALUES (1, '{}')");
        }

        // a write waits at most its timeout for the space of the validation
        ParseSpace validation = ParseSpace.validation();
        DatabaseDescriptor.setWriteRpcTimeout(200);
        try (ParseSpace.Permit all = validation.acquire(validation.capacity(), 0, TimeUnit.SECONDS))
        {
            assertThat(all).isNotNull();
            assertThatThrownBy(() -> execute("INSERT INTO %s (k, doc) VALUES (2, '{}')"))
            .isInstanceOf(OverloadedException.class)
            .hasMessage("The JSON index i has no space to validate the document in time");
        }
        finally
        {
            DatabaseDescriptor.setWriteRpcTimeout(timeout);
        }
        assertThat(validation.available()).isEqualTo(validation.capacity());
        execute("INSERT INTO %s (k, doc) VALUES (2, '{}')");
    }
}
