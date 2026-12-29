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

package org.apache.cassandra.index.json.status;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.awaitility.Awaitility;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.virtual.VirtualKeyspace;
import org.apache.cassandra.db.virtual.VirtualKeyspaceRegistry;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPointRule;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.lifecycle.IndexOptions;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.index.json.write.TableQueues;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@RunWith(BMUnitRunner.class)
@BMRule(name = "a row read by any build",
        targetClass = "org.apache.cassandra.index.json.write.TableQueues",
        targetMethod = "enqueueBuild",
        targetLocation = FaultPointRule.AT_ENTRY,
        action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" + IndexStatusTableTest.BUILD_ROW + "\")")
public class IndexStatusTableTest extends CQLTester
{
    static final String BUILD_ROW = "row read by any build";
    private static final String VIEWS = "json_index_test_views";

    @Rule
    public FaultRule faults = new FaultRule();

    private StorageCompatibilityMode mode;
    private boolean allowCreate;

    @BeforeClass
    public static void registerTable()
    {
        VirtualKeyspaceRegistry.instance.register(new VirtualKeyspace(VIEWS, List.of(new IndexStatusTable(VIEWS))));
    }

    @Before
    public void allowCreate()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = DatabaseDescriptor.getRawConfig().json_index.allow_create;
        DatabaseDescriptor.getRawConfig().json_index.allow_create = true;
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DatabaseDescriptor.getRawConfig().json_index.allow_create = allowCreate;
    }

    private void createRows() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        for (int k = 0; k < 300; k++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", k, "{\"a\":" + k + '}');
        flush();
    }

    private void createDocumentIndex() throws Throwable
    {
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
    }

    private void createPathIndex() throws Throwable
    {
        execute("CREATE CUSTOM INDEX by_a ON %s (doc) USING 'JsonIndex' WITH OPTIONS = " +
                "{'path': 'a', 'sortable': 'true'}");
    }

    private UntypedResultSet rows() throws Throwable
    {
        return execute("SELECT * FROM " + VIEWS + '.' + IndexStatusTable.NAME +
                       " WHERE keyspace_name = ? AND table_name = ?", KEYSPACE, currentTable());
    }

    private UntypedResultSet.Row row(String index) throws Throwable
    {
        for (UntypedResultSet.Row row : rows())
        {
            if (row.getString("index_name").equals(index))
                return row;
        }
        throw new AssertionError("No row for " + index);
    }

    private void awaitState(String index, String state)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> state(index).equals(state));
    }

    private String state(String index) throws Exception
    {
        try
        {
            return row(index).getString("state");
        }
        catch (Throwable t)
        {
            throw new Exception(t);
        }
    }

    private void assertState(String index, String state, boolean queryable) throws Throwable
    {
        UntypedResultSet.Row row = row(index);
        assertThat(row.getString("state")).isEqualTo(state);
        assertThat(row.getBoolean("queryable")).isEqualTo(queryable);
        assertThat(row.getBoolean("queryable"))
        .isEqualTo(getCurrentColumnFamilyStore().indexManager
                   .isIndexQueryable(getCurrentColumnFamilyStore().indexManager.getIndexByName(index)));
    }

    private void rebuild(String index) throws Exception
    {
        Index built = getCurrentColumnFamilyStore().indexManager.getIndexByName(index);
        ((JsonIndex) built).rebuild().get(1, TimeUnit.MINUTES);
    }

    @Test
    public void testPathIndexFromItsBuildToItsDrop() throws Throwable
    {
        createRows();
        createDocumentIndex();
        awaitState("docs", "built");
        assertState("docs", "built", true);
        UntypedResultSet.Row docs = row("docs");
        assertThat(docs.getString("kind")).isEqualTo("document");
        assertThat(docs.has("path")).isFalse();
        assertThat(docs.has("reason")).isFalse();
        assertThat(docs.has("progress")).isFalse();
        assertThat(docs.getInt("pending_ranges")).isZero();
        assertThat(docs.getLong("placeholders")).isZero();
        String local = FBUtilities.getBroadcastAddressAndPort().getHostAddressAndPort();
        assertThat(docs.getMap("nodes", UTF8Type.instance, UTF8Type.instance)).containsEntry(local, "built");

        try (Fault build = FaultPoints.stop(BUILD_ROW))
        {
            createPathIndex();
            build.awaitHit();
            assertState("by_a", "building", false);
            UntypedResultSet.Row path = row("by_a");
            assertThat(path.getString("kind")).isEqualTo("path");
            assertThat(path.getString("path")).isEqualTo("a");
            assertThat(path.getMap("options", UTF8Type.instance, UTF8Type.instance)).containsEntry("sortable", "true")
                                                                                   .doesNotContainKey("class_name");
            assertThat(path.getInt("progress")).isBetween(0, 99);
            assertThat(path.getMap("nodes", UTF8Type.instance, UTF8Type.instance)).containsEntry(local, "building");
            assertState("docs", "built", true);
        }
        awaitState("by_a", "built");
        assertState("by_a", "built", true);
        assertThat(row("by_a").has("progress")).isFalse();

        execute("DROP INDEX " + KEYSPACE + ".by_a");
        assertThat(rows()).hasSize(1);
        dropIndex("DROP INDEX %s.docs");
        assertThat(rows()).isEmpty();
    }

    /** A path index needs the document index, whose build fails. */
    @Test
    public void testFailedBuild() throws Throwable
    {
        createRows();
        try (Fault build = FaultPoints.fail(BUILD_ROW, () -> new IllegalStateException("bad row")))
        {
            createDocumentIndex();
            createPathIndex();
            awaitState("docs", "failed");
            UntypedResultSet.Row docs = row("docs");
            assertThat(docs.getBoolean("queryable")).isFalse();
            assertThat(docs.getString("reason")).contains("is tried again").contains("bad row");
            assertThat(row("by_a").getBoolean("queryable")).isFalse();

            String table = KEYSPACE + '.' + currentTable();
            JsonIndexOperations.instance.disableReads(table);
            assertState("docs", "reads disabled", false);
            assertThat(reason("docs")).startsWith("reads disabled by an operator since ").contains("is tried again")
                                      .contains("bad row");
            assertThat(JsonIndexOperations.instance.enableReads(table)).hasSize(1).first().asString()
            .startsWith(table + ": reads enabled, but the index cannot be queried yet: failed: ").contains("bad row");
            assertState("docs", "failed", false);
        }
        rebuild("docs");
        awaitState("docs", "built");
        awaitState("by_a", "built");
        assertThat(row("docs").has("reason")).isFalse();
    }

    /** The index stays built when the build of what the table received fails, and tells what it lacks and why. */
    @Test
    public void testFailedBuildOfARepair() throws Throwable
    {
        createRows();
        createDocumentIndex();
        awaitState("docs", "built");
        // the flush would back up the sstable that the table gets
        alterTable("ALTER TABLE %s WITH incremental_backups = false");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        execute("INSERT INTO %s (k, doc) VALUES (1000, '{\"a\":1}')");
        Set<SSTableReader> before = Set.copyOf(table.getLiveSSTables());
        flush();
        Set<SSTableReader> received = new HashSet<>(table.getLiveSSTables());
        received.removeAll(before);
        assertThat(received).hasSize(1);
        table.getTracker().removeUnsafe(received);
        assertThat(row("docs").getInt("incomplete_ranges")).isZero();
        try (Fault build = FaultPoints.fail(BUILD_ROW, () -> new IllegalStateException("bad row")))
        {
            table.indexManager.onSSTablesCommitting(TimeUUID.Generator.nextTimeUUID(), OperationType.STREAM,
                                                    StreamOperation.REPAIR, List.of(), received, null);
            table.addSSTables(received, OperationType.STREAM);
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> build.hits() > 0 && reason("docs") != null);
            assertState("docs", "built", true);
            assertThat(reason("docs")).contains("is tried again").contains("rows received since wait")
                                      .contains("bad row");
            assertThat(row("docs").getInt("incomplete_ranges")).isEqualTo(1);
            assertThat(row("docs").getInt("pending_ranges")).isZero();
        }
        rebuild("docs");
        assertThat(row("docs").getInt("incomplete_ranges")).isZero();
        assertThat(row("docs").has("reason")).isFalse();
    }

    /** A stream that fails once the table has its sstables is built by nothing: the reason says what does. */
    @Test
    public void testStreamThatFailsAfterItsSSTablesAreLive() throws Throwable
    {
        createRows();
        createDocumentIndex();
        awaitState("docs", "built");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        // the flush backs it up, and so the backup of the stream fails
        alterTable("ALTER TABLE %s WITH incremental_backups = true");
        execute("INSERT INTO %s (k, doc) VALUES (1000, '{\"a\":1}')");
        Set<SSTableReader> before = Set.copyOf(table.getLiveSSTables());
        flush();
        Set<SSTableReader> received = new HashSet<>(table.getLiveSSTables());
        received.removeAll(before);
        for (StreamOperation stream : List.of(StreamOperation.REPAIR, StreamOperation.DECOMMISSION))
        {
            table.getTracker().removeUnsafe(received);
            assertThat(reason("docs")).isNull();
            table.indexManager.onSSTablesCommitting(TimeUUID.Generator.nextTimeUUID(), OperationType.STREAM, stream,
                                                    List.of(), received, null);
            // it still runs
            String ranges = stream == StreamOperation.REPAIR ? "incomplete_ranges" : "pending_ranges";
            assertThat(row("docs").getInt(ranges)).isEqualTo(1);
            assertThat(reason("docs")).isNull();
            assertThatThrownBy(() -> table.addSSTables(received, OperationType.STREAM))
            .hasMessageContaining("backups");
            assertState("docs", "built", true);
            assertThat(row("docs").getInt(ranges)).isEqualTo(1);
            assertThat(reason("docs")).contains("No build").contains("nodetool rebuild_index");
            rebuild("docs");
            assertThat(row("docs").getInt(ranges)).isZero();
            assertThat(reason("docs")).isNull();
        }
    }

    /** A shard dropped writes: the index stays built, and the reason says whether the node builds them by itself. */
    @Test
    public void testSliceThatIsRefused() throws Throwable
    {
        createRows();
        createDocumentIndex();
        awaitState("docs", "built");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        table.disableAutoCompaction();
        TableQueues queues = ((JsonIndex) table.indexManager.getIndexByName("docs")).lifecycle().shards().queues();
        ShardQueue queue = queues.queues().get(0);
        // nothing is flushed nor built
        queue.setPressureFloor(DatabaseDescriptor.getRawConfig().json_index.admission_high_mark);
        long window = DatabaseDescriptor.getRawConfig().json_index.build_window_bytes;
        try
        {
            queue.gap(queues.epochOf(table.getCurrentMemtable()));
            for (int k = 0; k < 300; k++)
                execute("INSERT INTO %s (k, doc) VALUES (?, '{\"a\":1}')", k);
            assertState("docs", "built", true);
            assertThat(reason("docs")).contains("writes of the table were dropped without being indexed")
                                      .contains("The queries of 1 token slices are refused")
                                      .contains("starts by itself").doesNotContain("rebuild_index");

            // the sstable is too large to be kept for its build
            DatabaseDescriptor.getRawConfig().json_index.build_window_bytes = 1;
            flush();
            // the system tables of the test are those of its own mode
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            compact();
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            assertState("docs", "built", true);
            assertThat(reason("docs")).contains("nodetool rebuild_index").doesNotContain("starts by itself");
        }
        finally
        {
            DatabaseDescriptor.getRawConfig().json_index.build_window_bytes = window;
            queue.setPressureFloor(0);
        }
        rebuild("docs");
        assertState("docs", "built", true);
        assertThat(reason("docs")).isNull();
    }

    private String reason(String index) throws Exception
    {
        try
        {
            UntypedResultSet.Row row = row(index);
            return row.has("reason") ? row.getString("reason") : null;
        }
        catch (Throwable t)
        {
            throw new Exception(t);
        }
    }

    @Test
    public void testStoppedBuild() throws Throwable
    {
        createRows();
        try (Fault build = FaultPoints.stop(BUILD_ROW))
        {
            createDocumentIndex();
            build.awaitHit();
            assertState("docs", "building", false);
            assertThat(row("docs").has("progress")).isTrue();
            CompactionManager.instance.stopCompaction("INDEX_MAINTENANCE");
        }
        awaitState("docs", "stopped");
        assertState("docs", "stopped", false);
        assertThat(row("docs").getString("reason")).contains("nodetool rebuild_index");
        rebuild("docs");
        awaitState("docs", "built");
    }

    /** The numbers are those of the document index of the table, whose shards they count. */
    @Test
    public void testIndexThatLostTheDocuments() throws Throwable
    {
        createRows();
        // the id of an index is made from its name, and the lowest one has the documents
        boolean isOrdered = UUID.nameUUIDFromBytes("doc_a".getBytes())
                                .compareTo(UUID.nameUUIDFromBytes("doc_b".getBytes())) < 0;
        String winner = isOrdered ? "doc_a" : "doc_b";
        String loser = isOrdered ? "doc_b" : "doc_a";
        injectIndex(loser, Map.of());
        awaitState(loser, "built");
        injectIndex(winner, Map.of());
        awaitState(winner, "built");
        assertThat(row(winner).getInt("pending_ranges")).isZero();
        assertThat(row(winner).getLong("placeholders")).isZero();
        assertState(loser, "failed", false);
        UntypedResultSet.Row lost = row(loser);
        assertThat(lost.getString("reason")).contains("drop this index");
        assertThat(lost.has("progress")).isFalse();
        assertThat(lost.has("pending_ranges")).isFalse();
        assertThat(lost.has("placeholders")).isFalse();
    }

    /** As the other nodes add it during an upgrade. */
    @Test
    public void testPathIndexOfALaterRelease() throws Throwable
    {
        createRows();
        createDocumentIndex();
        awaitState("docs", "built");
        injectIndex("later", Map.of("path", "a", "index_analyzer", "standard", "query_analyzer", "standard"));
        assertState("later", "building", false);
        assertThat(row("later").getString("reason")).contains("does not support analyzers");
        assertThat(row("docs").has("reason")).isFalse();
    }

    /** Adds an index to the table without the checks of {@code CREATE INDEX}, as another node can. */
    private void injectIndex(String name, Map<String, String> added)
    {
        TableMetadata table = currentTableMetadata();
        Map<String, String> options = new HashMap<>(added);
        options.put("class_name", "JsonIndex");
        options = IndexOptions.complete(options, DocumentLimits.builder().build(), Integer.MAX_VALUE);
        options.put("target", "doc");
        IndexMetadata index = IndexMetadata.fromSchemaMetadata(name, IndexMetadata.Kind.CUSTOM, options);
        TableMetadata updated = table.unbuild().indexes(table.indexes.with(index)).build();
        Schema.instance.transform(schema -> {
            KeyspaceMetadata keyspace = schema.getNullable(updated.keyspace);
            return schema.withAddedOrUpdated(keyspace.withSwapped(keyspace.tables.withSwapped(updated)));
        }, false);
    }

    @Test
    public void testAllTables() throws Throwable
    {
        createRows();
        assertThat(rows()).isEmpty();
        createDocumentIndex();
        String table = currentTable();
        boolean isFound = false;
        for (UntypedResultSet.Row row : execute("SELECT * FROM " + VIEWS + '.' + IndexStatusTable.NAME))
            isFound |= row.getString("table_name").equals(table) && row.getString("index_name").equals("docs");
        assertThat(isFound).isTrue();
        assertThat(execute("SELECT * FROM " + VIEWS + '.' + IndexStatusTable.NAME +
                           " WHERE keyspace_name = 'none' AND table_name = 'none'")).isEmpty();
    }
}
