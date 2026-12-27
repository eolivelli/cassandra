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

package org.apache.cassandra.index.json.lifecycle;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.awaitility.Awaitility;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPointRule;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.PathUtils;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Starts of the node after a loss that the index has to know of: another sstable in the place of one, writes that it
 * did not take, shards emptied without a record. It is whole then, or refuses its queries until it is.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = { @BMRule(name = "a file of a journal",
                           targetClass = "org.apache.cassandra.index.json.journal.JournalCopy",
                           targetMethod = "writeFile",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    StartupLossTest.WRITE_JOURNAL + "\")"),
                   @BMRule(name = "a sync of a journal",
                           targetClass = "org.apache.cassandra.index.json.journal.JournalCopy",
                           targetMethod = "sync",
                           targetLocation = "AT INVOKE force" + FaultPointRule.COMPILE,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    StartupLossTest.SYNC_JOURNAL + "\")"),
                   @BMRule(name = "the publication of the shards that opened",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.IndexLifecycle",
                           targetMethod = "openShards",
                           targetLocation = "AT INVOKE publish" + FaultPointRule.COMPILE,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    StartupLossTest.PUBLISH + "\")") })
public class StartupLossTest extends CQLTester
{
    static final String WRITE_JOURNAL = "file of a journal";
    static final String SYNC_JOURNAL = "sync of a journal";
    static final String PUBLISH = "publication of the shards";
    private static final int ROWS = 1000;

    @Rule
    public FaultRule faults = new FaultRule();

    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private JsonIndex index;
    private LiveShards opened;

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
        if (opened != null)
            opened.close(1, TimeUnit.MINUTES, true);
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DatabaseDescriptor.getRawConfig().json_index.allow_create = allowCreate;
    }

    private void createIndexedRows() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        getCurrentColumnFamilyStore().disableAutoCompaction();
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex'");
        index = awaitInitialized("docs");
        insert(0, ROWS);
        flush();
    }

    private JsonIndex awaitInitialized(String name) throws Exception
    {
        JsonIndex created = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(name);
        created.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        return created;
    }

    private void insert(int from, int to) throws Throwable
    {
        for (int key = from; key < to; key++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, "{\"a\":" + key + '}');
    }

    private void open() throws IOException
    {
        opened = LiveShards.open(getCurrentColumnFamilyStore(), index.lifecycle().view(), index.writes(), true,
                                 reason -> {}, () -> {}, () -> {}, () -> {});
    }

    private void start() throws IOException
    {
        open();
        assertThat(opened.isResumed()).isTrue();
        opened.buildPending(getCurrentColumnFamilyStore());
    }

    private void build()
    {
        opened.startBuilds();
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> opened.builds().isDone() && opened.pending().isEmpty());
    }

    private static long documents(LiveShards shards) throws IOException
    {
        long documents = 0;
        for (IndexShard shard : shards.shards())
        {
            shard.engine().refresh();
            try (ShardReader reader = shard.engine().acquireReader())
            {
                documents += reader.count(QueryDescription.everyDocument(), TokenIntervals.ALL, () -> false);
            }
        }
        return documents;
    }

    /** Refused, or whole: what every state after a start has to be. */
    private void assertRefusedOrWhole(long rows) throws IOException
    {
        long documents = documents(opened);
        if (opened.builds().isDone() && opened.notIndexed().equals(TokenIntervals.NONE))
            assertThat(documents).isEqualTo(rows);
    }

    private SSTableReader add(int from, int to) throws Throwable
    {
        Set<SSTableReader> before = Set.copyOf(getCurrentColumnFamilyStore().getLiveSSTables());
        insert(from, to);
        flush();
        List<SSTableReader> added = new ArrayList<>(getCurrentColumnFamilyStore().getLiveSSTables());
        added.removeAll(before);
        assertThat(added).hasSize(1);
        return added.get(0);
    }

    /** An sstable restored from a backup over one of the same id: with uuid_sstable_identifiers_enabled: false. */
    @Test
    public void testOtherSSTableWithTheIdOfAKnownOne() throws Throwable
    {
        boolean uuids = DatabaseDescriptor.getRawConfig().uuid_sstable_identifiers_enabled;
        DatabaseDescriptor.getRawConfig().uuid_sstable_identifiers_enabled = false;
        try
        {
            createIndexedRows();
            ColumnFamilyStore table = getCurrentColumnFamilyStore();
            SSTableReader known = table.getLiveSSTables().iterator().next();
            index.lifecycle().closeShards(false);

            SSTableReader backup = add(ROWS, ROWS + 200);
            Descriptor id = known.descriptor;
            Descriptor from = backup.descriptor;
            Set<Component> components = Set.copyOf(backup.components());
            Path copies = Files.createTempDirectory("backup");
            for (Component component : components)
                Files.copy(from.fileFor(component).toPath(), copies.resolve(component.name()));
            Set<Component> old = Set.copyOf(known.components());
            table.getTracker().removeUnsafe(Set.of(known, backup));
            for (Component component : old)
                Files.deleteIfExists(id.fileFor(component).toPath());
            for (Component component : components)
                Files.copy(copies.resolve(component.name()), id.fileFor(component).toPath());
            table.getTracker().addInitialSSTables(List.of(SSTableReader.open(table, id)));
            assertThat(execute("SELECT k FROM %s").size()).isEqualTo(200);

            start();
            assertRefusedOrWhole(200);
            build();
            assertThat(documents(opened)).isEqualTo(200);
        }
        finally
        {
            DatabaseDescriptor.getRawConfig().uuid_sstable_identifiers_enabled = uuids;
        }
    }

    /** The queries were refused until its build before the stop. */
    @Test
    public void testSmallImportLeftToBuild() throws Throwable
    {
        createIndexedRows();
        LiveShards before = index.lifecycle().shards();
        SSTableReader imported = add(ROWS, ROWS + 1);
        // as if it had come by an import
        SSTableRecords records = before.sstableRecords();
        records.committing(TimeUUID.Generator.nextTimeUUID(), OperationType.UNKNOWN, StreamOperation.BULK_LOAD,
                           List.of(), List.of(imported));
        records.added(List.of(imported), false);
        index.lifecycle().closeShards(false);
        start();
        assertThat(opened.pending()).isNotEmpty();
        // refused by node, as IndexLifecycle.refuseByNode did before the stop
        assertThat(opened.builds().isDone()).isFalse();
    }

    /** Nothing says where it came from: its rows can be acknowledged writes that every replica has only this way. */
    @Test
    public void testSmallSSTableThatTheJournalDoesNotKnow() throws Throwable
    {
        createIndexedRows();
        index.lifecycle().closeShards(false);
        add(ROWS, ROWS + 1);
        start();
        assertThat(opened.pending()).isNotEmpty();
        assertThat(opened.builds().isDone()).isFalse();
        build();
        assertThat(documents(opened)).isEqualTo(ROWS + 1);
    }

    /** The writes that the index did not take while it was not the document index are not in its shards. */
    @Test
    public void testIndexThatLostTheDocumentRole() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        injectIndex(name(false));
        index = awaitInitialized(name(false));
        insert(0, 10);
        injectIndex(name(true));
        awaitInitialized(name(true));
        insert(10, 20);
        dropIndex("DROP INDEX %s." + name(true));
        assertBuiltAgainAfterTheLoss();
    }

    @Test
    public void testIndexThatLostTheDocumentRoleWhileItOpened() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        try (Fault publish = FaultPoints.stop(PUBLISH))
        {
            injectIndex(name(false));
            publish.awaitHit();
            injectIndex(name(true));
            insert(0, 20);
            dropIndex("DROP INDEX %s." + name(true));
        }
        index = awaitInitialized(name(false));
        assertBuiltAgainAfterTheLoss();
    }

    private void assertBuiltAgainAfterTheLoss() throws Throwable
    {
        assertThat(index.status().failure()).isEqualTo(IndexLifecycle.LOST_DOCUMENT_ROLE);
        flush();
        index.lifecycle().closeShards(false);
        start();
        build();
        assertThat(documents(opened)).isEqualTo(20);
    }

    /** @return the name of the index that has the documents when both are created at once, or of the other one */
    private static String name(boolean isDocumentIndex)
    {
        // the id of an index is made from its name, and the lower one wins
        boolean isFirst = UUID.nameUUIDFromBytes("doc_a".getBytes())
                              .compareTo(UUID.nameUUIDFromBytes("doc_b".getBytes())) < 0;
        return isFirst == isDocumentIndex ? "doc_a" : "doc_b";
    }

    private void injectIndex(String name)
    {
        Map<String, String> options = new HashMap<>();
        options.put("class_name", "JsonIndex");
        TableMetadata table = currentTableMetadata();
        Map<String, String> completed = IndexOptions.complete(options, TableIndexes.of(table).documentLimits(),
                                                              Integer.MAX_VALUE);
        completed.put("target", "doc");
        IndexMetadata added = IndexMetadata.fromSchemaMetadata(name, IndexMetadata.Kind.CUSTOM, completed);
        TableMetadata updated = table.unbuild().indexes(table.indexes.with(added)).build();
        Schema.instance.transform(schema -> {
            KeyspaceMetadata keyspace = schema.getNullable(updated.keyspace);
            return schema.withAddedOrUpdated(keyspace.withSwapped(keyspace.tables.withSwapped(updated)));
        }, false);
    }

    /** A build from nothing is refused, and the shards keep their documents, while no journal can say so. */
    @Test
    public void testRebuildWhileTheJournalIsUnavailable() throws Throwable
    {
        createIndexedRows();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        LiveShards shards = index.lifecycle().shards();
        SSTableReader dropped = add(ROWS, ROWS + 1);
        shards.sstableRecords().committing(TimeUUID.Generator.nextTimeUUID(), OperationType.REMOVE_UNREADEABLE, null,
                                           List.of(dropped), List.of());
        table.getTracker().removeUnsafe(Set.of(dropped));
        assertThat(shards.needsEmptyShards()).isTrue();

        crashWithoutJournal(shards, () -> {
            long before = documents(shards);
            assertThatThrownBy(() -> index.lifecycle().rebuild().get()).rootCause()
                                                                       .hasMessageContaining("cannot be rebuilt");
            assertThat(documents(shards)).isEqualTo(before).isGreaterThanOrEqualTo(ROWS);
        });
        start();
        build();
        assertThat(documents(opened)).isEqualTo(ROWS + 1);

        // once the journal is back
        LiveShards back = opened;
        back.close(1, TimeUnit.MINUTES, false);
        start();
        assertThat(opened.recordEmptying(1, TimeUnit.MINUTES)).isTrue();
    }

    /** A truncate cannot be refused: the start then finds a journal older than the shards, and builds them again. */
    @Test
    public void testTruncateWhileTheJournalIsUnavailable() throws Throwable
    {
        createIndexedRows();
        LiveShards shards = index.lifecycle().shards();
        // the rows stay in the table, as those written after a truncate and flushed
        crashWithoutJournal(shards, () -> {
            shards.truncate(1, TimeUnit.MINUTES);
            assertThat(shards.queues().failure()).isNull();
            assertThat(documents(shards)).isZero();
        });
        open();
        assertThat(opened.isResumed()).isFalse();
        assertThat(opened.startupRebuilds()).isEqualTo(1);
        opened.builds().buildTable();
        build();
        assertThat(documents(opened)).isEqualTo(ROWS + 1);
    }

    private interface Action
    {
        void run() throws Throwable;
    }

    /** Runs the action with a journal that no disk takes, and leaves the files as they are then. Adds a row. */
    private void crashWithoutJournal(LiveShards shards, Action action) throws Throwable
    {
        assertThat(shards.journal().journal().sync(TimeUnit.MINUTES.toNanos(1))).isTrue();
        Map<Path, Path> crashed = new HashMap<>();
        try (Fault write = FaultPoints.fail(WRITE_JOURNAL, () -> new IOException("Input/output error")).mayBeMissed();
             Fault sync = FaultPoints.fail(SYNC_JOURNAL, () -> new IOException("Input/output error")))
        {
            add(ROWS + 1, ROWS + 2);
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> index.status().failure() != null);
            action.run();
            for (Path directory : shards.indexDirectories())
            {
                Path copy = Files.createTempDirectory("crash");
                copy(directory, copy);
                crashed.put(directory, copy);
            }
        }
        index.lifecycle().closeShards(false);
        for (Map.Entry<Path, Path> directory : crashed.entrySet())
        {
            PathUtils.deleteRecursive(directory.getKey());
            copy(directory.getValue(), directory.getKey());
            PathUtils.deleteRecursive(directory.getValue());
        }
    }

    private static void copy(Path from, Path to) throws IOException
    {
        List<Path> files;
        try (Stream<Path> all = Files.walk(from))
        {
            files = all.collect(Collectors.toList());
        }
        for (Path file : files)
        {
            Path target = to.resolve(from.relativize(file).toString());
            if (Files.isDirectory(file))
                Files.createDirectories(target);
            else
                Files.copy(file, target);
        }
    }
}
