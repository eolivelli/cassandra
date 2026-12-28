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
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.google.common.base.Strings;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.awaitility.Awaitility;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DurationSpec;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.WriteOptions;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.builds.UnbuiltRanges;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPointRule;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.journal.PendingEntry;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.index.json.write.TableQueues;
import org.apache.cassandra.index.json.write.TableQueuesAccess;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.PathUtils;
import org.apache.cassandra.notifications.SSTableListChangedNotification;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.Refs;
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
                           targetMethod = "openUnderLock",
                           targetLocation = "AT INVOKE publish" + FaultPointRule.COMPILE,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    StartupLossTest.PUBLISH + "\")"),
                   @BMRule(name = "the end of a flush of a table of the test",
                           targetClass = "org.apache.cassandra.db.lifecycle.Tracker",
                           targetMethod = "replaceFlushed",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "$0.cfstore.keyspace.getName().startsWith(\"cql_test_keyspace\")",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    StartupLossTest.END_FLUSH + "\")"),
                   @BMRule(name = "the close of shards on a thread of its own",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.IndexLifecycle",
                           targetMethod = "closeUnpublished",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    StartupLossTest.CLOSE_FILES + "\")"),
                   @BMRule(name = "the loss of the documents, once the writes see it",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.IndexLifecycle",
                           targetMethod = "loseRole",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    StartupLossTest.LOSE_ROLE + "\")"),
                   @BMRule(name = "a batch applied to a shard",
                           targetClass = "org.apache.cassandra.index.json.write.ShardQueue",
                           targetMethod = "apply",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    StartupLossTest.APPLY + "\")"),
                   @BMRule(name = "no directory stalls while a test holds a batch",
                           targetClass = "org.apache.cassandra.index.json.write.IndexerPool",
                           targetMethod = "detectStalls",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "return"),
                   @BMRule(name = "the record that sstables are built, by the periodic check",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.SSTableRecords",
                           targetMethod = "built",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           condition = "Thread.currentThread().getName().startsWith(\"OptionalTasks\")",
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    StartupLossTest.BUILT + "\")"),
                   @BMRule(name = "shards about to be emptied",
                           targetClass = "org.apache.cassandra.index.json.lifecycle.LiveShards",
                           targetMethod = "truncate",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    StartupLossTest.EMPTY + "\")") })
public class StartupLossTest extends CQLTester
{
    static final String WRITE_JOURNAL = "file of a journal";
    static final String SYNC_JOURNAL = "sync of a journal";
    static final String PUBLISH = "publication of the shards";
    static final String END_FLUSH = "end of a flush";
    static final String CLOSE_FILES = "close of shards";
    static final String LOSE_ROLE = "loss of the documents";
    static final String APPLY = "apply of a batch";
    static final String BUILT = "record that sstables are built";
    static final String EMPTY = "emptying of the shards";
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
        if (opened.builds().isDone() && opened.unbuilt().notIndexed().equals(TokenIntervals.NONE))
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

    /** What changes an sstable in place, or adds a file to it, leaves the same one: a start builds nothing. */
    @Test
    public void testSSTableChangedInPlace() throws Throwable
    {
        createIndexedRows();
        add(ROWS, ROWS + 10);
        // the system tables of the test are those of its own mode
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        compact();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        SSTableReader sstable = table.getLiveSSTables().iterator().next();
        assertThat(table.getLiveSSTables()).hasSize(1);
        index.lifecycle().closeShards(false);
        sstable.mutateLevelAndReload(3);
        sstable.mutateRepairedAndReload(1000, ActiveRepairService.NO_PENDING_REPAIR, false);
        Files.write(sstable.descriptor.directory.toPath().resolve("unrelated.txt"), new byte[10]);
        table.getTracker().removeUnsafe(Set.of(sstable));
        SSTableReader reopened = SSTableReader.open(table, sstable.descriptor);
        table.getTracker().addInitialSSTables(List.of(reopened));
        assertThat(reopened.getSSTableLevel()).isEqualTo(3);
        assertThat(reopened.isRepaired()).isTrue();

        start();
        assertThat(opened.startupRebuilds()).isZero();
        assertThat(opened.pending()).isEmpty();
        assertThat(opened.builds().isDone()).isTrue();
        assertThat(documents(opened)).isEqualTo(ROWS + 10);
    }

    /** A start reports the ranges of an import that is not built as the stop left them. */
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
        assertThat(opened.builds().isDone()).isTrue();
        assertThat(opened.unbuilt().incomplete()).isEqualTo(tokenOf(imported));
        assertThat(opened.unbuilt().notIndexed()).isEqualTo(TokenIntervals.NONE);
        build();
        assertThat(opened.unbuilt().incomplete()).isEqualTo(TokenIntervals.NONE);
        assertThat(documents(opened)).isEqualTo(ROWS + 1);
    }

    /** Nothing says where it came from: its rows can be acknowledged writes that every replica has only this way. */
    @Test
    public void testSmallSSTableThatTheJournalDoesNotKnow() throws Throwable
    {
        createIndexedRows();
        index.lifecycle().closeShards(false);
        SSTableReader unknown = add(ROWS, ROWS + 1);
        start();
        assertThat(opened.pending()).isNotEmpty();
        assertThat(opened.builds().isDone()).isTrue();
        assertThat(opened.unbuilt().notIndexed()).isEqualTo(tokenOf(unknown));
        assertThat(opened.unbuilt().incomplete()).isEqualTo(TokenIntervals.NONE);
        build();
        assertThat(opened.unbuilt().notIndexed()).isEqualTo(TokenIntervals.NONE);
        assertThat(documents(opened)).isEqualTo(ROWS + 1);
    }

    /** @return the token of the only row of the sstable */
    private static TokenIntervals tokenOf(SSTableReader sstable)
    {
        assertThat(sstable.getFirst()).isEqualTo(sstable.getLast());
        long token = sstable.getFirst().getToken().getLongValue();
        return TokenIntervals.of(token, token);
    }

    /** An index that loses the documents deletes its files, and is built from the table once it has them again. */
    @Test
    public void testIndexThatLostTheDocumentRole() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        injectIndex(name(false));
        index = awaitInitialized(name(false));
        insert(0, 10);
        LiveShards lost = index.lifecycle().shards();
        try (Fault close = FaultPoints.stop(CLOSE_FILES))
        {
            CompletableFuture<Void> injected;
            try (Fault loss = FaultPoints.stop(LOSE_ROLE))
            {
                injected = CompletableFuture.runAsync(() -> injectIndex(name(true)));
                loss.awaitHit();
                assertThat(index.lifecycle().view().handlesDocuments()).isFalse();
                // the node may stop before the files are deleted: a start has to know before the first write left out
                assertThat(lost.sstableRecords().hasRangesToCheck()).isTrue();
            }
            injected.get(1, TimeUnit.MINUTES);
            assertThat(index.lifecycle().shards()).isNull();
            close.awaitHit();
            assertThat(lost.indexDirectories()).allMatch(Files::isDirectory);
            assertThat(index.status().failure()).contains("drop this index");
        }
        index.lifecycle().closing().get(1, TimeUnit.MINUTES);
        assertThat(lost.indexDirectories()).noneMatch(Files::exists);
        awaitInitialized(name(true));
        insert(10, 20);
        assertBuiltOnceItHasTheDocuments();
    }

    /** The documents come back while the disk holds the files that are deleted: the new shards wait for that. */
    @Test
    public void testDocumentsBackDuringTheDeletionOfTheFiles() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        injectIndex(name(false));
        index = awaitInitialized(name(false));
        try (Fault close = FaultPoints.stop(CLOSE_FILES))
        {
            injectIndex(name(true));
            close.awaitHit();
            awaitInitialized(name(true));
            insert(0, 20);
            dropIndex("DROP INDEX %s." + name(true));
            assertThat(index.lifecycle().shards()).isNull();
        }
        assertBuiltAndStartedAgain();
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
        assertBuiltAndStartedAgain();
    }

    /** The opening ends, and the writes come after it. */
    @Test
    public void testWritesAfterTheLossOfTheRoleWhileOpening() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        try (Fault publish = FaultPoints.stop(PUBLISH))
        {
            injectIndex(name(false));
            publish.awaitHit();
            injectIndex(name(true));
        }
        index = awaitInitialized(name(false));
        assertThat(index.lifecycle().shards()).isNull();
        assertThat(LiveShards.hasFiles(getCurrentColumnFamilyStore(), index.lifecycle().view().nonce())).isFalse();
        awaitInitialized(name(true));
        insert(0, 20);
        assertBuiltOnceItHasTheDocuments();
    }

    /**
     * A flush that ends while the index opens, of rows that it did not see: its sstable is known, so that a start
     * builds nothing once it was compacted.
     */
    @Test
    public void testFlushThatEndsDuringTheOpening() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        table.disableAutoCompaction();
        insert(0, 10);
        try (Fault publish = FaultPoints.stop(PUBLISH))
        {
            // the change of the schema asks for the flush
            try (Fault flush = FaultPoints.stop(END_FLUSH))
            {
                injectIndex(name(false));
                flush.awaitHit();
                publish.awaitHit();
                assertThat(table.getLiveSSTables()).isEmpty();
            }
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> table.getLiveSSTables().size() == 1);
        }
        index = awaitInitialized(name(false));
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> table.indexManager.isIndexQueryable(index));
        add(10, 20);
        // the system tables of the test are those of its own mode
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        compact();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        assertThat(index.lifecycle().shards().sstableRecords().hasRangesToCheck()).isFalse();
        assertThat(index.lifecycle().shards().pending()).isEmpty();
        assertBuiltAndStartedAgain();
    }

    /** A truncate builds nothing in the index that lost the documents. */
    @Test
    public void testTruncateAfterTheLossOfTheRole() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        injectIndex(name(false));
        index = awaitInitialized(name(false));
        injectIndex(name(true));
        awaitInitialized(name(true));
        execute("TRUNCATE %s");
        assertThat(index.lifecycle().shards()).isNull();
        insert(0, 20);
        assertBuiltOnceItHasTheDocuments();
    }

    /** @see #assertBuiltAndStartedAgain */
    private void assertBuiltOnceItHasTheDocuments() throws Throwable
    {
        dropIndex("DROP INDEX %s." + name(true));
        // in the memtable that has the rows that the index did not take
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 19, "{\"a\":19}");
        assertBuiltAndStartedAgain();
    }

    /** The index has the 20 rows of the table, and still after a start, which builds nothing from nothing. */
    private void assertBuiltAndStartedAgain() throws Throwable
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> getCurrentColumnFamilyStore().indexManager.isIndexQueryable(index));
        LiveShards shards = index.lifecycle().shards();
        flush();
        assertThat(documents(shards)).isEqualTo(20);
        assertThat(shards.journal().journal().sync(TimeUnit.MINUTES.toNanos(1))).isTrue();
        index.lifecycle().closeShards(false);
        start();
        assertThat(opened.startupRebuilds()).isZero();
        assertRefusedOrWhole(20);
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

    /**
     * The shards dropped writes, a deletion among them: the index refuses its queries until a rebuild of the user,
     * which finds every row in the table. It then serves, can fail again, and a start builds nothing.
     */
    @Test
    public void testRebuildAfterDroppedWrites() throws Throwable
    {
        createIndexedRows();
        for (int round = 0; round < 2; round++)
        {
            missWrites(round);
            index.lifecycle().rebuild().get(1, TimeUnit.MINUTES);
            assertServes(ROWS);
        }

        LiveShards shards = index.lifecycle().shards();
        flush();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.pending().isEmpty());
        assertThat(shards.journal().journal().sync(TimeUnit.MINUTES.toNanos(1))).isTrue();
        index.lifecycle().closeShards(false);
        start();
        assertThat(opened.startupRebuilds()).isZero();
        assertThat(opened.pending()).isEmpty();
        assertThat(documents(opened)).isEqualTo(ROWS);
    }

    /** As a rebuild, for the rows that the table still has. */
    @Test
    public void testTruncateAfterDroppedWrites() throws Throwable
    {
        createIndexedRows();
        missWrites(0);
        execute("TRUNCATE %s");
        assertServes(0);
        insert(0, 10);
        assertServes(10);
    }

    /**
     * One shard dropped a new row, a new version and a deletion: its slice alone is reported from then on, also after a
     * start, which serves the others while it builds.
     */
    @Test
    public void testSliceOfAShardThatDroppedWrites() throws Throwable
    {
        createIndexedRows();
        LiveShards shards = index.lifecycle().shards();
        ShardQueue lossy = shards.queues().queues().get(0);
        TokenIntervals slice = UnbuiltRanges.tokensOf(List.of(lossy.slice()));
        assertThat(slice).isNotEqualTo(TokenIntervals.ALL);
        startAfterAGap(lossy, slice);
        assertThat(documents(opened)).isLessThan(ROWS + 10);
        // the index answers for the other shards
        assertThat(opened.builds().isDone()).isTrue();
        assertThat(opened.unbuilt().notIndexed()).isEqualTo(slice);
        build();
        assertThat(opened.unbuilt().notIndexed()).isEqualTo(TokenIntervals.NONE);
        assertRowsOfHalf(opened);
    }

    /** A shard whose table has no room for a write, or that drops it at the ceiling, reports its slice. */
    @Test
    public void testSliceOfAShardThatDropsTheWriteThatComes() throws Throwable
    {
        createIndexedRows();
        LiveShards shards = index.lifecycle().shards();
        TableQueues queues = shards.queues();
        ShardQueue lossy = queues.queues().get(0);
        TokenIntervals slice = UnbuiltRanges.tokensOf(List.of(lossy.slice()));

        lossy.setLiveWaitFloor(25, TimeUnit.SECONDS);
        insertInto(lossy, ROWS);
        lossy.setLiveWaitFloor(0, TimeUnit.SECONDS);
        assertThat(queues.droppedOverCeiling()).isEqualTo(1);
        assertThat(shards.unbuilt().notIndexed()).as("at the ceiling").isEqualTo(slice);

        ShardQueue full = queues.queues().get(1);
        PartitionUpdate large = new RowUpdateBuilder(currentTableMetadata(), 1, 1)
                                .add("doc", Strings.repeat("x", 1 << 20)).buildUpdate();
        Runnable giveBack = TableQueuesAccess.takeRoom(queues, large);
        try
        {
            insertInto(full, 2 * ROWS, "{\"a\":\"" + Strings.repeat("x", 1 << 20) + "\"}");
        }
        finally
        {
            giveBack.run();
        }
        assertThat(queues.droppedEntries()).isEqualTo(2);
        assertThat(queues.failure()).contains("1 of them because the table had no room left");
        assertThat(shards.unbuilt().notIndexed())
            .as("without room").isEqualTo(TokenIntervals.union(slice, UnbuiltRanges.tokensOf(List.of(full.slice()))));
    }

    /** A gap that comes after the writes of its memtable were queued drops them: the slice is reported. */
    @Test
    public void testSliceOfAShardThatDropsQueuedWrites() throws Throwable
    {
        createIndexedRows();
        LiveShards shards = index.lifecycle().shards();
        ShardQueue lossy = shards.queues().queues().get(0);
        try (Fault apply = FaultPoints.stop(APPLY))
        {
            insertInto(lossy, ROWS);
            apply.awaitHit();
            insertInto(lossy, 2 * ROWS);
            assertThat(shards.unbuilt().notIndexed()).isEqualTo(TokenIntervals.NONE);
            lossy.gap(shards.queues().epochOf(getCurrentColumnFamilyStore().getTracker().getView()
                                                                           .getCurrentMemtable()));
        }
        assertThat(shards.queues().droppedEntries()).isEqualTo(1);
        assertThat(shards.unbuilt().notIndexed()).isEqualTo(UnbuiltRanges.tokensOf(List.of(lossy.slice())));
    }

    /** What an import brought to another shard is reported beside the slice of the dropped writes, not in its place. */
    @Test
    public void testImportBesideTheSliceOfDroppedWrites() throws Throwable
    {
        createIndexedRows();
        LiveShards shards = index.lifecycle().shards();
        ShardQueue lossy = shards.queues().queues().get(0);
        TokenIntervals slice = UnbuiltRanges.tokensOf(List.of(lossy.slice()));
        int key = keyOf(shards.queues().queues().get(1), 5000);
        SSTableReader imported = add(key, key + 1);
        SSTableRecords records = shards.sstableRecords();
        records.committing(TimeUUID.Generator.nextTimeUUID(), OperationType.UNKNOWN, StreamOperation.BULK_LOAD,
                           List.of(), List.of(imported));
        records.added(List.of(imported), false);
        long token = tokenOf(key);
        TokenIntervals ofImport = TokenIntervals.of(List.of(new TokenIntervals.Interval(token, token)));
        assertThat(shards.unbuilt().incomplete()).isEqualTo(ofImport);

        startAfterAGap(lossy, slice);
        assertThat(opened.unbuilt().notIndexed()).isEqualTo(slice);
        assertThat(opened.unbuilt().incomplete()).isEqualTo(ofImport);
        build();
        assertThat(opened.unbuilt().notIndexed()).isEqualTo(TokenIntervals.NONE);
        assertThat(opened.unbuilt().incomplete()).isEqualTo(TokenIntervals.NONE);
        assertThat(documents(opened)).isEqualTo(ROWS + 1);
    }

    private long tokenOf(int key)
    {
        return getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(key)).getToken().getLongValue();
    }

    /** @return the first key of the shard from this one on */
    private int keyOf(ShardQueue queue, int from)
    {
        int key = from;
        while (!queue.slice().contains(new LongToken(tokenOf(key))))
            key++;
        return key;
    }

    private void insertInto(ShardQueue queue, int from) throws Throwable
    {
        insertInto(queue, from, "{}");
    }

    private void insertInto(ShardQueue queue, int from, String document) throws Throwable
    {
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", keyOf(queue, from), document);
    }

    /** Nothing builds the sstable of the gap before a compaction replaces it: its rows are still reported. */
    @Test
    public void testSliceOfAGapWhoseSSTableIsCompactedAfterTheStart() throws Throwable
    {
        createIndexedRows();
        ShardQueue lossy = index.lifecycle().shards().queues().queues().get(0);
        TokenIntervals slice = UnbuiltRanges.tokensOf(List.of(lossy.slice()));
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        long window = settings.build_window_bytes;
        // too large to stay referenced
        settings.build_window_bytes = 1;
        try
        {
            startAfterAGap(lossy, slice);
            opened.builds().truncate();
            ColumnFamilyStore table = getCurrentColumnFamilyStore();
            Set<SSTableReader> inputs = Set.copyOf(table.getLiveSSTables());
            compactTable();
            // the table does not tell these shards
            Set<SSTableReader> outputs = Set.copyOf(table.getLiveSSTables());
            TimeUUID compaction = TimeUUID.Generator.nextTimeUUID();
            opened.sstableRecords().committing(compaction, OperationType.COMPACTION, null, inputs, outputs);
            opened.sstableRecords()
                  .changed(new SSTableListChangedNotification(outputs, inputs, OperationType.COMPACTION,
                                                              Optional.of(compaction)));
            assertThat(opened.pending()).isNotEmpty().allMatch(entry -> entry.source() == null);
            TokenIntervals reported = opened.unbuilt().notIndexed();
            assertThat(reported).isNotEqualTo(TokenIntervals.NONE);
            assertThat(TokenIntervals.difference(reported, slice)).isEqualTo(TokenIntervals.NONE);
            for (int key = ROWS; key < ROWS + 10; key++)
            {
                long token = tokenOf(key);
                TokenIntervals one = TokenIntervals.of(List.of(new TokenIntervals.Interval(token, token)));
                assertThat(TokenIntervals.intersection(one, reported))
                    .isEqualTo(TokenIntervals.intersection(one, slice));
            }
        }
        finally
        {
            settings.build_window_bytes = window;
        }
    }

    /** The shard drops its part of the {@link #changeRows changes} of a flush, before the node stops and starts. */
    private void startAfterAGap(ShardQueue lossy, TokenIntervals slice) throws Throwable
    {
        LiveShards shards = index.lifecycle().shards();
        TableQueues queues = shards.queues();
        assertThat(shards.unbuilt().notIndexed()).isEqualTo(TokenIntervals.NONE);
        lossy.gap(queues.epochOf(getCurrentColumnFamilyStore().getTracker().getView().getCurrentMemtable()));
        // nothing is dropped yet
        assertThat(shards.unbuilt().notIndexed()).isEqualTo(TokenIntervals.NONE);
        changeRows(0);
        assertThat(shards.unbuilt().notIndexed()).isEqualTo(slice);
        flush();
        assertThat(shards.journal().journal().sync(TimeUnit.MINUTES.toNanos(1))).isTrue();
        index.lifecycle().closeShards(false);
        start();
        assertThat(opened.startupRebuilds()).isZero();
    }

    /** The table has 10 new rows, 10 replaced and 10 deleted, see {@link #changeRows}. */
    private void assertRowsOfHalf(LiveShards shards) throws Exception
    {
        assertThat(documents(shards)).isEqualTo(ROWS);
        assertThat(LiveShardsTest.count(index, shards, "{\"b\":1}")).isEqualTo(10);
        for (int i = 0; i < 10; i++)
        {
            assertThat(LiveShardsTest.count(index, shards, "{\"a\":" + (ROWS + i) + '}')).isEqualTo(1);
            assertThat(LiveShardsTest.count(index, shards, "{\"a\":" + (200 + i) + '}')).isZero();
        }
    }

    /** No rebuild brings back a shard that failed, and no other shard is emptied for it; a start of the node does. */
    @Test
    public void testRebuildAfterAFailedShard() throws Throwable
    {
        createIndexedRows();
        missWrites(0);
        LiveShards shards = index.lifecycle().shards();
        long before = documents(shards);
        ShardQueue failed = shards.queues().queues().get(0);
        failed.truncating();
        shards.queues().failTruncate("test");
        assertThat(failed.hasFailed()).isTrue();
        assertThatThrownBy(() -> index.lifecycle().rebuild().get())
            .rootCause().hasMessageContaining("cannot be rebuilt: The shard " + failed + " failed")
                        .hasMessageContaining("A truncate could not empty the shard: test");
        assertThat(documents(shards)).isEqualTo(before).isPositive();

        flush();
        assertThat(shards.journal().journal().sync(TimeUnit.MINUTES.toNanos(1))).isTrue();
        index.lifecycle().closeShards(false);
        start();
        assertThat(opened.pending()).isNotEmpty();
        build();
        assertThat(documents(opened)).isEqualTo(ROWS);
    }

    /** The files are those of a crash before the shards apply what the flush did not wait for. */
    @Test
    public void testCrashAfterAFlushThatDidNotWait() throws Throwable
    {
        createIndexedRows();
        LiveShards shards = index.lifecycle().shards();
        Map<Path, Path> crashed = flushWithoutTheShards(shards, true);
        index.lifecycle().closeShards(false);
        restore(crashed);
        assertBuiltAtStart();
    }

    /** The files are those of a crash after the shards commit what the flush did not wait for, before the record. */
    @Test
    public void testCrashBeforeTheRecordOfACommitThatAFlushDidNotWaitFor() throws Throwable
    {
        createIndexedRows();
        LiveShards shards = index.lifecycle().shards();
        Map<Path, Path> crashed;
        try (Fault built = FaultPoints.stop(BUILT))
        {
            flushWithoutTheShards(shards, false);
            built.awaitHit();
            crashed = copyFiles(shards);
        }
        awaitNothingPending(shards);
        index.lifecycle().closeShards(false);
        restore(crashed);
        assertBuiltAtStart();
    }

    /** The shards have committed what the flush did not wait for, with no other flush: nothing is built. */
    @Test
    public void testStopAfterAFlushThatDidNotWait() throws Throwable
    {
        createIndexedRows();
        LiveShards shards = index.lifecycle().shards();
        flushWithoutTheShards(shards, false);
        awaitNothingPending(shards);
        assertRowsOfTheFlush(shards);
        assertThat(shards.droppedEntries()).isZero();
        assertThat(index.status().failure()).isNull();
        assertThat(shards.journal().journal().sync(TimeUnit.MINUTES.toNanos(1))).isTrue();
        index.lifecycle().closeShards(false);
        assertNothingBuiltAtStart();
    }

    /**
     * As above, but a compaction replaces the sstable before the shards have committed. It stays referenced until then.
     */
    @Test
    public void testStopAfterACompactionOfWhatAFlushDidNotWaitFor() throws Throwable
    {
        createIndexedRows();
        LiveShards shards = index.lifecycle().shards();
        try (Fault built = FaultPoints.stop(BUILT))
        {
            flushWithoutTheShards(shards, false);
            built.awaitHit();
            compactTable();
            assertReferenced(shards, 1);
        }
        awaitNothingPending(shards);
        assertReferenced(shards, 0);
        assertRowsOfTheFlush(shards);
        assertThat(index.status().failure()).isNull();
        assertThat(shards.journal().journal().sync(TimeUnit.MINUTES.toNanos(1))).isTrue();
        index.lifecycle().closeShards(false);
        assertNothingBuiltAtStart();
    }

    /** As above, but the node crashes after the compaction, before the record: the start does not find the sstable. */
    @Test
    public void testCrashAfterACompactionOfWhatAFlushDidNotWaitFor() throws Throwable
    {
        createIndexedRows();
        LiveShards shards = index.lifecycle().shards();
        Map<Path, Path> crashed;
        try (Fault built = FaultPoints.stop(BUILT))
        {
            flushWithoutTheShards(shards, false);
            built.awaitHit();
            compactTable();
            assertThat(shards.journal().journal().sync(TimeUnit.MINUTES.toNanos(1))).isTrue();
            crashed = copyFiles(shards);
        }
        awaitNothingPending(shards);
        index.lifecycle().closeShards(false);
        restore(crashed);
        start();
        assertThat(opened.startupRebuilds()).isEqualTo(opened.shards().size());
        assertThat(documents(opened)).isZero();
        build();
        assertRowsOfTheFlush(opened);
    }

    /** As above, but the node stops between the commit and the periodic check: the stop looks at the commits itself. */
    @Test
    public void testStopBeforeTheCheckOfTheCommits() throws Throwable
    {
        createIndexedRows();
        LiveShards shards = index.lifecycle().shards();
        try (Fault built = FaultPoints.stop(BUILT))
        {
            flushWithoutTheShards(shards, false);
            // the shard of the check is committed, and the others are soon
            built.awaitHit();
            awaitCommitted(shards);
            compactTable();
            assertThat(shards.pending()).isNotEmpty();
            index.lifecycle().closeShards(false);
        }
        assertNothingBuiltAtStart();
    }

    private static void awaitCommitted(LiveShards shards)
    {
        awaitApplied(shards);
        shards.flushes().requestCommits();
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> shards.queues().queues().stream()
                                     .allMatch(queue -> queue.committedChanges() == queue.appliedChanges()));
    }

    /**
     * A shard fails with writes of the flush queued: it never commits them, and the next start builds them. That a
     * failure alone keeps them pending is tested by {@link FlushRecordsTest#testShardThatLosesItsQueue}.
     */
    @Test
    public void testFailureOfAShardThatAFlushDidNotWaitFor() throws Throwable
    {
        createIndexedRows();
        LiveShards shards = index.lifecycle().shards();
        ShardQueue failed = shards.queues().queues().get(0);
        flushWithoutTheShards(shards, false, () -> failed.fail(new IOException("Input/output error")));
        // that of the shards that did not fail
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> {
            for (PendingEntry entry : shards.pending())
            {
                for (ShardQueue queue : shards.queues().queues())
                {
                    if (queue != failed && queue.slice().intersects(entry.ranges()))
                        return false;
                }
            }
            return true;
        });
        assertThat(shards.pending()).isNotEmpty();
        assertThat(shards.journal().journal().sync(TimeUnit.MINUTES.toNanos(1))).isTrue();
        index.lifecycle().closeShards(false);
        assertBuiltAtStart();
    }

    /**
     * A refresh entry stands for a write that a flush did not wait for and for a later one. A gap leaves it the later
     * epoch only, the shard commits, and the node crashes before the entry reads its row, which the first write made.
     */
    @Test
    public void testCrashBeforeTheReadOfAWriteThatAFlushDidNotWaitFor() throws Throwable
    {
        createIndexedRows();
        LiveShards shards = index.lifecycle().shards();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        DecoratedKey key = table.decorateKey(Int32Type.instance.decompose(ROWS));
        ShardQueue queue = shards.queues().queueOf(key);
        ShardQueue other = shards.queues().queues().stream().filter(shard -> shard != queue).findFirst().get();
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        DurationSpec.LongMillisecondsBound timeout = settings.flush_wait_timeout;
        settings.flush_wait_timeout = new DurationSpec.LongMillisecondsBound("6s");
        Map<Path, Path> crashed;
        try (Fault apply = FaultPoints.stop(APPLY))
        {
            TableQueuesAccess.refresh(shards.queues(), key, 0);
            apply.awaitHit();
            long epoch = shards.queues().epochOf(table.getCurrentMemtable());
            writeWithoutTheIndex(ROWS, "{\"b\":1}");
            TableQueuesAccess.refresh(shards.queues(), key, epoch);
            Set<SSTableReader> before = table.getLiveSSTables();
            flush();
            assertThat(shards.expiredFlushWaits()).isEqualTo(1);
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.queues().epochs().hasEnded(epoch));
            TableQueuesAccess.refresh(shards.queues(), key, epoch + 1);
            queue.gap(epoch);
            assertThat(queue.pending()).isEqualTo(2);

            // what a later flush left for another shard ends in a check that has looked at this one
            Set<SSTableReader> flushed = table.getLiveSSTables();
            assertThat(flushed).hasSize(before.size() + 1);
            writeWithoutTheIndex(0, "{\"a\":0}");
            other.notCommitted(shards.queues().epochOf(table.getCurrentMemtable()));
            flush();
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> {
                for (PendingEntry entry : shards.pending())
                {
                    if (other.slice().intersects(entry.ranges()))
                        return false;
                }
                return table.getLiveSSTables().size() == flushed.size() + 1;
            });
            assertThat(shards.journal().journal().sync(TimeUnit.MINUTES.toNanos(1))).isTrue();
            crashed = copyFiles(shards);
        }
        finally
        {
            settings.flush_wait_timeout = timeout;
        }
        index.lifecycle().closeShards(false);
        restore(crashed);
        start();
        assertThat(opened.startupRebuilds()).isZero();
        build();
        assertThat(documents(opened)).isEqualTo(ROWS + 1);
        assertThat(LiveShardsTest.count(index, opened, "{\"b\":1}")).isEqualTo(1);
    }

    private void writeWithoutTheIndex(int key, String document)
    {
        PartitionUpdate.SimpleBuilder update =
            PartitionUpdate.simpleBuilder(getCurrentColumnFamilyStore().metadata(), key);
        update.row().add("doc", document);
        getCurrentColumnFamilyStore().keyspace.apply(new Mutation(update.build()),
                                                     WriteOptions.SKIP_INDEXES_AND_COMMITLOG);
    }

    private static void assertReferenced(LiveShards shards, int count)
    {
        try (Refs<SSTableReader> pending = shards.sstableRecords().referencePending())
        {
            assertThat(pending).hasSize(count);
        }
    }

    private static void awaitNothingPending(LiveShards shards)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.pending().isEmpty());
    }

    private void assertNothingBuiltAtStart() throws Exception
    {
        start();
        assertThat(opened.startupRebuilds()).isZero();
        assertThat(opened.pending()).isEmpty();
        assertRowsOfTheFlush(opened);
    }

    /** The system tables of the test are those of its own mode. */
    private void compactTable()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        compact();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
    }

    /**
     * A rebuild that finds the shards emptied by another one, whose build runs, joins it: also when they had ranges to
     * check, which that build ends. One that finds new ranges to check empties them again.
     */
    @Test
    public void testRebuildDuringARebuildOfRangesToCheck() throws Throwable
    {
        createIndexedRows();
        LiveShards shards = index.lifecycle().shards();
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        long window = settings.build_window_bytes;
        // its sstable is too large to stay referenced once it is compacted
        settings.build_window_bytes = 1;
        try
        {
            flushWithoutTheShards(shards, false);
        }
        finally
        {
            settings.build_window_bytes = window;
        }
        awaitApplied(shards);
        compactTable();
        assertThat(shards.needsEmptyShards()).isTrue();
        ShardQueue queue = shards.queues().queues().get(0);
        long truncates = queue.startedTruncates();
        Future<?> first;
        Future<?> second;
        try (Fault apply = FaultPoints.stop(APPLY).mayBeMissed())
        {
            first = index.lifecycle().rebuild();
            apply.awaitHit();
            assertThat(shards.sstableRecords().hasRangesToCheck()).isTrue();
            second = index.lifecycle().rebuild();
            assertThat(queue.startedTruncates()).isEqualTo(truncates + 1);
        }
        first.get(1, TimeUnit.MINUTES);
        second.get(1, TimeUnit.MINUTES);
        assertThat(shards.sstableRecords().hasRangesToCheck()).isFalse();
        assertServes(ROWS);

        loseSSTable(shards, 1000);
        index.lifecycle().rebuild().get(1, TimeUnit.MINUTES);
        assertThat(queue.startedTruncates()).isEqualTo(truncates + 2);
        assertServes(ROWS);
    }

    /** The table loses an sstable with this row: the shards may have documents that it lacks. */
    private void loseSSTable(LiveShards shards, int row) throws Throwable
    {
        SSTableReader dropped = add(row, row + 1);
        shards.sstableRecords().committing(TimeUUID.Generator.nextTimeUUID(), OperationType.REMOVE_UNREADEABLE, null,
                                           List.of(dropped), List.of());
        getCurrentColumnFamilyStore().getTracker().removeUnsafe(Set.of(dropped));
        assertThat(shards.needsEmptyShards()).isTrue();
    }

    private void assertBuiltAtStart() throws Exception
    {
        start();
        assertThat(opened.startupRebuilds()).isZero();
        assertThat(opened.pending()).isNotEmpty();
        build();
        assertRowsOfTheFlush(opened);
    }

    /**
     * Flushes new, replaced and deleted rows without a wait for the shards, which have applied half of them. The other
     * half is applied once this returns.
     *
     * @return when asked for, a copy of the files of the shards before that
     */
    private Map<Path, Path> flushWithoutTheShards(LiveShards shards, boolean isCopied) throws Throwable
    {
        return flushWithoutTheShards(shards, isCopied, () -> {});
    }

    /** @param afterFlush runs before the other half is applied */
    private Map<Path, Path> flushWithoutTheShards(LiveShards shards, boolean isCopied, Runnable afterFlush)
    throws Throwable
    {
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        DurationSpec.LongMillisecondsBound timeout = settings.flush_wait_timeout;
        int pending = shards.pending().size();
        changeRows(0);
        awaitApplied(shards);
        try (Fault apply = FaultPoints.stop(APPLY))
        {
            changeRows(1);
            apply.awaitHit();
            // below the least value of the setting, to keep the test short: the shards get a second
            settings.flush_wait_timeout = new DurationSpec.LongMillisecondsBound("6s");
            flush();
            assertThat(shards.expiredFlushWaits()).isEqualTo(1);
            assertThat(shards.pending().size()).isGreaterThan(pending);
            assertThat(shards.journal().journal().sync(TimeUnit.MINUTES.toNanos(1))).isTrue();
            // the end of the wait asks for commits, which replace files
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> shards.queues().queues().stream()
                                         .allMatch(queue -> queue.committedChanges() == queue.appliedChanges()));
            afterFlush.run();
            return isCopied ? copyFiles(shards) : Map.of();
        }
        finally
        {
            settings.flush_wait_timeout = timeout;
        }
    }

    /** Adds 10 rows, replaces 10 and deletes 10. */
    private void changeRows(int half) throws Throwable
    {
        insert(ROWS + 10 * half, ROWS + 10 * half + 10);
        for (int i = 0; i < 10; i++)
        {
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 100 + 10 * half + i, "{\"b\":1}");
            execute("DELETE FROM %s WHERE k = ?", 200 + 10 * half + i);
        }
    }

    private void assertRowsOfTheFlush(LiveShards shards) throws Exception
    {
        assertThat(documents(shards)).isEqualTo(ROWS);
        assertThat(LiveShardsTest.count(index, shards, "{\"b\":1}")).isEqualTo(20);
        assertThat(LiveShardsTest.count(index, shards, "{\"a\":{\"$gte\":100,\"$lt\":220}}")).isEqualTo(80);
        assertThat(LiveShardsTest.count(index, shards, "{\"a\":{\"$gte\":" + ROWS + "}}")).isEqualTo(20);
    }

    /** The shards may hold documents that the table lacks: the healthy ones are not emptied for that either. */
    @Test
    public void testRebuildWithRangesToCheckAfterAFailedShard() throws Throwable
    {
        createIndexedRows();
        LiveShards shards = index.lifecycle().shards();
        loseSSTable(shards, ROWS);
        assertThat(shards.queues().queues()).hasSizeGreaterThan(1);
        long before = documents(shards);
        shards.queues().queues().get(0).fail(new IllegalStateException("broken"));
        assertThatThrownBy(() -> index.lifecycle().rebuild().get()).rootCause()
                                                                   .hasMessageContaining("cannot be rebuilt")
                                                                   .hasMessageEndingWith("broken");
        assertThat(documents(shards)).isEqualTo(before).isPositive();
    }

    /** The status tells what ends the failure: a start of the node, no longer a rebuild. */
    @Test
    public void testFailedShardAfterDroppedWrites() throws Throwable
    {
        createIndexedRows();
        missWrites(0);
        assertThat(index.status().failure()).contains("were dropped");
        index.lifecycle().shards().queues().queues().get(0).fail(new IOException("Input/output error"));
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> index.status().failure().contains("failed and takes no entry any more"));
        assertThat(index.status().failure()).endsWith("Input/output error");
        assertThatThrownBy(() -> index.lifecycle().rebuild().get()).rootCause()
                                                                   .hasMessageContaining("cannot be rebuilt")
                                                                   .hasMessageEndingWith("Input/output error");
    }

    /** The rebuild that misses writes again fails with the reason, and the next one ends it. */
    @Test
    public void testWritesDroppedDuringARebuild() throws Throwable
    {
        createIndexedRows();
        missWrites(0);
        TableQueues queues = index.lifecycle().shards().queues();
        Future<?> rebuild;
        int added = 0;
        try (Fault apply = FaultPoints.stop(APPLY).mayBeMissed())
        {
            rebuild = index.lifecycle().rebuild();
            // the flush of the rebuild can end the memtable of the gap before the write
            while (queues.failure() == null)
            {
                giveGaps();
                insert(5000 + added, 5001 + added);
                added++;
            }
        }
        assertThatThrownBy(() -> rebuild.get(1, TimeUnit.MINUTES))
            .rootCause().hasMessageContaining("failed again while it was rebuilt")
                        .hasMessageContaining("writes of the table were dropped");
        index.lifecycle().rebuild().get(1, TimeUnit.MINUTES);
        assertServes(ROWS + added);
    }

    /** What told it had read the reason before the shards were emptied. */
    @Test
    public void testFailureToldAfterARebuildThatEndedIt() throws Throwable
    {
        createIndexedRows();
        missWrites(0);
        String reason = index.status().failure();
        index.lifecycle().rebuild().get(1, TimeUnit.MINUTES);
        index.lifecycle().shardsToldFailed(reason);
        assertServes(ROWS);
    }

    /** A tick of the refreshes tells the dropped writes just before a rebuild or a truncate ends what they caused. */
    @Test
    public void testFailureToldWhileTheShardsAreEmptied() throws Throwable
    {
        createIndexedRows();
        List<Callable<?>> emptyings = List.of(() -> index.lifecycle().rebuild().get(1, TimeUnit.MINUTES),
                                              index.lifecycle().getTruncateTask(0));
        for (int round = 0; round < emptyings.size(); round++)
        {
            missWrites(round);
            FutureTask<?> emptying = new FutureTask<>(emptyings.get(round));
            try (Fault empty = FaultPoints.stop(EMPTY))
            {
                new Thread(emptying).start();
                empty.awaitHit();
                index.lifecycle().shardsToldFailed(index.status().failure());
            }
            emptying.get(1, TimeUnit.MINUTES);
            assertServes(ROWS);
        }
    }

    /** Neither is refused for the writes dropped before, which the first one ends. */
    @Test
    public void testTwoRebuildsAtOnce() throws Throwable
    {
        createIndexedRows();
        missWrites(0);
        List<FutureTask<?>> rebuilds = new ArrayList<>();
        try (Fault empty = FaultPoints.stop(EMPTY))
        {
            for (int i = 0; i < 2; i++)
            {
                FutureTask<?> rebuild = new FutureTask<>(() -> index.lifecycle().rebuild().get(1, TimeUnit.MINUTES));
                rebuilds.add(rebuild);
                new Thread(rebuild).start();
            }
            empty.awaitHit();
        }
        for (FutureTask<?> rebuild : rebuilds)
            rebuild.get(2, TimeUnit.MINUTES);
        assertServes(ROWS);
    }

    /** Rebuilds, two at once, and truncates that keep the rows, while the table takes writes and deletions. */
    @Test
    public void testRebuildsAndTruncatesUnderWrites() throws Throwable
    {
        createIndexedRows();
        ExecutorService threads = Executors.newCachedThreadPool();
        AtomicBoolean stop = new AtomicBoolean();
        try
        {
            for (int round = 0; round < 6; round++)
            {
                giveGaps();
                insert(ROWS + round, ROWS + round + 1);
                execute("DELETE FROM %s WHERE k = ?", round);
                assertThat(index.lifecycle().shards().queues().failure()).isNotNull();
                stop.set(false);
                AtomicInteger next = new AtomicInteger();
                List<Future<?>> writers = new ArrayList<>();
                for (int writer = 0; writer < 4; writer++)
                    writers.add(threads.submit(() -> {
                        while (!stop.get())
                            write(next.incrementAndGet() % 3000);
                    }));
                Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> next.get() > 100);
                if (round % 3 == 0)
                {
                    index.lifecycle().rebuild().get(1, TimeUnit.MINUTES);
                }
                else if (round % 3 == 1)
                {
                    index.lifecycle().getTruncateTask(0).call();
                }
                else
                {
                    Future<Future<?>> other = threads.submit(() -> index.lifecycle().rebuild());
                    index.lifecycle().rebuild().get(1, TimeUnit.MINUTES);
                    other.get(1, TimeUnit.MINUTES).get(1, TimeUnit.MINUTES);
                }
                stop.set(true);
                for (Future<?> writer : writers)
                    writer.get(1, TimeUnit.MINUTES);
                assertServes(execute("SELECT k FROM %s").size());
                awaitApplied(index.lifecycle().shards());
            }
        }
        finally
        {
            stop.set(true);
            threads.shutdown();
        }
    }

    private static void awaitApplied(LiveShards shards)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> shards.queues().queues().stream().allMatch(queue -> queue.pending() == 0));
    }

    private void write(int number)
    {
        try
        {
            int key = 100000 + number;
            if (number % 3 == 0)
                execute("DELETE FROM %s WHERE k = ?", key);
            else
                insert(key, key + 1);
        }
        catch (Throwable t)
        {
            throw new AssertionError(t);
        }
    }

    /** Gives every shard a gap for the memtable. */
    private void giveGaps()
    {
        TableQueues queues = index.lifecycle().shards().queues();
        long epoch = queues.epochOf(getCurrentColumnFamilyStore().getTracker().getView().getCurrentMemtable());
        for (ShardQueue queue : queues.queues())
            queue.gap(epoch);
    }

    /** Gives every shard a gap for the memtable, which drops one new row and one deletion: as many rows as before. */
    private void missWrites(int round) throws Throwable
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        TableQueues queues = index.lifecycle().shards().queues();
        giveGaps();
        insert(ROWS + round, ROWS + round + 1);
        execute("DELETE FROM %s WHERE k = ?", round);
        assertThat(queues.failure()).startsWith("2 writes of the table were dropped");
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> index.status().failure() != null);
        assertThat(table.indexManager.isIndexQueryable(index)).isFalse();
    }

    private void assertServes(long rows) throws IOException
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> getCurrentColumnFamilyStore().indexManager.isIndexQueryable(index)
                               && documents(index.lifecycle().shards()) == rows);
        assertThat(index.status().failure()).isNull();
        assertThat(index.lifecycle().shards().queues().failure()).isNull();
        assertThat(index.lifecycle().shards().unbuilt().notIndexed()).isEqualTo(TokenIntervals.NONE);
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
        Map<Path, Path> crashed;
        try (Fault write = FaultPoints.fail(WRITE_JOURNAL, () -> new IOException("Input/output error")).mayBeMissed();
             Fault sync = FaultPoints.fail(SYNC_JOURNAL, () -> new IOException("Input/output error")))
        {
            add(ROWS + 1, ROWS + 2);
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> index.status().failure() != null);
            action.run();
            crashed = copyFiles(shards);
        }
        index.lifecycle().closeShards(false);
        restore(crashed);
    }

    private static Map<Path, Path> copyFiles(LiveShards shards) throws IOException
    {
        Map<Path, Path> copies = new HashMap<>();
        for (Path directory : shards.indexDirectories())
        {
            Path copy = Files.createTempDirectory("crash");
            copy(directory, copy);
            copies.put(directory, copy);
        }
        return copies;
    }

    private static void restore(Map<Path, Path> crashed) throws IOException
    {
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
