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
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.Stream;
import javax.annotation.Nullable;

import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.NumericUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.awaitility.Awaitility;

import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.document.DocumentBuilder;
import org.apache.cassandra.index.json.document.Fields;
import org.apache.cassandra.index.json.document.QueryBuilder;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.EngineProbe;
import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.PinnedCommit;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.engine.SearchCursor;
import org.apache.cassandra.index.json.engine.SearchRequest;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.StoredDocument;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.model.IndexedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.PathTree;
import org.apache.cassandra.index.json.model.TypedValueEncoder;
import org.apache.cassandra.index.json.query.FilterLimits;
import org.apache.cassandra.index.json.query.IdConditions;
import org.apache.cassandra.index.json.query.IdType;
import org.apache.cassandra.index.json.query.QueryExpression;
import org.apache.cassandra.index.json.query.QueryExpressionParser;
import org.apache.cassandra.index.json.query.TextIndexes;
import org.apache.cassandra.index.json.shard.DirectoryViews;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.shard.NodeShards;
import org.apache.cassandra.index.json.shard.ShardCommitData;
import org.apache.cassandra.index.json.shard.ShardSlices;
import org.apache.cassandra.index.json.shard.TableEngineSettings;
import org.apache.cassandra.index.json.write.IndexerPool;
import org.apache.cassandra.index.json.write.QueueSpace;
import org.apache.cassandra.index.json.write.RefreshScheduler;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.index.json.write.TableQueues;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.PathUtils;
import org.apache.cassandra.metrics.CassandraMetricsRegistry;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The shards that the document index of a table opens on the node: the writes through CQL reach them, a refresh makes
 * them visible to their readers, and the drop of the index or of the table closes them and deletes their files.
 * <p>
 * The timer of the refreshes ticks once an hour here: the test makes the ticks.
 */
public class LiveShardsTest extends CQLTester
{
    private static final long INTERVAL_MS = TimeUnit.HOURS.toMillis(1);
    private static final String CREATE = "CREATE CUSTOM INDEX %s ON %%s (doc) USING 'JsonIndex'";

    private StorageCompatibilityMode mode;
    private boolean allowCreate;

    @BeforeClass
    public static void slowTimer()
    {
        settings().refresh_interval_ms = (int) INTERVAL_MS;
        settings().refresh_max_interval_ms = (int) INTERVAL_MS;
    }

    @Before
    public void allowCreate()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = settings().allow_create;
        settings().allow_create = true;
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        settings().allow_create = allowCreate;
    }

    private static JsonIndexOptions settings()
    {
        return DatabaseDescriptor.getRawConfig().json_index;
    }

    /** Creates the document index of the current table and waits until its shards are open. */
    private JsonIndex createJsonIndex(String name) throws Exception
    {
        createIndexAsync(String.format(CREATE, name));
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(name);
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        return index;
    }

    private static LiveShards live(JsonIndex index)
    {
        LiveShards shards = index.lifecycle().shards();
        assertThat(shards).isNotNull();
        return shards;
    }

    /** Waits until the indexer threads have applied what the shards of the index have queued. */
    private static void awaitApplied(JsonIndex index) throws InterruptedException
    {
        for (ShardQueue queue : live(index).queues().queues())
            assertThat(queue.barrier().await(1, TimeUnit.MINUTES)).isTrue();
    }

    /** The time of the last tick that the test made. */
    private static long lastTick;

    /**
     * A tick of the timer of the node at least one interval after the last one and after now: every open shard is due.
     */
    private static void refresh() throws Exception
    {
        long interval = TimeUnit.MILLISECONDS.toNanos(INTERVAL_MS);
        lastTick = Math.max(nanoTime(), lastTick) + interval;
        RefreshScheduler.node().tick(lastTick).get(1, TimeUnit.MINUTES);
    }

    /** @return the documents of the index that are not tombstones, in all its shards, by a scan of each */
    private static long count(JsonIndex index) throws Exception
    {
        long count = 0;
        for (IndexShard shard : live(index).shards())
        {
            SearchRequest request = SearchRequest.builder(QueryDescription.everyDocument(), TokenIntervals.ALL,
                                                          Integer.MAX_VALUE).build();
            try (ShardReader reader = shard.engine().acquireReader(); SearchCursor cursor = reader.search(request))
            {
                while (cursor.next())
                    count++;
                assertThat(cursor.isExhausted()).isTrue();
            }
        }
        return count;
    }

    /** @return the version that the document of the key keeps */
    private static Bytes version(JsonIndex index, int key) throws IOException
    {
        for (IndexShard shard : live(index).shards())
        {
            try (ShardReader reader = shard.engine().acquireReader())
            {
                StoredDocument document = reader.lookup(documentKey(key));
                if (document != null)
                    return document.bytesValue(Fields.VERSION);
            }
        }
        throw new AssertionError("No document of " + key);
    }

    private static DocumentKey documentKey(int key)
    {
        return DocumentBuilder.key(Int32Type.instance.decompose(key), token(key).getLongValue());
    }

    /** @return whether the shards hold a document of the key, and whether it is a tombstone */
    private static String stored(JsonIndex index, int key) throws IOException
    {
        String found = "none";
        for (IndexShard shard : live(index).shards())
        {
            try (ShardReader reader = shard.engine().acquireReader())
            {
                StoredDocument document = reader.lookup(documentKey(key));
                if (document != null)
                {
                    // in one shard, the one of its token
                    assertThat(found).isEqualTo("none");
                    assertThat(shard.lastCommit().slice().contains(token(key))).isTrue();
                    found = document.isTombstone() ? "tombstone" : "document";
                }
            }
        }
        return found;
    }

    private static Token token(int key)
    {
        return DatabaseDescriptor.getPartitioner().getToken(Int32Type.instance.decompose(key));
    }

    /** @return the directory of the JSON indexes of the current table in each data directory */
    private List<Path> jsonIndexDirectories()
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        List<Path> directories = new ArrayList<>();
        for (Directories.DataDirectory data : Directories.dataDirectories.getDataDirectoriesFor(table.metadata()))
        {
            Path tableDirectory = table.getDirectories().getLocationForDisk(data).toPath();
            directories.add(tableDirectory.resolve(IndexLifecycle.DIRECTORY));
        }
        return directories;
    }

    private static Index.Status gossiped(String index)
    {
        return IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(), KEYSPACE, index);
    }

    /** Checks that the index is built and queryable, as it says, as the index manager says and as it gossips. */
    private void assertQueryable(JsonIndex index)
    {
        String name = index.getIndexMetadata().name;
        assertThat(index.status().failure()).isNull();
        assertThat(gossiped(name)).isEqualTo(Index.Status.BUILD_SUCCEEDED);
        assertThat(index.isQueryable(Index.Status.BUILD_SUCCEEDED)).isTrue();
        assertThat(getCurrentColumnFamilyStore().indexManager.isIndexQueryable(index)).isTrue();
    }

    /** Waits until the index is built, and checks that it is queryable. */
    private void awaitQueryable(JsonIndex index)
    {
        String name = index.getIndexMetadata().name;
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> gossiped(name) == Index.Status.BUILD_SUCCEEDED);
        assertQueryable(index);
    }

    /** Checks that the index is building, or failed with this reason, and not queryable on this node. */
    private void assertNotQueryable(JsonIndex index, @Nullable String failure)
    {
        String name = index.getIndexMetadata().name;
        assertThat(index.status().failure()).isEqualTo(failure);
        assertThat(gossiped(name)).isEqualTo(failure == null ? Index.Status.FULL_REBUILD_STARTED
                                                             : Index.Status.BUILD_FAILED);
        assertThat(index.isQueryable(gossiped(name))).isFalse();
        assertThat(getCurrentColumnFamilyStore().indexManager.isIndexQueryable(index)).isFalse();
    }

    /**
     * The statuses of the other replicas are judged by the local index as they are: a remote built status can be
     * queried while the local index is building, and a remote building status cannot while the local one is built. An
     * unknown one can: the replica answers for itself.
     */
    @Test
    public void testStatusesOfOtherReplicasAreJudgedAsTheyAre() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 0, "{\"a\":0}");
        JsonIndex building;
        // a write that does not end holds the check of the rows, and so the build
        try (OpOrder.Group ignored = Keyspace.writeOrder.start())
        {
            createIndexAsync(String.format(CREATE, "building"));
            building = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("building");
            assertNotQueryable(building, null);
            assertThat(building.isQueryable(Index.Status.BUILD_SUCCEEDED)).isTrue();
            assertThat(building.isQueryable(Index.Status.UNKNOWN)).isTrue();
        }
        awaitQueryable(building);

        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex built = createJsonIndex("built");
        assertQueryable(built);
        assertThat(built.isQueryable(Index.Status.FULL_REBUILD_STARTED)).isFalse();
        assertThat(built.isQueryable(Index.Status.BUILD_FAILED)).isFalse();
        assertThat(built.isQueryable(Index.Status.UNKNOWN)).isTrue();
    }

    /**
     * An index whose shards are open and that loses the document role to an index created at once with a lower id closes
     * them and queues nothing: when the winner is dropped, it is built from the table.
     */
    @Test
    public void testIndexThatLosesTheDocumentRole() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        // the id of an index is made from its name
        UUID a = UUID.nameUUIDFromBytes("doc_a".getBytes());
        String low = a.compareTo(UUID.nameUUIDFromBytes("doc_b".getBytes())) < 0 ? "doc_a" : "doc_b";
        String high = low.equals("doc_a") ? "doc_b" : "doc_a";
        injectIndex(high);
        JsonIndex first = awaitInitialized(high);
        assertQueryable(first);

        injectIndex(low);
        awaitInitialized(low);
        assertThat(first.lifecycle().view().handlesDocuments()).isFalse();
        assertThat(first.lifecycle().shards()).isNull();
        assertThat(first.isQueryable(Index.Status.BUILD_SUCCEEDED)).isFalse();
        assertThat(first.isQueryable(Index.Status.UNKNOWN)).isFalse();
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");

        dropIndex("DROP INDEX %s." + low);
        assertThat(first.lifecycle().view().handlesDocuments()).isTrue();
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> gossiped(high) == Index.Status.BUILD_SUCCEEDED);
        assertQueryable(first);
        refresh();
        assertThat(count(first)).isEqualTo(1);
    }

    @Test
    public void testIndexOfAnEmptyTableIsQueryable() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index = createJsonIndex("docs");
        assertQueryable(index);

        // the writes from then on keep it so, and the changes of the schema of the table too
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
        getCurrentColumnFamilyStore().forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        alterTable("ALTER TABLE %s WITH comment = 'documents'");
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 2, "{\"a\":2}");
        assertQueryable(index);
        awaitApplied(index);
        refresh();
        assertThat(count(index)).isEqualTo(2);
    }

    @Test
    public void testIndexOfATableWithAnSSTableIsBuilt() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 0, "{\"a\":0}");
        getCurrentColumnFamilyStore().forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(1);
        JsonIndex index = createJsonIndex("docs");
        awaitQueryable(index);
        // without a refresh by the timer
        assertThat(stored(index, 0)).isEqualTo("document");
        alterTable("ALTER TABLE %s WITH comment = 'documents'");
        assertQueryable(index);
    }

    /**
     * Writes that come at any time after the statement that creates the index, before its shards open, while they do or
     * right after, never leave it building, and it holds their rows.
     */
    @Test
    public void testWritesRightAfterTheCreation() throws Throwable
    {
        for (int round = 0; round < 50; round++)
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
            createIndexAsync(String.format(CREATE, "docs_" + round));
            long created = nanoTime();
            JsonIndex index =
                (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName("docs_" + round);
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 0, "{\"a\":0}");
            // the second write comes later in each round, up to 60 ms after the statement
            LockSupport.parkNanos(created + TimeUnit.MICROSECONDS.toNanos(1200L * (round + 1)) - nanoTime());
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
            awaitQueryable(index);
            awaitApplied(index);
            refresh();
            assertThat(stored(index, 0)).as("round %s", round).isEqualTo("document");
            assertThat(stored(index, 1)).as("round %s", round).isEqualTo("document");
            dropTable("DROP TABLE %s");
        }
    }

    /**
     * The build of a table reads each key once from all its sstables, and the rows of its memtable: updates, deletions
     * of cells and rows and expired cells end as in the base table, also beside live writes of the same keys.
     */
    @Test
    public void testBuildBesideLiveWrites() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text, other int)");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        table.disableAutoCompaction();
        int keys = 2000;
        String insert = "INSERT INTO %s (k, doc) VALUES (?, ?) USING TIMESTAMP ?";
        for (int key = 0; key < keys; key++)
            execute(insert, key, "{\"v\":0}", 10L);
        table.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        for (int key = 0; key < keys; key += 5)
            execute("DELETE FROM %s USING TIMESTAMP 20 WHERE k = ?", key);
        for (int key = 1; key < keys; key += 5)
            execute(insert, key, "{\"v\":1}", 20L);
        table.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        for (int key = 2; key < keys; key += 5)
            execute("DELETE doc FROM %s USING TIMESTAMP 20 WHERE k = ?", key);
        // a row without a document
        execute("INSERT INTO %s (k, other) VALUES (?, 1)", keys);
        assertThat(table.getLiveSSTables()).hasSize(2);

        JsonIndex index = createJsonIndex("docs");
        for (int key = 0; key < keys; key += 3)
            execute(insert, key, "{\"v\":2}", key % 2 == 0 ? 30L : 5L);
        awaitQueryable(index);
        awaitApplied(index);
        refresh();

        long documents = 0;
        for (UntypedResultSet.Row row : execute("SELECT k, doc, writetime(doc) AS t FROM %s"))
        {
            int key = row.getInt("k");
            if (!row.has("doc"))
            {
                assertThat(stored(index, key)).as("key %s", key).isEqualTo(key == keys ? "none" : "tombstone");
                continue;
            }
            documents++;
            DocumentVersion expected = DocumentVersion.of(row.getLong("t"), Long.MAX_VALUE, 0, Long.MAX_VALUE,
                                                          row.getBytes("doc"));
            assertThat(version(index, key)).as("key %s", key).isEqualTo(Bytes.wrap(expected.encode()));
        }
        assertThat(documents).isGreaterThan(keys / 2);
        assertThat(count(index)).isEqualTo(documents);
        assertThat(QueueSpace.builds().used()).isZero();
    }

    /**
     * An sstable that the table gets by an import holds rows that the shards miss: they are built, and the versions
     * that the shards hold already win or lose as in the base table.
     */
    @Test
    public void testImportedSSTableIsBuilt() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        String source = currentTable();
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 0, "{\"a\":0}");
        execute("INSERT INTO %s (k, doc) VALUES (?, ?) USING TIMESTAMP 10", 1, "{\"a\":0}");
        execute("DELETE FROM %s USING TIMESTAMP 30 WHERE k = ?", 2);
        ColumnFamilyStore sourceTable = getCurrentColumnFamilyStore();
        sourceTable.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);

        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index = createJsonIndex("docs");
        assertQueryable(index);
        execute("INSERT INTO %s (k, doc) VALUES (?, ?) USING TIMESTAMP 20", 1, "{\"a\":1}");
        execute("INSERT INTO %s (k, doc) VALUES (?, ?) USING TIMESTAMP 20", 2, "{\"a\":1}");
        awaitApplied(index);
        refresh();
        Bytes live = version(index, 1);

        assertThat(source).isNotEqualTo(currentTable());
        importSSTables(copySSTables(sourceTable));
        assertThat(execute("SELECT k FROM %s").size()).isEqualTo(2);
        assertQueryable(index);
        awaitNothingReported(index);
        assertThat(count(index)).isEqualTo(2);
        assertThat(stored(index, 0)).isEqualTo("document");
        assertThat(version(index, 1)).isEqualTo(live);
        assertThat(stored(index, 2)).isEqualTo("tombstone");
    }

    /**
     * An import brings back rows whose deletion the table has purged: the index, which still holds the deletion, has
     * them too.
     */
    @Test
    public void testImportOfRowsWhoseDeletionIsPurged() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text) WITH gc_grace_seconds = 0");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        table.disableAutoCompaction();
        JsonIndex index = createJsonIndex("docs");
        assertQueryable(index);
        for (int key = 0; key < 10; key++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, "{\"a\":1}");
        table.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        Path copy = copySSTables(table);
        for (int key = 0; key < 5; key++)
            execute("DELETE FROM %s WHERE k = ?", key);
        long deleted = FBUtilities.nowInSeconds();
        table.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> FBUtilities.nowInSeconds() > deleted);
        // the history of the compactions has the columns of the mode that the node started with
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        table.forceMajorCompaction();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        assertThat(execute("SELECT k FROM %s").size()).isEqualTo(5);
        refresh();
        assertThat(stored(index, 0)).isEqualTo("tombstone");

        importSSTables(copy);
        assertThat(execute("SELECT k FROM %s").size()).isEqualTo(10);
        assertQueryable(index);
        awaitNothingReported(index);
        for (int key = 0; key < 10; key++)
            assertThat(stored(index, key)).as("key %s", key).isEqualTo("document");
    }

    private static void awaitNothingReported(JsonIndex index)
    {
        LiveShards shards = index.lifecycle().shards();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> shards.unindexedRanges() == 0
                                                                   && shards.incompleteRanges() == 0);
    }

    /** @return the directory of a copy of the sstables of the table, to import in the current table */
    private Path copySSTables(ColumnFamilyStore table) throws IOException
    {
        // the importer takes the keyspace and the table from the two last directories of the path
        Path temp = Files.createTempDirectory("json-index-import");
        PathUtils.deleteRecursiveOnExit(temp);
        Path copy = Files.createDirectories(temp.resolve(KEYSPACE).resolve(currentTable()));
        for (SSTableReader sstable : table.getLiveSSTables())
        {
            for (Component component : sstable.components())
            {
                Path file = sstable.descriptor.fileFor(component).toPath();
                Files.copy(file, copy.resolve(file.getFileName()));
            }
        }
        return copy;
    }

    private void importSSTables(Path directory)
    {
        assertThat(getCurrentColumnFamilyStore().importNewSSTables(Set.of(directory.toString()), false, false, false,
                                                                   false, false, false, false)).isEmpty();
    }

    /** A shard that fails makes the index failed, with the reason, before a refresh shows what it misses. */
    @Test
    public void testFailedShardFailsTheIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index = createJsonIndex("docs");
        assertQueryable(index);
        ShardQueue queue = live(index).queues().queues().get(0);
        queue.fail(new IllegalStateException("broken"));
        refresh();
        String failure = "The shard " + queue + " failed and takes no entry any more: " +
                         "java.lang.IllegalStateException: broken";
        assertNotQueryable(index, failure);
        // a change of the schema keeps the failure
        alterTable("ALTER TABLE %s WITH comment = 'documents'");
        assertNotQueryable(index, failure);
    }

    /**
     * Of two document indexes created at once, the one with the higher id loses and opens nothing; when the winner
     * is dropped, the loser becomes the document index: it opens its shards and builds the rows of the table.
     */
    @Test
    public void testIndexThatBecomesTheDocumentIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        IndexMetadata first = injectIndex("doc_a");
        IndexMetadata second = injectIndex("doc_b");
        IndexMetadata winner = first.id.compareTo(second.id) < 0 ? first : second;
        IndexMetadata loser = winner == first ? second : first;
        JsonIndex winning = awaitInitialized(winner.name);
        JsonIndex losing = awaitInitialized(loser.name);
        assertThat(winning.lifecycle().shards()).isNotNull();
        assertThat(losing.lifecycle().shards()).isNull();
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 2, "{\"a\":1}");
        flush();
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 3, "{\"a\":1}");
        execute("DELETE FROM %s WHERE k = ?", 2);

        dropIndex("DROP INDEX %s." + winner.name);
        assertThat(losing.lifecycle().view().handlesDocuments()).isTrue();
        awaitInitialized(loser.name);
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> gossiped(loser.name) == Index.Status.BUILD_SUCCEEDED);
        assertQueryable(losing);
        awaitApplied(losing);
        refresh();
        assertThat(count(losing)).isEqualTo(2);
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 4, "{\"a\":1}");
        awaitApplied(losing);
        refresh();
        assertThat(count(losing)).isEqualTo(3);
        assertThat(CassandraMetricsRegistry.Metrics.getNames())
        .anyMatch(name -> name.contains("RowsReadByBuilds") && name.contains(currentTable()));

        // another reload opens nothing more
        LiveShards shards = live(losing);
        alterTable("ALTER TABLE %s WITH comment = 'documents'");
        losing.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        assertThat(losing.lifecycle().shards()).isSameAs(shards);
        assertQueryable(losing);
    }

    /** The index is dropped too, before or after its opening: either way nothing stays open. */
    @Test
    public void testDropOfAnIndexThatBecomesTheDocumentIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        awaitNoOpenShard();
        IndexMetadata first = injectIndex("doc_a");
        IndexMetadata second = injectIndex("doc_b");
        IndexMetadata winner = first.id.compareTo(second.id) < 0 ? first : second;
        IndexMetadata loser = winner == first ? second : first;
        JsonIndex winning = awaitInitialized(winner.name);
        JsonIndex losing = awaitInitialized(loser.name);
        dropIndex("DROP INDEX %s." + winner.name);
        dropIndex("DROP INDEX %s." + loser.name);
        losing.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        winning.lifecycle().closing().get(1, TimeUnit.MINUTES);
        losing.lifecycle().closing().get(1, TimeUnit.MINUTES);
        assertThat(losing.lifecycle().shards()).isNull();
        assertThat(NodeShards.node().openShards()).isZero();
    }

    private JsonIndex awaitInitialized(String name) throws Exception
    {
        JsonIndex index = (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(name);
        index.lifecycle().initialization().get(1, TimeUnit.MINUTES);
        return index;
    }

    /** Adds a document index to the table in the schema without validating it, as a schema from another node. */
    private IndexMetadata injectIndex(String name)
    {
        Map<String, String> options = new HashMap<>();
        options.put("class_name", "JsonIndex");
        TableMetadata table = currentTableMetadata();
        Map<String, String> completed = IndexOptions.complete(options, TableIndexes.of(table).documentLimits(),
                                                              Integer.MAX_VALUE);
        completed.put("target", "doc");
        IndexMetadata index = IndexMetadata.fromSchemaMetadata(name, IndexMetadata.Kind.CUSTOM, completed);
        TableMetadata updated = table.unbuild().indexes(table.indexes.with(index)).build();
        Schema.instance.transform(schema -> {
            KeyspaceMetadata keyspace = schema.getNullable(updated.keyspace);
            return schema.withAddedOrUpdated(keyspace.withSwapped(keyspace.tables.withSwapped(updated)));
        }, false);
        return index;
    }

    private static void assertNoReaderIsOpen(LiveShards closed)
    {
        for (DirectoryViews directory : closed.views())
            assertThat(directory.acquire()).isNull();
        for (IndexShard shard : closed.shards())
        {
            assertThatThrownBy(() -> shard.engine().acquireReader()).isInstanceOf(IllegalStateException.class);
            assertThat(EngineProbe.openViews(shard.engineBehindTheQueue())).isZero();
        }
    }

    /** The unload of the table closes the shards and stops their refreshes, and keeps their files. */
    @Test
    public void testUnloadKeepsTheFiles() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        awaitNoOpenShard();
        JsonIndex index = createJsonIndex("docs");
        LiveShards shards = live(index);
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
        awaitApplied(index);
        Path directory = shards.indexDirectories().get(0);

        index.getUnloadTask().call();
        assertThat(index.lifecycle().shards()).isNull();
        assertThat(index.writes().queues()).isNull();
        assertThat(RefreshScheduler.node().tables()).doesNotContain(currentTableMetadata().toString());
        assertThat(NodeShards.node().openShards()).isZero();
        assertThat(QueueSpace.writes().used()).isZero();
        assertNoReaderIsOpen(shards);
        assertThat(directory).isDirectory();
        assertThat(Files.list(directory.resolve(Long.toString(IndexJournal.FIRST_GENERATION))).count())
        .isEqualTo(shards.shards().size());
    }

    /**
     * A change of {@code filter_read_space} reaches the next count of an open shard, and a count whose filter does
     * not fit in it is counted as a read in reduced mode.
     */
    @Test
    public void testFilterReadSpaceReachesOpenShards() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index = createJsonIndex("docs");
        for (int key = 0; key < 100; key++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, "{\"a\":" + key + ",\"b\":\"v" + key + "\"}");
        awaitApplied(index);
        refresh();
        String filter = "{\"$or\":[{\"a\":{\"$lt\":10}},{\"b\":{\"$in\":[\"v50\",\"v60\"]}}]}";
        TableEngineSettings engines = live(index).settings();
        assertThat(count(index, filter)).isEqualTo(12);
        assertThat(engines.readsInReducedMode()).isZero();

        DataStorageSpec.LongBytesBound readSpace = settings().filter_read_space;
        try
        {
            settings().filter_read_space = new DataStorageSpec.LongBytesBound("1B");
            assertThat(engines.maxReadBytes()).isEqualTo(1);
            assertThat(count(index, filter)).isEqualTo(12);
            assertThat(engines.readsInReducedMode()).isPositive();
        }
        finally
        {
            settings().filter_read_space = readSpace;
        }
        long reduced = engines.readsInReducedMode();
        assertThat(count(index, filter)).isEqualTo(12);
        assertThat(engines.readsInReducedMode()).isEqualTo(reduced);
    }

    /** @return the documents of the index that match the filter, in all its shards */
    private static long count(JsonIndex index, String filter) throws Exception
    {
        return count(index, live(index), filter);
    }

    /** @return the documents of the shards of the index that match the filter, as of their last refresh */
    static long count(JsonIndex index, LiveShards shards, String filter) throws Exception
    {
        int maxNumberLength = index.lifecycle().view().limits().maxNumberLength;
        ByteBuffer text = ByteBufferUtil.bytes("{\"filter\":" + filter + '}');
        QueryExpression expression = QueryExpressionParser.parseStatement(text, maxNumberLength, PathTree.EMPTY,
                                                                          IndexedPaths.EVERYTHING, TextIndexes.NONE,
                                                                          FilterLimits.builder().build());
        IdConditions ids = new IdConditions(expression, new IdType(Int32Type.instance, maxNumberLength));
        QueryBuilder.PreparedQuery prepared = new QueryBuilder(shards.documentSettings()).prepare(expression.filter(),
                                                                                                 ids);
        long count = 0;
        for (IndexShard shard : shards.shards())
        {
            QueryDescription query = prepared.bind(shard.dedicatedPaths());
            try (ShardReader reader = shard.engine().acquireReader())
            {
                count += reader.count(query, TokenIntervals.ALL, () -> false);
            }
        }
        return count;
    }

    @Test
    public void testWritesAreVisibleAfterARefresh() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index = createJsonIndex("docs");
        LiveShards shards = live(index);
        String nonce = index.lifecycle().view().nonce();

        int expected = ShardSlices.initialCountPerDirectory(IndexerPool.node().threads(), 1);
        assertThat(shards.shards()).hasSize(expected);
        List<Path> indexDirectories = shards.indexDirectories();
        assertThat(indexDirectories).containsExactly(jsonIndexDirectories().get(0).resolve(nonce));
        for (IndexShard shard : shards.shards())
        {
            assertThat(shard.lastCommit().nonce()).isEqualTo(nonce);
            Path generation = indexDirectories.get(0).resolve(Long.toString(IndexJournal.FIRST_GENERATION));
            assertThat(generation.resolve(Long.toString(shard.lastCommit().shard()))).isDirectory();
        }
        assertThat(RefreshScheduler.node().tables()).contains(currentTableMetadata().toString());
        assertThat(shards.settings().maxBufferedBytes())
        .isEqualTo(settings().indexing_buffer_space.toBytes() / NodeShards.node().openShards());

        execute("INSERT INTO %s (k, doc) VALUES (?, ?) USING TIMESTAMP 10", 1, "{\"a\":1}");
        awaitApplied(index);
        // applied, not visible before a refresh
        assertThat(count(index)).isZero();
        assertThat(stored(index, 1)).isEqualTo("none");
        refresh();
        assertThat(count(index)).isEqualTo(1);
        assertThat(stored(index, 1)).isEqualTo("document");
        Bytes inserted = version(index, 1);

        execute("UPDATE %s USING TIMESTAMP 20 SET doc = ? WHERE k = ?", "{\"a\":2}", 1);
        awaitApplied(index);
        assertThat(version(index, 1)).isEqualTo(inserted);
        refresh();
        assertThat(count(index)).isEqualTo(1);
        assertThat(stored(index, 1)).isEqualTo("document");
        Bytes updated = version(index, 1);
        assertThat(updated).isNotEqualTo(inserted);

        execute("DELETE FROM %s USING TIMESTAMP 30 WHERE k = ?", 1);
        awaitApplied(index);
        refresh();
        assertThat(count(index)).isZero();
        assertThat(stored(index, 1)).isEqualTo("tombstone");
        assertThat(version(index, 1)).isNotEqualTo(updated);
        assertQueryable(index);
    }

    /**
     * The sort paths of a statement are declared paths of every shard, and each document has their sort keys, that of a
     * missing value included, and the values of the aggregations.
     */
    @Test
    public void testFieldsOfTheSortPaths() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync(String.format(CREATE, "docs") + " WITH OPTIONS = {'sort_paths': 'n, a&.b.c, s&,t', " +
                         "'sort_key_bytes': '16', 'max_paths': '0'}");
        JsonIndex index = awaitInitialized("docs");
        assertThat(live(index).shards()).allSatisfy(shard -> {
            for (String path : List.of("n", "a&.b.c", "s,t"))
                assertThat(shard.dedicatedPaths().find(path).isDeclared()).as(path).isTrue();
        });

        execute("INSERT INTO %s (k, doc) VALUES (1, '{\"n\":5,\"a.b\":{\"c\":\"0123456789abcdefg\"}," +
                "\"s,t\":[1,\"x\",{\"$date\":7}],\"other\":1}')");
        execute("INSERT INTO %s (k, doc) VALUES (2, '{\"n\":null,\"other\":1}')");
        execute("INSERT INTO %s (k, doc) VALUES (3, '{}')");
        awaitApplied(index);
        flush();

        String nonce = index.lifecycle().view().nonce();
        String missing = "10";
        String isNull = "18";
        NumberValue five = NumberValue.parse("5", 100);
        String typedFive = hex(new TypedValueEncoder(1024).typedValue(five));

        Map<String, List<String>> all = new TreeMap<>();
        // the undeclared path has no field of its own: max_paths leaves it no room
        all.put("d:n", List.of("5.0"));
        all.put("o:" + nonce + ":n", List.of(hex(Encodings.sortKey(five, 16))));
        all.put("an:" + nonce + ":n", List.of("5.0"));
        all.put("as:" + nonce + ":n", List.of(typedFive));
        all.put("o:" + nonce + ":a&.b.c", List.of(hex(Encodings.stringSortKey("0123456789abcdefg", 16))));
        all.put("o:" + nonce + ":s,t", List.of(hex(Encodings.containerSortKey(JsonValue.Kind.ARRAY))));
        all.put("an:" + nonce + ":s,t", List.of("1.0"));
        all.put("at:" + nonce + ":s,t", List.of("7"));
        Map<String, List<String>> values = committedValues(index, 1);
        // the typed values of the strings and of the array: their encoding has tests of its own
        assertThat(values.remove("as:" + nonce + ":a&.b.c")).hasSize(1);
        assertThat(values.remove("as:" + nonce + ":s,t")).hasSize(3);
        assertThat(values).isEqualTo(all);

        assertThat(committedValues(index, 2)).isEqualTo(sortKeys(nonce, isNull, missing, missing));
        assertThat(committedValues(index, 3)).isEqualTo(sortKeys(nonce, missing, missing, missing));
    }

    private static Map<String, List<String>> sortKeys(String nonce, String n, String abc, String st)
    {
        return Map.of("o:" + nonce + ":n", List.of(n),
                      "o:" + nonce + ":a&.b.c", List.of(abc),
                      "o:" + nonce + ":s,t", List.of(st));
    }

    /**
     * @return the values per document of the fields of the sort paths and of the numbers of the dedicated paths, by
     * field, that the last commit has for the key
     */
    private static Map<String, List<String>> committedValues(JsonIndex index, int key) throws IOException
    {
        Map<String, List<String>> values = new TreeMap<>();
        for (IndexShard shard : live(index).shards())
        {
            try (PinnedCommit commit = shard.engine().pinLastCommit();
                 Directory directory = FSDirectory.open(commit.files().iterator().next().getParent());
                 DirectoryReader reader = DirectoryReader.open(directory))
            {
                for (LeafReaderContext segment : reader.leaves())
                {
                    int document = document(segment.reader(), documentKey(key));
                    if (document != DocIdSetIterator.NO_MORE_DOCS)
                        addValues(segment.reader(), document, values);
                }
            }
        }
        return values;
    }

    private static int document(LeafReader reader, DocumentKey key) throws IOException
    {
        BinaryDocValues keys = reader.getBinaryDocValues(FieldDescription.KEY.name());
        int document = keys.nextDoc();
        while (document != DocIdSetIterator.NO_MORE_DOCS && !hex(keys.binaryValue()).equals(hex(key.key().array())))
            document = keys.nextDoc();
        return document;
    }

    private static void addValues(LeafReader reader, int document, Map<String, List<String>> values) throws IOException
    {
        for (FieldInfo field : reader.getFieldInfos())
        {
            String tag = field.name.substring(0, field.name.indexOf(':') + 1);
            // _id has fields of its own, whatever the options
            if (!Set.of("o:", "an:", "at:", "as:", "d:").contains(tag) || field.name.endsWith(":_id"))
                continue;
            List<String> found = new ArrayList<>();
            if (tag.equals("o:"))
            {
                SortedDocValues keys = reader.getSortedDocValues(field.name);
                if (keys.advanceExact(document))
                    found.add(hex(keys.lookupOrd(keys.ordValue())));
            }
            else if (tag.equals("as:"))
            {
                SortedSetDocValues scalars = reader.getSortedSetDocValues(field.name);
                if (scalars.advanceExact(document))
                {
                    for (int i = 0; i < scalars.docValueCount(); i++)
                        found.add(hex(scalars.lookupOrd(scalars.nextOrd())));
                }
            }
            else
            {
                SortedNumericDocValues numbers = reader.getSortedNumericDocValues(field.name);
                if (numbers.advanceExact(document))
                {
                    for (int i = 0; i < numbers.docValueCount(); i++)
                    {
                        long value = numbers.nextValue();
                        found.add(tag.equals("at:") ? String.valueOf(value)
                                                    : String.valueOf(NumericUtils.sortableLongToDouble(value)));
                    }
                }
            }
            if (!found.isEmpty())
                values.put(field.name, found);
        }
    }

    private static String hex(byte[] bytes)
    {
        return Hex.bytesToHex(bytes);
    }

    private static String hex(BytesRef bytes)
    {
        return Hex.bytesToHex(bytes.bytes, bytes.offset, bytes.length);
    }

    /**
     * The flush of the table commits each shard that applied writes since its last commit, waits for no shard beyond
     * its writes, and forgets the epoch once its memtable is discarded.
     */
    @Test
    public void testFlushCommitsTheShards() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index = createJsonIndex("docs");
        LiveShards shards = live(index);
        Memtable memtable = getCurrentColumnFamilyStore().getCurrentMemtable();
        for (int key = 0; key < 50; key++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, "{\"a\":" + key + '}');
        awaitApplied(index);
        assertThat(shards.queues().queues()).allSatisfy(queue -> assertThat(queue.committedChanges()).isZero());
        List<ShardCommitData> before = new ArrayList<>();
        for (IndexShard shard : shards.shards())
            before.add(shard.lastCommit());

        flush();
        for (int i = 0; i < shards.shards().size(); i++)
        {
            ShardQueue queue = shards.queues().queues().get(i);
            assertThat(queue.committedChanges()).isEqualTo(queue.appliedChanges());
            if (queue.appliedChanges() > 0)
                assertThat(queue.shard().lastCommit()).isNotSameAs(before.get(i));
            else
                assertThat(queue.shard().lastCommit()).isSameAs(before.get(i));
            assertThat(queue.hasGap(shards.queues().epochOf(memtable))).isFalse();
        }
        assertThat(shards.queues().queues()).anySatisfy(queue -> assertThat(queue.appliedChanges()).isPositive());
        assertThat(shards.flushes().gaps()).isZero();
        assertThat(shards.flushes().budgetOf(memtable)).isNull();
        assertThat(shards.queues().droppedEntries()).isZero();
    }

    /**
     * A flush of the table waits for the writes queued before it: it ends well before its time runs out, and the
     * last commit of the shards, not what a refresh shows, holds each document.
     */
    @Test
    public void testFlushWaitsForTheQueuedWrites() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index = createJsonIndex("docs");
        LiveShards shards = live(index);
        int keys = 50;
        for (int key = 0; key < keys; key++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, "{\"a\":" + key + '}');

        long start = nanoTime();
        getCurrentColumnFamilyStore().forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        long elapsed = nanoTime() - start;
        long flushWait = TimeUnit.MILLISECONDS.toNanos(settings().flush_wait_timeout.toMilliseconds());
        assertThat(elapsed).isLessThan(flushWait / 3);
        assertThat(shards.flushes().gaps()).isZero();
        for (int key = 0; key < keys; key++)
        {
            int found = 0;
            for (IndexShard shard : shards.shards())
            {
                try (PinnedCommit commit = shard.engine().pinLastCommit();
                     ShardReader reader = commit.openReader())
                {
                    if (reader.lookup(documentKey(key)) != null)
                        found++;
                }
            }
            assertThat(found).as("key %s", key).isEqualTo(1);
        }
    }

    @Test
    public void testTwoTables() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        String first = currentTable();
        JsonIndex firstIndex = createJsonIndex("first_docs");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex secondIndex = createJsonIndex("second_docs");

        execute("INSERT INTO " + KEYSPACE + '.' + first + " (k, doc) VALUES (?, ?)", 1, "{\"t\":1}");
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 2, "{\"t\":2}");
        awaitApplied(firstIndex);
        awaitApplied(secondIndex);
        refresh();
        assertThat(count(firstIndex)).isEqualTo(1);
        assertThat(stored(firstIndex, 1)).isEqualTo("document");
        assertThat(stored(firstIndex, 2)).isEqualTo("none");
        assertThat(count(secondIndex)).isEqualTo(1);
        assertThat(stored(secondIndex, 2)).isEqualTo("document");
        assertThat(stored(secondIndex, 1)).isEqualTo("none");

        // the drop of one table leaves the other indexed
        schemaChange("DROP TABLE " + KEYSPACE + '.' + first);
        assertThat(firstIndex.lifecycle().shards()).isNull();
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 3, "{\"t\":3}");
        awaitApplied(secondIndex);
        refresh();
        assertThat(count(secondIndex)).isEqualTo(2);
    }

    /**
     * A truncate empties the shards and commits them; the index, built before, is built after, as the table holds no
     * row, and the writes that follow are indexed.
     */
    @Test
    public void testTruncateEmptiesTheShards() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index = createJsonIndex("docs");
        assertQueryable(index);
        LiveShards shards = live(index);
        for (int key = 0; key < 100; key++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, "{\"a\":" + key + '}');
        awaitApplied(index);
        refresh();
        assertThat(count(index)).isEqualTo(100);
        Map<ShardQueue, Long> committed = new IdentityHashMap<>();
        for (ShardQueue queue : shards.queues().queues())
            committed.put(queue, queue.committedChanges());

        execute("TRUNCATE %s");
        assertThat(index.lifecycle().shards()).isSameAs(shards);
        // emptied and refreshed by the truncate
        assertThat(count(index)).isZero();
        for (ShardQueue queue : shards.queues().queues())
        {
            assertThat(queue.hasFailed()).isFalse();
            assertThat(queue.committedChanges()).isGreaterThan(committed.get(queue));
        }
        assertThat(shards.queues().droppedEntries()).isZero();
        assertQueryable(index);

        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
        awaitApplied(index);
        refresh();
        assertThat(count(index)).isEqualTo(1);
        assertThat(stored(index, 1)).isEqualTo("document");
    }

    /**
     * An index created on a table that holds rows is built once the table is truncated, whatever its build does.
     */
    @Test
    public void testIndexIsBuiltByATruncate() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
        JsonIndex index = createJsonIndex("docs");
        execute("TRUNCATE %s");
        assertQueryable(index);
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 2, "{\"a\":2}");
        awaitApplied(index);
        refresh();
        assertThat(count(index)).isEqualTo(1);
        assertThat(stored(index, 2)).isEqualTo("document");
    }

    /**
     * The index is reported as failed when a truncate that could not empty a shard returns, not at the next tick of
     * the refreshes.
     */
    @Test
    public void testTruncateOfAFailedShardIsReported() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index = createJsonIndex("docs");
        ShardQueue queue = live(index).queues().queues().get(0);
        queue.fail(new IOException("Input/output error"));
        assertQueryable(index);
        execute("TRUNCATE %s");
        assertNotQueryable(index, "The shard " + queue + " failed and takes no entry any more: " +
                                  "java.io.IOException: Input/output error");
    }

    /**
     * Writers against truncates: once the index is built after a truncate, it holds the rows of the table, also those
     * whose writes the truncate dropped. In every tenth round the writers wait for the end of the truncate, so that
     * some rounds have rows on any machine.
     */
    @Test
    public void testWritersAgainstTruncates() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index = createJsonIndex("docs");
        ExecutorService executor = Executors.newFixedThreadPool(2);
        Random random = new Random(42);
        int builtWithRows = 0;
        long deadline = nanoTime() + TimeUnit.MINUTES.toNanos(2);
        try
        {
            for (int round = 0; round < 100 && nanoTime() - deadline < 0; round++)
            {
                execute("TRUNCATE %s");
                assertQueryable(index);
                CyclicBarrier start = new CyclicBarrier(3);
                CountDownLatch truncated = new CountDownLatch(round % 10 == 0 ? 1 : 0);
                List<Future<?>> writers = new ArrayList<>();
                for (int writer = 0; writer < 2; writer++)
                {
                    int first = writer * 100;
                    int writes = 1 + random.nextInt(6);
                    // the truncate takes from a few to some tens of milliseconds
                    long delay = TimeUnit.MICROSECONDS.toNanos(random.nextInt(writer == 0 ? 12_000 : 40_000));
                    writers.add(executor.submit(() -> {
                        start.await();
                        truncated.await();
                        LockSupport.parkNanos(delay);
                        for (int key = first; key < first + writes; key++)
                            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, "{\"a\":" + key + '}');
                        return null;
                    }));
                }
                start.await();
                execute("TRUNCATE %s");
                truncated.countDown();
                for (Future<?> writer : writers)
                    writer.get(1, TimeUnit.MINUTES);
                awaitQueryable(index);
                awaitApplied(index);
                refresh();
                UntypedResultSet rows = execute("SELECT k FROM %s");
                for (UntypedResultSet.Row row : rows)
                    assertThat(stored(index, row.getInt("k"))).as("round %s", round).isEqualTo("document");
                assertThat(count(index)).as("round %s", round).isEqualTo(rows.size());
                if (!rows.isEmpty())
                    builtWithRows++;
            }
        }
        finally
        {
            executor.shutdownNow();
        }
        assertThat(builtWithRows).isPositive();
    }

    /**
     * An index whose table keeps rows after a truncate, as those written after its flush, is built again.
     */
    @Test
    public void testIndexIsBuiltAgainAfterATruncateThatKeepsRows() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index = createJsonIndex("docs");
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
        awaitApplied(index);
        assertQueryable(index);
        index.getTruncateTask(0).call();
        awaitQueryable(index);
        assertThat(count(index)).isEqualTo(1);
    }

    @Test
    public void testDropIndexClosesEverything() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        assertDropClosesEverything(() -> dropIndex("DROP INDEX %s.docs"));
    }

    @Test
    public void testDropTableClosesEverything() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        String table = KEYSPACE + '.' + currentTable();
        assertDropClosesEverything(() -> schemaChange("DROP TABLE " + table));
    }

    /** The table of the test before is dropped in the background. */
    private static void awaitNoOpenShard()
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> NodeShards.node().openShards() == 0);
    }

    private interface Drop
    {
        void run() throws Throwable;
    }

    private void assertDropClosesEverything(Drop drop) throws Throwable
    {
        awaitNoOpenShard();
        JsonIndex index = createJsonIndex("docs");
        LiveShards shards = live(index);
        TableQueues queues = shards.queues();
        List<Path> jsonIndex = jsonIndexDirectories();
        String name = currentTableMetadata().toString();
        assertThat(NodeShards.node().openShards()).isEqualTo(shards.shards().size());
        for (int key = 0; key < 100; key++)
            execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, "{\"a\":" + key + '}');
        awaitApplied(index);
        refresh();
        assertThat(count(index)).isEqualTo(100);
        assertThat(Files.isDirectory(shards.indexDirectories().get(0))).isTrue();
        flush();
        assertThat(queues.queues()).anySatisfy(queue -> assertThat(queue.committedChanges()).isPositive());
        Memtable memtable = getCurrentColumnFamilyStore().getCurrentMemtable();

        drop.run();
        index.lifecycle().closing().get(1, TimeUnit.MINUTES);

        assertThat(index.lifecycle().shards()).isNull();
        assertThat(index.writes().queues()).isNull();
        assertThat(queues.queues()).allSatisfy(queue -> assertThat(queue.pending()).isZero());
        assertThat(QueueSpace.writes().used()).isZero();
        assertThat(RefreshScheduler.node().tables()).doesNotContain(name);
        assertThat(NodeShards.node().openShards()).isZero();
        assertThat(shards.flushes().close(0, TimeUnit.NANOSECONDS)).isTrue();
        assertThat(index.lifecycle().getBlockingFlushTask(memtable, () -> true)).isNull();
        assertNoReaderIsOpen(shards);
        // the files of the index and the directory of the JSON indexes, now empty, are deleted
        for (Path directory : shards.indexDirectories())
            assertThat(directory).doesNotExist();
        for (Path directory : jsonIndex)
            assertThat(directory).doesNotExist();
        // a later initialization opens nothing
        index.lifecycle().getInitializationTask().call();
        assertThat(index.lifecycle().shards()).isNull();
    }

    @Test
    public void testDropKeepsTheFilesOfAnotherIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index = createJsonIndex("docs");
        List<Path> jsonIndex = jsonIndexDirectories();
        // files of another index of the table, which the drop must keep
        Path other = jsonIndex.get(0).resolve("ffffffffffffffffffffffffffffffff");
        Files.createDirectories(other);
        Files.write(other.resolve("file"), new byte[]{ 1 });
        Path own = live(index).indexDirectories().get(0);

        dropIndex("DROP INDEX %s.docs");
        index.lifecycle().closing().get(1, TimeUnit.MINUTES);
        assertThat(own).doesNotExist();
        assertThat(other.resolve("file")).exists();
    }

    @Test
    public void testFilesOfAnEarlierStartAreDeleted() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex index = createJsonIndex("docs");
        LiveShards shards = live(index);
        Path directory = shards.indexDirectories().get(0);
        index.lifecycle().closeShards(false);
        // closed and kept, as a node that stops leaves them
        assertThat(directory).isDirectory();
        Path stale = directory.resolve("stale");
        Files.write(stale, new byte[]{ 1 });

        LiveShards reopened = LiveShards.open(getCurrentColumnFamilyStore(), index.lifecycle().view(), index.writes(),
                                              false, reason -> {}, () -> {}, () -> {}, () -> {});
        try
        {
            assertThat(stale).doesNotExist();
            assertThat(reopened.shards()).hasSize(shards.shards().size());
        }
        finally
        {
            reopened.close(1, TimeUnit.MINUTES, true);
        }
        assertThat(directory).doesNotExist();
    }

    /** Waits until the writer has written this many rows, or failed. */
    private static void awaitWritten(AtomicInteger written, int count, AtomicReference<Throwable> failure)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> written.get() >= count || failure.get() != null);
        assertThat(failure.get()).isNull();
    }

    /**
     * The index is dropped and created again while writes go on: no write fails, the dropped index gives its space
     * back, and the new one indexes the writes that start after its shards are open and builds the others.
     */
    @Test
    public void testCreateDropCreateWhileWriting() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex first = createJsonIndex("docs");
        String firstNonce = first.lifecycle().view().nonce();
        Path firstDirectory = live(first).indexDirectories().get(0);

        AtomicBoolean stop = new AtomicBoolean();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicInteger written = new AtomicInteger();
        Thread writer = new Thread(() -> {
            try
            {
                while (!stop.get())
                {
                    int key = written.getAndIncrement();
                    execute("INSERT INTO %s (k, doc) VALUES (?, ?)", key, "{\"w\":" + key + '}');
                }
            }
            catch (Throwable t)
            {
                failure.set(t);
            }
        });
        writer.start();
        JsonIndex second;
        int opened;
        try
        {
            awaitWritten(written, 20, failure);
            dropIndex("DROP INDEX %s.docs");
            awaitWritten(written, written.get() + 20, failure);
            second = createJsonIndex("docs");
            opened = written.get();
            assertThat(second).isNotSameAs(first);
            assertThat(second.lifecycle().view().nonce()).isNotEqualTo(firstNonce);
            awaitWritten(written, opened + 20, failure);
        }
        finally
        {
            stop.set(true);
            writer.join();
        }
        assertThat(failure.get()).isNull();

        awaitQueryable(second);
        awaitApplied(second);
        refresh();
        int count = written.get();
        for (int key = 0; key < count; key++)
            assertThat(stored(second, key)).as("key %s", key).isEqualTo("document");
        assertThat(count(second)).isEqualTo(count);
        assertThat(firstDirectory).doesNotExist();
        assertThat(first.lifecycle().shards()).isNull();
        assertThat(QueueSpace.writes().used()).isZero();
    }

    /**
     * An index of a table opened without its sstables, as offline tools open it, is inert: it opens no shard, queues
     * nothing, and neither its drop nor its unload touches the files of the live index.
     */
    @Test
    public void testInertInstanceOpensNothing() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        JsonIndex live = createJsonIndex("docs");
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", 1, "{\"a\":1}");
        awaitApplied(live);
        // the journal prepares the next file of each copy in the background
        Path journal = live(live).indexDirectories().get(0).resolve("journal");
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> Files.exists(journal.resolve("spare.a")) && Files.exists(journal.resolve("spare.b")));
        Map<Path, Long> files = files(jsonIndexDirectories().get(0));
        assertThat(files).isNotEmpty();
        int open = NodeShards.node().openShards();
        List<String> refreshed = RefreshScheduler.node().tables();

        TableMetadataRef metadata = Schema.instance.getTableMetadataRef(KEYSPACE, currentTable());
        ColumnFamilyStore offline = ColumnFamilyStore.createColumnFamilyStore(Keyspace.open(KEYSPACE), currentTable(),
                                                                              metadata,
                                                                              new Directories(metadata.get()),
                                                                              false, false, true);
        JsonIndex inert = (JsonIndex) offline.indexManager.getIndexByName("docs");
        assertThat(inert.lifecycle().isInert()).isTrue();
        assertThat(inert.getInitializationTask()).isNull();
        assertThat(inert.lifecycle().shards()).isNull();
        assertThat(inert.writes().queues()).isNull();
        assertThat(inert.getBlockingFlushTask(getCurrentColumnFamilyStore().getCurrentMemtable(), () -> true)).isNull();
        inert.getUnloadTask().call();
        inert.getInvalidateTask().call();

        assertThat(files(jsonIndexDirectories().get(0))).isEqualTo(files);
        assertThat(NodeShards.node().openShards()).isEqualTo(open);
        assertThat(RefreshScheduler.node().tables()).isEqualTo(refreshed);
        assertThat(live(live).shards()).isNotEmpty();
    }

    /** @return the files under the directory, with their sizes and times of modification */
    private static Map<Path, Long> files(Path directory) throws IOException
    {
        Map<Path, Long> files = new TreeMap<>();
        try (Stream<Path> paths = Files.walk(directory))
        {
            for (Path path : (Iterable<Path>) paths::iterator)
            {
                long modified = Files.getLastModifiedTime(path).toMillis();
                files.put(path, Files.isDirectory(path) ? modified : Files.size(path) * 31 + modified);
            }
        }
        return files;
    }
}
