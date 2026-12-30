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

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;

import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.exceptions.ReadFailureException;
import org.awaitility.Awaitility;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DurationSpec;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.builds.BuildRecords;
import org.apache.cassandra.index.json.builds.TableBuilds;
import org.apache.cassandra.index.json.document.DocumentSettings;
import org.apache.cassandra.index.json.document.Fields;
import org.apache.cassandra.index.json.document.SortPath;
import org.apache.cassandra.index.json.engine.LuceneShards;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.engine.ShardEngine;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPointRule;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.journal.PendingEntry;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.shard.NodeShards;
import org.apache.cassandra.index.json.shard.ShardCommitData;
import org.apache.cassandra.index.json.write.IndexerPool;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.PathUtils;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Refs;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Path indexes that make a path sortable, added to a table that has its document index and rows. A sort that meets a
 * document without the sort key fails, so a sort that answers shows that the build left none.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = { @BMRule(name = "a row read by a build of path indexes",
                           targetClass = "org.apache.cassandra.index.json.write.QueueEntry",
                           targetMethod = "setRewrites",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    PathIndexesTest.REWRITTEN_ROW + "\")"),
                   @BMRule(name = "the end of a scan, before the documents that it did not meet",
                           targetClass = "org.apache.cassandra.index.json.builds.TableBuilds$Build$Scan",
                           targetMethod = "queueDocumentsWithoutPathFields",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    PathIndexesTest.END_OF_SCAN + "\")"),
                   @BMRule(name = "a row read by any build",
                           targetClass = "org.apache.cassandra.index.json.write.TableQueues",
                           targetMethod = "enqueueBuild",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    PathIndexesTest.BUILD_ROW + "\")"),
                   @BMRule(name = "a commit of a shard",
                           targetClass = "org.apache.cassandra.index.json.shard.IndexShard",
                           targetMethod = "commit",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    PathIndexesTest.COMMIT + "\")"),
                   @BMRule(name = "the documents of a batch, made and not applied",
                           targetClass = "org.apache.cassandra.index.json.write.ShardQueue",
                           targetMethod = "applyChanges",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    PathIndexesTest.MADE_DOCUMENTS + "\")"),
                   @BMRule(name = "a shard that a query is about to read",
                           targetClass = "org.apache.cassandra.index.json.read.IndexReads",
                           targetMethod = "acquireReader",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    PathIndexesTest.SEARCHED_SHARD + "\")"),
                   @BMRule(name = "a batch, taken and not applied",
                           targetClass = "org.apache.cassandra.index.json.write.ShardQueue",
                           targetMethod = "readBase",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    PathIndexesTest.TAKEN_BATCH + "\")") })
public class PathIndexesTest extends CQLTester
{
    static final String REWRITTEN_ROW = "row read by a build of path indexes";
    static final String END_OF_SCAN = "end of a scan";
    static final String BUILD_ROW = "row read by any build";
    static final String COMMIT = "commit of a shard";
    static final String MADE_DOCUMENTS = "documents made and not applied";
    static final String SEARCHED_SHARD = "shard about to be read";
    static final String TAKEN_BATCH = "batch taken and not applied";

    private static final int ROWS = 300;

    @Rule
    public FaultRule faults = new FaultRule();

    private StorageCompatibilityMode mode;
    private boolean allowCreate;
    private JsonIndex docs;
    /** The value of {@code a} of each row, by key. */
    private final Map<Integer, Integer> rows = new TreeMap<>();

    @BeforeClass
    public static void requireDriver()
    {
        requireNetwork();
    }

    @Before
    public void createTableOfRows() throws Throwable
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        allowCreate = DatabaseDescriptor.getRawConfig().json_index.allow_create;
        DatabaseDescriptor.getRawConfig().json_index.allow_create = true;
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text)");
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex' WITH OPTIONS = {'sort_paths': 'b'}");
        docs = index("docs");
        awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
        // the first ones in an sstable, the others in the memtable
        for (int k = 0; k < ROWS; k++)
        {
            write(k, k % 10);
            if (k == ROWS / 2)
                flush();
        }
        awaitVisible();
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DatabaseDescriptor.getRawConfig().json_index.allow_create = allowCreate;
    }

    private void write(int k, int a) throws Throwable
    {
        execute("INSERT INTO %s (k, doc) VALUES (?, ?)", k, document(k, a));
        rows.put(k, a);
    }

    private static String document(int k, int a)
    {
        return "{\"a\": " + a + ", \"b\": " + -k + ", \"c\": {\"d\": " + k % 3 + "}, \"t\": \"Every word" + a + "\"}";
    }

    private JsonIndex index(String name)
    {
        return (JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(name);
    }

    private String nonce(String name)
    {
        return index(name).lifecycle().view().nonce();
    }

    private static Index.Status status(String index)
    {
        return IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(), KEYSPACE, index);
    }

    private static void awaitStatus(String index, Index.Status status)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> status(index) == status);
    }

    private void createPathIndex(String name, String path) throws Throwable
    {
        execute("CREATE CUSTOM INDEX " + name + " ON %s (doc) USING 'JsonIndex' WITH OPTIONS = {'path': '" + path +
                "', 'sortable': 'true'}");
    }

    private void awaitVisible() throws Exception
    {
        for (ShardQueue queue : docs.lifecycle().shards().queues().queues())
        {
            assertThat(queue.barrier().await(1, TimeUnit.MINUTES)).isTrue();
            queue.refresh();
        }
    }

    /** The status does not wait for the build of an import, whose ranges are refused until it ends. */
    private void awaitNothingUnbuilt()
    {
        LiveShards shards = docs.lifecycle().shards();
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> shards.unindexedRanges() == 0 && shards.incompleteRanges() == 0);
    }

    private List<Integer> sorted(String path)
    {
        return sorted(path, 2000);
    }

    private List<Integer> sorted(String path, int limit)
    {
        return find("{}", "{\"" + path + "\": 1}", limit);
    }

    private List<Integer> find(String filter, String sort, int limit)
    {
        List<Integer> keys = new ArrayList<>();
        for (Row row : executeNet("SELECT k FROM %s WHERE expr(docs, '{\"filter\": " + filter + ", \"sort\": " + sort +
                                  "}') LIMIT " + limit))
            keys.add(row.getInt("k"));
        return keys;
    }

    private void assertSorted() throws Exception
    {
        awaitVisible();
        List<Integer> expected = new ArrayList<>(rows.keySet());
        expected.sort(Comparator.<Integer, Integer>comparing(rows::get).thenComparing(PathIndexesTest::token));
        assertThat(sorted("a")).isEqualTo(expected);
    }

    private static long token(int k)
    {
        return DatabaseDescriptor.getPartitioner().getToken(Int32Type.instance.decompose(k)).getLongValue();
    }

    private int matches()
    {
        return executeNet("SELECT k FROM %s WHERE expr(docs, '{}')").all().size();
    }

    private void assertSortRefused()
    {
        assertRefused("a", RequestFailureReason.INDEX_BUILD_IN_PROGRESS);
    }

    private void assertRefused(String path, RequestFailureReason reason)
    {
        assertRefused(path, 1000, reason);
    }

    private void assertRefused(String path, int limit, RequestFailureReason reason)
    {
        assertRefused("{}", "{\"" + path + "\": 1}", limit, reason);
    }

    private void assertRefused(String filter, String sort, int limit, RequestFailureReason reason)
    {
        assertThatThrownBy(() -> find(filter, sort, limit))
        .isInstanceOfSatisfying(ReadFailureException.class,
                                e -> assertThat(e.getFailuresMap().values())
                                     .containsOnly(reason.codeForNativeProtocol()));
    }

    /** @return the path indexes that the last commit of each shard names, read from its files */
    private Set<Map<String, String>> committed() throws Exception
    {
        LiveShards shards = docs.lifecycle().shards();
        ShardEngine.Factory factory = new LuceneShards(shards.settings(), IndexerPool.node(),
                                                       NodeShards.node().merges());
        Set<Map<String, String>> committed = new HashSet<>();
        for (ShardQueue queue : shards.queues().queues())
        {
            Path directory = queue.shardDirectory();
            committed.add(ShardCommitData.read(factory.readLastCommit(directory),
                                               getCurrentColumnFamilyStore().getPartitioner()).pathIndexes());
        }
        return committed;
    }

    private void awaitCommitted(Map<String, String> pathIndexes)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions()
                  .until(() -> committed().equals(Set.of(pathIndexes)));
    }

    /**
     * The rows that the table has and those written meanwhile are sorted by the path once the index is built, and the
     * other queries are answered all the time.
     */
    @Test
    public void testBuildBesideWritesAndQueries() throws Throwable
    {
        assertThatThrownBy(() -> sorted("a")).hasMessageContaining("Not a sort path of the table");
        try (Fault build = FaultPoints.stop(REWRITTEN_ROW))
        {
            createPathIndex("by_a", "a");
            build.awaitHit();
            assertThat(status("docs")).isEqualTo(Index.Status.BUILD_SUCCEEDED);
            assertThat(status("by_a")).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
            assertSortRefused();
            for (int k = 0; k < ROWS + 50; k += 7)
                write(k, k % 13);
            execute("DELETE FROM %s WHERE k = 3");
            rows.remove(3);
            awaitVisible();
            assertThat(sorted("b")).hasSameSizeAs(rows.keySet());
            assertThat(matches()).isEqualTo(rows.size());
            assertThat(committed()).containsExactly(Map.of());
        }
        // and while the build goes on
        for (int k = 1; k < ROWS + 100; k += 5)
            write(k, k % 17);
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
        assertSorted();
        awaitCommitted(Map.of("by_a", nonce("by_a")));

        // the two kinds of sort paths in one sort
        assertThat(executeNet("SELECT k FROM %s WHERE expr(docs, '{\"sort\": {\"a\": -1, \"b\": 1}}') LIMIT 1")
                   .one().getInt("k"))
        .isEqualTo(rows.keySet().stream().max(Comparator.<Integer>comparingInt(rows::get).thenComparing(k -> k)).get());
        for (int k = 0; k < 20; k++)
            write(k, 100 - k);
        assertSorted();
    }

    /**
     * A document that was made before the path was one of the settings, and that the shard gets once the build has
     * started, is made again.
     */
    @Test
    public void testDocumentsMadeBeforeAndAppliedAfterTheChange() throws Throwable
    {
        try (Fault batch = FaultPoints.stop(MADE_DOCUMENTS))
        {
            for (int k = ROWS; k < ROWS + 50; k++)
                write(k, k % 4);
            batch.awaitHit();
            createPathIndex("by_a", "a");
            for (ShardQueue queue : docs.lifecycle().shards().queues().queues())
                assertThat(queue.shard().pathIndexes()).isEmpty();
            assertSortRefused();
        }
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
        assertSorted();
    }

    /** Writes from another thread from before the statement to after the end of the build. */
    @Test
    public void testWritesDuringTheWholeBuild() throws Throwable
    {
        AtomicBoolean ends = new AtomicBoolean();
        Map<Integer, Integer> written = new TreeMap<>();
        Thread writer = new Thread(() -> {
            for (int i = 0; !ends.get() || i < 2_000; i++)
            {
                int k = i * 31 % (2 * ROWS);
                try
                {
                    execute("INSERT INTO %s (k, doc) VALUES (?, ?)", k, document(k, i % 23));
                }
                catch (Throwable t)
                {
                    throw new AssertionError(t);
                }
                written.put(k, i % 23);
            }
        });
        writer.start();
        createPathIndex("by_a", "a");
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
        ends.set(true);
        writer.join();
        rows.putAll(written);
        assertSorted();
    }

    /** A read that waits for the writes before it does not wait for what a build has queued, whatever it builds. */
    @Test
    public void testReadsThatWaitForAWriteBesideABuild() throws Throwable
    {
        flush();
        try (Fault batch = FaultPoints.stop(TAKEN_BATCH))
        {
            createPathIndex("by_a", "a");
            batch.awaitHit();
            assertReadsThatWait();
            assertThat(status("by_a")).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
        }
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);

        try (Fault batch = FaultPoints.stop(TAKEN_BATCH))
        {
            Future<?> rebuild = docs.rebuild();
            batch.awaitHit();
            assertReadsThatWait();
            assertThat(rebuild.isDone()).isFalse();
        }
        awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);

        try (Fault batch = FaultPoints.stop(TAKEN_BATCH))
        {
            // as a small repair gives them, so that the index answers meanwhile
            List<SSTableReader> received = new ArrayList<>(getCurrentColumnFamilyStore().getLiveSSTables());
            docs.lifecycle().shards().builds().buildSSTables(received, TableBuilds.Coverage.BY_RANGE);
            batch.awaitHit();
            assertReadsThatWait();
        }
        awaitVisible();
        assertReadsThatWait();
    }

    private void assertReadsThatWait()
    {
        String expression = "SELECT k FROM %s WHERE expr(docs, '{\"refresh\": \"wait_for\"";
        assertThat(executeNet(expression + "}')").all()).hasSize(ROWS);
        assertThat(executeNet(expression + ", \"sort\": {\"b\": 1}}') LIMIT 1000").all()).hasSize(ROWS);
    }

    /** Only the build of a path index makes the documents again; the one of the document index finds them there. */
    @Test
    public void testOtherBuildsSkipWhatIsStored() throws Throwable
    {
        createPathIndex("by_a", "a");
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
        awaitVisible();
        long changes = appliedChanges();
        docs.rebuild().get(1, TimeUnit.MINUTES);
        assertThat(appliedChanges()).isEqualTo(changes);
        index("by_a").rebuild().get(1, TimeUnit.MINUTES);
        assertThat(appliedChanges()).isGreaterThan(changes);
        assertSorted();
    }

    private long appliedChanges()
    {
        long changes = 0;
        for (ShardQueue queue : docs.lifecycle().shards().queues().queues())
            changes += queue.appliedChanges();
        return changes;
    }

    /**
     * Drops build nothing, and the document index goes last. An index created again does not read the sort keys of the
     * one before.
     */
    @Test
    public void testDrop() throws Throwable
    {
        createPathIndex("by_a", "a");
        createPathIndex("by_d", "c.d");
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
        awaitStatus("by_d", Index.Status.BUILD_SUCCEEDED);
        String nonceOfD = nonce("by_d");
        String nonceOfA = nonce("by_a");
        awaitCommitted(Map.of("by_a", nonceOfA, "by_d", nonceOfD));
        assertThatThrownBy(() -> execute("DROP INDEX " + KEYSPACE + ".docs"))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageStartingWith("The document index docs cannot be dropped before the path indexes of its table: ")
        .hasMessageContaining("by_a").hasMessageContaining("by_d");

        try (Fault build = FaultPoints.stop(REWRITTEN_ROW))
        {
            execute("DROP INDEX " + KEYSPACE + ".by_a");
            assertThatThrownBy(() -> sorted("a")).hasMessageContaining("Not a sort path of the table");
            assertThat(sorted("c.d")).hasSize(ROWS);
            awaitCommitted(Map.of("by_d", nonceOfD));
            // without the sort key
            for (int k = 0; k < 50; k++)
                write(k, 50 - k);
            assertThat(build.hits()).isZero();

            createPathIndex("by_a", "a");
            build.awaitHit();
            assertSortRefused();
            assertThat(sorted("c.d")).hasSize(ROWS);
        }
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
        assertThat(nonce("by_a")).isNotEqualTo(nonceOfA);
        assertSorted();

        execute("DROP INDEX " + KEYSPACE + ".by_a");
        execute("DROP INDEX " + KEYSPACE + ".by_d");
        execute("DROP INDEX " + KEYSPACE + ".docs");
        assertThat(currentTableMetadata().indexes.size()).isZero();
    }

    /** An index dropped during its build, and one created during the build of another. */
    @Test
    public void testChangesDuringABuild() throws Throwable
    {
        try (Fault build = FaultPoints.stop(REWRITTEN_ROW))
        {
            createPathIndex("by_d", "c.d");
            build.awaitHit();
            createPathIndex("by_a", "a");
            execute("DROP INDEX " + KEYSPACE + ".by_d");
        }
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
        awaitCommitted(Map.of("by_a", nonce("by_a")));
        assertSorted();
    }

    /** What the user stops goes on when asked, by the name of either index; the other queries never stop. */
    @Test
    public void testStoppedBuild() throws Throwable
    {
        for (String name : List.of("docs", "by_a"))
        {
            try (Fault build = FaultPoints.stop(REWRITTEN_ROW))
            {
                createPathIndex("by_a", "a");
                build.awaitHit();
                CompactionManager.instance.stopCompaction("INDEX_MAINTENANCE");
            }
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> CompactionManager.instance.active.getTableOperations().isEmpty());
            assertThat(status("docs")).isEqualTo(Index.Status.BUILD_SUCCEEDED);
            assertSortRefused();
            index(name).rebuild().get(1, TimeUnit.MINUTES);
            awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
            assertSorted();
            execute("DROP INDEX " + KEYSPACE + ".by_a");
        }
    }

    /** A build that fails is tried again, and refuses only the sorts that need it. */
    @Test
    public void testFailedBuild() throws Throwable
    {
        try (Fault build = FaultPoints.fail(REWRITTEN_ROW, () -> new IllegalStateException("bad row")))
        {
            createPathIndex("by_a", "a");
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> docs.lifecycle().shards().failedBuilds() > 0);
            assertThat(status("docs")).isEqualTo(Index.Status.BUILD_SUCCEEDED);
            assertThat(status("by_a")).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
            assertThat(matches()).isEqualTo(ROWS);
        }
        Future<?> rebuild = index("by_a").rebuild();
        rebuild.get(1, TimeUnit.MINUTES);
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
        assertSorted();
    }

    /** A truncate ends the build, and the index is built with the table it leaves. */
    @Test
    public void testTruncateDuringABuild() throws Throwable
    {
        try (Fault build = FaultPoints.stop(REWRITTEN_ROW))
        {
            createPathIndex("by_a", "a");
            build.awaitHit();
            execute("TRUNCATE %s");
            rows.clear();
            awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
            for (int k = 0; k < 20; k++)
                write(k, k % 5);
        }
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
        assertSorted();
        execute("TRUNCATE %s");
        rows.clear();
        awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
        write(1, 1);
        assertSorted();
        assertThat(status("by_a")).isEqualTo(Index.Status.BUILD_SUCCEEDED);
    }

    /** The rows of a received sstable are built meanwhile: the document index does not wait for the path. */
    @Test
    public void testSSTableReceivedDuringABuild() throws Throwable
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        alterTable("ALTER TABLE %s WITH incremental_backups = false");
        flush();
        try (Fault build = FaultPoints.stop(REWRITTEN_ROW))
        {
            createPathIndex("by_a", "a");
            build.awaitHit();
            // as an import gives them
            Set<SSTableReader> live = new HashSet<>(table.getLiveSSTables());
            table.getTracker().removeUnsafe(live);
            table.addSSTables(live, OperationType.UNKNOWN);
            awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
            assertThat(docs.lifecycle().shards().builds().isDone()).isTrue();
            awaitNothingUnbuilt();
            assertThat(matches()).isEqualTo(ROWS);
            assertThat(status("by_a")).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
        }
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
        assertSorted();
    }

    /**
     * The tokens of a decommission that arrives during the build of a path stay refused for every sort until its rows
     * are indexed, whichever of the two builds ends first.
     */
    @Test
    public void testDecommissionDuringABuild() throws Throwable
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        alterTable("ALTER TABLE %s WITH incremental_backups = false");
        flush();
        Set<SSTableReader> streamed = Set.of(table.getLiveSSTables().iterator().next());
        LiveShards shards = docs.lifecycle().shards();
        TokenIntervals refused;
        try (Fault build = FaultPoints.stop(REWRITTEN_ROW))
        {
            createPathIndex("by_a", "a");
            build.awaitHit();
            table.getTracker().removeUnsafe(streamed);
            commit(streamed);
            // the ranges of the ring that have a row of it: all, or nearly
            refused = shards.unbuilt().notIndexed();
            assertThat(refused).isNotEqualTo(TokenIntervals.NONE);
        }
        // the end of the build of the path lifts nothing
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
        assertThat(shards.unbuilt().notIndexed()).isEqualTo(refused);
        assertRefused("a", RequestFailureReason.INDEX_NOT_AVAILABLE);
        assertRefused("b", RequestFailureReason.INDEX_NOT_AVAILABLE);
        table.addSSTables(streamed, OperationType.STREAM);
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> shards.unbuilt().notIndexed().equals(TokenIntervals.NONE));
        assertSorted();
        assertThat(sorted("b")).hasSize(ROWS);

        // the other way around
        createPathIndex("by_d", "c.d");
        awaitStatus("by_d", Index.Status.BUILD_SUCCEEDED);
        execute("DROP INDEX " + KEYSPACE + ".by_a");
        try (Fault build = FaultPoints.stop(REWRITTEN_ROW))
        {
            createPathIndex("by_a", "a");
            build.awaitHit();
            table.getTracker().removeUnsafe(streamed);
            commit(streamed);
            assertRefused("b", RequestFailureReason.INDEX_NOT_AVAILABLE);
            assertRefused("c.d", RequestFailureReason.INDEX_NOT_AVAILABLE);
            table.addSSTables(streamed, OperationType.STREAM);
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> shards.unbuilt().notIndexed().equals(TokenIntervals.NONE));
            assertThat(sorted("b")).hasSize(ROWS);
            assertThat(sorted("c.d")).hasSize(ROWS);
            assertSortRefused();
        }
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
        assertSorted();
    }

    private void commit(Set<SSTableReader> sstables)
    {
        getCurrentColumnFamilyStore().indexManager.onSSTablesCommitting(TimeUUID.Generator.nextTimeUUID(),
                                                                        OperationType.STREAM,
                                                                        StreamOperation.DECOMMISSION, List.of(),
                                                                        sstables, null);
    }

    /**
     * Deletions that come in an sstable, and that a compaction purges before the index has read them: their documents
     * stay, and the scan of the table for a new path does not meet them. They are gone at its end, also when it was
     * stopped just before.
     */
    @Test
    public void testDocumentsOfPurgedDeletions() throws Throwable
    {
        createDocumentsOfPurgedDeletions("'path': 'a', 'sortable': 'true'");
        assertSortRefused();
        index("by_a").rebuild().get(1, TimeUnit.MINUTES);
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
        assertThat(documents()).isEqualTo(rows.size());
        assertSorted();
    }

    /**
     * What a build does at the end of a scan, for the documents that the scan did not meet, is in the commit that it
     * waits for.
     */
    @Test
    public void testCommitHasTheEndOfAScan() throws Throwable
    {
        createDocumentsOfPurgedDeletions("'path': 'a', 'sortable': 'true'");
        LiveShards shards = docs.lifecycle().shards();
        Map<Range<Token>, Long> uncommitted = new ConcurrentHashMap<>();
        BuildRecords records = new BuildRecords()
        {
            @Override
            public Begin begin()
            {
                return new Begin(0, 0);
            }

            @Override
            public Refs<SSTableReader> referencePending()
            {
                return new Refs<>();
            }

            @Override
            public void built(Range<Token> slice, boolean isWhole, Set<SSTableId> read, Begin begun)
            {
                for (ShardQueue queue : shards.queues().queues())
                {
                    if (queue.slice().equals(slice))
                        uncommitted.merge(slice, queue.appliedChanges() - queue.committedChanges(), Long::sum);
                }
            }
        };
        AsyncPromise<Void> ended = new AsyncPromise<>();
        try (TableBuilds builds = new TableBuilds(getCurrentColumnFamilyStore(), shards.queues(),
                                                  docs.lifecycle().view().column(), () -> ended.trySuccess(null),
                                                  shards.flushes(), records, true);
             Fault end = FaultPoints.stop(END_OF_SCAN))
        {
            builds.buildTable();
            end.awaitHits(shards.shards().size());
            // the rows are applied, and no commit was asked for: it would leave out what comes next
            assertThat(uncommitted).isEmpty();
            end.close();
            ended.get(1, TimeUnit.MINUTES);
        }
        assertThat(documents()).isEqualTo(rows.size());
        assertThat(uncommitted).hasSize(shards.shards().size());
        assertThat(uncommitted.values()).containsOnly(0L);
    }

    /** What the index lacks is told by the builds of the document index only. */
    @Test
    public void testBuildLeavesWhatIsPending() throws Throwable
    {
        flush();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        LiveShards shards = docs.lifecycle().shards();
        SSTableReader received = table.getLiveSSTables().iterator().next();
        SSTableRecords records = shards.sstableRecords();
        // the queries go on: they find in the records only what is reported by its tokens
        records.committing(TimeUUID.Generator.nextTimeUUID(), OperationType.STREAM, StreamOperation.BOOTSTRAP,
                           List.of(), List.of(received));
        records.added(List.of(received), false);
        List<PendingEntry> pending = shards.pending();
        assertThat(pending).isNotEmpty();
        assertThat(records.referenced()).containsExactly(received.descriptor.id);

        createPathIndex("by_a", "a");
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
        assertSorted();
        assertThat(shards.pending()).isEqualTo(pending);
        assertThat(records.referenced()).containsExactly(received.descriptor.id);

        docs.rebuild().get(1, TimeUnit.MINUTES);
        assertThat(shards.pending()).isEmpty();
        assertThat(records.referenced()).isEmpty();
    }

    /**
     * Leaves 40 documents, 15 of which have no row, and a build of the path index {@code by_a} that was stopped before
     * it looked for the documents that its scan did not meet.
     *
     * @param pathIndex the options of the path index
     */
    private void createDocumentsOfPurgedDeletions(String pathIndex) throws Throwable
    {
        // the deletions are written before the index is created, and are not told to it
        execute("DROP INDEX " + KEYSPACE + ".docs");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, doc text) WITH gc_grace_seconds = 0 AND " +
                    "incremental_backups = false");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        table.disableAutoCompaction();
        rows.clear();
        for (int k = 0; k < 40; k++)
            write(k, k % 7);
        flush();
        Set<SSTableReader> before = Set.copyOf(table.getLiveSSTables());
        for (int k = 0; k < 15; k++)
        {
            execute("DELETE FROM %s WHERE k = ?", k);
            rows.remove(k);
        }
        flush();
        Set<SSTableReader> deletions = new HashSet<>(table.getLiveSSTables());
        deletions.removeAll(before);
        table.getTracker().removeUnsafe(deletions);
        createIndexAsync("CREATE CUSTOM INDEX docs ON %s (doc) USING 'JsonIndex' WITH OPTIONS = {'sort_paths': 'b'}");
        docs = index("docs");
        awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
        long deleted = FBUtilities.nowInSeconds();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> FBUtilities.nowInSeconds() > deleted);

        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        long window = settings.build_window_bytes;
        // so that no build keeps the sstable of the deletions
        settings.build_window_bytes = 1;
        try (Fault build = FaultPoints.stop(BUILD_ROW))
        {
            Future<?> rebuild = docs.rebuild();
            // each shard chooses its sstables when its scan starts
            build.awaitHits(docs.lifecycle().shards().shards().size());
            table.addSSTables(deletions, OperationType.UNKNOWN);
            // the history of the compactions has the columns of the mode that the node started with
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            table.forceMajorCompaction();
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            build.close();
            rebuild.get(1, TimeUnit.MINUTES);
        }
        finally
        {
            settings.build_window_bytes = window;
        }
        awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
        assertThat(execute("SELECT k FROM %s").size()).isEqualTo(rows.size());
        assertThat(documents()).isEqualTo(40);

        try (Fault end = FaultPoints.stop(END_OF_SCAN))
        {
            execute("CREATE CUSTOM INDEX by_a ON %s (doc) USING 'JsonIndex' WITH OPTIONS = {" + pathIndex + '}');
            // the scan of each shard
            end.awaitHits(docs.lifecycle().shards().shards().size());
            CompactionManager.instance.stopCompaction("INDEX_MAINTENANCE");
        }
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> CompactionManager.instance.active.getTableOperations().isEmpty());
        assertThat(status("by_a")).isNotEqualTo(Index.Status.BUILD_SUCCEEDED);
        assertThat(documents()).isEqualTo(40);
    }

    /** @return the documents that the readers of the shards see, tombstones left out */
    private long documents() throws Exception
    {
        long documents = 0;
        for (IndexShard shard : docs.lifecycle().shards().shards())
        {
            try (ShardReader reader = shard.engine().acquireReader())
            {
                documents += reader.count(QueryDescription.marked(Fields.DOCUMENT), TokenIntervals.ALL, () -> false);
            }
        }
        return documents;
    }

    /**
     * Rows that leave the table before the build and come back after it, as with a cleanup of tokens that the node lost
     * and got again. Few of them are asked for, so that rows with later sort keys could fill the answer without them.
     */
    @Test
    public void testRowsThatComeBackAfterTheBuild() throws Throwable
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        alterTable("ALTER TABLE %s WITH incremental_backups = false");
        flush();
        for (OperationType operation : List.of(OperationType.STREAM, OperationType.UNKNOWN))
        {
            Set<SSTableReader> live = new HashSet<>(table.getLiveSSTables());
            table.getTracker().removeUnsafe(live);
            createPathIndex("by_a", "a");
            awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
            // so what comes back is new to the index, as any row received after the build
            assertThat(documents()).isZero();
            for (int k = 1000; k < 1200; k++)
                write(k, 1000 + k);
            table.addSSTables(live, operation);
            LiveShards shards = docs.lifecycle().shards();
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> shards.builds().isDone() && documents() >= rows.size());
            awaitNothingUnbuilt();
            assertThat(sorted("a", 5)).isEqualTo(sorted("a").subList(0, 5));
            assertSorted();
            execute("DROP INDEX " + KEYSPACE + ".by_a");
            flush();
        }
    }

    /**
     * A document without the sort key of a path that is built, which no build leaves: the sort fails wherever its
     * entries end, for another replica to answer, and a rebuild repairs the index.
     */
    @Test
    public void testSortNeverLeavesOutADocumentWithoutItsKey() throws Throwable
    {
        List<DocumentSettings> before = new ArrayList<>();
        for (ShardQueue queue : docs.lifecycle().shards().queues().queues())
            before.add(queue.settings());
        createPathIndex("by_a", "a");
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
        assertSorted();
        List<ShardQueue> queues = docs.lifecycle().shards().queues().queues();
        List<DocumentSettings> settings = new ArrayList<>();
        for (int i = 0; i < queues.size(); i++)
        {
            settings.add(queues.get(i).settings());
            queues.get(i).changeSettings(before.get(i), 1);
        }
        write(7, -1);
        awaitVisible();
        for (int limit : new int[]{ 1, 5, 1000 })
            assertRefused("a", limit, RequestFailureReason.INDEX_NOT_AVAILABLE);
        assertThat(sorted("b")).hasSize(ROWS);

        for (int i = 0; i < queues.size(); i++)
            queues.get(i).changeSettings(settings.get(i), 2);
        index("by_a").rebuild().get(1, TimeUnit.MINUTES);
        assertThat(sorted("a", 1)).containsExactly(7);
        assertSorted();
    }

    /**
     * The documents that no sort has to give cause no refusal when they lack the key: those of deleted, expired and
     * invalid rows, and those that do not match the filter. The sorts on other paths need no key of this one.
     */
    @Test
    public void testDocumentsWithoutTheKeyThatNoSortGives() throws Throwable
    {
        List<DocumentSettings> before = new ArrayList<>();
        for (ShardQueue queue : docs.lifecycle().shards().queues().queues())
            before.add(queue.settings());
        createPathIndex("by_a", "a");
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
        List<ShardQueue> queues = docs.lifecycle().shards().queues().queues();
        for (int i = 0; i < queues.size(); i++)
            queues.get(i).changeSettings(before.get(i), 1);

        execute("INSERT INTO %s (k, doc) VALUES (5001, ?) USING TTL 1", document(5001, 1));
        execute("INSERT INTO %s (k, doc) VALUES (5003, ?)", document(5003, 1));
        write(7, 1);
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        boolean skipValidation = settings.skip_validation;
        settings.skip_validation = true;
        try
        {
            execute("INSERT INTO %s (k, doc) VALUES (5002, 'not json')");
        }
        finally
        {
            settings.skip_validation = skipValidation;
        }
        // first in documents that the deletions below replace
        awaitVisible();
        execute("DELETE FROM %s WHERE k IN (7, 5003)");
        rows.remove(7);
        long written = FBUtilities.nowInSeconds();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> FBUtilities.nowInSeconds() > written + 1);
        awaitVisible();

        Comparator<Integer> byA = Comparator.comparing(rows::get);
        Comparator<Integer> byB = Comparator.reverseOrder();
        for (int limit : new int[]{ 5, 1000 })
        {
            assertThat(find("{}", "{\"a\": 1}", limit)).isEqualTo(expected(byA, limit));
            assertThat(find("{}", "{\"a\": -1, \"b\": 1}", limit))
            .isEqualTo(expected(byA.reversed().thenComparing(byB), limit));
            assertThat(find("{}", "{\"b\": 1, \"a\": 1}", limit)).isEqualTo(expected(byB, limit));
        }

        // one live document without the key
        write(9, 9);
        awaitVisible();
        for (String sort : List.of("{\"a\": 1}", "{\"a\": -1, \"b\": 1}", "{\"b\": 1, \"a\": 1}"))
        {
            for (int limit : new int[]{ 5, 1000 })
            {
                assertRefused("{}", sort, limit, RequestFailureReason.INDEX_NOT_AVAILABLE);
                assertRefused("{\"b\": -9}", sort, limit, RequestFailureReason.INDEX_NOT_AVAILABLE);
                assertThat(find("{\"b\": -8}", sort, limit)).containsExactly(8);
                assertThat(find("{\"c.d\": 77}", sort, limit)).isEmpty();
            }
        }
        for (int limit : new int[]{ 5, 1000 })
        {
            assertThat(find("{}", "{\"b\": 1}", limit)).isEqualTo(expected(byB, limit));
            assertThat(find("{}", "{\"_id\": 1}", limit)).isEqualTo(expected(Comparator.naturalOrder(), limit));
        }
    }

    private List<Integer> expected(Comparator<Integer> order, int limit)
    {
        List<Integer> keys = new ArrayList<>(rows.keySet());
        keys.sort(order.thenComparing(PathIndexesTest::token));
        return keys.subList(0, Math.min(limit, keys.size()));
    }

    /**
     * The rebuild that a user asked for is tried again after a failure, whatever other index is dropped before and
     * during the next try. Only the drop of the last path index ends it.
     */
    @Test
    public void testDropsBesideAFailedRebuild() throws Throwable
    {
        List<DocumentSettings> before = new ArrayList<>();
        for (ShardQueue queue : docs.lifecycle().shards().queues().queues())
            before.add(queue.settings());
        createPathIndex("by_a", "a");
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
        createPathIndex("by_d", "c.d");
        createPathIndex("by_c", "c");
        awaitStatus("by_d", Index.Status.BUILD_SUCCEEDED);
        awaitStatus("by_c", Index.Status.BUILD_SUCCEEDED);
        List<ShardQueue> queues = docs.lifecycle().shards().queues().queues();
        List<DocumentSettings> settings = new ArrayList<>();
        for (int i = 0; i < queues.size(); i++)
        {
            settings.add(queues.get(i).settings());
            queues.get(i).changeSettings(before.get(i), 1);
        }
        write(7, -1);
        awaitVisible();
        assertRefused("a", RequestFailureReason.INDEX_NOT_AVAILABLE);
        for (int i = 0; i < queues.size(); i++)
            queues.get(i).changeSettings(settings.get(i), 4);

        JsonIndexOptions options = DatabaseDescriptor.getRawConfig().json_index;
        DurationSpec.LongMillisecondsBound backoff = options.shard_rebuild_backoff;
        options.shard_rebuild_backoff = new DurationSpec.LongMillisecondsBound("3s");
        try
        {
            failRebuild();
            try (Fault retry = FaultPoints.stop(REWRITTEN_ROW))
            {
                execute("DROP INDEX " + KEYSPACE + ".by_d");
                retry.awaitHit();
                execute("DROP INDEX " + KEYSPACE + ".by_c");
            }
            Awaitility.await().atMost(1, TimeUnit.MINUTES).ignoreExceptions().until(() -> {
                awaitVisible();
                return sorted("a", 1).equals(List.of(7));
            });
            assertSorted();

            options.shard_rebuild_backoff = new DurationSpec.LongMillisecondsBound("1h");
            failRebuild();
            TableBuilds builds = docs.lifecycle().shards().pathIndexes().builds();
            assertThat(builds.waitsToRetry()).isTrue();
            execute("DROP INDEX " + KEYSPACE + ".by_a");
            assertThat(builds.waitsToRetry()).isFalse();
        }
        finally
        {
            options.shard_rebuild_backoff = backoff;
        }
    }

    /** The drop of the last path index ends no rebuild of the document index. */
    @Test
    public void testDropOfTheLastPathIndexBesideARebuild() throws Throwable
    {
        createPathIndex("by_a", "a");
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
        LiveShards shards = docs.lifecycle().shards();
        Future<?> rebuild;
        try (Fault build = FaultPoints.stop(BUILD_ROW))
        {
            rebuild = docs.rebuild();
            build.awaitHit();
            execute("DROP INDEX " + KEYSPACE + ".by_a");
            assertThat(rebuild.isDone()).isFalse();
        }
        rebuild.get(1, TimeUnit.MINUTES);
        assertServes(shards);

        // one that failed and waits for its next try
        createPathIndex("by_a", "a");
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
        JsonIndexOptions options = DatabaseDescriptor.getRawConfig().json_index;
        DurationSpec.LongMillisecondsBound backoff = options.shard_rebuild_backoff;
        options.shard_rebuild_backoff = new DurationSpec.LongMillisecondsBound("1h");
        try
        {
            try (Fault build = FaultPoints.fail(BUILD_ROW, () -> new IllegalStateException("bad row")))
            {
                Future<?> failed = docs.rebuild();
                assertThatThrownBy(() -> failed.get(1, TimeUnit.MINUTES)).hasMessageContaining("bad row");
            }
            execute("DROP INDEX " + KEYSPACE + ".by_a");
            assertThat(shards.builds().waitsToRetry()).isTrue();
        }
        finally
        {
            options.shard_rebuild_backoff = backoff;
        }
        docs.rebuild().get(1, TimeUnit.MINUTES);
        assertServes(shards);
    }

    private void assertServes(LiveShards shards) throws Exception
    {
        awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
        assertThat(docs.lifecycle().shards()).isSameAs(shards);
        awaitVisible();
        assertThat(matches()).isEqualTo(ROWS);
        assertThat(sorted("b")).hasSize(ROWS);
    }

    private void failRebuild() throws Exception
    {
        try (Fault build = FaultPoints.fail(REWRITTEN_ROW, () -> new IllegalStateException("bad row")))
        {
            Future<?> rebuild = index("by_a").rebuild();
            assertThatThrownBy(() -> rebuild.get(1, TimeUnit.MINUTES)).hasMessageContaining("bad row");
        }
    }

    /** The stop of the build of one index holds neither those created after its drop nor those created beside it. */
    @Test
    public void testIndexCreatedAfterAStoppedBuild() throws Throwable
    {
        for (boolean isDropped : new boolean[]{ true, false })
        {
            try (Fault build = FaultPoints.stop(REWRITTEN_ROW))
            {
                createPathIndex("by_a", "a");
                build.awaitHit();
                CompactionManager.instance.stopCompaction("INDEX_MAINTENANCE");
            }
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> CompactionManager.instance.active.getTableOperations().isEmpty());
            assertThat(status("by_a")).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
            if (isDropped)
                execute("DROP INDEX " + KEYSPACE + ".by_a");
            createPathIndex("by_d", "c.d");
            awaitStatus("by_d", Index.Status.BUILD_SUCCEEDED);
            assertThat(sorted("c.d")).hasSize(ROWS);
            execute("DROP INDEX " + KEYSPACE + ".by_d");
        }
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
        assertSorted();
    }

    /** An index created while the build of a dropped one waits for its next try does not wait with it. */
    @Test
    public void testIndexCreatedAfterAFailedBuild() throws Throwable
    {
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        DurationSpec.LongMillisecondsBound backoff = settings.shard_rebuild_backoff;
        settings.shard_rebuild_backoff = new DurationSpec.LongMillisecondsBound("1h");
        try
        {
            try (Fault build = FaultPoints.fail(REWRITTEN_ROW, () -> new IllegalStateException("bad row")))
            {
                createPathIndex("by_a", "a");
                Awaitility.await().atMost(1, TimeUnit.MINUTES)
                          .until(() -> docs.lifecycle().shards().failedBuilds() > 0);
            }
            execute("DROP INDEX " + KEYSPACE + ".by_a");
            createPathIndex("by_d", "c.d");
            awaitStatus("by_d", Index.Status.BUILD_SUCCEEDED);
        }
        finally
        {
            settings.shard_rebuild_backoff = backoff;
        }
    }

    /** The build of an index ends with its drop, but not when it is also that of another one. */
    @Test
    public void testDropEndsTheBuild() throws Throwable
    {
        for (boolean hasOther : new boolean[]{ false, true })
        {
            long changes;
            try (Fault build = FaultPoints.stop(REWRITTEN_ROW))
            {
                createPathIndex("by_a", "a");
                build.awaitHit();
                if (hasOther)
                    createPathIndex("by_d", "c.d");
                awaitVisible();
                changes = appliedChanges();
                execute("DROP INDEX " + KEYSPACE + ".by_a");
            }
            if (hasOther)
            {
                awaitStatus("by_d", Index.Status.BUILD_SUCCEEDED);
                assertThat(sorted("c.d")).hasSize(ROWS);
                continue;
            }
            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> CompactionManager.instance.active.getTableOperations().isEmpty());
            awaitVisible();
            // the row that each scan had read, at most
            assertThat(appliedChanges() - changes).isLessThanOrEqualTo(docs.lifecycle().shards().shards().size());
        }
    }

    /** The commit that names an index is made after the index is reported built: a crash before it loses only that. */
    @Test
    public void testCrashBeforeTheCommitOfABuiltIndex() throws Throwable
    {
        flush();
        awaitCommitted(Map.of());
        LiveShards shards = docs.lifecycle().shards();
        try (Fault commit = FaultPoints.stop(COMMIT))
        {
            createPathIndex("by_a", "a");
            awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
            assertSorted();
            commit.awaitHit();
            // what a node that crashes now finds in the files
            assertThat(committed()).containsExactly(Map.of());
        }
        awaitCommitted(Map.of("by_a", nonce("by_a")));

        // as when only some of the shards had made that commit
        Map<String, String> declared = Map.of("by_a", nonce("by_a"));
        List<ShardQueue> queues = shards.queues().queues();
        assertThat(queues.size()).isGreaterThan(1);
        queues.get(0).changePathIndexes(Map.of());
        shards.pathIndexes().close();
        AtomicBoolean ended = new AtomicBoolean();
        PathIndexes opened = pathIndexes(shards, declared, ended);
        assertThat(opened.isBuilt(declared.get("by_a"))).isFalse();
        opened.buildMissing();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).untilTrue(ended);
        assertThat(opened.isBuilt(declared.get("by_a"))).isTrue();
        awaitCommitted(declared);
        opened.close();
    }

    private void createTextIndex(String name, String paths, String analyzer) throws Throwable
    {
        execute("CREATE CUSTOM INDEX " + name + " ON %s (doc) USING 'JsonIndex' WITH OPTIONS = {'path': '" + paths +
                "', 'index_analyzer': '" + analyzer + "'}");
    }

    private Set<Integer> matches(String paths, String text)
    {
        Set<Integer> keys = new HashSet<>();
        for (Row row : executeNet("SELECT k FROM %s WHERE expr(docs, '{\"filter\": " + match(paths, text) + "}')"))
            keys.add(row.getInt("k"));
        return keys;
    }

    private static String match(String paths, String text)
    {
        return "{\"" + paths + "\": {\"$match\": \"" + text + "\"}}";
    }

    /** Each value of {@code a} is a word of the text of its row. */
    private void assertWordsFound(String paths) throws Exception
    {
        awaitVisible();
        assertThat(matches(paths, "every")).isEqualTo(rows.keySet());
        for (int a = 0; a < 12; a++)
        {
            Set<Integer> expected = new HashSet<>();
            for (Map.Entry<Integer, Integer> row : rows.entrySet())
            {
                if (row.getValue() == a)
                    expected.add(row.getKey());
            }
            assertThat(matches(paths, "WORD" + a + ", every")).as("word %d", a).isEqualTo(expected);
        }
        // a document made without the index is counted among those without the word
        long others = rows.values().stream().filter(a -> a != 1).count();
        assertThat(executeNet("SELECT json_index_count(doc) FROM %s WHERE expr(docs, '{\"filter\": {\"$not\": " +
                              match(paths, "word1") + "}}')").one().getLong(0)).isEqualTo(others);
    }

    /**
     * An index with an analyzer is built and dropped as one that makes a path sortable.
     */
    @Test
    public void testIndexWithAnAnalyzer() throws Throwable
    {
        assertThatThrownBy(() -> matches("t", "every")).hasMessageContaining("No path index with an analyzer");
        try (Fault build = FaultPoints.stop(REWRITTEN_ROW))
        {
            createTextIndex("words", "t, u.*", "standard");
            build.awaitHit();
            assertThatThrownBy(() -> matches("t", "every"))
            .isInstanceOfSatisfying(ReadFailureException.class,
                                    e -> assertThat(e.getFailuresMap().values())
                                         .containsOnly(RequestFailureReason.INDEX_BUILD_IN_PROGRESS
                                                                           .codeForNativeProtocol()));
            for (int k = 0; k < ROWS + 50; k += 7)
                write(k, k % 13);
            execute("DELETE FROM %s WHERE k = 3");
            rows.remove(3);
            awaitVisible();
            assertThat(sorted("b")).hasSameSizeAs(rows.keySet());
        }
        for (int k = 1; k < ROWS + 100; k += 5)
            write(k, k % 17);
        awaitStatus("words", Index.Status.BUILD_SUCCEEDED);
        for (String paths : List.of("t", "t, u.*"))
            assertWordsFound(paths);
        awaitCommitted(Map.of("words", nonce("words")));

        // with a sort path built beside it, and then alone
        createPathIndex("by_a", "a");
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
        assertThat(find(match("t", "word3"), "{\"a\": 1, \"b\": 1}", 1000))
        .isEqualTo(expected(rows.keySet().stream().filter(k -> rows.get(k) == 3).collect(Collectors.toSet()),
                            Comparator.reverseOrder()));
        execute("DROP INDEX " + KEYSPACE + ".words");
        assertThatThrownBy(() -> matches("t", "every")).hasMessageContaining("No path index with an analyzer");
        for (int k = 0; k < 20; k++)
            write(k, 100 - k);
        assertSorted();

        // the documents written meanwhile lack the tokens
        createTextIndex("words", "t", "english");
        awaitStatus("words", Index.Status.BUILD_SUCCEEDED);
        awaitVisible();
        assertThat(matches("t", "word100 every")).containsExactly(0);
        assertThat(matches("t", "word5")).doesNotContain(5);
    }

    /**
     * A query that has started when its index is dropped fails: the shard can have a document without the words.
     */
    @Test
    public void testDropOfAnAnalyzerBesideAQuery() throws Throwable
    {
        for (String columns : List.of("k", "json_index_count(doc)"))
        {
            createTextIndex("words", "t", "standard");
            awaitStatus("words", Index.Status.BUILD_SUCCEEDED);
            CompletableFuture<ResultSet> query;
            try (Fault search = FaultPoints.stop(SEARCHED_SHARD))
            {
                String text = "SELECT " + columns + " FROM %s WHERE expr(docs, '{\"filter\": " +
                              match("t", "every") + "}')";
                query = CompletableFuture.supplyAsync(() -> executeNet(text));
                search.awaitHit();
                execute("DROP INDEX " + KEYSPACE + ".words");
                for (int k = 0; k < ROWS; k++)
                    write(k, k % 10);
                awaitVisible();
            }
            assertThatThrownBy(() -> query.get(1, TimeUnit.MINUTES)).as(columns)
            .hasCauseInstanceOf(ReadFailureException.class)
            .satisfies(e -> assertThat(((ReadFailureException) e.getCause()).getFailuresMap().values())
                            .containsOnly(RequestFailureReason.INDEX_NOT_AVAILABLE.codeForNativeProtocol()));
        }
    }

    private static List<Integer> expected(Set<Integer> keys, Comparator<Integer> order)
    {
        List<Integer> sorted = new ArrayList<>(keys);
        sorted.sort(order);
        return sorted;
    }

    @Test
    public void testDocumentsOfPurgedDeletionsWithAnAnalyzer() throws Throwable
    {
        createDocumentsOfPurgedDeletions("'path': 't', 'index_analyzer': 'standard'");
        index("by_a").rebuild().get(1, TimeUnit.MINUTES);
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
        assertThat(documents()).isEqualTo(rows.size());
        assertWordsFound("t");
    }

    /** Of two that are created at once, the one that loses is built when the other is dropped. */
    @Test
    public void testTwoAnalyzersOfAValue() throws Throwable
    {
        createTextIndex("words", "t, u", "standard");
        awaitStatus("words", Index.Status.BUILD_SUCCEEDED);
        injectIndex("again", Map.of("path", "*", "index_analyzer", "standard"));
        IndexMetadata first = index("words").getIndexMetadata();
        IndexMetadata second = index("again").getIndexMetadata();
        String winner = first.id.compareTo(second.id) < 0 ? "words" : "again";
        String loser = winner.equals("words") ? "again" : "words";
        awaitStatus(winner, Index.Status.BUILD_SUCCEEDED);
        awaitStatus(loser, Index.Status.BUILD_FAILED);
        assertWordsFound(winner.equals("words") ? "t" : "*");
        // the loser gets its values back: no other index takes them
        assertThatThrownBy(() -> createTextIndex("third", winner.equals("words") ? "c" : "t", "standard"))
        .hasMessageContaining("The index " + (winner.equals("words") ? "again analyzes" : ""))
        .hasMessageContaining("which overlap");
        assertThatThrownBy(() -> matches(winner.equals("words") ? "*" : "t", "every"))
        .hasMessageContaining("The paths must be written as a path index with an analyzer has them");

        execute("DROP INDEX " + KEYSPACE + '.' + winner);
        awaitStatus(loser, Index.Status.BUILD_SUCCEEDED);
        assertWordsFound(loser.equals("words") ? "t" : "*");
    }

    /** Of two indexes created at once for a path, the one that loses is built when the other is dropped. */
    @Test
    public void testTwoIndexesOfAPath() throws Throwable
    {
        createPathIndex("by_a", "a");
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
        injectPathIndex("again", "a");
        IndexMetadata first = index("by_a").getIndexMetadata();
        IndexMetadata second = index("again").getIndexMetadata();
        String winner = first.id.compareTo(second.id) < 0 ? "by_a" : "again";
        String loser = winner.equals("by_a") ? "again" : "by_a";
        awaitStatus(winner, Index.Status.BUILD_SUCCEEDED);
        awaitStatus(loser, Index.Status.BUILD_FAILED);
        assertThatThrownBy(() -> index(loser).rebuild().get(1, TimeUnit.MINUTES))
        .hasMessageContaining("cannot be rebuilt: The path 'a' belongs to the index " + winner);
        assertThat(index(loser).status().failure())
        .isEqualTo("The path 'a' belongs to the index " + winner + " of the table: drop this index");
        assertSorted();

        try (Fault build = FaultPoints.stop(REWRITTEN_ROW))
        {
            execute("DROP INDEX " + KEYSPACE + '.' + winner);
            build.awaitHit();
            assertThat(status(loser)).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
            assertSortRefused();
        }
        awaitStatus(loser, Index.Status.BUILD_SUCCEEDED);
        assertSorted();
    }

    /** Adds the index to the schema as one that comes from another node, without its validation. */
    private void injectPathIndex(String name, String path)
    {
        injectIndex(name, Map.of("path", path, "sortable", "true"));
    }

    private void injectIndex(String name, Map<String, String> namesAndValues)
    {
        TableMetadata table = currentTableMetadata();
        Map<String, String> added = new HashMap<>(namesAndValues);
        added.put("class_name", "JsonIndex");
        Map<String, String> options = IndexOptions.complete(added,
                                                            TableIndexes.of(table).documentLimits(),
                                                            Integer.MAX_VALUE);
        options.put("target", "doc");
        IndexMetadata index = IndexMetadata.fromSchemaMetadata(name, IndexMetadata.Kind.CUSTOM, options);
        TableMetadata withIndex = table.unbuild().indexes(table.indexes.with(index)).build();
        Schema.instance.transform(schema -> {
            KeyspaceMetadata keyspace = schema.getNullable(withIndex.keyspace);
            return schema.withAddedOrUpdated(keyspace.withSwapped(keyspace.tables.withSwapped(withIndex)));
        }, false);
    }

    /**
     * What the commits of the shards say decides what is built when they are opened again without a build of the
     * document index: an index whose build was interrupted, or that was created while the node was down, is missing,
     * and one that they name is not built again. The shards themselves stay open here: that one opened from its files
     * takes the names from its commit is a test of {@link IndexShard}.
     */
    @Test
    public void testShardsOpenedAgain() throws Throwable
    {
        LiveShards shards = docs.lifecycle().shards();
        try (Fault build = FaultPoints.stop(REWRITTEN_ROW))
        {
            createPathIndex("by_a", "a");
            build.awaitHit();
            // a flush commits documents of both kinds
            for (int k = 0; k < 40; k++)
                write(k, k % 3);
            flush();
            assertThat(committed()).containsExactly(Map.of());
            // the stop of the node
            shards.pathIndexes().close();
        }
        assertThat(status("by_a")).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
        Map<String, String> declared = Map.of("by_a", nonce("by_a"));

        AtomicBoolean ended = new AtomicBoolean();
        PathIndexes interrupted = pathIndexes(shards, declared, ended);
        assertThat(interrupted.isBuilt(declared.get("by_a"))).isFalse();
        interrupted.buildMissing();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).untilTrue(ended);
        assertThat(interrupted.isBuilt(declared.get("by_a"))).isTrue();
        awaitCommitted(declared);
        assertDocumentsHaveSortKeys(shards, new SortPath(declared.get("by_a"), "a"));
        interrupted.close();

        try (Fault build = FaultPoints.stop(REWRITTEN_ROW).mayBeMissed())
        {
            PathIndexes complete = pathIndexes(shards, declared, new AtomicBoolean());
            assertThat(complete.isBuilt(declared.get("by_a"))).isTrue();
            complete.buildMissing();
            assertThat(build.hits()).isZero();
            assertThat(CompactionManager.instance.active.getTableOperations().isEmpty()).isTrue();
            complete.close();
            // dropped while the node was down
            pathIndexes(shards, Map.of(), new AtomicBoolean()).close();
            awaitCommitted(Map.of());
        }
    }

    /**
     * The next start of the node goes on with a path index that the last one did not build, once it has started, and
     * does not build again one that every shard names, also when it replaces a shard.
     */
    @Test
    public void testShardsOfTheLastStart() throws Throwable
    {
        LiveShards shards = docs.lifecycle().shards();
        try (Fault build = FaultPoints.stop(REWRITTEN_ROW))
        {
            createPathIndex("by_a", "a");
            build.awaitHit();
            for (int k = 0; k < 40; k++)
                write(k, k % 3);
            flush();
            shards.pathIndexes().close();
        }
        docs.lifecycle().closeShards(false);
        String nonce = nonce("by_a");
        SortPath path = new SortPath(nonce, "a");

        AtomicBoolean ended = new AtomicBoolean();
        LiveShards started = start(ended);
        try
        {
            assertThat(started.pathIndexes().isBuilt(nonce)).isFalse();
            // the document index lacks nothing
            assertThat(started.builds().isDone()).isTrue();
            assertThat(started.pathIndexes().builds().isHeld()).isTrue();
            assertThat(ended).isFalse();
            started.startBuilds();
            Awaitility.await().atMost(1, TimeUnit.MINUTES).untilTrue(ended);
            assertThat(started.pathIndexes().isBuilt(nonce)).isTrue();
            assertThat(started.rowsReadByBuilds()).isZero();
            assertDocumentsHaveSortKeys(started, path);
        }
        finally
        {
            started.close(1, TimeUnit.MINUTES, false);
        }

        PathUtils.deleteRecursive(started.queues().queues().get(0).shardDirectory());
        try (Fault build = FaultPoints.stop(REWRITTEN_ROW).mayBeMissed())
        {
            started = start(new AtomicBoolean());
            assertThat(started.startupRebuilds()).isEqualTo(1);
            assertThat(started.pathIndexes().isBuilt(nonce)).isTrue();
            started.startBuilds();
            LiveShards replaced = started;
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> replaced.builds().isDone());
            assertThat(build.hits()).isZero();
            assertDocumentsHaveSortKeys(started, path);
        }
        finally
        {
            started.close(1, TimeUnit.MINUTES, true);
        }
    }

    /** @return the shards that the last start left, as the next one opens them; the builds wait */
    private LiveShards start(AtomicBoolean pathBuildEnded) throws Exception
    {
        LiveShards started = LiveShards.open(getCurrentColumnFamilyStore(), docs.lifecycle().view(), docs.writes(),
                                             true, reason -> {}, () -> {}, () -> pathBuildEnded.set(true), () -> {});
        assertThat(started.isResumed()).isTrue();
        started.buildPending(getCurrentColumnFamilyStore());
        return started;
    }

    private static void assertDocumentsHaveSortKeys(LiveShards shards, SortPath path) throws Exception
    {
        QueryDescription documents = QueryDescription.marked(Fields.DOCUMENT);
        QueryDescription withKey = QueryDescription.termRange(path.sortKeys, null, true, null, true);
        QueryDescription sorted = QueryDescription.and(List.of(documents, withKey));
        for (IndexShard shard : shards.shards())
        {
            try (ShardReader reader = shard.engine().acquireReader())
            {
                assertThat(reader.count(sorted, TokenIntervals.ALL, () -> false))
                .isEqualTo(reader.count(documents, TokenIntervals.ALL, () -> false));
            }
        }
    }

    private PathIndexes pathIndexes(LiveShards shards, Map<String, String> declared, AtomicBoolean ended)
    {
        return new PathIndexes(getCurrentColumnFamilyStore(), shards.queues(), shards.flushes(),
                               docs.lifecycle().view().column(), declared, () -> ended.set(true));
    }
}
