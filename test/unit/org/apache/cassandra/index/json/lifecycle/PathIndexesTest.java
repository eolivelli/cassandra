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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;

import com.datastax.driver.core.Row;
import com.datastax.driver.core.exceptions.ReadFailureException;
import org.awaitility.Awaitility;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.json.JsonIndex;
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
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.shard.NodeShards;
import org.apache.cassandra.index.json.shard.ShardCommitData;
import org.apache.cassandra.index.json.write.IndexerPool;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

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
                   @BMRule(name = "the documents of a batch, made and not applied",
                           targetClass = "org.apache.cassandra.index.json.write.ShardQueue",
                           targetMethod = "applyChanges",
                           targetLocation = FaultPointRule.AT_ENTRY,
                           action = "org.apache.cassandra.index.json.fault.FaultPointRule.hit(\"" +
                                    PathIndexesTest.MADE_DOCUMENTS + "\")") })
public class PathIndexesTest extends CQLTester
{
    static final String REWRITTEN_ROW = "row read by a build of path indexes";
    static final String MADE_DOCUMENTS = "documents made and not applied";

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
        return "{\"a\": " + a + ", \"b\": " + -k + ", \"c\": {\"d\": " + k % 3 + "}}";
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

    private List<Integer> sorted(String path)
    {
        List<Integer> keys = new ArrayList<>();
        for (Row row : executeNet("SELECT k FROM %s WHERE expr(docs, '{\"sort\": {\"" + path + "\": 1}}') LIMIT 1000"))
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
        int inProgress = RequestFailureReason.INDEX_BUILD_IN_PROGRESS.codeForNativeProtocol();
        assertThatThrownBy(() -> sorted("a"))
        .isInstanceOfSatisfying(ReadFailureException.class,
                                e -> assertThat(e.getFailuresMap().values()).containsOnly(inProgress));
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
            // as an import gives them, which every query waits for
            Set<SSTableReader> live = new HashSet<>(table.getLiveSSTables());
            table.getTracker().removeUnsafe(live);
            table.addSSTables(live, OperationType.UNKNOWN);
            awaitStatus("docs", Index.Status.BUILD_SUCCEEDED);
            assertThat(docs.lifecycle().shards().builds().isDone()).isTrue();
            assertThat(matches()).isEqualTo(ROWS);
            assertThat(status("by_a")).isEqualTo(Index.Status.FULL_REBUILD_STARTED);
        }
        awaitStatus("by_a", Index.Status.BUILD_SUCCEEDED);
        assertSorted();
    }

    /**
     * What the commits of the shards say decides what is built when they are opened again without a build of the
     * document index: an index whose build was interrupted, or that was created while the node was down, is missing,
     * and one that they name is not built again.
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
