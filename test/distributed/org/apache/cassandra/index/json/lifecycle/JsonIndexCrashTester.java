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
import java.nio.file.FileSystems;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import com.google.common.base.Throwables;
import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.memtable.Flushing;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.engine.FaultDirectory;
import org.apache.cassandra.index.json.engine.LuceneShards;
import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultPointInjector;
import org.apache.cassandra.index.json.fault.FaultPoints;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.fault.FaultyFileSystem;
import org.apache.cassandra.index.json.fault.FileFaults;
import org.apache.cassandra.index.json.fault.NodeCrash;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.index.json.write.TableQueues;
import org.apache.lucene.store.Directory;
import org.awaitility.Awaitility;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.config.CassandraRelevantProperties.SUPERUSER_SETUP_DELAY_MS;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * For the tests that crash a node with a JSON index. The nodes that a test closes stay in the heap of its JVM, so these
 * tests are in several classes.
 */
public abstract class JsonIndexCrashTester extends TestBaseImpl
{
    static final String TABLE = KEYSPACE + ".docs";
    static final String CREATE_INDEX = "CREATE CUSTOM INDEX docs_index ON " + TABLE +
                                       " (doc) USING 'JsonIndex' WITH OPTIONS = {'sort_paths': 'n'}";
    static final String FILTERED = "SELECT k FROM " + TABLE +
                                   " WHERE expr(docs_index, '{\"filter\": {\"a\": 1}}')";
    private static final String EVERYTHING = "SELECT k, doc FROM " + TABLE + " WHERE expr(docs_index, '{}')";
    private static final String COUNT = "SELECT json_index_count(doc) FROM " + TABLE + " WHERE expr(docs_index, '{}')";
    private static final String SORTED = "SELECT k FROM " + TABLE +
                                         " WHERE expr(docs_index, '{\"sort\": {\"n\": 1}}') LIMIT 1000";
    static final int ROWS = 300;
    /** How many keys {@link #writeKinds} writes. */
    static final int KINDS = 40;

    static final String BUILD_ROW = "row of a build on node ";
    static final String TRUNCATE = "truncate of the queues on node ";
    static final String FLUSH = "writer of a flush on node ";
    static final String COMPACTION = "end of the writes of a compaction on node ";
    static final String COMPACTION_RECORDED = "record of a compaction on node ";
    static final String COMPACTION_COMMITTED = "commit of a compaction on node ";
    static final String RECORDS_CLOSED = "end of the records of the sstables on node ";
    static final String JOURNAL = "write to the journal on node ";
    static final String PLACEHOLDERS_ROUND = "round of the placeholders on node ";

    private static WithProperties properties;

    @Rule
    public FaultRule faults = new FaultRule();

    final FaultyFileSystem disk = FaultyFileSystem.create(FileSystems.getDefault(), new FileFaults());
    /** The value of {@code a} of each row with a document, by key. */
    final Map<Integer, Integer> rows = new TreeMap<>();
    /** The keys of the rows without a document. */
    final Set<Integer> withoutDocument = new TreeSet<>();

    @BeforeClass
    public static void setProperties()
    {
        // the default role is created at each start, not 10 seconds later, when the node may stop: a write to the
        // closed commit log would hold the stop
        properties = FaultyFileSystem.properties().set(SUPERUSER_SETUP_DELAY_MS, 0);
    }

    @AfterClass
    public static void restoreProperties()
    {
        properties.close();
    }

    Cluster start(int nodes, int replicas) throws Exception
    {
        return start(nodes, replicas, Map.of());
    }

    Cluster start(int nodes, int replicas, Map<String, Object> settings) throws Exception
    {
        Path root = NodeCrash.createRoot(disk);
        Cluster cluster = Cluster.build(nodes)
                                 .withRoot(root)
                                 .withConfig(config -> {
                                     NodeCrash.configure(config);
                                     config.with(NETWORK, GOSSIP)
                                           .set("hinted_handoff_enabled", false)
                                           .set("storage_compatibility_mode", "NONE")
                                           .set("json_index", Map.of("allow_create", true));
                                     settings.forEach(config::set);
                                 })
                                 .withInstanceInitializer(JsonIndexCrashTester::initialize)
                                 .start();
        cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', " +
                             "'replication_factor': " + replicas + '}');
        cluster.schemaChange("CREATE TABLE " + TABLE + " (k int PRIMARY KEY, doc text)");
        return cluster;
    }

    static void initialize(ClassLoader loader, int node)
    {
        NodeCrash.initialize(loader);
        FaultPointInjector.of(TableQueues.class)
                          .before("enqueueBuild", BUILD_ROW + node)
                          .before("truncate", TRUNCATE + node)
                          .install(loader);
        FaultPointInjector.of(Flushing.class).before("createFlushWriter", FLUSH + node).install(loader);
        FaultPointInjector.of("org.apache.cassandra.index.json.lifecycle.SSTableRecords")
                          .before("committing", COMPACTION + node)
                          .after("committing", COMPACTION_RECORDED + node)
                          .before("changed", COMPACTION_COMMITTED + node)
                          .after("close", RECORDS_CLOSED + node)
                          .install(loader);
        FaultPointInjector.of("org.apache.cassandra.index.json.journal.JournalCopy")
                          .before("write", JOURNAL + node)
                          .install(loader);
        FaultPointInjector.of("org.apache.cassandra.index.json.write.PlaceholderRefresh$ShardRounds")
                          .before("round", PLACEHOLDERS_ROUND + node)
                          .install(loader);
        new ByteBuddy().redefine(LuceneShards.class)
                       .method(named("openLuceneDirectory"))
                       .intercept(MethodDelegation.to(CrashableDirectories.class))
                       .make()
                       .load(loader, ClassLoadingStrategy.Default.INJECTION);
    }

    /** Lucene cannot map the files of the file system that crashes. */
    public static class CrashableDirectories
    {
        public static Directory open(Path path) throws IOException
        {
            return new FaultDirectory(path);
        }
    }

    void insert(Cluster cluster, int from, int to)
    {
        for (int key = from; key < to; key++)
            write(cluster, key, key % 2);
    }

    static String document(int key, int value)
    {
        return "{\"a\": " + value + ", \"n\": " + -key + ", \"m\": " + key + '}';
    }

    void write(Cluster cluster, int key, int value)
    {
        write(cluster, key, value, 0);
    }

    /** @param ttl in seconds, 0 for none; a row with one second has expired when a test compares */
    void write(Cluster cluster, int key, int value, int ttl)
    {
        cluster.coordinator(1).execute("INSERT INTO " + TABLE + " (k, doc) VALUES (?, ?) USING TTL " + ttl, ALL, key,
                                       document(key, value));
        withoutDocument.remove(key);
        if (ttl == 1)
            rows.remove(key);
        else
            rows.put(key, value);
    }

    /**
     * Writes {@link #KINDS} rows, then an expired version of some, one that expires later of others, a deletion, and
     * no document.
     */
    void writeKinds(Cluster cluster, int from)
    {
        insert(cluster, from, from + KINDS);
        for (int key = from; key < from + KINDS; key += 5)
        {
            write(cluster, key, 1, 1);
            write(cluster, key + 1, key % 2, 100_000);
            delete(cluster, key + 2);
            cluster.coordinator(1).execute("UPDATE " + TABLE + " SET doc = null WHERE k = ?", ALL, key + 3);
            rows.remove(key + 3);
            withoutDocument.add(key + 3);
        }
    }

    void delete(Cluster cluster, int key)
    {
        cluster.coordinator(1).execute("DELETE FROM " + TABLE + " WHERE k = ?", ALL, key);
        rows.remove(key);
        withoutDocument.remove(key);
    }

    /** Rows in sstables, and changes of some of them in the commit log only. */
    void createRows(Cluster cluster, IInvokableInstance node)
    {
        cluster.schemaChange(CREATE_INDEX);
        awaitBuilt(cluster);
        cluster.forEach(each -> each.nodetoolResult("disableautocompaction", KEYSPACE).asserts().success());
        insert(cluster, 0, ROWS);
        writeKinds(cluster, 1000);
        cluster.forEach(each -> each.flush(KEYSPACE));
        for (int key = 0; key < ROWS; key += 7)
            delete(cluster, key);
        NodeCrash.writeCommitLog(node, true);
    }

    /** Stops the node where the operation reaches the point. */
    void crash(Cluster cluster, IInvokableInstance node, String point, CrashKind kind, Runnable operation)
    throws Exception
    {
        try (Fault reached = FaultPoints.stop(point + node.config().num()))
        {
            CompletableFuture<Void> running = CompletableFuture.runAsync(operation);
            reached.awaitHit();
            NodeCrash.crash(cluster, node, disk, kind, reached);
            running.handle((result, failure) -> null).get(2, TimeUnit.MINUTES);
        }
    }

    static List<Integer> keys(Object[][] rows)
    {
        List<Integer> keys = new ArrayList<>();
        for (Object[] row : rows)
            keys.add((Integer) row[0]);
        return keys;
    }

    static String sort(String path)
    {
        return "SELECT k FROM " + TABLE + " WHERE expr(docs_index, '{\"filter\": {\"a\": 1}, \"sort\": {\"" +
               path + "\": 1}}') LIMIT 1000";
    }

    static Object[][] sorted(Cluster cluster, String path)
    {
        return sorted(cluster, 1, path, ONE);
    }

    static Object[][] sorted(Cluster cluster, int coordinator, String path, ConsistencyLevel level)
    {
        return cluster.coordinator(coordinator).execute(sort(path), level);
    }

    /** @return the keys of the rows that match, in the order of the sort: from the highest one down */
    List<Integer> expected()
    {
        List<Integer> expected = new ArrayList<>();
        rows.forEach((key, value) -> {
            if (value == 1)
                expected.add(0, key);
        });
        return expected;
    }

    void assertAnswers(Cluster cluster)
    {
        assertAnswers(cluster, 1, ONE);
    }

    /**
     * Checks that the table has exactly the rows that the test expects, and that the first answers of the index that
     * are not refused have all of them, with their documents: without a filter, with one, and sorted.
     *
     * @param level of the filters; a sort takes no lower one than a quorum when there are several replicas
     */
    void assertAnswers(Cluster cluster, int coordinator, ConsistencyLevel level)
    {
        assertRows(cluster, coordinator, level);
        assertCount(cluster, coordinator);
    }

    /** As {@link #assertAnswers(Cluster, int, ConsistencyLevel)}, but for the count. */
    void assertRows(Cluster cluster, int coordinator, ConsistencyLevel level)
    {
        Map<Integer, String> table = documents(cluster.coordinator(coordinator)
                                                      .execute("SELECT k, doc FROM " + TABLE, ALL));
        assertThat(table.keySet()).containsAll(withoutDocument);
        for (int key : withoutDocument)
            assertThat(table.remove(key)).isNull();
        Map<Integer, String> expected = new TreeMap<>();
        rows.forEach((key, value) -> expected.put(key, document(key, value)));
        assertThat(table).isEqualTo(expected);

        assertThat(documents(awaitAnswer(() -> cluster.coordinator(coordinator).execute(EVERYTHING, level))))
        .isEqualTo(table);
        assertThat(keys(awaitAnswer(() -> cluster.coordinator(coordinator).execute(FILTERED, level))))
        .containsExactlyInAnyOrderElementsOf(expected());
        assertThat(keys(awaitAnswer(() -> sorted(cluster, coordinator, "n", ALL)))).isEqualTo(expected());
        List<Integer> descending = new ArrayList<>(table.keySet());
        Collections.reverse(descending);
        assertThat(keys(awaitAnswer(() -> cluster.coordinator(coordinator).execute(SORTED, ALL))))
        .isEqualTo(descending);
    }

    /**
     * The count reads few rows, so it has the documents that the index holds for rows that are deleted or expired. It is
     * of what the index has made visible, some time after the writes.
     */
    private void assertCount(Cluster cluster, int coordinator)
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .untilAsserted(() -> assertThat(awaitAnswer(() -> cluster.coordinator(coordinator)
                                                                           .execute(COUNT, ONE))[0][0])
                                       .isEqualTo((long) rows.size()));
    }

    private static Map<Integer, String> documents(Object[][] rows)
    {
        Map<Integer, String> documents = new TreeMap<>();
        for (Object[] row : rows)
            documents.put((Integer) row[0], (String) row[1]);
        assertThat(documents).hasSize(rows.length);
        return documents;
    }

    interface Query
    {
        Object[][] execute();
    }

    static Object[][] awaitAnswer(Query query)
    {
        return Awaitility.await().atMost(2, TimeUnit.MINUTES).until(() -> {
            try
            {
                return query.execute();
            }
            catch (Throwable t)
            {
                assertThat(Throwables.getStackTraceAsString(t)).containsAnyOf("INDEX_BUILD_IN_PROGRESS",
                                                                              "IndexBuildInProgressException");
                return null;
            }
        }, answer -> answer != null);
    }

    /** Makes the last commit of the shards have the acknowledged writes. */
    static void commitShards(IInvokableInstance node)
    {
        refresh(node);
        node.runOnInstance(() -> index().lifecycle().shards().flushes().requestCommits());
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> node.callOnInstance(() -> {
            for (ShardQueue queue : index().lifecycle().shards().queues().queues())
            {
                if (queue.committedChanges() < queue.appliedChanges())
                    return false;
            }
            return true;
        }));
    }

    static long placeholders(IInvokableInstance node)
    {
        return node.callOnInstance(() -> index().lifecycle().shards().placeholders());
    }

    static JsonIndex index()
    {
        return (JsonIndex) Keyspace.open(KEYSPACE).getColumnFamilyStore("docs").indexManager
                                   .getIndexByName("docs_index");
    }

    static void awaitBuilt(Cluster cluster)
    {
        awaitAnswer(() -> cluster.coordinator(1).execute(FILTERED, ONE));
    }

    /** Makes the acknowledged writes visible to the index, so that its next commit has them. */
    static void refresh(IInvokableInstance node)
    {
        node.runOnInstance(() -> {
            for (ShardQueue queue : index().lifecycle().shards().queues().queues())
            {
                try
                {
                    queue.barrier().await(1, TimeUnit.MINUTES);
                }
                catch (InterruptedException e)
                {
                    throw new AssertionError(e);
                }
            }
        });
    }

    static long rowsRead(IInvokableInstance node)
    {
        return node.callOnInstance(() -> index().lifecycle().shards().rowsReadByBuilds());
    }

    static long rebuilds(IInvokableInstance node)
    {
        return node.callOnInstance(() -> index().lifecycle().shards().startupRebuilds());
    }

    static void assertNoRebuild(IInvokableInstance node)
    {
        assertThat(rebuilds(node)).isZero();
        assertThat(node.logs().grep("is built again from the (whole )?table").getResult()).isEmpty();
    }
}
