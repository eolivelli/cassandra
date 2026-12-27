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
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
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
import org.apache.cassandra.index.json.fault.FaultPointInjector;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.fault.FaultyFileSystem;
import org.apache.cassandra.index.json.fault.FileFaults;
import org.apache.cassandra.index.json.fault.NodeCrash;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.index.json.write.TableQueues;
import org.apache.lucene.store.Directory;
import org.awaitility.Awaitility;

import static net.bytebuddy.matcher.ElementMatchers.named;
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
    static final int ROWS = 300;

    static final String BUILD_ROW = "row of a build on node ";
    static final String TRUNCATE = "truncate of the queues on node ";
    static final String FLUSH = "writer of a flush on node ";

    private static WithProperties properties;

    @Rule
    public FaultRule faults = new FaultRule();

    final FaultyFileSystem disk = FaultyFileSystem.create(FileSystems.getDefault(), new FileFaults());
    /** The value of {@code a} of each row, by key. */
    final Map<Integer, Integer> rows = new TreeMap<>();

    @BeforeClass
    public static void syncFiles()
    {
        properties = FaultyFileSystem.properties();
    }

    @AfterClass
    public static void restoreProperties()
    {
        properties.close();
    }

    Cluster start(int nodes, int replicas) throws Exception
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

    void write(Cluster cluster, int key, int value)
    {
        cluster.coordinator(1).execute("INSERT INTO " + TABLE + " (k, doc) VALUES (?, ?)", ALL, key,
                                       "{\"a\": " + value + ", \"n\": " + -key + ", \"m\": " + key + '}');
        rows.put(key, value);
    }

    void delete(Cluster cluster, int key)
    {
        cluster.coordinator(1).execute("DELETE FROM " + TABLE + " WHERE k = ?", ALL, key);
        rows.remove(key);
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

    /** Checks the first answers that are not refused as the index is not built. */
    void assertAnswers(Cluster cluster)
    {
        assertThat(keys(awaitAnswer(() -> cluster.coordinator(1).execute(FILTERED, ONE))))
        .containsExactlyInAnyOrderElementsOf(expected());
        assertThat(keys(awaitAnswer(() -> sorted(cluster, "n")))).isEqualTo(expected());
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
