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

package org.apache.cassandra.index.json.shard;

import java.io.IOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.index.json.document.DedicatedPath;
import org.apache.cassandra.index.json.document.DedicatedPathsAccess;
import org.apache.cassandra.index.json.engine.CommitData;
import org.apache.cassandra.index.json.engine.EngineSettings;
import org.apache.cassandra.index.json.engine.InMemoryMergeExecutor;
import org.apache.cassandra.index.json.engine.InMemoryShards;
import org.apache.cassandra.index.json.engine.LuceneShards;
import org.apache.cassandra.index.json.engine.MergeGuard;
import org.apache.cassandra.index.json.engine.MergeTask;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.engine.ShardEngine;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.schema.TableMetadata;

import static org.apache.cassandra.index.json.shard.ShardCommitDataTest.NONCE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@RunWith(Parameterized.class)
public class IndexShardTest
{
    private static final Murmur3Partitioner PARTITIONER = Murmur3Partitioner.instance;
    private static final String VECTOR_INDEX = "00000000000000000000000000000001";
    private static final int MAX_PATHS = 200;

    @Parameterized.Parameter
    public boolean lucene;

    @Parameterized.Parameters(name = "lucene={0}")
    public static Collection<Object[]> engines()
    {
        return List.of(new Object[]{ false }, new Object[]{ true });
    }

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private ShardEngine.Factory factory;
    private Path directory;

    @Before
    public void createFactory() throws IOException
    {
        InMemoryMergeExecutor merges = new InMemoryMergeExecutor(new MergeGuard()
        {
            @Override
            public boolean tryStart(MergeTask task)
            {
                return true;
            }

            @Override
            public void ended(MergeTask task)
            {
            }
        });
        EngineSettings settings = new EngineSettings()
        {
            @Override
            public String tableName()
            {
                return "keyspace.table";
            }

            @Override
            public long maxSegmentBytes()
            {
                return 5L << 30;
            }

            @Override
            public int deletesPercentAllowed()
            {
                return 20;
            }

            @Override
            public int purgeMergeThresholdPercent()
            {
                return 10;
            }

            @Override
            public long maxBufferedBytes()
            {
                return 64L << 20;
            }

            @Override
            public long maxReadBytes()
            {
                return 64L << 20;
            }

            @Override
            public void readInReducedMode()
            {
            }

            @Override
            public long maxPatternTerms()
            {
                return 10_000_000;
            }

            @Override
            public void patternTermsRead(long terms)
            {
            }
        };
        factory = lucene ? new LuceneShards(settings, path -> {}, merges)
                         : new InMemoryShards(settings, path -> {}, merges);
        directory = ShardPaths.shardDirectory(folder.getRoot().toPath(), NONCE, 3, 7);
    }

    @After
    public void checkClosed() throws IOException
    {
        // nothing stays open: the shard can be opened again
        if (directory.toFile().exists())
            factory.open(directory, ShardRole.SERVING).close();
    }

    private static ShardCommitData first()
    {
        return ShardCommitDataTest.sample(ShardRole.SERVING, new Range<>(new LongToken(-10), new LongToken(10)));
    }

    @Test
    public void testCreateAndOpen() throws IOException
    {
        ShardCommitData first = first();
        try (IndexShard shard = IndexShard.create(factory, directory, first, PARTITIONER, MAX_PATHS))
        {
            assertThat(shard.lastCommit()).isEqualTo(first);
            assertThat(shard.openedCommit().maintainedVectorIndexes()).isEmpty();
            assertThat(shard.dedicatedPaths().paths()).extracting(Object::toString)
                                                      .containsExactlyElementsOf(List.of("sort declared",
                                                                                         "a:b,c\u20ac both",
                                                                                         "x declared both",
                                                                                         ""));
        }
        try (IndexShard shard = IndexShard.open(factory, directory, PARTITIONER, MAX_PATHS))
        {
            assertThat(shard.lastCommit()).isEqualTo(first);
            assertThat(shard.dedicatedPaths().find("x").isBoth()).isTrue();
        }
    }

    /**
     * Once a queue writes to the shard, its engine refuses to remove or add documents behind the queue, and does the
     * rest as before.
     */
    @Test
    public void testEngineBehindAQueueRefusesRemovalsAndAdditions() throws IOException
    {
        try (IndexShard shard = IndexShard.create(factory, directory, first(), PARTITIONER, MAX_PATHS))
        {
            // before, the removals are the engine's
            shard.engine().deleteAll();
            shard.writtenByQueue();
            ShardEngine queued = shard.engine();
            assertThatThrownBy(queued::deleteAll).isInstanceOf(UnsupportedOperationException.class);
            assertThatThrownBy(() -> queued.deleteTokens(TokenIntervals.ALL))
            .isInstanceOf(UnsupportedOperationException.class);
            assertThatThrownBy(() -> queued.deleteMatching(QueryDescription.everyDocument()))
            .isInstanceOf(UnsupportedOperationException.class);
            assertThatThrownBy(() -> queued.addShards(List.of(folder.newFolder().toPath())))
            .isInstanceOf(UnsupportedOperationException.class)
            .hasMessageContaining("queue");
            queued.refresh();
            assertThat(queued.role()).isEqualTo(ShardRole.SERVING);
            assertThat(queued.statistics().liveDocuments()).isZero();
            shard.commit(5, 100);
            assertThat(queued.failure()).isNull();
            // the engine itself, for the tests
            assertThat(shard.engineBehindTheQueue()).isNotSameAs(queued);
            assertThat(shard.engineBehindTheQueue().statistics().liveDocuments()).isZero();
        }
    }

    @Test
    public void testCommit() throws IOException
    {
        try (IndexShard shard = IndexShard.create(factory, directory, first(), PARTITIONER, MAX_PATHS))
        {
            shard.commit(5, 100);
            assertThat(shard.lastCommit()).isEqualTo(first().next(first().pathIndexes(), ShardRole.SERVING,
                                                                  first().dedicatedPaths(), 5, 100));
        }
        ShardCommitData read = ShardCommitData.read(factory.readLastCommit(directory), PARTITIONER);
        assertThat(read.bootCounter()).isEqualTo(5);
        assertThat(read.journalSequence()).isEqualTo(100);
    }

    /** The commits name the path indexes that the documents have, also once the shard is opened again. */
    @Test
    public void testCommitAfterAChangeOfThePathIndexes() throws IOException
    {
        Map<String, String> pathIndexes = Map.of("added", VECTOR_INDEX);
        try (IndexShard shard = IndexShard.create(factory, directory, first(), PARTITIONER, MAX_PATHS))
        {
            assertThat(shard.pathIndexes()).isEqualTo(first().pathIndexes());
            shard.setPathIndexes(pathIndexes);
            assertThat(shard.lastCommit().pathIndexes()).isEqualTo(first().pathIndexes());
            shard.commit(5, 100);
            assertThat(shard.lastCommit().pathIndexes()).isEqualTo(pathIndexes);
        }
        try (IndexShard shard = IndexShard.open(factory, directory, PARTITIONER, MAX_PATHS))
        {
            assertThat(shard.pathIndexes()).isEqualTo(pathIndexes);
        }
    }

    /**
     * A later release maintained a vector index in the shard; this one does not, and its next commit must say so.
     */
    @Test
    public void testVectorIndexesAreNotCopiedFromTheOpenedCommit() throws IOException
    {
        factory.create(directory, first().toCommitData(PARTITIONER, Set.of(VECTOR_INDEX)), ShardRole.SERVING).close();
        try (IndexShard shard = IndexShard.open(factory, directory, PARTITIONER, MAX_PATHS))
        {
            assertThat(shard.openedCommit().maintainedVectorIndexes()).containsExactly(VECTOR_INDEX);
            shard.commit(1, 1);
        }
        assertThat(factory.readLastCommit(directory).maintainedVectorIndexes()).isEmpty();
    }

    @Test
    public void testUnreadableCommitData() throws IOException
    {
        factory.create(directory, new CommitData(Map.of("other", "data"), Set.of()), ShardRole.SERVING).close();
        assertThatThrownBy(() -> IndexShard.open(factory, directory, PARTITIONER, MAX_PATHS))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("The commit has no entry format");
    }

    /**
     * The engine fixes the documents of a commit before it asks for its data: a path added meanwhile, for one of these
     * documents, must be in the commit.
     */
    @Test
    public void testPathsAreReadWhenTheCommitIsMade() throws IOException
    {
        AtomicReference<IndexShard> opened = new AtomicReference<>();
        ShardEngine.Factory adding = wrap(factory, (engine, method, args) -> {
            if (method.getName().equals("commit"))
                DedicatedPathsAccess.findOrAdd(opened.get().dedicatedPaths(), "added");
            return method.invoke(engine, args);
        }, null);
        try (IndexShard shard = IndexShard.create(adding, directory, first(), PARTITIONER, MAX_PATHS))
        {
            opened.set(shard);
            shard.commit(1, 1);
            assertThat(shard.lastCommit().dedicatedPaths()).extracting(DedicatedPath::path).contains("added");
        }
        assertThat(ShardCommitData.read(factory.readLastCommit(directory), PARTITIONER).dedicatedPaths())
        .extracting(DedicatedPath::path)
        .contains("added");
    }

    /** A failure once the engine is open closes it: the checks after the test open the shard again. */
    @Test
    public void testEngineIsClosedWhenOpenFails() throws IOException
    {
        IndexShard.create(factory, directory, first(), PARTITIONER, MAX_PATHS).close();
        // the commit read before opening differs from the one opened, as if a writer had committed in between
        CommitData other = first().next(first().pathIndexes(), ShardRole.SERVING, List.of(), 9, 9)
                                  .toCommitData(PARTITIONER, Set.of());
        ShardEngine.Factory changing = wrap(factory, null, other);
        assertThatThrownBy(() -> IndexShard.open(changing, directory, PARTITIONER, MAX_PATHS))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("The shard " + directory + " was committed while it was opened");
    }

    @Test
    public void testLaterMajorFormatLeavesTheShardClosed() throws IOException
    {
        factory.create(directory, new CommitData(Map.of("format", "2.0"), Set.of()), ShardRole.SERVING).close();
        assertThatThrownBy(() -> IndexShard.open(factory, directory, PARTITIONER, MAX_PATHS))
        .isInstanceOf(UnsupportedShardFormatException.class);
    }

    /**
     * @param engineHandler handles the calls of the engines that the factory makes, {@code null} to leave them
     * @param lastCommit what the factory reads as the last commit, {@code null} to read it
     */
    private static ShardEngine.Factory wrap(ShardEngine.Factory factory,
                                            @Nullable EngineHandler engineHandler,
                                            @Nullable CommitData lastCommit)
    {
        return proxy(ShardEngine.Factory.class, (proxy, method, args) -> {
            if (lastCommit != null && method.getName().equals("readLastCommit"))
                return lastCommit;
            Object result = invoke(method, factory, args);
            if (engineHandler == null || !(result instanceof ShardEngine))
                return result;
            ShardEngine engine = (ShardEngine) result;
            return proxy(ShardEngine.class, (engineProxy, engineMethod, engineArgs) -> {
                try
                {
                    return engineHandler.handle(engine, engineMethod, engineArgs);
                }
                catch (InvocationTargetException e)
                {
                    throw e.getCause();
                }
            });
        });
    }

    private interface EngineHandler
    {
        Object handle(ShardEngine engine, Method method, Object[] args) throws Throwable;
    }

    private static Object invoke(Method method, Object target, Object[] args) throws Throwable
    {
        try
        {
            return method.invoke(target, args);
        }
        catch (InvocationTargetException e)
        {
            throw e.getCause();
        }
    }

    private static <T> T proxy(Class<T> type, InvocationHandler handler)
    {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{ type }, handler));
    }

    @Test
    public void testShardDirectory()
    {
        DatabaseDescriptor.daemonInitialization();
        Path table = Path.of("data", "ks", "table-id");
        assertThat(ShardPaths.indexDirectory(table, NONCE)).isEqualTo(table.resolve("json_index").resolve(NONCE));
        TableMetadata metadata = TableMetadata.builder("ks", "table")
                                              .partitioner(PARTITIONER)
                                              .addPartitionKeyColumn("k", Int32Type.instance)
                                              .build();
        Path data = folder.getRoot().toPath().resolve("data");
        Directories directories = new Directories(metadata, new Directories.DataDirectory[]{
            new Directories.DataDirectory(data) });
        Directories.DataDirectory dataDirectory = directories.getWriteableLocations()[0];
        assertThat(ShardPaths.tableDirectory(directories, dataDirectory))
        .isEqualTo(directories.getLocationForDisk(dataDirectory).toPath())
        .startsWith(data);
        assertThat(ShardPaths.shardDirectory(table, NONCE, 3, 7)).isEqualTo(table.resolve("json_index").resolve(NONCE)
                                                                                 .resolve("3").resolve("7"));
        assertThatThrownBy(() -> ShardPaths.shardDirectory(table, "..", 3, 7))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Not a nonce: ..");
        assertThatThrownBy(() -> ShardPaths.shardDirectory(table, NONCE, -1, 7))
        .isInstanceOf(IllegalArgumentException.class);
    }
}
