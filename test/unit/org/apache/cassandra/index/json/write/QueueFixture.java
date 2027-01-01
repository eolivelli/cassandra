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

package org.apache.cassandra.index.json.write;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.nio.ByteBuffer;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.document.DocumentSettings;
import org.apache.cassandra.index.json.engine.AppliedBatch;
import org.apache.cassandra.index.json.engine.CommitData;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.DocumentUpdate;
import org.apache.cassandra.index.json.engine.EngineSettings;
import org.apache.cassandra.index.json.engine.InMemoryMergeExecutor;
import org.apache.cassandra.index.json.engine.IoListener;
import org.apache.cassandra.index.json.engine.InMemoryShards;
import org.apache.cassandra.index.json.engine.LuceneShards;
import org.apache.cassandra.index.json.engine.MergeGuard;
import org.apache.cassandra.index.json.engine.MergeTask;
import org.apache.cassandra.index.json.engine.ShardEngine;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.engine.ShardStatistics;
import org.apache.cassandra.index.json.journal.FormatVersion;
import org.apache.cassandra.index.json.lifecycle.IndexView;
import org.apache.cassandra.index.json.metrics.WriteMetrics;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.PathTree;
import org.apache.cassandra.index.json.shard.DirectoryView;
import org.apache.cassandra.index.json.shard.DirectoryViews;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.shard.ShardCommitData;
import org.apache.cassandra.index.json.shard.ShardPaths;
import org.apache.cassandra.index.json.space.ParseSpace;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * A table with shards, in memory unless the test gives the engines, their queues and a pool of indexer threads, for
 * the tests of the queues. The engine of each shard calls the hook of the shard before it applies a batch, records
 * what it was given, and rejects the updates that the shard says.
 */
final class QueueFixture implements AutoCloseable
{
    static final Murmur3Partitioner PARTITIONER = Murmur3Partitioner.instance;
    static final String NONCE = "0123456789abcdef0123456789abcdef";
    static final TableMetadata TABLE = TableMetadata.builder("ks", "docs")
                                                    .partitioner(PARTITIONER)
                                                    .addPartitionKeyColumn("k", Int32Type.instance)
                                                    .addRegularColumn("doc", UTF8Type.instance)
                                                    .build();
    static final ColumnMetadata COLUMN = TABLE.getColumn(ByteBufferUtil.bytes("doc"));
    static final DocumentLimits LIMITS = DocumentLimits.builder().build();

    /** Called before the engine of a shard applies a batch. */
    interface Hook
    {
        void beforeApply(List<DocumentUpdate> updates) throws Exception;
    }

    /** Called before a call of the engine of a shard. */
    interface EngineHook
    {
        void run() throws Exception;
    }

    final class Shard
    {
        final Path dataDirectory;
        final Path directory;
        final IndexShard shard;
        final ShardQueue queue;
        /** Without the shard until the test gives it: nothing is published then. */
        final DirectoryViews views = sharedViews == null ? new DirectoryViews(DirectoryView.ids(1)) : sharedViews;
        final List<ShardVectors> vectors = shardVectors.get();
        final List<DocumentUpdate> applied = Collections.synchronizedList(new ArrayList<>());
        final List<String> threads = Collections.synchronizedList(new ArrayList<>());
        volatile Hook hook = updates -> {};
        volatile EngineHook commitHook = () -> {};
        /** Called once the engine has applied a batch, before the queue knows. */
        volatile EngineHook afterApply = () -> {};
        /** Called before the engine refreshes. */
        volatile EngineHook beforeRefresh = () -> {};
        /** Called before the engine deletes every document. */
        volatile EngineHook beforeDeleteAll = () -> {};
        /** The updates that the engine rejects, without giving them to the engine. */
        volatile Predicate<DocumentUpdate> reject = update -> false;
        /** What the statistics of the engine throw, when not null. */
        volatile Throwable statisticsFailure;
        /** What the engine says of its size when set, as a merge backlog that the test chooses. */
        volatile ShardStatistics statistics;
        /** What the engine throws instead of giving a reader, when not null. */
        volatile IOException readerFailure;
        /** The readers of the engine that are open. */
        final AtomicInteger openReaders = new AtomicInteger();
        /** Runs before each lookup of a reader of the engine, with its key. */
        volatile Consumer<DocumentKey> beforeLookup = key -> {};
        /** Runs before the engine gives its statistics. */
        volatile Runnable beforeStatistics = () -> {};

        Shard(Path dataDirectory, Path directory, IndexShard shard, int sortPaths)
        {
            this.dataDirectory = dataDirectory;
            this.directory = directory;
            this.shard = shard;
            this.queue = new ShardQueue(pool, shard,
                                        DocumentSettings.builder().limits(LIMITS).vectorIndexes(vectorIndexes)
                                                        .vectorPaths(vectorPaths).build(),
                                        directory, dataDirectory, views, vectors, LIMITS, sortPaths);
        }

        /** @return a key of this shard, the first from the given one on whose bucket is as asked */
        int key(int from, int bucket, int buckets)
        {
            for (int k = from; ; k++)
            {
                Token token = token(k);
                int bucketOf = Math.floorMod(Long.hashCode(token.getLongValue()), buckets);
                if (queue.slice().contains(token) && bucketOf == bucket)
                    return k;
            }
        }

        int key(int from)
        {
            return key(from, 0, 1);
        }

        /** @return the keys of the documents applied, in order */
        List<Integer> appliedKeys()
        {
            List<Integer> keys = new ArrayList<>();
            synchronized (applied)
            {
                for (DocumentUpdate update : applied)
                    keys.add(ByteBuffer.wrap(update.key().key().array()).getInt(0));
            }
            return keys;
        }
    }

    final Path root;
    final IndexerPool pool;
    final ParseSpace parseSpace;
    /** The least share of the table in {@link #writes}. */
    long tableMinimum = 1L << 20;
    /** {@code queue_space}; {@link #open} registers the table in it. */
    QueueSpace writes;
    private final ThreadFactory threads = IndexerPool.threadFactory();
    final QueueSpace refreshes;
    final QueueSpace builds;
    final List<Shard> shards = new ArrayList<>();
    final int shardCount;
    final ShardEngine.Factory factory;
    final WriteMetrics metrics = new WriteMetrics();
    /** Thrown when a thread of the pool is created, instead of creating it. */
    volatile Error threadFailure;
    TableQueues table;
    /** The heap of the version maps of the shards of the pool. */
    final AtomicLong versionMapSpace = new AtomicLong(Long.MAX_VALUE);
    /** The CPU time of the threads as the detector of stalls sees it: they use none, as if they were blocked. */
    volatile ToLongFunction<Thread> cpuTime = thread -> 0;
    /** The shares of the refresh and the build lanes, in percent. */
    final AtomicInteger refreshShare = new AtomicInteger(10);
    final AtomicInteger buildShare = new AtomicInteger(20);
    /** {@code flush_wait_timeout}, a third of which bounds the time to apply what a shard holds. */
    final AtomicLong flushWaitNanos = new AtomicLong(TimeUnit.SECONDS.toNanos(30));
    /** {@code max_merge_backlog_segments}. */
    final AtomicInteger maxBacklogSegments = new AtomicInteger(100);
    /** {@code max_mapped_files_percent}. */
    final AtomicInteger maxMappedFilesPercent = new AtomicInteger(100);
    /** The base table that refresh entries read. */
    final TestRows rows = new TestRows();
    /** The nonces of the vector indexes of the shards that {@link #addShard} adds. */
    List<String> vectorIndexes = List.of();
    int nextDirectory;
    PathTree vectorPaths = PathTree.EMPTY;
    /** Of every shard that {@link #addShard} adds, when they share a data directory. */
    DirectoryViews sharedViews;
    /** Gives each shard what writes its vectors. */
    Supplier<List<ShardVectors>> shardVectors = List::of;
    /** Of the last write of {@link #write}. */
    final AtomicLong timestamps = new AtomicLong();
    /** The memtables of the table, which {@link #open} numbers. */
    Supplier<Iterable<Memtable>> memtables = List::of;

    /**
     * @param shardCount the shards that {@link #addShard} adds, which share the ring evenly
     */
    QueueFixture(Path root, int threads, long parseSpaceBytes, long targetShardBytes, int shardCount)
    {
        this(root, threads, parseSpaceBytes, targetShardBytes, shardCount, QueueFixture::factory);
    }

    /**
     * @param engines the factory of the engines, given the listener of their I/O calls
     */
    QueueFixture(Path root,
                 int threads,
                 long parseSpaceBytes,
                 long targetShardBytes,
                 int shardCount,
                 Function<IoListener, ShardEngine.Factory> engines)
    {
        this.root = root;
        this.shardCount = shardCount;
        this.parseSpace = new ParseSpace(parseSpaceBytes);
        this.pool = new IndexerPool(threads, parseSpace, settings(targetShardBytes),
                                    thread -> cpuTime.applyAsLong(thread), this::newThread);
        this.writes = new QueueSpace(64L << 20);
        this.refreshes = new QueueSpace(1L << 20);
        this.builds = new QueueSpace(1L << 20);
        this.factory = engines.apply(pool);
    }

    private Thread newThread(Runnable task)
    {
        Error failure = threadFailure;
        if (failure != null)
            throw failure;
        return threads.newThread(task);
    }

    private IndexerPool.Settings settings(long targetShardBytes)
    {
        return new IndexerPool.Settings()
        {
            @Override
            public long targetShardBytes()
            {
                return targetShardBytes;
            }

            @Override
            public long versionMapSpace()
            {
                return versionMapSpace.get();
            }

            @Override
            public int refreshShare()
            {
                return refreshShare.get();
            }

            @Override
            public int buildShare()
            {
                return buildShare.get();
            }

            @Override
            public long flushWaitNanos()
            {
                return flushWaitNanos.get();
            }

            @Override
            public int maxMergeBacklogSegments()
            {
                return maxBacklogSegments.get();
            }

            @Override
            public int maxMappedFilesPercent()
            {
                return maxMappedFilesPercent.get();
            }
        };
    }

    /** @return a factory of in-memory shards, whose merges run at once */
    static InMemoryShards factory(IoListener listener)
    {
        return new InMemoryShards(settings(), listener, mergeExecutor());
    }

    /** @return an executor that runs every merge at once, on the thread that submits it */
    static InMemoryMergeExecutor mergeExecutor()
    {
        return new InMemoryMergeExecutor(new MergeGuard()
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
    }

    /**
     * Adds the next shard, in the order of the ring.
     */
    Shard addShard(String dataDirectory, ShardRole role, int maxPaths) throws IOException
    {
        int id = shards.size();
        return addShard(dataDirectory, role, maxPaths, new Range<>(boundary(id), boundary(id + 1)));
    }

    /**
     * Adds a shard over the whole ring, for {@link #openTable}.
     */
    Shard addWholeShard(String dataDirectory) throws IOException
    {
        Token min = PARTITIONER.getMinimumToken();
        return addShard(dataDirectory, ShardRole.SERVING, 10, new Range<>(min, min));
    }

    private Shard addShard(String dataDirectory, ShardRole role, int maxPaths, Range<Token> slice) throws IOException
    {
        int id = nextDirectory++;
        Path data = root.resolve(dataDirectory);
        Path directory = ShardPaths.shardDirectory(data, NONCE, 1, id);
        ShardCommitData first = new ShardCommitData(NONCE, FormatVersion.V1_0, 1, Map.of(), List.of(), id, List.of(),
                                                    role, slice, 200, List.of(), 0, 0);
        Shard[] made = new Shard[1];
        IndexShard shard = IndexShard.create(hooked(made), directory, first, PARTITIONER, maxPaths);
        made[0] = new Shard(data, directory, shard, 0);
        shards.add(made[0]);
        return made[0];
    }

    /** Opens a shard again that another fixture, with the same factory of engines, has committed and closed. */
    Shard openShard(Shard closed) throws IOException
    {
        Shard[] made = new Shard[1];
        IndexShard shard = IndexShard.open(hooked(made), closed.directory, PARTITIONER, 10);
        made[0] = new Shard(closed.dataDirectory, closed.directory, shard, 0);
        shards.add(made[0]);
        return made[0];
    }

    /** A factory whose engines tell the shard, made after the engine, what they apply. */
    private ShardEngine.Factory hooked(Shard[] shard)
    {
        return new ShardEngine.Factory()
        {
            @Override
            public ShardEngine create(Path directory, CommitData data, ShardRole role) throws IOException
            {
                return hook(factory.create(directory, data, role), shard);
            }

            @Override
            public ShardEngine open(Path directory, ShardRole role) throws IOException
            {
                return hook(factory.open(directory, role), shard);
            }

            @Override
            public CommitData readLastCommit(Path directory) throws IOException
            {
                return factory.readLastCommit(directory);
            }
        };
    }

    @SuppressWarnings("unchecked")
    private static ShardEngine hook(ShardEngine engine, Shard[] shard)
    {
        return (ShardEngine) Proxy.newProxyInstance(ShardEngine.class.getClassLoader(),
                                                    new Class<?>[]{ ShardEngine.class }, (proxy, method, args) -> {
            if (method.getName().equals("apply"))
            {
                List<DocumentUpdate> updates = (List<DocumentUpdate>) args[0];
                shard[0].threads.add(Thread.currentThread().getName());
                shard[0].hook.beforeApply(updates);
                shard[0].applied.addAll(updates);
                List<DocumentUpdate> accepted = new ArrayList<>();
                List<AppliedBatch.Rejection> rejections = new ArrayList<>();
                for (DocumentUpdate update : updates)
                {
                    if (shard[0].reject.test(update))
                        rejections.add(new AppliedBatch.Rejection(update, new IllegalArgumentException("test")));
                    else
                        accepted.add(update);
                }
                AppliedBatch applied = engine.apply(accepted);
                rejections.addAll(applied.rejections());
                shard[0].afterApply.run();
                return new AppliedBatch(applied.sequence(), rejections);
            }
            if (method.getName().equals("commit") && shard[0] != null)
                shard[0].commitHook.run();
            if (method.getName().equals("refresh") && shard[0] != null)
                shard[0].beforeRefresh.run();
            if (method.getName().equals("deleteAll"))
                shard[0].beforeDeleteAll.run();
            if (method.getName().equals("statistics"))
                shard[0].beforeStatistics.run();
            if (method.getName().equals("statistics") && shard[0].statisticsFailure != null)
                throw shard[0].statisticsFailure;
            if (method.getName().equals("statistics") && shard[0].statistics != null)
                return shard[0].statistics;
            if (method.getName().equals("acquireReader"))
            {
                if (shard[0].readerFailure != null)
                    throw shard[0].readerFailure;
                ShardReader reader = engine.acquireReader();
                shard[0].openReaders.incrementAndGet();
                return lookingUp(reader, shard[0]);
            }
            try
            {
                return method.invoke(engine, args);
            }
            catch (InvocationTargetException e)
            {
                throw e.getCause();
            }
        });
    }

    /** A reader that runs the hook of the shard before each lookup, and is counted until it is closed. */
    private static ShardReader lookingUp(ShardReader reader, Shard shard)
    {
        return (ShardReader) Proxy.newProxyInstance(ShardReader.class.getClassLoader(),
                                                    new Class<?>[]{ ShardReader.class }, (proxy, method, args) -> {
            if (method.getName().equals("lookup"))
                shard.beforeLookup.accept((DocumentKey) args[0]);
            if (method.getName().equals("close"))
                shard.openReaders.decrementAndGet();
            try
            {
                return method.invoke(reader, args);
            }
            catch (InvocationTargetException e)
            {
                throw e.getCause();
            }
        });
    }

    /**
     * Closes the shards that the index opened when it started, so that a test can open its own.
     */
    static void closeLiveShards(JsonIndex index) throws Exception
    {
        index.lifecycle().initialization().get();
        index.lifecycle().closeShards(false);
    }

    /**
     * One shard over the whole ring for the index of a table of the node, with its queue, whose writes are queued from
     * now on; the pool is not started. Closed by {@link #close}.
     */
    static final class OnTable implements AutoCloseable
    {
        final IndexShard shard;
        final ShardQueue queue;
        final TableQueues queues;
        private final JsonIndex index;

        OnTable(ColumnFamilyStore table, JsonIndex index, IndexerPool pool, Path data) throws IOException
        {
            this.index = index;
            IndexView view = index.lifecycle().view();
            Path directory = ShardPaths.shardDirectory(data, view.nonce(), 1, 0);
            Token min = table.getPartitioner().getMinimumToken();
            ShardCommitData first = new ShardCommitData(view.nonce(), FormatVersion.V1_0, 1, Map.of(), List.of(), 0,
                                                        List.of(), ShardRole.SERVING, new Range<>(min, min), 200,
                                                        List.of(), 0, 0);
            shard = IndexShard.create(factory(pool), directory, first, table.getPartitioner(), 10);
            queue = new ShardQueue(pool, shard, DocumentSettings.builder().limits(view.limits()).build(), directory,
                                   data, new DirectoryViews(DirectoryView.ids(1)), view.limits(), 0);
            queues = TableQueues.of(table, view, pool, 1, new WriteMetrics());
            queues.open(List.of(queue), table.getPartitioner());
            index.writes().open(queues);
        }

        @Override
        public void close() throws IOException
        {
            index.writes().close();
            shard.close();
        }
    }

    /** Empties the shards for a truncate, on this thread. */
    void truncate(long timeout, TimeUnit unit)
    {
        try
        {
            table.truncate(table.truncating(), timeout, unit, 1, 0);
        }
        catch (InterruptedException e)
        {
            throw new AssertionError(e);
        }
    }

    /** Opens the queues of the table with its shards; the pool is not started. */
    TableQueues open()
    {
        table = new TableQueues(TABLE.toString(), pool, writes.register("docs", tableMinimum),
                                refreshes.register("docs", 0), builds.register("docs", 0),
                                new MemtableEpochs(0, memtables), COLUMN, rows, metrics);
        List<ShardQueue> queues = new ArrayList<>();
        for (Shard shard : shards)
            queues.add(shard.queue);
        table.open(queues, PARTITIONER);
        return table;
    }

    /** Opens the queues of another table with these shards, which the caller closes. */
    TableQueues openTable(String name, Shard... shards)
    {
        TableQueues queues = new TableQueues(name, pool, writes.register(name, tableMinimum),
                                             refreshes.register(name, 0), builds.register(name, 0),
                                             new MemtableEpochs(0, memtables), COLUMN, rows, metrics);
        List<ShardQueue> opened = new ArrayList<>();
        for (Shard shard : shards)
            opened.add(shard.queue);
        queues.open(opened, PARTITIONER);
        return queues;
    }

    private Token boundary(int index)
    {
        if (index == 0 || index == shardCount)
            return PARTITIONER.getMinimumToken();
        long step = Long.divideUnsigned(-1L, shardCount);
        return new LongToken(Long.MIN_VALUE + step * index);
    }

    static Token token(int key)
    {
        return PARTITIONER.getToken(Int32Type.instance.decompose(key));
    }

    static PartitionUpdate update(int key, String json, long timestamp)
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(TABLE, key).timestamp(timestamp);
        builder.row().add("doc", json);
        return builder.build();
    }

    static DecoratedKey decorated(int key)
    {
        return PARTITIONER.decorateKey(Int32Type.instance.decompose(key));
    }

    /** Writes a document through a handle, as the write path does when the put returns, later than the others. */
    PreparedEntry write(int key, String json)
    {
        PreparedEntry prepared = table.prepare(update(key, json, timestamps.incrementAndGet()));
        prepared.begin();
        prepared.completed(true);
        return prepared;
    }

    @Override
    public void close() throws Exception
    {
        pool.stop();
        if (table != null)
            table.close();
        for (Shard shard : shards)
        {
            shard.views.close();
            shard.shard.close();
        }
    }

    /** @return a factory of Lucene shards, whose merges run at once */
    static ShardEngine.Factory lucene(IoListener listener)
    {
        return new LuceneShards(settings(), listener, mergeExecutor());
    }

    static EngineSettings settings()
    {
        return new EngineSettings()
        {
            @Override
            public String tableName()
            {
                return "ks.docs";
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
    }
}
