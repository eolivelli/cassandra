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
package org.apache.cassandra.index.json.read;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.function.Predicate;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.TableNotFoundException;
import org.apache.cassandra.index.json.document.DocumentBuilder;
import org.apache.cassandra.index.json.document.DocumentSettings;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.DocumentUpdate;
import org.apache.cassandra.index.json.engine.EngineProbe;
import org.apache.cassandra.index.json.engine.InMemoryMergeExecutor;
import org.apache.cassandra.index.json.engine.LuceneShards;
import org.apache.cassandra.index.json.engine.MergeGuard;
import org.apache.cassandra.index.json.engine.MergeTask;
import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.index.json.engine.ShardEngine;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.journal.FormatVersion;
import org.apache.cassandra.index.json.shard.DirectoryView;
import org.apache.cassandra.index.json.shard.DirectoryViews;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.shard.ShardCommitData;
import org.apache.cassandra.index.json.shard.ShardPaths;
import org.apache.cassandra.index.json.shard.TableEngineSettings;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.concurrent.Ref;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The views that the data directories publish, and those that a search takes, on shards of Lucene without a table.
 */
public class SearchViewsTest
{
    private static final Murmur3Partitioner PARTITIONER = Murmur3Partitioner.instance;
    private static final LongToken MIN = PARTITIONER.getMinimumToken();
    private static final String NONCE = "0123456789abcdef0123456789abcdef";
    private static final TableMetadata TABLE = TableMetadata.builder("ks", "docs")
                                                            .partitioner(PARTITIONER)
                                                            .addPartitionKeyColumn("k", Int32Type.instance)
                                                            .build();

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private ShardEngine.Factory factory;
    private final List<IndexShard> opened = new ArrayList<>();
    private final LongSupplier ids = DirectoryView.ids(7);
    private final DirectoryViews first = new DirectoryViews(ids);
    private final DirectoryViews second = new DirectoryViews(ids);
    /** What {@link #shards} gives. */
    private final List<IndexShard> serving = new CopyOnWriteArrayList<>();
    private final AtomicInteger nextKey = new AtomicInteger();

    private final ReadShards shards = new ReadShards()
    {
        @Override
        public List<IndexShard> shards()
        {
            return serving;
        }

        @Override
        public List<DirectoryViews> views()
        {
            return List.of(first, second);
        }

        @Override
        public UnbuiltTokens unbuilt()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public DocumentSettings documentSettings()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public WrittenKeys writtenSinceRefresh(IndexShard shard)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public org.apache.cassandra.utils.concurrent.Future<?> awaitVisible(Predicate<IndexShard> read,
                                                                            long sinceNanos,
                                                                            long deadlineNanos)
        {
            throw new UnsupportedOperationException();
        }
    };

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void createFactory()
    {
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        factory = new LuceneShards(new TableEngineSettings("ks.docs", settings, () -> 1), path -> {},
                                   new InMemoryMergeExecutor(new MergeGuard()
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
                                   }));
    }

    /** Whatever a test did, the last view of a directory and the engine are all that keeps a reader open. */
    @After
    public void checkNoReaderIsLeft() throws IOException
    {
        first.close();
        second.close();
        for (IndexShard shard : opened)
        {
            shard.close();
            assertThat(EngineProbe.openViews(shard.engine())).as(shard.toString()).isZero();
        }
    }

    private static ShardCommitData data(long id, Range<Token> slice)
    {
        return new ShardCommitData(NONCE, FormatVersion.V1_0, 1, Map.of(), List.of(), id, List.of(), ShardRole.SERVING,
                                   slice, 200, List.of(), 1, 0);
    }

    private IndexShard shard(long id) throws IOException
    {
        return shard(folder.getRoot().toPath(), id);
    }

    private IndexShard shard(Path dataDirectory, long id) throws IOException
    {
        Path directory = ShardPaths.shardDirectory(dataDirectory, NONCE, 1, id);
        IndexShard shard = IndexShard.create(factory, directory, data(id, new Range<>(MIN, MIN)), PARTITIONER, 10);
        opened.add(shard);
        return shard;
    }

    /** Applies a document that the shard does not have. */
    private void add(IndexShard shard) throws IOException
    {
        int k = nextKey.incrementAndGet();
        DocumentBuilder builder = new DocumentBuilder(DocumentSettings.builder().build(), shard.dedicatedPaths());
        DocumentKey key = DocumentBuilder.key(Int32Type.instance.decompose(k),
                                              PARTITIONER.getToken(Int32Type.instance.decompose(k)).getLongValue());
        shard.engine().apply(List.of(DocumentUpdate.add(builder.placeholder(key, null, false,
                                                                            builder.withoutVectors()))));
    }

    private static void refresh(IndexShard shard, DirectoryViews directory) throws IOException
    {
        shard.engine().refresh();
        directory.refreshed(shard);
    }

    private SearchViews take(IndexShard... searched)
    {
        return SearchViews.take(TABLE, shards, List.of(searched), () -> false);
    }

    private static long documents(SearchViews views, IndexShard shard)
    {
        return views.reader(shard).documents();
    }

    @Test
    public void testRefresh() throws IOException
    {
        IndexShard one = shard(1);
        IndexShard two = shard(2);
        serving.addAll(List.of(one, two));
        first.replace(List.of(), serving);
        second.replace(List.of(), List.of());
        Ref<DirectoryView> before = first.acquire();
        add(one);
        one.engine().refresh();
        try (SearchViews views = take(one, two))
        {
            // the reader of the engine shows more than the view
            assertThat(documents(views, one)).isZero();
            first.refreshed(one);
            assertThat(documents(views, one)).isZero();
        }
        Ref<DirectoryView> after = first.acquire();
        assertThat(after.get().id()).isGreaterThan(before.get().id());
        assertThat(after.get().id() >>> 40).isEqualTo(7);
        assertThat(after.get().reader(two)).isSameAs(before.get().reader(two));
        assertThat(before.get().reader(one).documents()).isZero();
        assertThat(after.get().reader(one).documents()).isEqualTo(1);
        assertThat(before.get().reader(one).segments()).isZero();
        assertThat(after.get().reader(one).segments()).isEqualTo(1);

        // the reader of the older view closes with it, the one that both share does not
        assertThat(EngineProbe.openViews(one.engine())).isEqualTo(2);
        ShardReader older = before.get().reader(one);
        ShardReader shared = before.get().reader(two);
        before.release();
        assertThat(EngineProbe.openViews(one.engine())).isEqualTo(1);
        assertThatThrownBy(older::documents).isInstanceOf(IllegalStateException.class);
        assertThat(shared.documents()).isZero();
        after.release();
    }

    /** Neither of the two publishes a view without the refresh of the other. */
    @Test
    public void testTwoShardsRefreshedAtOnce() throws Exception
    {
        IndexShard one = shard(1);
        IndexShard two = shard(2);
        serving.addAll(List.of(one, two));
        first.replace(List.of(), serving);
        second.replace(List.of(), List.of());
        ExecutorService threads = Executors.newFixedThreadPool(2);
        try
        {
            CyclicBarrier start = new CyclicBarrier(2);
            for (int round = 1; round <= 200; round++)
            {
                List<Future<?>> refreshes = new ArrayList<>();
                for (IndexShard shard : serving)
                {
                    refreshes.add(threads.submit(() -> {
                        add(shard);
                        start.await(1, TimeUnit.MINUTES);
                        refresh(shard, first);
                        return null;
                    }));
                }
                for (Future<?> refresh : refreshes)
                    refresh.get(1, TimeUnit.MINUTES);
                try (SearchViews views = take(one, two))
                {
                    assertThat(documents(views, one)).isEqualTo(round);
                    assertThat(documents(views, two)).isEqualTo(round);
                }
            }
        }
        finally
        {
            threads.shutdownNow();
        }
    }

    /** A search has the shard or its halves, never both and never neither. */
    @Test
    public void testSplit() throws IOException
    {
        IndexShard parent = shard(1);
        serving.add(parent);
        first.replace(List.of(), serving);
        second.replace(List.of(), List.of());
        for (int i = 0; i < 20; i++)
            add(parent);
        refresh(parent, first);
        parent.commit(1, 0);
        List<IndexShard> halves = new ArrayList<>();
        List<ShardEngine.Part> parts = new ArrayList<>();
        List<Range<Token>> slices = List.of(new Range<>(MIN, new LongToken(0)), new Range<>(new LongToken(0), MIN));
        List<TokenIntervals> tokens = List.of(TokenIntervals.of(Long.MIN_VALUE, 0),
                                              TokenIntervals.of(1, Long.MAX_VALUE));
        for (int i = 0; i < 2; i++)
        {
            Path directory = ShardPaths.shardDirectory(folder.getRoot().toPath(), NONCE, 1, 2 + i);
            parts.add(new ShardEngine.Part(directory, tokens.get(i),
                                           data(2 + i, slices.get(i)).toCommitData(PARTITIONER, Set.of())));
        }
        for (ShardEngine part : parent.engine().split(parts))
            part.close();
        for (ShardEngine.Part part : parts)
            halves.add(IndexShard.open(factory, part.directory(), PARTITIONER, 10));
        opened.addAll(halves);

        SearchViews before = take(parent);
        first.replace(List.of(parent), halves);
        serving.addAll(halves);
        serving.remove(parent);
        assertThat(documents(before, parent)).isEqualTo(20);
        for (IndexShard half : halves)
            assertThat(before.reader(half)).isNull();
        try (SearchViews after = take(halves.get(0), halves.get(1)))
        {
            assertThat(after.reader(parent)).isNull();
            assertThat(liveDocuments(after, halves.get(0)) + liveDocuments(after, halves.get(1))).isEqualTo(20);
        }
        // a search that was prepared before the split
        try (SearchViews after = take(parent))
        {
            assertThat(after.reader(parent)).isNull();
        }
        // a refresh of the parent that ends late does not bring it back
        refresh(parent, first);
        try (SearchViews after = take(halves.get(0), halves.get(1)))
        {
            assertThat(after.reader(parent)).isNull();
        }
        // the search that began before the split can end after the parent is closed
        parent.close();
        assertThat(documents(before, parent)).isEqualTo(20);
        assertThat(EngineProbe.openViews(parent.engine())).isEqualTo(1);
        before.close();
        assertThat(EngineProbe.openViews(parent.engine())).isZero();
    }

    private static long liveDocuments(SearchViews views, IndexShard shard) throws IOException
    {
        return views.reader(shard).count(ReplicaSearch.PLACEHOLDERS, TokenIntervals.ALL, () -> false);
    }

    /** The views are taken again while the shard is in both directories, or in none. */
    @Test
    public void testRelocation() throws Exception
    {
        for (boolean isAddedFirst : new boolean[]{ true, false })
        {
            IndexShard source = shard(isAddedFirst ? 1 : 2);
            add(source);
            source.engine().refresh();
            serving.clear();
            serving.add(source);
            first.replace(List.of(), serving);
            second.replace(List.of(), List.of());
            SearchViews before = take(source);
            if (isAddedFirst)
                second.replace(List.of(), List.of(source));
            else
                first.replace(List.of(source), List.of());
            AtomicInteger attempts = new AtomicInteger();
            assertThatThrownBy(() -> SearchViews.take(TABLE, shards, serving, () -> attempts.incrementAndGet() == 3))
            .isInstanceOf(OperationStoppedException.class);
            assertThat(attempts).hasValue(3);

            attempts.set(0);
            try (SearchViews after = SearchViews.take(TABLE, shards, serving, () -> {
                if (attempts.incrementAndGet() == 3)
                    move(source, isAddedFirst);
                return false;
            }))
            {
                assertThat(attempts).hasValue(3);
                assertThat(after.viewsWith(source)).isEqualTo(1);
                assertThat(documents(after, source)).isEqualTo(1);
            }
            assertThat(before.viewsWith(source)).isEqualTo(1);
            assertThat(documents(before, source)).isEqualTo(1);
            before.close();
            second.replace(List.of(source), List.of());
        }
    }

    /** The target of a relocation is another shard with the id of its source. */
    @Test
    public void testRelocationToAnotherShardWithTheId() throws IOException
    {
        IndexShard source = shard(1);
        IndexShard target = shard(folder.newFolder().toPath(), 1);
        add(target);
        target.engine().refresh();
        serving.add(source);
        first.replace(List.of(), serving);
        second.replace(List.of(), List.of());
        second.replace(List.of(), List.of(target));
        serving.set(0, target);
        AtomicInteger attempts = new AtomicInteger();
        assertThatThrownBy(() -> SearchViews.take(TABLE, shards, List.of(target),
                                                  () -> attempts.incrementAndGet() == 3))
        .isInstanceOf(OperationStoppedException.class);
        assertThat(attempts).hasValue(3);
        // the search was prepared before the relocation
        first.replace(List.of(source), List.of());
        try (SearchViews views = take(source, target))
        {
            assertThat(views.reader(source)).isNull();
            assertThat(documents(views, target)).isEqualTo(1);
        }
    }

    /** Ends the relocation from the first directory to the second. */
    private void move(IndexShard shard, boolean isAdded)
    {
        try
        {
            if (isAdded)
                first.replace(List.of(shard), List.of());
            else
                second.replace(List.of(), List.of(shard));
        }
        catch (IOException e)
        {
            throw new AssertionError(e);
        }
    }

    /** The last view stays, and the readers acquired for the next one are closed. */
    @Test
    public void testFailureToPublish() throws IOException
    {
        IndexShard one = shard(1);
        IndexShard two = shard(2);
        IndexShard broken = shard(3);
        broken.close();
        serving.add(one);
        first.replace(List.of(), serving);
        second.replace(List.of(), List.of());
        Ref<DirectoryView> view = first.acquire();
        long id = view.get().id();
        view.release();
        assertThatThrownBy(() -> first.replace(List.of(one), List.of(two, broken)))
        .isInstanceOf(IllegalStateException.class);
        // one that serves already
        assertThatThrownBy(() -> first.replace(List.of(), List.of(two, one))).isInstanceOf(IllegalStateException.class);
        view = first.acquire();
        assertThat(view.get().id()).isEqualTo(id);
        assertThat(view.get().reader(one).documents()).isZero();
        assertThat(view.get().reader(two)).isNull();
        view.release();
        // only that of the engine is left
        add(two);
        two.engine().refresh();
        assertThat(EngineProbe.openViews(two.engine())).isEqualTo(1);
    }

    @Test
    public void testClose() throws IOException
    {
        IndexShard one = shard(1);
        serving.add(one);
        first.replace(List.of(), serving);
        second.replace(List.of(), List.of());
        SearchViews held = take(one);
        first.close();
        first.close();
        assertThat(first.acquire()).isNull();
        // the table is not in the schema, as after a drop
        assertThatThrownBy(() -> take(one)).isInstanceOf(TableNotFoundException.class);
        assertThatThrownBy(() -> first.replace(List.of(), List.of(one))).isInstanceOf(IllegalStateException.class);
        // a refresh that still runs when the shards close
        refresh(one, first);
        assertThat(first.acquire()).isNull();
        one.close();
        assertThat(documents(held, one)).isZero();
        assertThat(EngineProbe.openViews(one.engine())).isEqualTo(1);
        held.close();
        held.close();
        assertThat(EngineProbe.openViews(one.engine())).isZero();
    }

    /**
     * Searches take views while shards are refreshed and go from one directory to the other. Each has every shard
     * once, with all that was refreshed before it began, and its readers show the same until it ends.
     */
    @Test
    public void testSearchesDuringRefreshesAndRelocations() throws Exception
    {
        int count = 6;
        int refreshes = 300;
        Map<IndexShard, AtomicLong> published = new HashMap<>();
        Map<IndexShard, DirectoryViews> places = new ConcurrentHashMap<>();
        for (int id = 0; id < count; id++)
        {
            IndexShard shard = shard(id);
            serving.add(shard);
            published.put(shard, new AtomicLong());
            places.put(shard, id % 2 == 0 ? first : second);
        }
        for (DirectoryViews directory : shards.views())
        {
            List<IndexShard> there = new ArrayList<>(serving);
            there.removeIf(shard -> places.get(shard) != directory);
            directory.replace(List.of(), there);
        }
        IndexShard[] searched = serving.toArray(new IndexShard[0]);

        int refreshers = 3;
        AtomicInteger running = new AtomicInteger(refreshers);
        ExecutorService threads = Executors.newCachedThreadPool();
        List<Future<?>> tasks = new ArrayList<>();
        AtomicInteger searches = new AtomicInteger();
        try
        {
            for (int i = 0; i < refreshers; i++)
            {
                Random random = new Random(i);
                tasks.add(threads.submit(() -> {
                    try
                    {
                        for (int n = 0; n < refreshes; n++)
                        {
                            IndexShard shard = searched[random.nextInt(count)];
                            // a shard has one refresh at a time, and none while it moves
                            synchronized (published.get(shard))
                            {
                                add(shard);
                                refresh(shard, places.get(shard));
                                published.get(shard).incrementAndGet();
                                if (random.nextInt(4) == 0)
                                    relocate(shard, places, random.nextBoolean());
                            }
                        }
                    }
                    finally
                    {
                        running.decrementAndGet();
                    }
                    return null;
                }));
            }
            for (int i = 0; i < 3; i++)
            {
                tasks.add(threads.submit(() -> {
                    while (running.get() > 0)
                    {
                        long[] before = new long[count];
                        for (int s = 0; s < count; s++)
                            before[s] = published.get(searched[s]).get();
                        try (SearchViews views = take(searched))
                        {
                            long[] found = new long[count];
                            for (int s = 0; s < count; s++)
                            {
                                assertThat(views.viewsWith(searched[s])).isEqualTo(1);
                                found[s] = documents(views, searched[s]);
                                assertThat(found[s]).isGreaterThanOrEqualTo(before[s]);
                            }
                            for (int s = 0; s < count; s++)
                                assertThat(liveDocuments(views, searched[s])).isEqualTo(found[s]);
                        }
                        searches.incrementAndGet();
                    }
                    return null;
                }));
            }
            for (Future<?> task : tasks)
                task.get(2, TimeUnit.MINUTES);
        }
        finally
        {
            threads.shutdownNow();
        }
        assertThat(searches.get()).isPositive();
        for (IndexShard shard : searched)
            assertThat(EngineProbe.openViews(shard.engine())).isEqualTo(1);
    }

    /** With the lock of the shard. */
    private void relocate(IndexShard shard, Map<IndexShard, DirectoryViews> places, boolean isAddedFirst)
    throws IOException
    {
        DirectoryViews source = places.get(shard);
        DirectoryViews target = source == first ? second : first;
        if (isAddedFirst)
            target.replace(List.of(), List.of(shard));
        source.replace(List.of(shard), List.of());
        if (!isAddedFirst)
            target.replace(List.of(), List.of(shard));
        places.put(shard, target);
    }
}
