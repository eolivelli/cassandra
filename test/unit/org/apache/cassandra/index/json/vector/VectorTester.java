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
package org.apache.cassandra.index.json.vector;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.Executor;
import java.util.concurrent.ForkJoinPool;

import io.github.jbellis.jvector.graph.GraphSearcher;
import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.SearchResult;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.graph.similarity.DefaultSearchScoreProvider;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import org.apache.cassandra.index.json.engine.Bytes;

/**
 * Runs the work of vector stores step by step, and looks at their views.
 */
public final class VectorTester
{
    public static final VectorSimilarityFunction SIMILARITY = VectorSimilarityFunction.COSINE;

    private VectorTester()
    {
    }

    /** Runs at a place in the middle of a change, which it gets by its name in {@link VectorStore.Point}. */
    public interface Hook
    {
        void at(String point) throws IOException;
    }

    public static void hook(VectorStore store, Hook hook)
    {
        store.hook = point -> hook.at(point.name());
    }

    public static VectorStoreFiles.Options options(String nonce, int dimension)
    {
        // what is released is closed at once, for the tests to look at
        return new VectorStoreFiles.Options(nonce, dimension, SIMILARITY, MemoryLocker.NONE, Runnable::run,
                                            Runnable::run);
    }

    /** Builds that do nothing but what the test asks for, on its thread. */
    public static final class Steps implements AutoCloseable
    {
        public final RecentSpace space;
        public final VectorBuilds builds;
        /** The retries after a failure, which wait for the test. */
        public final Deque<Runnable> retries = new ConcurrentLinkedDeque<>();
        private final ForkJoinPool pool = new ForkJoinPool(1);

        public Steps(long spaceBytes)
        {
            this(spaceBytes, 1, task -> {});
        }

        /** @param executor runs the work, which then does not wait for the test */
        public Steps(long spaceBytes, int threads, Executor executor)
        {
            space = new RecentSpace(spaceBytes);
            builds = new VectorBuilds(space, threads, pool, executor, (task, millis) -> retries.add(task));
        }

        /** @return whether there was something to do */
        public boolean runOne()
        {
            return builds.runOne();
        }

        public void runAll()
        {
            while (builds.runOne());
        }

        @Override
        public void close()
        {
            pool.shutdown();
        }
    }

    /** A vector of a view. */
    public static final class Found
    {
        public final long id;
        public final Bytes key;
        public final ByteBuffer stored;
        final float similarity;

        private Found(long id, Bytes key, ByteBuffer stored, float similarity)
        {
            this.id = id;
            this.key = key;
            this.stored = copy(stored);
            this.similarity = similarity;
        }
    }

    /** @return the live vectors by id. Fails when an id is in two places */
    public static Map<Long, Found> live(VectorView view) throws IOException
    {
        Map<Long, Found> live = new TreeMap<>();
        for (VectorView.SegmentView segment : view.segments())
        {
            VectorSource source = segment.segment().newSource();
            segment.live().forEach(ordinal -> add(live, () -> new Found(source.id(ordinal), source.key(ordinal),
                                                                        source.stored(ordinal), 1)));
        }
        for (VectorView.RecentView recent : view.recents())
            recent.live().forEach(position -> add(live, () -> found(recent, position, 1)));
        return live;
    }

    private static ByteBuffer copy(ByteBuffer bytes)
    {
        return ByteBuffer.allocate(bytes.remaining()).put(bytes.duplicate()).flip();
    }

    /** @return what the store has for the vector */
    public static ByteBuffer stored(VectorFloat<?> vector)
    {
        return new StoredVectors(vector.length()).encode(vector);
    }

    public static VectorFloat<?> decoded(ByteBuffer stored, int dimension) throws IOException
    {
        return new StoredVectors(dimension).decode(stored);
    }

    private interface Finder
    {
        Found find() throws IOException;
    }

    private static void add(Map<Long, Found> live, Finder finder)
    {
        try
        {
            Found found = finder.find();
            if (live.put(found.id, found) != null)
                throw new AssertionError("The vector " + found.id + " is live in two places");
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    private static Found found(VectorView.RecentView recent, int position, float similarity) throws IOException
    {
        RecentGraph graph = recent.graph();
        return new Found(graph.id(position), graph.key(position), graph.stored(position), similarity);
    }

    /** @return the most similar live vectors, as a search finds them: in the graphs, and one by one in the queues */
    public static List<Found> search(VectorView view, VectorFloat<?> query, int limit) throws IOException
    {
        Map<Long, Found> best = new HashMap<>();
        StoredSimilarity similarity = new StoredSimilarity(query, SIMILARITY);
        for (VectorView.SegmentView segment : view.segments())
        {
            OnDiskGraphIndex.View graph = segment.segment().graph().getView();
            try (GraphSearcher searcher = new GraphFile.ViewSearcher(graph))
            {
                ScoreFunction.ExactScoreFunction exact = graph.rerankerFor(query, SIMILARITY);
                VectorSource source = segment.segment().newSource();
                for (SearchResult.NodeScore node : search(searcher, exact, limit, segment.liveNodes()))
                {
                    ByteBuffer stored = source.stored(node.node);
                    best.put(source.id(node.node), new Found(source.id(node.node), source.key(node.node), stored, similarity.similarityTo(stored)));
                }
            }
        }
        for (VectorView.RecentView recent : view.recents())
        {
            ImmutableGraphIndex graph = recent.graph().graph();
            if (graph.size(0) > 0)
            {
                try (GraphSearcher searcher = new GraphSearcher(graph))
                {
                    ScoreFunction.ExactScoreFunction exact = recent.graph().vectors().rerankerFor(query, SIMILARITY);
                    for (SearchResult.NodeScore node : search(searcher, exact, limit, recent.liveNodes()))
                        best.put(recent.graph().id(node.node), found(recent, node.node, similarity.similarityTo(recent.graph().stored(node.node))));
                }
            }
            recent.forEachQueued(position -> {
                try
                {
                    best.put(recent.graph().id(position), found(recent, position, similarity.similarityTo(recent.graph().stored(position))));
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
            });
        }
        List<Found> sorted = new ArrayList<>(best.values());
        sorted.sort(Comparator.comparingDouble(found -> -found.similarity));
        return sorted.subList(0, Math.min(limit, sorted.size()));
    }

    private static SearchResult.NodeScore[] search(GraphSearcher searcher, ScoreFunction.ExactScoreFunction exact, int limit,
                                                   Bits accepted)
    {
        return searcher.search(new DefaultSearchScoreProvider(exact), limit, Math.max(100, limit), 0, 0, accepted)
                       .getNodes();
    }

    /** Closes the store as a crash of the machine would: the records that were not synced are lost. */
    public static void crash(VectorStore store) throws IOException
    {
        Map<Path, Long> synced = new HashMap<>();
        VectorView view = store.acquire();
        for (VectorLog log : view.files.logs())
            synced.put(log.path(), log.syncedLength());
        view.release();
        store.close();
        for (Map.Entry<Path, Long> log : synced.entrySet())
        {
            // the manifest can have removed one that the last view had
            if (!Files.exists(log.getKey()))
                continue;
            try (FileChannel file = FileChannel.open(log.getKey(), StandardOpenOption.WRITE))
            {
                file.truncate(log.getValue());
            }
        }
    }

    /** As when the store makes no progress. */
    public static void fail(VectorStore store)
    {
        store.fail(new IOException("test"));
    }

    /** Gives the writes another log and graph, and leaves the one that had them to be frozen. */
    public static void startFreeze(VectorStore store) throws IOException
    {
        store.startFreeze();
    }

    /** @return the ids of every vector of the last view. Fails when one is in two places */
    public static Set<Long> stored(VectorStore store)
    {
        VectorView view = store.acquire();
        try
        {
            List<Long> ids = new ArrayList<>();
            for (VectorView.SegmentView segment : view.segments())
            {
                for (int ordinal = 0; ordinal < segment.segment().size(); ordinal++)
                    ids.add(segment.segment().ids().get(ordinal));
            }
            for (VectorView.RecentView recent : view.recents())
            {
                for (int position = 0; position < recent.size(); position++)
                    ids.add(recent.graph().id(position));
            }
            Set<Long> distinct = new HashSet<>(ids);
            if (distinct.size() != ids.size())
                throw new AssertionError("A vector is stored twice: " + ids);
            return distinct;
        }
        finally
        {
            view.release();
        }
    }

    public static int segments(VectorStore store)
    {
        VectorView view = store.acquire();
        try
        {
            return view.segments().size();
        }
        finally
        {
            view.release();
        }
    }
}
