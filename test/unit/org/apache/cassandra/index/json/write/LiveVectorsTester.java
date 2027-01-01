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
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.function.Function;

import javax.annotation.Nullable;

import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import org.apache.cassandra.index.json.document.DocumentBuilder;
import org.apache.cassandra.index.json.document.VectorPath;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.IoListener;
import org.apache.cassandra.index.json.engine.PinnedCommit;
import org.apache.cassandra.index.json.engine.ShardEngine;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.engine.StoredDocument;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.model.PathTree;
import org.apache.cassandra.index.json.shard.DirectoryView;
import org.apache.cassandra.index.json.shard.DirectoryViews;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.vector.LiveChange;
import org.apache.cassandra.index.json.vector.VectorIds;
import org.apache.cassandra.index.json.vector.VectorStore;
import org.apache.cassandra.index.json.vector.VectorTester;
import org.apache.cassandra.index.json.vector.VectorView;
import org.apache.cassandra.utils.concurrent.Ref;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Two shards of one data directory with the vector store that they share, written through their queues. The work of the
 * store runs when the test says so, unless it gives other builds.
 */
final class LiveVectorsTester implements AutoCloseable
{
    static final String NONCE = "0123456789abcdeffedcba9876543210";
    static final int DIMENSION = 8;
    private static final FieldDescription ID = FieldDescription.vectorId(NONCE);

    final Path root;
    final VectorStore.Limits limits;
    final VectorStore.HeldVectors held;
    final Function<IoListener, ShardEngine.Factory> engines;
    final int keys;
    final VectorTester.Steps steps;
    /** What the documents written before the index name, by key. */
    final Map<Integer, ShardVectors.NamedVector> earlier = new HashMap<>();
    int boot;
    int threads = 1;
    QueueFixture fixture;
    VectorIds ids;
    VectorStore store;
    DirectoryViews views;
    /** Counts the commits. */
    private long journal;

    LiveVectorsTester(Path root, VectorStore.Limits limits, VectorStore.HeldVectors held,
                      Function<IoListener, ShardEngine.Factory> engines, int keys, VectorTester.Steps steps)
    {
        this.root = root;
        this.limits = limits;
        this.held = held;
        ShardEngine.Factory[] factory = new ShardEngine.Factory[1];
        // the factory has the commits of the shards that a crash leaves
        this.engines = listener -> factory[0] == null ? factory[0] = engines.apply(listener) : factory[0];
        this.keys = keys;
        this.steps = steps;
    }

    void open() throws IOException
    {
        QueueFixture before = fixture;
        boot++;
        ids = new VectorIds(boot);
        store = VectorStore.open(root.resolve("vectors"), VectorTester.options(NONCE, DIMENSION), ids, limits, held,
                                 steps.builds, boot);
        views = new DirectoryViews(DirectoryView.ids(boot), Map.of(NONCE, store));
        fixture = new QueueFixture(root, threads, 1L << 30, Long.MAX_VALUE, 2, engines);
        fixture.vectorIndexes = List.of(NONCE);
        fixture.vectorPaths = PathTree.of(List.of("v"));
        fixture.sharedViews = views;
        fixture.shardVectors = () -> List.of(newVectors());
        if (before != null)
        {
            fixture.timestamps.set(before.timestamps.get());
            for (QueueFixture.Shard shard : before.shards)
                fixture.openShard(shard);
        }
        else
        {
            for (int i = 0; i < 2; i++)
                fixture.addShard("data", ShardRole.SERVING, 10);
        }
        fixture.open();
        List<IndexShard> serving = new ArrayList<>();
        for (QueueFixture.Shard shard : fixture.shards)
        {
            shard.queue.refresh();
            serving.add(shard.shard);
        }
        views.replace(List.of(), serving);
        store.liveness(() -> {
            LiveChange change = new LiveChange().delete(TokenIntervals.ALL, ids.highest());
            try (LastView view = view())
            {
                for (long id : named(view.get()).keySet())
                    change.set(id);
            }
            return change;
        });
    }

    /** The last view, until it is closed. */
    static final class LastView implements AutoCloseable
    {
        private final Ref<DirectoryView> view;

        private LastView(Ref<DirectoryView> view)
        {
            this.view = view;
        }

        DirectoryView get()
        {
            return view.get();
        }

        @Override
        public void close()
        {
            view.release();
        }
    }

    LastView view()
    {
        return new LastView(views.acquire());
    }

    ShardVectors newVectors()
    {
        return new ShardVectors(new VectorPath(NONCE, "v", DIMENSION, VectorTester.SIMILARITY), store, document -> {
            for (Map.Entry<Integer, ShardVectors.NamedVector> entry : earlier.entrySet())
            {
                if (key(entry.getKey()).key().equals(document.key()))
                    return entry.getValue();
            }
            return null;
        });
    }

    static DocumentKey key(int key)
    {
        return DocumentBuilder.key(QueueFixture.decorated(key).getKey(), QueueFixture.token(key).getLongValue());
    }

    QueueFixture.Shard shardOf(int key)
    {
        for (QueueFixture.Shard shard : fixture.shards)
        {
            if (shard.queue.slice().contains(QueueFixture.token(key)))
                return shard;
        }
        throw new AssertionError("No shard has " + key);
    }

    static String json(@Nullable float[] vector)
    {
        return vector == null ? "{\"a\":1}" : "{\"v\":" + Arrays.toString(vector) + '}';
    }

    static float[] vector(Random random)
    {
        float[] vector = new float[DIMENSION];
        for (int i = 0; i < DIMENSION; i++)
            vector[i] = random.nextInt(2001) / 1000f - 1;
        return vector;
    }

    static VectorFloat<?> vector(float[] values)
    {
        return VectorizationProvider.getInstance().getVectorTypeSupport().createFloatVector(values.clone());
    }

    /** Applies what is queued in a shard. */
    static void drain(ShardQueue queue) throws IOException
    {
        for (int part = queue.claim(1, Long.MAX_VALUE); part >= 0; part = queue.claim(1, Long.MAX_VALUE))
        {
            List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
            try
            {
                queue.apply(batch);
            }
            finally
            {
                queue.release(part, batch);
            }
        }
    }

    void drain() throws IOException
    {
        for (QueueFixture.Shard shard : fixture.shards)
            drain(shard.queue);
    }

    /** Writes a document and applies it. */
    void write(int key, @Nullable float[] vector) throws IOException
    {
        fixture.write(key, json(vector));
        drain(shardOf(key).queue);
    }

    void refresh() throws IOException
    {
        for (QueueFixture.Shard shard : fixture.shards)
            shard.queue.refresh();
    }

    void commit(QueueFixture.Shard shard) throws IOException
    {
        shard.queue.commit(boot, ++journal);
    }

    private ShardVectors.NamedVector named(int key, StoredDocument document) throws IOException
    {
        if (document.hasValue(ID))
            return document.longValue(ID) < 0 ? null : new ShardVectors.NamedVector(document.longValue(ID), 0);
        return earlier.get(key);
    }

    /** @return the key of each id that the documents of a view name */
    Map<Long, Integer> named(DirectoryView view) throws IOException
    {
        Map<Long, Integer> named = new HashMap<>();
        for (QueueFixture.Shard shard : fixture.shards)
        {
            ShardReader reader = view.reader(shard.shard);
            if (reader != null)
                named.putAll(named(reader));
        }
        return named;
    }

    Map<Long, Integer> named(ShardReader reader) throws IOException
    {
        Map<Long, Integer> named = new HashMap<>();
        for (int key = 0; key < keys; key++)
        {
            StoredDocument document = reader.lookup(key(key));
            ShardVectors.NamedVector vector = document == null ? null : named(key, document);
            if (vector != null)
                named.put(vector.id, key);
        }
        return named;
    }

    /** @return the ids that the last commit of a shard names */
    Set<Long> committed(QueueFixture.Shard shard) throws IOException
    {
        try (PinnedCommit commit = shard.shard.engine().pinLastCommit();
             ShardReader reader = commit.openReader())
        {
            return new HashSet<>(named(reader).keySet());
        }
    }

    /**
     * The live vectors of the view are those that its documents name, and nothing else.
     *
     * @return the live vectors by key
     */
    Map<Integer, VectorTester.Found> assertRule(DirectoryView view) throws IOException
    {
        VectorView vectors = view.vectors(NONCE);
        Map<Long, VectorTester.Found> live = VectorTester.live(vectors);
        Map<Long, Integer> named = named(view);
        assertThat(live.keySet()).isEqualTo(named.keySet());
        assertThat(vectors.liveVectors()).isEqualTo(live.size());
        Map<Integer, VectorTester.Found> byKey = new HashMap<>();
        for (VectorTester.Found found : live.values())
        {
            int key = named.get(found.id);
            assertThat(found.key).isEqualTo(key(key).key());
            byKey.put(key, found);
        }
        return byKey;
    }

    /** The live vectors of the last view are these, by key, and a search finds each of them and no other. */
    void assertLive(Map<Integer, float[]> expected) throws IOException
    {
        try (LastView view = view())
        {
            assertLive(view.get(), expected);
            assertFound(view.get());
        }
    }

    void assertLive(DirectoryView view, Map<Integer, float[]> expected) throws IOException
    {
        Map<Integer, VectorTester.Found> live = assertRule(view);
        assertThat(live.keySet()).isEqualTo(expected.keySet());
        for (Map.Entry<Integer, float[]> entry : expected.entrySet())
            assertThat(live.get(entry.getKey()).vector).isEqualTo(vector(entry.getValue()));
    }

    void assertFound(DirectoryView view) throws IOException
    {
        VectorView vectors = view.vectors(NONCE);
        Map<Long, VectorTester.Found> live = VectorTester.live(vectors);
        for (VectorTester.Found each : live.values())
        {
            List<Long> found = new ArrayList<>();
            for (VectorTester.Found result : VectorTester.search(vectors, each.vector, Math.max(10, live.size())))
                found.add(result.id);
            assertThat(live.keySet()).containsAll(found);
            assertThat(found).contains(each.id);
        }
    }

    /** As a crash of the machine: the shards are what they last committed, and the logs what was synced. */
    void crash() throws Exception
    {
        fixture.close();
        VectorTester.crash(store);
    }

    @Override
    public void close() throws Exception
    {
        if (fixture != null)
            fixture.close();
        store.close();
    }
}
