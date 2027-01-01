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

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.index.json.document.DocumentBuilder;
import org.apache.cassandra.index.json.document.Fields;
import org.apache.cassandra.index.json.document.VectorPath;
import org.apache.cassandra.index.json.engine.DocumentDescription;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.DocumentUpdate;
import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.FieldValue;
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
import org.apache.cassandra.index.json.shard.ShardSlices;
import org.apache.cassandra.index.json.vector.LiveChange;
import org.apache.cassandra.index.json.vector.VectorIds;
import org.apache.cassandra.index.json.vector.VectorStore;
import org.apache.cassandra.index.json.vector.VectorTester;
import org.apache.cassandra.index.json.vector.VectorView;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.Ref;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Two shards of one data directory with the vector store that they share, written through their queues. The work of the
 * store runs when the test says so, unless it gives other builds.
 */
final class LiveVectorsTester implements AutoCloseable
{
    static final String NONCE = "0123456789abcdeffedcba9876543210";
    private static final List<String> NONCES = List.of(NONCE, "fedcba98765432100123456789abcdef");
    private static final List<String> PATHS = List.of("v", "w");
    static final int DIMENSION = 8;
    /** What the queue needs of a document, beside the key. */
    private static final List<FieldDescription> MARKS = List.of(Fields.REINDEX, Fields.LATE, Fields.RECHECK);

    final Path root;
    final VectorStore.Limits limits;
    final VectorStore.HeldVectors held;
    final Function<IoListener, ShardEngine.Factory> engines;
    final int keys;
    final VectorTester.Steps steps;
    /** What the documents written before the index name, by key. */
    final Map<Integer, ShardVectors.NamedVector> earlier = new HashMap<>();
    int boot;
    /** The vector indexes, up to two. Most tests have one. */
    int indexes = 1;
    /** Runs when the stores are open, and no vector is live yet. */
    Step beforePass = () -> {};
    int threads = 1;
    QueueFixture fixture;
    VectorIds ids;
    /** By index. */
    List<VectorStore> stores;
    /** Of the first index. */
    VectorStore store;
    /** Those that a split or a merge replaced: old views can have their readers. */
    final List<QueueFixture.Shard> retired = new ArrayList<>();
    DirectoryViews views;

    interface Step
    {
        void run() throws IOException;
    }

    /** The queues of the shards since the last split or merge. */
    @Nullable
    private TableQueues resharded;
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
        stores = new ArrayList<>();
        Map<String, VectorStore> byNonce = new HashMap<>();
        for (int index = 0; index < indexes; index++)
        {
            stores.add(VectorStore.open(root.resolve("vectors"), VectorTester.options(NONCES.get(index), DIMENSION), ids,
                                        limits, held, steps.builds, boot));
            byNonce.put(NONCES.get(index), stores.get(index));
        }
        store = stores.get(0);
        views = new DirectoryViews(DirectoryView.ids(boot), byNonce);
        fixture = new QueueFixture(root, threads, 1L << 30, Long.MAX_VALUE, 2, engines);
        fixture.vectorIndexes = NONCES.subList(0, indexes);
        fixture.vectorPaths = PathTree.of(PATHS.subList(0, indexes));
        fixture.sharedViews = views;
        fixture.shardVectors = () -> {
            List<ShardVectors> vectors = new ArrayList<>();
            for (int index = 0; index < indexes; index++)
                vectors.add(newVectors(index));
            return vectors;
        };
        if (before != null)
        {
            fixture.timestamps.set(before.timestamps.get());
            fixture.nextDirectory = before.nextDirectory;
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
        beforePass.run();
        for (int index = 0; index < indexes; index++)
            pass(index);
    }

    /** Makes the vectors live that the documents of the last view name, and no other. */
    void pass(int index) throws IOException
    {
        stores.get(index).liveness(() -> {
            LiveChange change = new LiveChange().delete(TokenIntervals.ALL, ids.highest());
            try (LastView view = view())
            {
                for (long id : named(view.get(), index).keySet())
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

    private ShardVectors newVectors(int index)
    {
        VectorPath path = new VectorPath(NONCES.get(index), PATHS.get(index), DIMENSION, VectorTester.SIMILARITY);
        return new ShardVectors(path, stores.get(index), document -> {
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

    /** @return a document with the vector of each index, {@code null} for none */
    static String jsonOf(List<float[]> vectors)
    {
        StringBuilder json = new StringBuilder("{\"a\":1");
        for (int index = 0; index < vectors.size(); index++)
        {
            if (vectors.get(index) != null)
                json.append(",\"").append(PATHS.get(index)).append("\":").append(Arrays.toString(vectors.get(index)));
        }
        return json.append('}').toString();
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

    /** @return a write of the key, later than every one before */
    QueueEntry entry(int key, String json)
    {
        return entry(update(key, json, 0));
    }

    static QueueEntry entry(PartitionUpdate update)
    {
        return QueueEntry.of(update, QueueFixture.COLUMN);
    }

    /** @param ttl of the value in seconds, 0 for none */
    PartitionUpdate update(int key, String json, int ttl)
    {
        long timestamp = fixture.timestamps.incrementAndGet();
        if (ttl == 0)
            return QueueFixture.update(key, json, timestamp);
        Cell<?> cell = BufferCell.expiring(QueueFixture.COLUMN, timestamp, ttl, FBUtilities.nowInSeconds(),
                                           ByteBufferUtil.bytes(json));
        return PartitionUpdate.singleRowUpdate(QueueFixture.TABLE, QueueFixture.decorated(key),
                                               BTreeRow.singleCellRow(Clustering.EMPTY, cell));
    }

    /** @return what a compaction leaves of the row when its time to live is over */
    static QueueEntry expired(int key, QueueEntry row)
    {
        return QueueEntry.of(QueueFixture.decorated(key),
                             BufferCell.tombstone(QueueFixture.COLUMN, row.timestamp(), FBUtilities.nowInSeconds()));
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

    private ShardVectors.NamedVector named(int key, StoredDocument document, int index) throws IOException
    {
        FieldDescription id = FieldDescription.vectorId(NONCES.get(index));
        if (document.hasValue(id))
            return document.longValue(id) < 0 ? null : new ShardVectors.NamedVector(document.longValue(id), 0);
        return earlier.get(key);
    }

    /** @return the key of each id that the documents of a view name */
    Map<Long, Integer> named(DirectoryView view) throws IOException
    {
        return named(view, 0);
    }

    private Map<Long, Integer> named(DirectoryView view, int index) throws IOException
    {
        List<QueueFixture.Shard> shards = new ArrayList<>(retired);
        shards.addAll(fixture.shards);
        Map<Long, Integer> named = new HashMap<>();
        for (QueueFixture.Shard shard : shards)
        {
            ShardReader reader = view.reader(shard.shard);
            if (reader != null)
                named.putAll(named(reader, index));
        }
        return named;
    }

    private Map<Long, Integer> named(ShardReader reader, int index) throws IOException
    {
        Map<Long, Integer> named = new HashMap<>();
        for (int key = 0; key < keys; key++)
        {
            StoredDocument document = reader.lookup(key(key));
            ShardVectors.NamedVector vector = document == null ? null : named(key, document, index);
            if (vector != null)
                named.put(vector.id, key);
        }
        return named;
    }

    /** @return the ids that the last commit of a shard names */
    Set<Long> committed(QueueFixture.Shard shard) throws IOException
    {
        Set<Long> ids = new HashSet<>();
        for (int index = 0; index < indexes; index++)
            ids.addAll(committed(shard, index));
        return ids;
    }

    private Set<Long> committed(QueueFixture.Shard shard, int index) throws IOException
    {
        try (PinnedCommit commit = shard.shard.engine().pinLastCommit();
             ShardReader reader = commit.openReader())
        {
            return named(reader, index).keySet();
        }
    }

    /** @return the ids that the last commits name and that the store of the index does not have */
    Set<Long> missing(int index) throws IOException
    {
        Set<Long> missing = new HashSet<>();
        for (QueueFixture.Shard shard : fixture.shards)
        {
            for (long id : committed(shard, index))
            {
                if (!stores.get(index).isNamedVectorHere(id))
                    missing.add(id);
            }
        }
        return missing;
    }

    /**
     * The live vectors of the view are those that its documents name, and nothing else.
     *
     * @return the live vectors by key
     */
    Map<Integer, VectorTester.Found> assertRule(DirectoryView view, int index) throws IOException
    {
        VectorView vectors = view.vectors(NONCES.get(index));
        Map<Long, VectorTester.Found> live = VectorTester.live(vectors);
        Map<Long, Integer> named = named(view, index);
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

    /**
     * Puts the vectors back that the last documents applied name and that the store of an index does not have, and shows
     * them.
     *
     * @param expected the vectors of these documents, by key
     */
    void putBack(int index, Map<Integer, float[]> expected) throws IOException
    {
        refresh();
        try (LastView view = view())
        {
            for (Map.Entry<Long, Integer> each : named(view.get(), index).entrySet())
            {
                int key = each.getValue();
                if (!stores.get(index).isNamedVectorHere(each.getKey()))
                    shardOf(key).vectors.get(index).addAgain(key(key), each.getKey(), vector(expected.get(key)));
            }
        }
        // no commit does it, as no document changes
        stores.get(index).sync();
        refresh();
    }

    /** What is live is named: for a store that does not have every vector. */
    void assertNamed(DirectoryView view, int index) throws IOException
    {
        assertThat(named(view, index).keySet()).containsAll(VectorTester.live(view.vectors(NONCES.get(index))).keySet());
    }

    /** The live vectors of the last view are these, by key, and a search finds each of them and no other. */
    void assertLive(Map<Integer, float[]> expected) throws IOException
    {
        try (LastView view = view())
        {
            assertLive(view.get(), 0, expected);
            assertFound(view.get(), 0);
        }
    }

    void assertLive(DirectoryView view, int index, Map<Integer, float[]> expected) throws IOException
    {
        Map<Integer, VectorTester.Found> live = assertRule(view, index);
        assertThat(live.keySet()).isEqualTo(expected.keySet());
        for (Map.Entry<Integer, float[]> entry : expected.entrySet())
            assertThat(live.get(entry.getKey()).stored).isEqualTo(VectorTester.stored(vector(entry.getValue())));
    }

    void assertFound(DirectoryView view, int index) throws IOException
    {
        VectorView vectors = view.vectors(NONCES.get(index));
        Map<Long, VectorTester.Found> live = VectorTester.live(vectors);
        for (VectorTester.Found each : live.values())
        {
            List<Long> found = new ArrayList<>();
            for (VectorTester.Found result : VectorTester.search(vectors, VectorTester.decoded(each.stored, DIMENSION), Math.max(10, live.size())))
                found.add(result.id);
            assertThat(live.keySet()).containsAll(found);
            assertThat(found).contains(each.id);
        }
    }

    /** As a crash of the machine: the shards are what they last committed, and the logs what was synced. */
    void crash() throws Exception
    {
        closeShards();
        for (VectorStore each : stores)
            VectorTester.crash(each);
    }

    private void closeShards() throws Exception
    {
        if (resharded != null)
            resharded.close();
        resharded = null;
        fixture.close();
        for (QueueFixture.Shard shard : retired)
            shard.shard.close();
        retired.clear();
    }

    /**
     * Gives the documents to one shard when there are two, and to two when there is one, in a view that replaces the shards.
     * Every write is applied. What is written and not refreshed is shown then, and everything is committed.
     */
    void reshard() throws IOException
    {
        List<QueueFixture.Shard> old = List.copyOf(fixture.shards);
        for (QueueFixture.Shard shard : old)
            shard.queue.refresh();
        fixture.shards.clear();
        List<QueueFixture.Shard> added = new ArrayList<>();
        if (old.size() == 2)
        {
            added.add(fixture.addWholeShard("data"));
        }
        else
        {
            for (int i = 0; i < 2; i++)
                added.add(fixture.addShard("data", ShardRole.SERVING, 10));
        }
        for (QueueFixture.Shard shard : added)
        {
            for (QueueFixture.Shard from : old)
                copy(from, shard);
            // what cuts a half is no deletion of its documents
            TokenIntervals others = TokenIntervals.difference(TokenIntervals.ALL, ShardSlices.tokens(shard.queue.slice()));
            if (!others.intervals().isEmpty())
                shard.shard.engineBehindTheQueue().deleteTokens(others);
            shard.queue.refresh();
            // the queue knows of no change
            shard.shard.commit(boot, ++journal);
        }
        TableQueues replaced = resharded;
        resharded = fixture.openTable("resharded" + added.get(0).directory.getFileName(),
                                      added.toArray(new QueueFixture.Shard[0]));
        views.replace(shards(old), shards(added));
        for (QueueFixture.Shard shard : old)
        {
            for (ShardVectors vectors : shard.vectors)
                vectors.close();
        }
        (replaced == null ? fixture.table : replaced).close();
        retired.addAll(old);
    }

    private static List<IndexShard> shards(List<QueueFixture.Shard> shards)
    {
        List<IndexShard> result = new ArrayList<>();
        for (QueueFixture.Shard shard : shards)
            result.add(shard.shard);
        return result;
    }

    /** Adds the documents of a shard, as far as the queue and the vectors need them, to the engine of another. */
    private void copy(QueueFixture.Shard from, QueueFixture.Shard to) throws IOException
    {
        List<DocumentUpdate> copies = new ArrayList<>();
        try (ShardReader reader = from.shard.engine().acquireReader())
        {
            for (int key = 0; key < keys; key++)
            {
                StoredDocument document = reader.lookup(key(key));
                if (document == null)
                    continue;
                List<FieldValue> values = new ArrayList<>();
                if (document.hasValue(Fields.VERSION))
                    values.add(FieldValue.ofBytes(Fields.VERSION, document.bytesValue(Fields.VERSION)));
                if (document.hasValue(Fields.EPOCH))
                    values.add(FieldValue.ofLong(Fields.EPOCH, document.longValue(Fields.EPOCH)));
                for (FieldDescription mark : MARKS)
                {
                    if (document.hasValue(mark))
                        values.add(FieldValue.mark(mark));
                }
                for (int index = 0; index < indexes; index++)
                {
                    for (FieldDescription field : List.of(FieldDescription.vectorId(NONCES.get(index)),
                                                          FieldDescription.vectorHash(NONCES.get(index))))
                    {
                        if (document.hasValue(field))
                            values.add(FieldValue.ofLong(field, document.longValue(field)));
                    }
                }
                copies.add(DocumentUpdate.add(DocumentDescription.document(key(key), values)));
            }
        }
        if (!copies.isEmpty())
            to.shard.engineBehindTheQueue().apply(copies);
    }

    @Override
    public void close() throws Exception
    {
        if (fixture != null)
            closeShards();
        for (VectorStore each : stores)
            each.close();
    }
}
