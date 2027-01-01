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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.json.document.Fields;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.DocumentDescription;
import org.apache.cassandra.index.json.engine.DocumentUpdate;
import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.FieldValue;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.engine.StoredDocument;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.shard.ShardSlices;
import org.apache.cassandra.index.json.vector.VectorStore;
import org.apache.cassandra.index.json.vector.VectorTester;

import static org.apache.cassandra.index.json.write.LiveVectorsTester.NONCE;
import static org.apache.cassandra.index.json.write.LiveVectorsTester.key;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The live vectors of a view are those that its documents name, after each of the events that change either.
 */
public class LiveVectorsTest
{
    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private final Random random = new Random(11);
    private VectorTester.Steps steps;
    private LiveVectorsTester tester;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    private void open(int insertQueue, int freezeVectors) throws IOException
    {
        open(insertQueue, freezeVectors, VectorStore.HeldVectors.ALL);
    }

    private void open(int insertQueue, int freezeVectors, VectorStore.HeldVectors held) throws IOException
    {
        steps = new VectorTester.Steps(1L << 30);
        tester = new LiveVectorsTester(folder.getRoot().toPath(),
                                       new VectorStore.Limits(insertQueue, 1L << 30, freezeVectors), held,
                                       QueueFixture::factory, 50, steps);
        tester.open();
    }

    @After
    public void close() throws Exception
    {
        tester.close();
        steps.close();
        assertThat(steps.space.used()).isZero();
    }

    private float[] vector()
    {
        return LiveVectorsTester.vector(random);
    }

    private long stored()
    {
        try (LiveVectorsTester.LastView view = tester.view())
        {
            return view.get().vectors(NONCE).storedVectors();
        }
    }

    private long id(int key) throws IOException
    {
        try (LiveVectorsTester.LastView view = tester.view())
        {
            for (Map.Entry<Long, Integer> named : tester.named(view.get()).entrySet())
            {
                if (named.getValue() == key)
                    return named.getKey();
            }
            return -1;
        }
    }

    @Test
    public void testAVectorIsLiveWithItsDocument() throws IOException
    {
        open(100, 1000);
        float[] first = vector();
        float[] second = vector();
        tester.write(1, first);
        tester.assertLive(Map.of());
        tester.refresh();
        tester.assertLive(Map.of(1, first));
        tester.write(1, second);
        tester.write(2, first);
        tester.assertLive(Map.of(1, first));
        tester.refresh();
        tester.assertLive(Map.of(1, second, 2, first));
        tester.write(1, null);
        tester.refresh();
        tester.assertLive(Map.of(2, first));
    }

    /** No write and no bit changes after the insertion: the vector is found in the queue, then in the graph. */
    @Test
    public void testAVectorShownWhileItIsInTheQueue() throws IOException
    {
        open(100, 1000);
        float[] vector = vector();
        tester.write(1, vector);
        tester.refresh();
        tester.assertLive(Map.of(1, vector));
        steps.runAll();
        assertThat(tester.store.queued()).isZero();
        tester.assertLive(Map.of(1, vector));
        tester.refresh();
        tester.assertLive(Map.of(1, vector));
    }

    @Test
    public void testTheSameVectorIsStoredOnce() throws IOException
    {
        open(100, 1000);
        float[] vector = vector();
        tester.write(1, vector);
        // while it waits, in a batch, and when it is live
        tester.write(1, vector);
        tester.fixture.write(1, LiveVectorsTester.json(vector));
        tester.fixture.write(1, LiveVectorsTester.json(vector));
        tester.drain();
        tester.refresh();
        long id = id(1);
        tester.write(1, vector);
        tester.refresh();
        assertThat(id(1)).isEqualTo(id);
        assertThat(stored()).isEqualTo(1);
        tester.assertLive(Map.of(1, vector));

        // not the one that it had before another
        tester.write(1, vector());
        tester.refresh();
        tester.write(1, vector);
        tester.refresh();
        assertThat(id(1)).isNotEqualTo(id);
        tester.assertLive(Map.of(1, vector));
        // a key never takes that of another
        tester.write(2, vector);
        tester.refresh();
        assertThat(stored()).isEqualTo(4);
        tester.assertLive(Map.of(1, vector, 2, vector));
    }

    @Test
    public void testAKeyWrittenThreeTimesBetweenTwoRefreshes() throws IOException
    {
        open(100, 1000);
        tester.write(1, vector());
        tester.refresh();
        float[] last = vector();
        tester.write(1, vector());
        tester.write(1, vector());
        tester.write(1, last);
        tester.refresh();
        tester.assertLive(Map.of(1, last));
        // in one batch only the last one is stored
        long before = stored();
        for (int i = 0; i < 2; i++)
            tester.fixture.write(1, LiveVectorsTester.json(vector()));
        tester.fixture.write(1, LiveVectorsTester.json(last));
        tester.drain();
        tester.refresh();
        tester.assertLive(Map.of(1, last));
        assertThat(stored()).isEqualTo(before + 1);
    }

    /** The reader of the refresh has the second of three writes: the third is being applied. */
    @Test
    public void testAWriteBetweenTwoOthers() throws IOException
    {
        open(100, 1000);
        tester.write(1, vector());
        tester.refresh();
        float[] second = vector();
        float[] third = vector();
        tester.write(1, second);
        QueueFixture.Shard shard = tester.shardOf(1);
        shard.hook = updates -> {
            shard.queue.refresh();
            tester.assertLive(Map.of(1, second));
            // and once more, now with nothing new
            shard.queue.refresh();
            tester.assertLive(Map.of(1, second));
        };
        // the document is in the reader before the queue knows that it is applied
        shard.afterApply = () -> {
            shard.queue.refresh();
            tester.assertLive(Map.of(1, third));
        };
        tester.write(1, third);
        shard.hook = updates -> {};
        shard.afterApply = () -> {};
        tester.assertLive(Map.of(1, third));
        tester.refresh();
        tester.assertLive(Map.of(1, third));
        tester.write(1, null);
        tester.refresh();
        tester.assertLive(Map.of());
    }

    @Test
    public void testFailedRefreshes() throws IOException
    {
        open(100, 1000);
        float[] first = vector();
        float[] second = vector();
        tester.write(1, first);
        tester.refresh();
        QueueFixture.Shard shard = tester.shardOf(1);
        for (boolean isAfterTheEngine : new boolean[]{ false, true })
        {
            tester.write(1, vector());
            if (isAfterTheEngine)
                shard.readerFailure = new IOException("test");
            else
                shard.beforeRefresh = () -> { throw new IOException("test"); };
            assertThatThrownBy(() -> shard.queue.refresh()).hasMessage("test");
            shard.readerFailure = null;
            shard.beforeRefresh = () -> {};
            tester.assertLive(Map.of(1, isAfterTheEngine ? second : first));
            tester.write(1, second);
            tester.refresh();
            tester.assertLive(Map.of(1, second));
        }
    }

    @Test
    public void testADocumentThatTheEngineRejects() throws IOException
    {
        open(100, 1000);
        tester.write(1, vector());
        tester.refresh();
        QueueFixture.Shard shard = tester.shardOf(1);
        boolean[] isRejected = new boolean[1];
        shard.reject = update -> !isRejected[0] && (isRejected[0] = true);
        tester.write(1, vector());
        tester.refresh();
        tester.assertLive(Map.of());
        float[] last = vector();
        tester.write(1, last);
        tester.refresh();
        tester.assertLive(Map.of(1, last));
    }

    @Test
    public void testADocumentFromBeforeTheIndex() throws IOException
    {
        open(100, 1000);
        float[] vector = vector();
        for (int key = 1; key <= 3; key++)
        {
            long id = tester.ids.next();
            tester.earlier.put(key, new ShardVectors.NamedVector(id, Encodings.vectorHash(vector)));
            QueueFixture.Shard shard = tester.shardOf(key);
            byte[] version = DocumentVersion.of(0, 0, 0, 0, null).encode();
            FieldValue stamp = FieldValue.ofBytes(Fields.VERSION,
                                                  Bytes.wrap(version));
            shard.shard.engine().apply(List.of(DocumentUpdate.add(DocumentDescription.document(key(key), List.of(stamp)))));
            shard.vectors.get(0).addAgain(key(key), id, LiveVectorsTester.vector(vector));
        }
        // the documents do not change, and are found
        tester.refresh();
        tester.assertLive(Map.of(1, vector, 2, vector, 3, vector));
        long stored = stored();
        float[] other = vector();
        tester.write(1, other);
        tester.write(2, vector);
        tester.earlier.remove(1);
        tester.write(3, null);
        tester.refresh();
        tester.assertLive(Map.of(1, other, 2, vector));
        // the same vector is not stored again
        assertThat(stored()).isEqualTo(stored + 1);
    }

    @Test
    public void testACleanupAndAFailedRefreshThenTheSameRangeAgain() throws IOException
    {
        open(100, 1000);
        float[] kept = vector();
        Map<Integer, float[]> expected = new HashMap<>();
        for (int key = 0; key < 20; key++)
            tester.write(key, kept);
        tester.refresh();
        // one that waits goes too
        tester.write(3, vector());
        for (QueueFixture.Shard shard : tester.fixture.shards)
        {
            shard.queue.deleteTokens(TokenIntervals.ALL);
            shard.beforeRefresh = () -> { throw new IOException("test"); };
            assertThatThrownBy(() -> shard.queue.refresh()).hasMessage("test");
            shard.beforeRefresh = () -> {};
        }
        float[] other = vector();
        tester.write(1, other);
        tester.write(2, kept);
        tester.refresh();
        expected.put(1, other);
        expected.put(2, kept);
        tester.assertLive(expected);
        // the range was deleted once
        tester.write(4, kept);
        tester.refresh();
        expected.put(4, kept);
        tester.assertLive(expected);
    }

    @Test
    public void testTruncate() throws Exception
    {
        open(100, 1000);
        for (int key = 0; key < 20; key++)
            tester.write(key, vector());
        tester.refresh();
        tester.write(1, vector());
        tester.fixture.truncate(10, TimeUnit.SECONDS);
        tester.assertLive(Map.of());
        float[] vector = vector();
        tester.write(1, vector);
        tester.refresh();
        tester.assertLive(Map.of(1, vector));
    }

    /** Two halves take the place of a shard, and a merged shard that of both, right after writes that nothing shows. */
    @Test
    public void testSplitAndMergeOfShards() throws IOException
    {
        open(100, 1000);
        Map<Integer, float[]> expected = new HashMap<>();
        for (int key = 0; key < 50; key++)
        {
            expected.put(key, vector());
            tester.write(key, expected.get(key));
        }
        tester.refresh();
        for (int key = 0; key < 50; key += 3)
        {
            expected.put(key, vector());
            tester.write(key, expected.get(key));
        }
        List<QueueFixture.Shard> old = List.copyOf(tester.fixture.shards);
        tester.fixture.shards.clear();
        // one shard of everything, which takes the documents over
        QueueFixture.Shard merged = tester.fixture.addWholeShard("data");
        for (QueueFixture.Shard shard : old)
        {
            shard.queue.refresh();
            copy(shard, merged);
        }
        merged.queue.refresh();
        replace(old, List.of(merged));
        tester.assertLive(expected);

        tester.fixture.openTable("merged", merged);
        for (int key = 1; key < 50; key += 3)
        {
            expected.put(key, vector());
            write(merged, key, expected.get(key));
        }
        merged.queue.refresh();
        tester.fixture.shards.clear();
        QueueFixture.Shard low = tester.fixture.addShard("data", ShardRole.SERVING, 10);
        QueueFixture.Shard high = tester.fixture.addShard("data", ShardRole.SERVING, 10);
        for (QueueFixture.Shard half : List.of(low, high))
        {
            copy(merged, half);
            // what cuts a half is no deletion of its documents
            for (TokenIntervals.Interval others : complement(half))
                half.shard.engineBehindTheQueue().deleteTokens(TokenIntervals.of(others.first(), others.last()));
            half.queue.refresh();
        }
        replace(List.of(merged), List.of(low, high));
        tester.assertLive(expected);
        merged.shard.close();
        for (QueueFixture.Shard shard : old)
            shard.shard.close();
    }

    private static List<TokenIntervals.Interval> complement(QueueFixture.Shard shard)
    {
        return TokenIntervals.difference(TokenIntervals.ALL, ShardSlices.tokens(shard.queue.slice())).intervals();
    }

    private void write(QueueFixture.Shard shard, int key, float[] vector) throws IOException
    {
        QueueEntry entry = QueueEntry.of(QueueFixture.update(key, LiveVectorsTester.json(vector),
                                                            tester.fixture.timestamps.incrementAndGet()),
                                         QueueFixture.COLUMN);
        shard.queue.offer(entry, Lane.LIVE);
        LiveVectorsTester.drain(shard.queue);
    }

    private void replace(List<QueueFixture.Shard> removed, List<QueueFixture.Shard> added) throws IOException
    {
        tester.views.replace(shards(removed), shards(added));
        for (QueueFixture.Shard shard : removed)
            shard.vectors.get(0).close();
    }

    private static List<IndexShard> shards(List<QueueFixture.Shard> shards)
    {
        List<IndexShard> result = new ArrayList<>();
        for (QueueFixture.Shard shard : shards)
            result.add(shard.shard);
        return result;
    }

    /** Adds the documents of a shard, as far as the vectors and the versions go, to the engine of another. */
    private void copy(QueueFixture.Shard from, QueueFixture.Shard to) throws IOException
    {
        FieldDescription version = Fields.VERSION;
        FieldDescription id = FieldDescription.vectorId(NONCE);
        FieldDescription hash = FieldDescription.vectorHash(NONCE);
        try (ShardReader reader = from.shard.engine().acquireReader())
        {
            for (int key = 0; key < tester.keys; key++)
            {
                StoredDocument document = reader.lookup(key(key));
                if (document == null)
                    continue;
                List<FieldValue> values = List.of(FieldValue.ofBytes(version, document.bytesValue(version)),
                                                  FieldValue.ofLong(id, document.longValue(id)),
                                                  FieldValue.ofLong(hash, document.longValue(hash)));
                DocumentDescription copied = DocumentDescription.document(key(key), values);
                to.shard.engineBehindTheQueue().apply(List.of(DocumentUpdate.add(copied)));
            }
        }
    }

    /** The vector of a few keys changes all the time: graphs of dead vectors are frozen one after the other. */
    @Test
    public void testAFewKeysThatChangeAllTheTime() throws IOException
    {
        open(20, 100, (id, token) -> false);
        Map<Integer, float[]> expected = new HashMap<>();
        long used = 0;
        for (int i = 0; i < 1000; i++)
        {
            int key = i % 10;
            expected.put(key, vector());
            tester.write(key, expected.get(key));
            if (i % 5 == 4)
                tester.refresh();
            if (tester.store.isFull())
                steps.runAll();
            used = Math.max(used, steps.space.used());
        }
        tester.refresh();
        tester.assertLive(expected);
        steps.runAll();
        // 100 times the live vectors were written: what is stored follows the live ones and the freezes, and not the ids
        assertThat(tester.ids.highest() & 0xFFFFFFFFFFL).isEqualTo(1000);
        assertThat(stored()).isLessThan(300);
        assertThat(tester.store.liveBytes()).isLessThan(20_000);
        assertThat(used).isLessThan(250 * 1000);
        tester.assertLive(expected);
    }

    /** No thread takes a batch of a shard whose store is full, and the time counts as service time. */
    @Test
    public void testAFullStoreHoldsTheShardBack() throws IOException
    {
        open(4, 1000);
        Map<Integer, float[]> expected = new HashMap<>();
        for (int key = 0; key < 4; key++)
        {
            expected.put(key, vector());
            tester.write(key, expected.get(key));
        }
        assertThat(tester.store.isFull()).isTrue();
        tester.refresh();
        tester.write(5, vector());
        QueueFixture.Shard shard = tester.shardOf(5);
        assertThat(shard.queue.pending()).isEqualTo(1);
        assertThat(shard.queue.claim(1, Long.MAX_VALUE)).isNegative();
        // refreshes and commits go on
        tester.assertLive(expected);
        tester.commit(shard);
        steps.runAll();
        tester.drain();
        assertThat(shard.queue.pending()).isZero();
    }

    @Test
    public void testCommitsWaitForTheVectors() throws Exception
    {
        open(100, 1000);
        Map<Integer, float[]> expected = new HashMap<>();
        for (int key = 0; key < 20; key++)
        {
            expected.put(key, vector());
            tester.write(key, expected.get(key));
        }
        for (QueueFixture.Shard shard : tester.fixture.shards)
        {
            tester.commit(shard);
            assertThat(shard.shard.engine().pinLastCommit()).satisfies(commit -> {
                assertThat(commit.data().maintainedVectorIndexes()).containsExactly(NONCE);
                commit.close();
            });
        }
        // no commit has these
        for (int key = 0; key < 20; key += 2)
            tester.write(key, vector());
        tester.refresh();
        tester.crash();
        tester.open();
        tester.assertLive(expected);
    }
}
