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
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.function.LongConsumer;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.json.document.Fields;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.DocumentDescription;
import org.apache.cassandra.index.json.engine.DocumentUpdate;
import org.apache.cassandra.index.json.engine.FieldValue;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.index.json.model.Encodings;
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
        tester = new LiveVectorsTester(folder.newFolder().toPath(),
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
        for (int round = 0; round < 3; round++)
        {
            for (int key = round; key < 50; key += 3)
            {
                expected.put(key, vector());
                QueueFixture.Shard shard = tester.shardOf(key);
                shard.queue.offer(tester.entry(key, LiveVectorsTester.json(expected.get(key))), Lane.LIVE);
                LiveVectorsTester.drain(shard.queue);
            }
            tester.reshard();
            tester.assertLive(expected);
        }
    }

    /** The step runs once, when the store comes to the point. */
    private void once(String point, LiveVectorsTester.Step step)
    {
        boolean[] isDone = new boolean[1];
        VectorTester.hook(tester.store, at -> {
            if (!at.equals(point) || isDone[0])
                return;
            isDone[0] = true;
            step.run();
        });
    }

    private Map<Integer, float[]> writeKeys(int from, int to) throws IOException
    {
        Map<Integer, float[]> written = new HashMap<>();
        for (int key = from; key < to; key++)
        {
            written.put(key, vector());
            tester.write(key, written.get(key));
        }
        return written;
    }

    /** Nothing holds a dead vector: what a freeze keeps, it keeps for the writes and the bits. */
    private void openWithoutHeldVectors() throws IOException
    {
        open(100, 30, (id, token) -> false);
    }

    /** The step runs when a freeze asks for the ids that wait, before the shard gives its own. */
    private void beforeWaitingIds(QueueFixture.Shard shard, LiveVectorsTester.Step step)
    {
        ShardVectors vectors = shard.vectors.get(0);
        tester.store.removeWriter(vectors);
        boolean[] isDone = new boolean[1];
        tester.store.addWriter(new VectorStore.Writer()
        {
            @Override
            public void forEachWaiting(LongConsumer ids)
            {
                if (isDone[0])
                    return;
                isDone[0] = true;
                try
                {
                    step.run();
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
            }

            @Override
            public void mayGoOn()
            {
            }
        });
        tester.store.addWriter(vectors);
    }

    /** What no longer waits is live by then, and the segment has it: no vector is written once more. */
    @Test
    public void testARefreshBeforeTheIdsThatWait() throws IOException
    {
        openWithoutHeldVectors();
        QueueFixture.Shard shard = tester.fixture.shards.get(0);
        Map<Integer, float[]> expected = writeKeys(0, 30);
        beforeWaitingIds(shard, tester::refresh);
        steps.runAll();
        assertThat(VectorTester.segments(tester.store)).isEqualTo(1);
        try (LiveVectorsTester.LastView view = tester.view())
        {
            assertThat(view.get().vectors(LiveVectorsTester.NONCE).segments().get(0).segment().size()).isEqualTo(30);
        }
        tester.assertLive(expected);
    }

    /** No bit says that the ids are named, and they do not wait any more. */
    @Test
    public void testARefreshOutsideTheViewBeforeTheIdsThatWait() throws IOException
    {
        openWithoutHeldVectors();
        QueueFixture.Shard shard = tester.fixture.shards.get(0);
        tester.views.replace(List.of(shard.shard), List.of());
        Map<Integer, float[]> expected = writeKeys(0, 30);
        beforeWaitingIds(shard, tester::refresh);
        steps.runAll();
        assertThat(VectorTester.segments(tester.store)).isEqualTo(1);
        tester.views.replace(List.of(), List.of(shard.shard));
        tester.pass(0);
        tester.assertLive(expected);
    }

    /** At each of the places where the refresh has found its vectors and has not published them. */
    @Test
    public void testAFreezeBeforeARefreshIsPublished() throws Exception
    {
        for (int place = 1; place <= 2; place++)
        {
            if (tester != null)
                close();
            open(100, 20, (id, token) -> false);
            Map<Integer, float[]> expected = new HashMap<>();
            QueueFixture.Shard shard = tester.fixture.shards.get(0);
            for (int key = 0; expected.size() < 20; key++)
            {
                if (tester.shardOf(key) == shard)
                    expected.putAll(writeKeys(key, key + 1));
            }
            int[] left = { place };
            VectorTester.hook(tester.store, point -> {
                if (point.equals("PREPARED") && --left[0] == 0)
                    steps.runAll();
            });
            shard.queue.refresh();
            assertThat(VectorTester.segments(tester.store)).isEqualTo(1);
            tester.assertLive(expected);
        }
    }

    /** The vectors move each time that a refresh has found them: after a few times it finds them under the lock. */
    @Test
    public void testFreezesDuringARefresh() throws IOException
    {
        openWithoutHeldVectors();
        Map<Integer, float[]> expected = writeKeys(0, 20);
        int[] prepared = new int[1];
        VectorTester.hook(tester.store, point -> {
            if (!point.equals("PREPARED"))
                return;
            prepared[0]++;
            VectorTester.startFreeze(tester.store);
        });
        tester.fixture.shards.get(0).queue.refresh();
        // once by the queue, and then by the publisher
        assertThat(prepared[0]).isEqualTo(4);
        VectorTester.hook(tester.store, point -> {});
        tester.fixture.shards.get(1).queue.refresh();
        tester.assertLive(expected);
    }

    @Test
    public void testAFreezeBeforeTheDocumentIsApplied() throws IOException
    {
        open(100, 10, (id, token) -> false);
        VectorTester.hook(tester.store, point -> {
            if (point.equals("ADDED"))
                steps.runAll();
        });
        Map<Integer, float[]> expected = writeKeys(0, 25);
        tester.refresh();
        assertThat(VectorTester.segments(tester.store)).isEqualTo(2);
        tester.assertLive(expected);
    }

    @Test
    public void testBitsThatChangeWhileASegmentIsWritten() throws IOException
    {
        openWithoutHeldVectors();
        Map<Integer, float[]> expected = writeKeys(0, 20);
        tester.refresh();
        expected.putAll(writeKeys(20, 30));
        once("SEGMENT_WRITTEN", () -> {
            tester.write(3, null);
            expected.put(4, vector());
            tester.write(4, expected.get(4));
            tester.refresh();
        });
        expected.remove(3);
        steps.runAll();
        assertThat(VectorTester.segments(tester.store)).isEqualTo(1);
        tester.assertLive(expected);
    }

    /** The reader of the refresh does not have the write: its vector waits for the next one. */
    @Test
    public void testAWriteDuringARefreshThenAFreeze() throws IOException
    {
        openWithoutHeldVectors();
        Map<Integer, float[]> expected = writeKeys(0, 28);
        tester.refresh();
        expected.putAll(writeKeys(1, 2));
        float[] before = expected.get(1);
        float[] last = vector();
        once("PREPARED", () -> tester.write(1, last));
        tester.refresh();
        expected.put(1, before);
        tester.assertLive(expected);
        steps.runAll();
        assertThat(VectorTester.segments(tester.store)).isEqualTo(1);
        tester.assertLive(expected);
        tester.refresh();
        expected.put(1, last);
        tester.assertLive(expected);
    }

    /** A freeze does not know what the documents of a shard in no view name. */
    @Test
    public void testARefreshAndAFreezeOutsideTheView() throws IOException
    {
        openWithoutHeldVectors();
        QueueFixture.Shard outside = tester.fixture.shards.get(0);
        tester.views.replace(List.of(outside.shard), List.of());
        Map<Integer, float[]> expected = writeKeys(0, 30);
        tester.refresh();
        steps.runAll();
        assertThat(VectorTester.segments(tester.store)).isEqualTo(1);
        tester.views.replace(List.of(), List.of(outside.shard));
        tester.pass(0);
        tester.assertLive(expected);

        // from now on the dead ones are left out again
        long stored = stored();
        writeKeys(0, 30);
        expected = writeKeys(0, 30);
        tester.refresh();
        steps.runAll();
        assertThat(stored()).isEqualTo(stored + 30);
        tester.assertLive(expected);
    }

    @Test
    public void testRefreshesDuringALivenessPass() throws Exception
    {
        open(100, 1000);
        Map<Integer, float[]> expected = writeKeys(0, 30);
        tester.refresh();
        QueueFixture.Shard shard = tester.shardOf(1);
        once("PASS_READ", () -> {
            for (int round = 0; round < 2; round++)
            {
                expected.put(1, vector());
                expected.put(40, vector());
                tester.write(1, expected.get(1));
                tester.write(40, expected.get(40));
                tester.write(2, null);
                tester.refresh();
            }
        });
        tester.pass(0);
        expected.remove(2);
        tester.assertLive(expected);

        // after a restart no bit is there that the deletion could clear
        for (QueueFixture.Shard each : tester.fixture.shards)
            tester.commit(each);
        tester.crash();
        tester.beforePass = () -> once("PASS_READ", () -> {
            QueueFixture.Shard deleted = tester.shardOf(1);
            deleted.queue.deleteTokens(TokenIntervals.ALL);
            deleted.queue.refresh();
        });
        tester.open();
        expected.keySet().removeIf(key -> tester.shardOf(key) == tester.shardOf(1));
        assertThat(expected).isNotEmpty();
        tester.assertLive(expected);
    }

    /** The pass makes live what the refresh deletes: the view that it reads does not show that. */
    @Test
    public void testALivenessPassDuringARefreshThatDeletesTokens() throws Exception
    {
        open(100, 1000);
        writeKeys(0, 30);
        for (QueueFixture.Shard each : tester.fixture.shards)
            tester.commit(each);
        tester.crash();
        boolean[] isChecked = new boolean[1];
        tester.beforePass = () -> {
            once("PREPARED", () -> tester.pass(0));
            for (QueueFixture.Shard shard : tester.fixture.shards)
            {
                shard.queue.deleteTokens(TokenIntervals.ALL);
                shard.queue.refresh();
            }
            tester.assertLive(Map.of());
            isChecked[0] = true;
        };
        tester.open();
        assertThat(isChecked[0]).isTrue();
    }

    /** In one batch a write of a key, and a read of its row that finds none, as it was purged. */
    @Test
    public void testAReadThatFindsNoRowAfterAWrite() throws IOException
    {
        open(100, 1000);
        QueueFixture.Shard shard = tester.shardOf(1);
        int other = 2;
        while (tester.shardOf(other) != shard)
            other++;
        tester.fixture.refreshShare.set(0);
        float[] vector = vector();
        shard.queue.offer(tester.entry(1, LiveVectorsTester.json(vector())), Lane.LIVE);
        shard.queue.offer(tester.entry(other, LiveVectorsTester.json(vector)), Lane.LIVE);
        shard.queue.offer(QueueEntry.refresh(QueueFixture.decorated(1), 0), Lane.REFRESH);
        List<QueueEntry> batch = shard.queue.take(shard.queue.claim(1, Long.MAX_VALUE), 100, Long.MAX_VALUE);
        assertThat(batch).hasSize(3);
        shard.queue.apply(batch);
        shard.queue.release(0, batch);
        tester.refresh();
        tester.assertLive(Map.of(other, vector));
        assertThat(stored()).isEqualTo(1);
    }

    /** The row comes back with a TTL, and then it has expired. */
    @Test
    public void testAVectorWithATimeToLive() throws IOException
    {
        open(100, 1000);
        float[] vector = vector();
        tester.write(1, vector);
        tester.refresh();
        long id = id(1);
        QueueFixture.Shard shard = tester.shardOf(1);
        String json = LiveVectorsTester.json(vector);
        PartitionUpdate expiring = tester.update(1, json, 1000);
        shard.queue.offer(LiveVectorsTester.entry(expiring), Lane.LIVE);
        LiveVectorsTester.drain(shard.queue);
        tester.refresh();
        // only the time to live has changed
        assertThat(id(1)).isEqualTo(id);
        tester.assertLive(Map.of(1, vector));
        tester.fixture.rows.put(LiveVectorsTester.expired(1, LiveVectorsTester.entry(expiring)), 0);
        shard.queue.offer(QueueEntry.refresh(QueueFixture.decorated(1), 0), Lane.REFRESH);
        LiveVectorsTester.drain(shard.queue);
        tester.refresh();
        tester.assertLive(Map.of());
    }

    @Test
    public void testAStoreThatHasFailedHoldsNoShardBack() throws IOException
    {
        open(4, 1000);
        writeKeys(0, 4);
        assertThat(tester.store.isFull()).isTrue();
        long now = System.nanoTime();
        for (int i = 0; i < 200; i++)
            tester.store.failIfStalled(now += TimeUnit.SECONDS.toNanos(1));
        assertThat(tester.store.hasFailed()).isTrue();
        writeKeys(0, 20);
        for (QueueFixture.Shard shard : tester.fixture.shards)
        {
            assertThat(shard.queue.pending()).isZero();
            tester.commit(shard);
        }
        tester.refresh();
    }

    /** What the keys count is what they take, with one write of each and with many. */
    @Test
    public void testHeapOfTheKeys() throws IOException
    {
        open(100_000, 100_000);
        ShardVectors vectors = tester.fixture.shards.get(0).vectors.get(0);
        for (int round = 1; round <= 20; round++)
        {
            for (int key = 0; key < 1000; key++)
                tester.write(key, vector());
            if (round == 1 || round == 20)
                assertThat(vectors.bytes()).isBetween(vectors.measuredBytes(), vectors.measuredBytes() * 5 / 4);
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
        assertThat(shard.queue.waitedForVectorsNanos()).isPositive();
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
