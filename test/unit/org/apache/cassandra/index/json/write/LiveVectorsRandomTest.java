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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.shard.DirectoryView;
import org.apache.cassandra.index.json.vector.VectorStore;
import org.apache.cassandra.index.json.vector.VectorTester;
import org.apache.cassandra.utils.concurrent.Ref;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Random writes, deletions, refreshes, failed refreshes, commits, insertions, freezes, cleanups and crashes. After each
 * of them the live vectors of the last view, and of the views that are held, are those of the documents that they show.
 */
public class LiveVectorsRandomTest
{
    private static final int KEYS = 30;
    private static final int STEPS = Integer.getInteger("cassandra.test.json_index.live_vectors_steps", 3000);

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    /** What the documents are, by key; each map has the vectors only. */
    private static final class Model
    {
        final Map<Integer, float[]> applied = new HashMap<>();
        final Map<Integer, float[]> shown = new HashMap<>();
        final Map<Integer, float[]> committed = new HashMap<>();
    }

    private static final class HeldView
    {
        final Ref<DirectoryView> view;
        final Map<Integer, float[]> expected;

        HeldView(Ref<DirectoryView> view, Map<Integer, float[]> expected)
        {
            this.view = view;
            this.expected = new HashMap<>(expected);
        }
    }

    @Test
    public void testEverythingIsKept() throws Exception
    {
        run(1, false);
    }

    @Test
    public void testDeadVectorsAreLeftOut() throws Exception
    {
        for (long seed = 2; seed <= 4; seed++)
            run(seed, true);
    }

    private void run(long seed, boolean leavesOut) throws Exception
    {
        Random random = new Random(seed);
        Set<Long> committedIds = new HashSet<>();
        try (VectorTester.Steps steps = new VectorTester.Steps(1L << 30))
        {
            LiveVectorsTester tester = new LiveVectorsTester(folder.newFolder().toPath(),
                                                             new VectorStore.Limits(15, 1L << 30, 40),
                                                             (id, token) -> !leavesOut || committedIds.contains(id),
                                                             QueueFixture::factory, KEYS, steps);
            tester.open();
            Model model = new Model();
            List<HeldView> held = new ArrayList<>();
            float[][] vectors = new float[8][];
            for (int i = 0; i < vectors.length; i++)
                vectors[i] = LiveVectorsTester.vector(random);
            String step = "";
            try
            {
                for (int i = 0; i < STEPS; i++)
                {
                    int choice = random.nextInt(100);
                    QueueFixture.Shard shard = tester.fixture.shards.get(random.nextInt(2));
                    if (choice < 45)
                    {
                        step = "write";
                        writeBatch(random, tester, model, shard, vectors);
                    }
                    else if (choice < 63)
                    {
                        step = "refresh";
                        refresh(tester, model, shard);
                    }
                    else if (choice < 70)
                    {
                        step = "failed refresh";
                        boolean isLate = random.nextBoolean();
                        if (isLate)
                            shard.readerFailure = new IOException("test");
                        else
                            shard.beforeRefresh = () -> { throw new IOException("test"); };
                        boolean isFailed = false;
                        try
                        {
                            shard.queue.refresh();
                        }
                        catch (IOException e)
                        {
                            isFailed = true;
                        }
                        assertThat(isFailed).isTrue();
                        shard.readerFailure = null;
                        shard.beforeRefresh = () -> {};
                    }
                    else if (choice < 85)
                    {
                        step = "work of the store";
                        int count = random.nextInt(12);
                        for (int j = 0; j < count; j++)
                            steps.runOne();
                    }
                    else if (choice < 90)
                    {
                        step = "commit";
                        tester.commit(shard);
                        model.committed.keySet().removeIf(key -> tester.shardOf(key) == shard);
                        putOf(tester, shard, model.applied, model.committed);
                        committedIds.clear();
                        for (QueueFixture.Shard each : tester.fixture.shards)
                            committedIds.addAll(tester.committed(each));
                    }
                    else if (choice < 93)
                    {
                        step = "cleanup";
                        long a = QueueFixture.token(random.nextInt(KEYS)).getLongValue();
                        long b = QueueFixture.token(random.nextInt(KEYS)).getLongValue();
                        TokenIntervals tokens = TokenIntervals.of(Math.min(a, b), Math.max(a, b));
                        shard.queue.deleteTokens(tokens);
                        model.applied.keySet().removeIf(key -> tester.shardOf(key) == shard
                                                               && tokens.contains(QueueFixture.token(key).getLongValue()));
                    }
                    else if (choice < 99)
                    {
                        step = "views";
                        if (held.size() == 5 || (!held.isEmpty() && random.nextBoolean()))
                            held.remove(random.nextInt(held.size())).view.release();
                        else
                            held.add(new HeldView(tester.views.acquire(), model.shown));
                    }
                    else
                    {
                        step = "crash";
                        for (HeldView view : held)
                            view.view.release();
                        held.clear();
                        tester.crash();
                        assertThat(steps.space.used()).isZero();
                        tester.open();
                        for (Map<Integer, float[]> map : List.of(model.applied, model.shown))
                        {
                            map.clear();
                            map.putAll(model.committed);
                        }
                    }
                    try (LiveVectorsTester.LastView view = tester.view())
                    {
                        tester.assertLive(view.get(), model.shown);
                        if (i % 10 == 0)
                            tester.assertFound(view.get());
                    }
                    if (i % 5 == 0)
                    {
                        for (HeldView view : held)
                            tester.assertLive(view.view.get(), view.expected);
                    }
                }
                assertThat(VectorTester.segments(tester.store)).isPositive();
            }
            catch (Throwable t)
            {
                throw new AssertionError("Seed " + seed + ", after: " + step, t);
            }
            finally
            {
                for (HeldView view : held)
                    view.view.release();
                tester.close();
            }
            assertThat(steps.space.used()).isZero();
        }
    }

    private static void refresh(LiveVectorsTester tester, Model model, QueueFixture.Shard shard) throws IOException
    {
        shard.queue.refresh();
        model.shown.keySet().removeIf(key -> tester.shardOf(key) == shard);
        putOf(tester, shard, model.applied, model.shown);
    }

    private static void putOf(LiveVectorsTester tester, QueueFixture.Shard shard, Map<Integer, float[]> from,
                              Map<Integer, float[]> to)
    {
        for (Map.Entry<Integer, float[]> entry : from.entrySet())
        {
            if (tester.shardOf(entry.getKey()) == shard)
                to.put(entry.getKey(), entry.getValue());
        }
    }

    private static void writeBatch(Random random, LiveVectorsTester tester, Model model, QueueFixture.Shard shard,
                                   float[][] vectors) throws IOException
    {
        // as the shard would wait for it
        while (tester.store.isFull())
            assertThat(tester.steps.runOne()).isTrue();
        Map<Integer, float[]> written = new HashMap<>();
        int count = 1 + random.nextInt(4);
        for (int j = 0; j < count; j++)
        {
            int key;
            do
            {
                // a few keys change most of the time
                key = random.nextInt(random.nextInt(3) == 0 ? KEYS : 8);
            }
            while (tester.shardOf(key) != shard);
            int kind = random.nextInt(10);
            float[] vector = kind < 5 ? vectors[random.nextInt(vectors.length)]
                                      : kind < 8 ? LiveVectorsTester.vector(random) : null;
            tester.fixture.write(key, kind == 9 ? "not json" : LiveVectorsTester.json(vector));
            written.put(key, vector);
        }
        boolean isRejected = random.nextInt(20) == 0;
        if (isRejected)
        {
            // only the documents with a vector or without: not those that take their place
            int[] left = { Integer.MAX_VALUE };
            shard.reject = update -> {
                if (left[0] == Integer.MAX_VALUE)
                    left[0] = written.size();
                return left[0]-- > 0;
            };
        }
        int refreshes = random.nextInt(8);
        if (refreshes == 0 || refreshes == 1)
            shard.hook = updates -> refresh(tester, model, shard);
        // the replacements of rejected documents are applied after them
        if (!isRejected && (refreshes == 1 || refreshes == 2))
        {
            shard.afterApply = () -> {
                put(model.applied, written);
                refresh(tester, model, shard);
            };
        }
        try
        {
            LiveVectorsTester.drain(shard.queue);
        }
        finally
        {
            shard.reject = update -> false;
            shard.hook = updates -> {};
            shard.afterApply = () -> {};
        }
        if (isRejected)
            written.replaceAll((key, vector) -> null);
        put(model.applied, written);
        assertThat(shard.queue.pending()).isZero();
    }

    private static void put(Map<Integer, float[]> model, Map<Integer, float[]> written)
    {
        for (Map.Entry<Integer, float[]> entry : written.entrySet())
        {
            if (entry.getValue() == null)
                model.remove(entry.getKey());
            else
                model.put(entry.getKey(), entry.getValue());
        }
    }
}
