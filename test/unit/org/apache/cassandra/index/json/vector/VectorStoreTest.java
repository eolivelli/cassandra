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
import java.nio.file.Files;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.function.LongConsumer;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import io.github.jbellis.jvector.vector.types.VectorFloat;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.TokenIntervals;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A store without shards: its queue, its graphs, its logs and its freezes.
 */
public class VectorStoreTest
{
    private static final int DIMENSION = 8;
    private static final VectorStore.HeldVectors NONE_HELD = (id, token) -> false;
    private static final long HEAP = 1L << 30;

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private final Random random = new Random(3);
    private VectorTester.Steps steps;
    private VectorIds ids;
    private VectorStore store;
    private int boot;
    private String openBefore;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void before() throws IOException
    {
        openBefore = StoreTester.openResources(folder.getRoot().toPath());
    }

    @After
    public void after() throws IOException
    {
        if (store == null)
            return;
        store.close();
        steps.close();
        assertThat(steps.space.used()).isZero();
        assertThat(StoreTester.openResources(folder.getRoot().toPath())).isEqualTo(openBefore);
    }

    private void open(long space, int insertQueue, int freezeVectors, VectorStore.HeldVectors held) throws IOException
    {
        steps = new VectorTester.Steps(space);
        reopen(insertQueue, freezeVectors, held);
    }

    private void reopen(int insertQueue, int freezeVectors, VectorStore.HeldVectors held) throws IOException
    {
        ids = new VectorIds(++boot);
        store = VectorStore.open(folder.getRoot().toPath(), StoreTester.options(DIMENSION), ids,
                                 new VectorStore.Limits(insertQueue, HEAP, freezeVectors), held, steps.builds, boot, 3);
    }

    private VectorFloat<?> vector()
    {
        float[] values = new float[DIMENSION];
        for (int i = 0; i < DIMENSION; i++)
            values[i] = (float) random.nextGaussian();
        return VectorData.unit(values);
    }

    private static Bytes key(long id)
    {
        return Bytes.wrap(("key" + id).getBytes());
    }

    /** Adds vectors whose token is their id. */
    private long[] add(int count) throws IOException
    {
        long[] added = new long[count];
        for (int i = 0; i < count; i++)
        {
            added[i] = ids.next();
            store.add(added[i], added[i], key(added[i]), vector());
        }
        return added;
    }

    private void change(LiveChange change) throws IOException
    {
        store.liveness(() -> change);
    }

    private void setLive(long... live) throws IOException
    {
        LiveChange change = new LiveChange();
        for (long id : live)
            change.set(id);
        change(change);
    }

    private Set<Long> live()
    {
        VectorView view = store.acquire();
        Set<Long> live = new HashSet<>();
        view.forEachLive(live::add);
        view.release();
        return live;
    }

    private long stored()
    {
        VectorView view = store.acquire();
        try
        {
            return view.storedVectors();
        }
        finally
        {
            view.release();
        }
    }

    @Test
    public void testAVectorIsFoundInTheQueueAndInTheGraph() throws IOException
    {
        open(HEAP, 100, 1000, VectorStore.HeldVectors.ALL);
        long[] added = add(20);
        setLive(added);
        VectorView queued = store.acquire();
        steps.runAll();
        assertThat(store.queued()).isZero();
        setLive(added);
        VectorView inserted = store.acquire();
        for (VectorView view : List.of(queued, inserted))
        {
            for (VectorTester.Found each : VectorTester.live(view).values())
                assertThat(VectorTester.search(view, each.vector, 20)).hasSize(20).anyMatch(found -> found.id == each.id);
            view.release();
        }
    }

    @Test
    public void testAFullStoreGoesOnWhenItIsHalfEmpty() throws IOException
    {
        open(HEAP, 10, 1000, VectorStore.HeldVectors.ALL);
        int[] calls = new int[1];
        store.addWriter(new VectorStore.Writer()
        {
            @Override
            public void forEachWaiting(LongConsumer ids)
            {
            }

            @Override
            public void mayGoOn()
            {
                calls[0]++;
            }
        });
        add(9);
        assertThat(store.isFull()).isFalse();
        add(2);
        assertThat(store.isFull()).isTrue();
        for (int i = 0; i < 5; i++)
            steps.runOne();
        assertThat(store.queued()).isEqualTo(6);
        assertThat(store.isFull()).isTrue();
        assertThat(calls[0]).isZero();
        steps.runOne();
        assertThat(store.isFull()).isFalse();
        assertThat(calls[0]).isEqualTo(1);
        steps.runAll();
        assertThat(calls[0]).isEqualTo(1);
    }

    @Test
    public void testFreezeKeepsTheBits() throws IOException
    {
        open(HEAP, 1000, 30, VectorStore.HeldVectors.ALL);
        long[] added = add(40);
        setLive(added[0], added[7], added[39]);
        VectorView before = store.acquire();
        steps.runAll();
        assertThat(VectorTester.segments(store)).isEqualTo(1);
        assertThat(stored()).isEqualTo(40);
        assertThat(live()).containsExactlyInAnyOrder(added[0], added[7], added[39]);
        // the view from before the freeze has its graph, and the heap of it
        assertThat(steps.space.used()).isGreaterThan(40 * DIMENSION * Float.BYTES);
        assertThat(VectorTester.search(before, vector(), 40)).hasSize(3);
        before.release();
        assertThat(steps.space.used()).isZero();
        assertThat(Files.list(folder.getRoot().toPath().resolve(StoreTester.NONCE).resolve("1"))
                        .filter(path -> path.getFileName().toString().contains("log"))).hasSize(1);
    }

    @Test
    public void testTheLargestGraphIsFrozenAtHalfOfTheSpace() throws IOException
    {
        open(40_000, 1000, 1000, VectorStore.HeldVectors.ALL);
        add(20);
        steps.runAll();
        assertThat(VectorTester.segments(store)).isZero();
        add(200);
        steps.runAll();
        assertThat(VectorTester.segments(store)).isPositive();
        assertThat(store.queued()).isZero();
        assertThat(steps.space.used()).isLessThan(20_000);
    }

    @Test
    public void testAFullSpaceStopsTheInsertions() throws IOException
    {
        open(20_000, 1000, 1000, VectorStore.HeldVectors.ALL);
        add(100);
        // its heap does not come back with the freeze
        VectorView held = store.acquire();
        steps.runAll();
        assertThat(VectorTester.segments(store)).isEqualTo(1);
        assertThat(steps.space.isFull()).isTrue();
        long[] added = add(10);
        steps.runAll();
        assertThat(store.queued()).isPositive();
        held.release();
        steps.runAll();
        assertThat(store.queued()).isZero();
        setLive(added);
        assertThat(stored()).isEqualTo(110);
        assertThat(live()).hasSize(10);
    }

    @Test
    public void testFreezeLeavesOutWhatIsDead() throws IOException
    {
        open(HEAP, 1000, 30, NONE_HELD);
        long[] added = add(40);
        store.addWriter(new VectorStore.Writer()
        {
            @Override
            public void forEachWaiting(LongConsumer ids)
            {
                ids.accept(added[3]);
            }

            @Override
            public void mayGoOn()
            {
            }
        });
        setLive(added[0], added[39]);
        steps.runAll();
        assertThat(stored()).isEqualTo(3);
        assertThat(live()).containsExactlyInAnyOrder(added[0], added[39]);
        assertThat(store.isNamedVectorHere(added[3])).isTrue();
        assertThat(store.isNamedVectorHere(added[4])).isFalse();

        // nothing is left of a graph without a vector to keep
        add(40);
        steps.runAll();
        assertThat(VectorTester.segments(store)).isEqualTo(1);
        assertThat(stored()).isEqualTo(3);
    }

    @Test
    public void testAVectorThatTheFreezeLeftOutIsLiveAgain() throws IOException
    {
        // the pass runs when the freeze has chosen: it asks for the vectors that are held
        long[][] added = new long[1][];
        boolean[] isSet = new boolean[1];
        long[] asked = new long[1];
        open(HEAP, 5, 30, (id, token) -> {
            asked[0] = id;
            if (id == added[0][39] && !isSet[0])
            {
                isSet[0] = true;
                try
                {
                    setLive(added[0][2], added[0][10]);
                }
                catch (IOException e)
                {
                    throw new AssertionError(e);
                }
            }
            return false;
        });
        added[0] = new long[40];
        for (int i = 0; i < 40; i++)
            added[0][i] = add(1)[0];
        setLive(added[0][0]);
        while (VectorTester.segments(store) == 0)
            assertThat(steps.runOne()).isTrue();
        assertThat(live()).containsExactlyInAnyOrder(added[0][0], added[0][2], added[0][10]);
        assertThat(stored()).isEqualTo(3);
        assertThat(store.queued()).isEqualTo(2);

        // they were durable before the log was removed
        VectorTester.crash(store);
        reopen(5, 30, NONE_HELD);
        for (int i : new int[]{ 0, 2, 10 })
            assertThat(store.isNamedVectorHere(added[0][i])).isTrue();
    }

    @Test
    public void testTheSegmentIsMadeAgainWhenTooManyAreLive() throws IOException
    {
        long[][] added = new long[1][];
        boolean[] isSet = new boolean[1];
        open(HEAP, 5, 30, (id, token) -> {
            if (id == added[0][39] && !isSet[0])
            {
                isSet[0] = true;
                try
                {
                    setLive(Arrays.copyOf(added[0], 6));
                }
                catch (IOException e)
                {
                    throw new AssertionError(e);
                }
            }
            return false;
        });
        added[0] = add(40);
        steps.runAll();
        assertThat(live()).hasSize(6);
        assertThat(stored()).isEqualTo(6);
        assertThat(store.queued()).isZero();
        assertThat(VectorTester.segments(store)).isEqualTo(1);
    }

    @Test
    public void testReplayAfterACrash() throws IOException
    {
        open(HEAP, 1000, 30, VectorStore.HeldVectors.ALL);
        long[] frozen = add(30);
        steps.runAll();
        long[] synced = add(10);
        store.sync();
        long[] lost = add(5);
        VectorTester.crash(store);

        reopen(1000, 30, VectorStore.HeldVectors.ALL);
        assertThat(live()).isEmpty();
        assertThat(store.queued()).isEqualTo(10);
        setLive(frozen);
        setLive(synced);
        setLive(lost);
        assertThat(live()).hasSize(40).doesNotContain(lost[0]);
        // the log goes on
        long[] added = add(25);
        setLive(added);
        steps.runAll();
        assertThat(VectorTester.segments(store)).isEqualTo(2);
        assertThat(live()).hasSize(65);
    }

    @Test
    public void testStopBetweenTheStepsOfAFreeze() throws IOException
    {
        open(HEAP, 1000, 30, VectorStore.HeldVectors.ALL);
        add(30);
        // the new log, and a part of the insertions
        for (int i = 0; i < 10; i++)
            steps.runOne();
        add(3);
        assertThat(VectorTester.segments(store)).isZero();
        store.sync();
        VectorTester.crash(store);

        reopen(1000, 30, VectorStore.HeldVectors.ALL);
        assertThat(stored()).isEqualTo(33);
        steps.runAll();
        assertThat(VectorTester.segments(store)).isEqualTo(1);
        assertThat(stored()).isEqualTo(33);
    }

    @Test
    public void testAFailedFreezeIsTriedAgain() throws IOException
    {
        boolean[] fails = { true };
        open(HEAP, 1000, 30, (id, token) -> {
            if (fails[0])
                throw new IllegalStateException("test");
            return true;
        });
        long[] added = add(30);
        // what is live needs no question: one is dead
        setLive(Arrays.copyOf(added, 29));
        steps.runAll();
        assertThat(VectorTester.segments(store)).isZero();
        assertThat(steps.retries).hasSize(1);
        // writes and insertions go on
        add(3);
        steps.runAll();
        assertThat(store.queued()).isZero();
        assertThat(live()).hasSize(29);
        fails[0] = false;
        steps.retries.remove().run();
        steps.runAll();
        assertThat(VectorTester.segments(store)).isEqualTo(1);
        assertThat(live()).hasSize(29);
    }

    @Test
    public void testIdsOfAnotherStart() throws IOException
    {
        open(HEAP, 1000, 30, VectorStore.HeldVectors.ALL);
        add(3);
        store.close();
        assertThatThrownBy(() -> VectorStore.open(folder.getRoot().toPath(), StoreTester.options(DIMENSION),
                                                  new VectorIds(1), new VectorStore.Limits(10, HEAP, 10), VectorStore.HeldVectors.ALL,
                                                  steps.builds, 2))
            .isInstanceOf(IOException.class).hasMessageContaining("allocated again");
    }

    @Test
    public void testBulkSegmentWithIdsSetAside() throws IOException
    {
        open(HEAP, 1000, 1000, VectorStore.HeldVectors.ALL);
        StoreTester.Source source = StoreTester.source(50, DIMENSION, ids.next());
        while (ids.highest() < source.ids[49])
            ids.next();
        VectorLog log = store.addBulkLog();
        StoreTester.append(log, source);
        store.sync();
        assertThat(log.syncedLength()).isEqualTo(log.length());

        assertThat(store.isNamedVectorHere(source.ids[1])).isTrue();
        change(new LiveChange().clear(source.ids[1]).clear(source.ids[2]));
        assertThat(store.isNamedVectorHere(source.ids[1])).isFalse();
        change(new LiveChange().set(source.ids[2]));
        long token = source.tokens[7];
        change(new LiveChange().delete(TokenIntervals.of(token, token), source.ids[7])
                               .delete(TokenIntervals.of(source.tokens[9], source.tokens[9]), source.ids[9] - 1));
        assertThat(live()).isEmpty();

        store.publishBulk(log, log.length(), StoreTester.write(store.files(), source));
        Set<Long> expected = new HashSet<>();
        for (int i = 0; i < 50; i++)
        {
            if (i != 1 && i != 7)
                expected.add(source.ids[i]);
        }
        assertThat(live()).isEqualTo(expected);
        assertThat(store.isNamedVectorHere(source.ids[1])).isTrue();
    }

    @Test
    public void testTooManyIdsSetAside()
    {
        IdsSetAside setAside = new IdsSetAside(3);
        for (int i = 1; i <= 3; i++)
            setAside.add(i);
        setAside.remove(2);
        setAside.add(4);
        assertThat(setAside.contains(1)).isTrue();
        assertThat(setAside.isIncomplete()).isFalse();
        setAside.add(5);
        assertThat(setAside.contains(1)).isFalse();
        assertThat(setAside.isIncomplete()).isTrue();
        setAside.clear();
        assertThat(setAside.isIncomplete()).isFalse();
    }
}
