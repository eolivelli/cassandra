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
import java.nio.ByteBuffer;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Queue;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.LongConsumer;
import java.util.stream.Stream;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultyFileSystem;
import org.apache.cassandra.index.json.fault.FileDamage;
import org.apache.cassandra.index.json.fault.FileFaults;
import org.apache.cassandra.distributed.shared.WithProperties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A store without shards: its queue, its graphs, its logs and its freezes.
 */
public class VectorStoreTest
{
    private static final int DIMENSION = 16;
    private static final VectorStore.HeldVectors NONE_HELD = (id, token) -> false;
    private static final long HEAP = 1L << 30;

    private static final long STALL = TimeUnit.SECONDS.toNanos(120);

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private final Random random = new Random(3);
    private VectorTester.Steps steps;
    private VectorIds ids;
    private VectorStore store;
    private long now = System.nanoTime();
    private Path root;
    private int boot;
    private String openBefore;

    private static WithProperties properties;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
        properties = FaultyFileSystem.properties();
    }

    @AfterClass
    public static void restoreProperties()
    {
        properties.close();
    }

    @Before
    public void before() throws IOException
    {
        root = folder.getRoot().toPath();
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
        assertThat(store.nativeBytes()).isZero();
        assertThat(StoreTester.openResources(folder.getRoot().toPath())).isEqualTo(openBefore);
    }

    private void open(long space, int insertQueue, int freezeVectors, VectorStore.HeldVectors held) throws IOException
    {
        root = folder.newFolder().toPath();
        steps = new VectorTester.Steps(space);
        reopen(insertQueue, freezeVectors, held);
    }

    private void reopen(int insertQueue, int freezeVectors, VectorStore.HeldVectors held) throws IOException
    {
        ids = new VectorIds(++boot);
        store = VectorStore.open(root, StoreTester.options(DIMENSION), ids,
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

    /** As a refresh does it. */
    private void refresh(LiveChange change) throws IOException
    {
        store.replace(store.next(store.resolve(change)));
    }

    private void setLive(long... live) throws IOException
    {
        change(setting(live));
    }

    private static LiveChange setting(long... live)
    {
        LiveChange change = new LiveChange();
        for (long id : live)
            change.set(id);
        return change;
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
                assertThat(VectorTester.search(view, VectorTester.decoded(each.stored, DIMENSION), 20)).hasSize(20).anyMatch(found -> found.id == each.id);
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
        assertThat(Files.list(root.resolve(StoreTester.NONCE).resolve("1"))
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

    /** The hook runs once, at the first time that the store comes to the point. */
    private void once(VectorStore.Point point, VectorStore.Hook hook)
    {
        boolean[] isDone = new boolean[1];
        store.hook = at -> {
            if (at == point && !isDone[0])
            {
                isDone[0] = true;
                hook.at(at);
            }
        };
    }

    /** Opens one more store in the same space, which the test closes. */
    private VectorStore openOther(int insertQueue, int freezeVectors) throws IOException
    {
        return VectorStore.open(root, VectorTester.options("fedcba98765432100123456789abcdef", DIMENSION),
                                new VectorIds(1), new VectorStore.Limits(insertQueue, HEAP, freezeVectors, STALL),
                                VectorStore.HeldVectors.ALL, steps.builds, 1);
    }

    private void openWithStall(long space, int insertQueue, int freezeVectors) throws IOException
    {
        root = folder.newFolder().toPath();
        steps = new VectorTester.Steps(space);
        openInSteps(insertQueue, freezeVectors);
    }

    private void openInSteps(int insertQueue, int freezeVectors) throws IOException
    {
        ids = new VectorIds(++boot);
        store = VectorStore.open(root, StoreTester.options(DIMENSION), ids,
                                 new VectorStore.Limits(insertQueue, HEAP, freezeVectors, STALL),
                                 VectorStore.HeldVectors.ALL, steps.builds, boot);
    }

    private void addTo(VectorStore store, int count) throws IOException
    {
        for (int i = 0; i < count; i++)
        {
            long id = store.ids().next();
            store.add(id, id, key(id), vector());
        }
    }

    /** As the shards do for this many seconds. */
    private void look(int seconds, VectorStore... stores)
    {
        for (int i = 0; i < seconds; i++)
        {
            now += TimeUnit.SECONDS.toNanos(1);
            for (VectorStore each : stores)
                each.failIfStalled(now);
        }
    }

    /** @return the space that this many vectors of a graph take */
    private long spaceOf(int vectors) throws IOException
    {
        steps = new VectorTester.Steps(HEAP);
        ids = new VectorIds(1);
        try (VectorStore alone = VectorStore.open(folder.newFolder().toPath(), StoreTester.options(DIMENSION), ids,
                                                  new VectorStore.Limits(vectors + 1, HEAP, vectors + 1),
                                                  VectorStore.HeldVectors.ALL, steps.builds, 1))
        {
            addTo(alone, vectors);
            steps.runAll();
            return steps.space.used();
        }
        finally
        {
            steps.close();
        }
    }

    @Test
    public void testAFailedStoreGivesItsSpaceBack() throws IOException
    {
        long space = spaceOf(2000);
        openWithStall(space, 3000, 5000);
        try (VectorStore other = openOther(3000, 5000))
        {
            setLive(add(30));
            store.startFreeze();
            steps.runAll();
            assertThat(VectorTester.segments(store)).isEqualTo(1);
            // alone in a graph that takes writes, and frozen already in the other
            store.hook = point -> {
                if (point == VectorStore.Point.SEGMENT_WRITTEN)
                    throw new IOException("test");
            };
            add(1200);
            steps.runAll();
            VectorView old = store.acquire();
            store.fail(new IOException("test"));
            steps.retries.forEach(Runnable::run);
            steps.runAll();
            assertThat(store.queued()).isZero();
            assertThat(live()).hasSize(30);
            assertThat(old.recents()).isNotEmpty();
            old.release();
            assertThat(store.recentBytes()).isZero();

            addTo(other, 2500);
            steps.runAll();
            assertThat(other.queued()).isZero();
            assertThat(other.freezes()).isPositive();
            // the shards go on
            add(1);
            store.sync();
            VectorTester.segments(store);
        }
    }

    /** While a thread works for the store that has failed, its graphs stay. */
    @Test
    public void testAStoreThatFailsDuringItsFreeze() throws IOException
    {
        openWithStall(HEAP, 1000, 30);
        once(VectorStore.Point.SEGMENT_WRITTEN, point -> {
            store.fail(new IOException("test"));
            assertThat(steps.runOne()).isFalse();
        });
        add(40);
        steps.runAll();
        assertThat(VectorTester.segments(store)).isEqualTo(1);
        assertThat(store.freezes()).isEqualTo(1);
        assertThat(store.recentBytes()).isZero();
        assertThat(steps.space.used()).isZero();
    }

    @Test
    public void testAStoreThatWaitsForTheWorkOfAnotherDoesNotFail() throws IOException
    {
        openWithStall(HEAP, 1000, 300);
        try (VectorStore other = openOther(1, 1000))
        {
            add(300);
            store.startFreeze();
            addTo(other, 1);
            for (int i = 0; i < 300; i++)
            {
                assertThat(steps.runOne()).isTrue();
                look(1, other, store);
            }
            // longer than the limit in the freeze of the other store, and in this one
            boolean[] isWorkDone = new boolean[1];
            store.hook = point -> {
                if (point != VectorStore.Point.SEGMENT_WRITTEN)
                    return;
                look(300, other, store);
                isWorkDone[0] = other.isWorkDone(now, 1);
            };
            assertThat(other.queued()).isEqualTo(1);
            assertThat(steps.runOne()).isTrue();
            assertThat(isWorkDone[0]).isTrue();
            assertThat(other.hasFailed()).isFalse();
            assertThat(store.hasFailed()).isFalse();
            steps.runAll();
            assertThat(other.queued()).isZero();
        }
    }

    /** The views that are kept are asked for first. One that a search still has is no reason to fail. */
    @Test
    public void testAStoreWaitsForTheSpaceOfOldViews() throws IOException
    {
        long space = spaceOf(60);
        List<Runnable> tasks = new ArrayList<>();
        root = folder.newFolder().toPath();
        steps = new VectorTester.Steps(space, 1, tasks::add);
        openInSteps(20, 1000);
        List<VectorView> kept = new ArrayList<>();
        steps.builds.setKeptViews(() -> {
            kept.forEach(VectorView::release);
            kept.clear();
        });
        VectorView searched = null;
        for (int i = 0; steps.space.used() < space; i++)
        {
            add(10);
            kept.add(store.acquire());
            if (i == 0)
                searched = store.acquire();
            steps.runAll();
        }
        tasks.clear();
        add(20);
        steps.runAll();
        assertThat(store.isFull()).isTrue();
        look(300, store);
        assertThat(store.hasFailed()).isFalse();
        assertThat(tasks).isNotEmpty();
        searched.release();
        tasks.forEach(Runnable::run);
        steps.runAll();
        assertThat(kept).isEmpty();
        assertThat(store.queued()).isZero();
        assertThat(store.hasFailed()).isFalse();
    }

    /** Its freeze keeps the space from the others, and its own queue is empty. */
    @Test
    public void testAStoreWhoseFreezeFailsInAFullSpaceFails() throws IOException
    {
        long space = spaceOf(2000);
        openWithStall(space, 2000, 5000);
        try (VectorStore other = openOther(2000, 5000))
        {
            add(1200);
            store.hook = point -> {
                if (point == VectorStore.Point.SEGMENT_WRITTEN)
                    throw new IOException("No space left on device");
            };
            steps.runAll();
            assertThat(store.queued()).isZero();
            look(300, store, other);
            // nobody waits for the space yet
            assertThat(store.hasFailed()).isFalse();
            addTo(other, 900);
            steps.runAll();
            assertThat(other.queued()).isPositive();
            look(300, store, other);
            assertThat(store.hasFailed()).isTrue();
            assertThat(other.hasFailed()).isFalse();
            steps.retries.forEach(Runnable::run);
            steps.runAll();
            assertThat(other.queued()).isZero();
        }
    }

    /** What it had is for the restart. */
    @Test
    public void testAStalledStoreSyncsItsLog() throws IOException
    {
        open(HEAP, 1000, 1000, VectorStore.HeldVectors.ALL);
        add(30);
        store.fail(new IOException("test"));
        store.sync();
        steps.runAll();
        store.sync();
        VectorTester.crash(store);
        reopen(1000, 1000, VectorStore.HeldVectors.ALL);
        assertThat(VectorTester.stored(store)).hasSize(30);
    }

    /** No commit comes between the freeze and the stop: the other log is synced before the manifest loses the first. */
    @Test
    public void testAStopAfterAFreezeWithVectorsThatAreLiveAgain() throws IOException
    {
        for (int count : new int[]{ 2, 12 })
        {
            if (store != null)
                after();
            open(HEAP, 5, 30, NONE_HELD);
            long[] added = add(30);
            long[] again = Arrays.copyOf(added, count);
            once(VectorStore.Point.SEGMENT_WRITTEN, point -> setLive(again));
            while (store.freezes() == 0)
                assertThat(steps.runOne()).isTrue();
            VectorTester.crash(store);
            reopen(1000, 1000, NONE_HELD);
            setLive(again);
            assertThat(live()).hasSize(count);
        }
    }

    @Test
    public void testAGraphThatCannotBeMadeForANewLog() throws IOException
    {
        open(HEAP, 5, 30, NONE_HELD);
        long[] added = add(30);
        int[] places = new int[1];
        store.hook = point -> {
            if (point == VectorStore.Point.SEGMENT_WRITTEN)
                setLive(Arrays.copyOf(added, 12));
            // twice at the start of the freeze, and at the log of the vectors that are live again
            int place = point == VectorStore.Point.LOG_ADDED ? places[0]++ : 2;
            if (place != 2)
                throw new IOException("test");
        };
        long logs = logs();
        for (int i = 0; i < 2; i++)
        {
            steps.runAll();
            assertThat(logs()).isEqualTo(logs + 1);
            steps.retries.remove().run();
        }
        steps.runAll();
        assertThat(steps.retries).hasSize(1);
        assertThat(store.freezes()).isZero();
        assertThat(logs()).isEqualTo(logs + 2);
        store.hook = point -> {};
        steps.retries.remove().run();
        steps.runAll();
        // the next freeze takes it
        add(30);
        store.startFreeze();
        assertThat(store.freezes()).isEqualTo(1);
        assertThat(logs()).isEqualTo(logs + 1);
        assertThat(live()).hasSize(12);
    }

    /** Those that a freeze leaves out come back under their ids, in a log of their own, and the segment stays. */
    @Test
    public void testMoreVectorsThanTheQueueHoldsAreLiveAgain() throws IOException
    {
        open(HEAP, 5, 30, NONE_HELD);
        long[] added = add(40);
        int[] segments = new int[1];
        boolean[] isLive = new boolean[1];
        store.hook = point -> {
            if (point != VectorStore.Point.SEGMENT_WRITTEN)
                return;
            segments[0]++;
            if (!isLive[0])
                setLive(Arrays.copyOf(added, 6));
            isLive[0] = true;
        };
        while (store.freezes() == 0)
            assertThat(steps.runOne()).isTrue();
        assertThat(live()).hasSize(6);
        assertThat(VectorTester.stored(store)).hasSize(6);
        // more than the queue holds wait, as after a restart
        assertThat(store.queued()).isEqualTo(6);
        assertThat(store.isFull()).isTrue();
        // in the log of the graph that takes writes come the others
        long[] later = add(3);
        setLive(later);
        steps.runAll();
        assertThat(segments[0]).isEqualTo(2);
        assertThat(store.queued()).isZero();
        assertThat(live()).hasSize(9);
        VectorTester.crash(store);
        reopen(5, 30, NONE_HELD);
        assertThat(VectorTester.stored(store)).hasSizeGreaterThanOrEqualTo(6);
    }

    /** A try that fails after it has written vectors to another log: no try after it stores them twice. */
    @Test
    public void testAFreezeThatFailsAfterItHasWrittenVectorsAgain() throws IOException
    {
        for (int count : new int[]{ 2, 12 })
        {
            if (store != null)
                after();
            open(HEAP, 5, 30, NONE_HELD);
            long[] added = add(40);
            long[] again = Arrays.copyOf(added, count);
            boolean[] fails = { true };
            store.hook = point -> {
                if (point == VectorStore.Point.SEGMENT_WRITTEN)
                    setLive(again);
                if (point == VectorStore.Point.LIVE_AGAIN_WRITTEN && fails[0])
                {
                    fails[0] = false;
                    throw new IOException("test");
                }
            };
            steps.runAll();
            assertThat(steps.retries).hasSize(1);
            assertThat(live()).hasSize(count);
            steps.retries.remove().run();
            steps.runAll();
            assertThat(store.freezes()).isPositive();
            assertThat(live()).hasSize(count);
            assertThat(VectorTester.stored(store)).hasSize(count);
        }
    }

    /** Both logs have the vectors when the node stops before the manifest: they are replayed once. */
    @Test
    public void testAStopAfterAFreezeHasWrittenVectorsAgain() throws IOException
    {
        for (int count : new int[]{ 2, 12 })
        {
            if (store != null)
                after();
            open(HEAP, 5, 30, NONE_HELD);
            Set<Long> all = new HashSet<>();
            long[] added = add(40);
            long[] again = Arrays.copyOf(added, count);
            for (long id : added)
                all.add(id);
            store.sync();
            store.hook = point -> {
                if (point == VectorStore.Point.SEGMENT_WRITTEN)
                    setLive(again);
                if (point == VectorStore.Point.LIVE_AGAIN_WRITTEN)
                    throw new IOException("test");
            };
            steps.runAll();
            VectorTester.crash(store);
            reopen(1000, 1000, NONE_HELD);
            assertThat(VectorTester.stored(store)).isEqualTo(all);
            setLive(again);
            assertThat(live()).hasSize(count);
            steps.runAll();
            VectorView view = store.acquire();
            for (VectorTester.Found each : VectorTester.live(view).values())
                assertThat(VectorTester.search(view, VectorTester.decoded(each.stored, DIMENSION), count)).hasSize(count);
            view.release();
        }
    }

    /** Until the documents have said what is live, nothing is taken for dead. */
    @Test
    public void testAFreezeBeforeTheFirstPass() throws IOException
    {
        open(HEAP, 1000, 1000, NONE_HELD);
        add(30);
        store.sync();
        VectorTester.crash(store);
        reopen(1000, 30, NONE_HELD);
        steps.runAll();
        assertThat(VectorTester.segments(store)).isEqualTo(1);
        assertThat(stored()).isEqualTo(30);
        // a refresh that no view showed during the pass is not in what it read
        VectorStore.Writer writer = new VectorStore.Writer()
        {
            @Override
            public void forEachWaiting(LongConsumer ids)
            {
            }

            @Override
            public void mayGoOn()
            {
            }
        };
        store.addWriter(writer);
        once(VectorStore.Point.PASS_READ, point -> store.refreshNotShown(writer));
        setLive();
        add(30);
        steps.runAll();
        assertThat(stored()).isEqualTo(60);
        store.livenessOf(writer, LiveChange::new);
        add(30);
        steps.runAll();
        assertThat(stored()).isEqualTo(60);
    }

    /** Fails as often as the test says, before the view is there. */
    private final class FailingPublisher implements VectorStore.Publisher
    {
        int failures;

        @Override
        public synchronized void publish(VectorStore store, VectorStore.Update update) throws IOException
        {
            if (failures > 0)
            {
                failures--;
                throw new IOException("test");
            }
            update.prepare();
            store.replace(store.next(update));
        }
    }

    @Test
    public void testPublicationsThatFail() throws IOException
    {
        open(HEAP, 1000, 30, VectorStore.HeldVectors.ALL);
        FailingPublisher publisher = new FailingPublisher();
        store.publishBy(publisher);
        long[] added = add(30);
        setLive(added);
        // the log that the first try leaves is used by the next one
        for (int i = 0; i < 3; i++)
        {
            publisher.failures = 1;
            steps.runAll();
            assertThat(store.hasFrozen()).isFalse();
            steps.retries.remove().run();
        }
        assertThat(logs()).isEqualTo(2);

        // the manifest has the segment, and the view the graph
        store.hook = point -> {
            if (point == VectorStore.Point.LIVE_AGAIN_WRITTEN)
                publisher.failures = 2;
        };
        steps.runAll();
        assertThat(VectorTester.segments(store)).isZero();
        assertThat(live()).hasSize(30);
        steps.retries.remove().run();
        steps.runAll();
        assertThat(VectorTester.segments(store)).isZero();
        steps.retries.remove().run();
        steps.runAll();
        assertThat(steps.retries).isEmpty();
        assertThat(VectorTester.segments(store)).isEqualTo(1);
        assertThat(store.freezes()).isEqualTo(1);
        assertThat(live()).hasSize(30);
        assertThat(logs()).isEqualTo(1);
    }

    private long logs() throws IOException
    {
        try (Stream<Path> files = Files.list(root.resolve(StoreTester.NONCE).resolve("1")))
        {
            return files.filter(path -> path.getFileName().toString().contains("log")).count();
        }
    }

    /** The commits sync the log of a graph that is being frozen: the writers do not wait for that when it begins. */
    @Test
    public void testAFreezeDoesNotSyncTheLogWhenItBegins() throws IOException
    {
        open(HEAP, 1000, 1000, VectorStore.HeldVectors.ALL);
        add(5);
        store.startFreeze();
        VectorView view = store.acquire();
        VectorLog frozen = view.recents().get(0).graph().log();
        view.release();
        assertThat(frozen.syncedLength()).isLessThan(frozen.length());
        store.sync();
        assertThat(frozen.syncedLength()).isEqualTo(frozen.length());
    }

    @Test
    public void testAClosedStoreStopsItsThreads() throws IOException
    {
        open(HEAP, 1000, 1000, VectorStore.HeldVectors.ALL);
        add(5);
        store.startFreeze();
        store.close();
        assertThatThrownBy(() -> store.finishFreeze()).isInstanceOf(OperationStoppedException.class);
        assertThatThrownBy(() -> store.nextInsertion(false)).isInstanceOf(OperationStoppedException.class);
        assertThatThrownBy(() -> store.acquire()).isInstanceOf(IllegalStateException.class);
    }

    @Test
    public void testAVectorThatIsAddedTwice() throws IOException
    {
        open(HEAP, 4, 1000, VectorStore.HeldVectors.ALL);
        long id = ids.next();
        for (int i = 0; i < 4; i++)
            store.add(id, id, key(id), vector());
        assertThat(store.queued()).isEqualTo(1);
        assertThat(store.isFull()).isFalse();
        steps.runAll();
        assertThat(store.queued()).isZero();
    }

    /** The store that is open again is full, and no writer adds a vector that would start a thread. */
    @Test
    public void testEveryThreadInsertsAfterARestart() throws IOException
    {
        open(HEAP, 20, 1000, VectorStore.HeldVectors.ALL);
        add(100);
        store.sync();
        VectorTester.crash(store);
        steps.close();
        Queue<Runnable> workers = new ArrayDeque<>();
        steps = new VectorTester.Steps(HEAP, 4, workers::add);
        reopen(20, 1000, VectorStore.HeldVectors.ALL);
        assertThat(store.isFull()).isTrue();
        assertThat(workers).hasSize(1);
        workers.remove().run();
        assertThat(workers).hasSize(3);
        assertThat(store.queued()).isZero();
        workers.forEach(Runnable::run);
    }

    @Test
    public void testAStoreWithoutProgressFails() throws IOException
    {
        steps = new VectorTester.Steps(HEAP);
        ids = new VectorIds(++boot);
        store = VectorStore.open(root, StoreTester.options(DIMENSION), ids,
                                 new VectorStore.Limits(4, HEAP, 1000, TimeUnit.SECONDS.toNanos(10)),
                                 VectorStore.HeldVectors.ALL, steps.builds, boot);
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
        long now = System.nanoTime();
        add(4);
        // a pause of the process, and a store that inserts one vector from time to time
        store.failIfStalled(now);
        now += TimeUnit.HOURS.toNanos(1);
        store.failIfStalled(now);
        for (int i = 0; i < 30; i++)
        {
            now += TimeUnit.SECONDS.toNanos(1);
            store.failIfStalled(now);
            if (i == 5 || i == 13 || i == 21)
                steps.runOne();
        }
        assertThat(store.hasFailed()).isFalse();
        assertThat(store.isFull()).isFalse();
        calls[0] = 0;
        add(3);
        assertThat(store.isFull()).isTrue();
        for (int i = 0; i < 12; i++)
        {
            now += TimeUnit.SECONDS.toNanos(1);
            store.failIfStalled(now);
        }
        assertThat(store.hasFailed()).isTrue();
        assertThat(store.isFull()).isFalse();
        assertThat(calls[0]).isEqualTo(1);
        // the shards go on
        add(10);
        store.sync();
        assertThat(store.queued()).isEqualTo(4);
        assertThat(store.isFull()).isFalse();
        // its graphs end, and nothing is inserted
        assertThat(steps.runOne()).isTrue();
        assertThat(store.queued()).isZero();
        assertThat(steps.runOne()).isFalse();
    }

    @Test
    public void testALogThatCannotBeWrittenFailsTheStore() throws IOException
    {
        FileFaults faults = new FileFaults();
        root = FaultyFileSystem.create(FileSystems.getDefault(), faults)
                                    .getPath(folder.getRoot().toPath().toRealPath().toString());
        for (boolean isSync : new boolean[]{ false, true })
        {
            if (store != null)
                after();
            steps = new VectorTester.Steps(HEAP);
            ids = new VectorIds(++boot);
            store = VectorStore.open(root, StoreTester.options(DIMENSION), ids, new VectorStore.Limits(1000, HEAP, 1000),
                                     VectorStore.HeldVectors.ALL, steps.builds, boot);
            add(3);
            try (Fault ignored = isSync ? faults.failSyncs(file -> file.contains("log"))
                                        : faults.fillDisk(file -> file.contains("log"), 10))
            {
                if (isSync)
                    store.sync();
                else
                    add(1);
            }
            assertThat(store.hasFailed()).isTrue();
            add(1);
            store.sync();
        }
    }

    @Test
    public void testAPublicationOfABulkSegmentThatFails() throws IOException
    {
        open(HEAP, 1000, 1000, VectorStore.HeldVectors.ALL);
        FailingPublisher publisher = new FailingPublisher();
        store.publishBy(publisher);
        StoreTester.Source source = StoreTester.source(50, DIMENSION, ids.next());
        while (ids.highest() < source.ids[49])
            ids.next();
        VectorLog log = store.addBulkLog();
        StoreTester.append(log, source);
        refresh(new LiveChange().clear(source.ids[1]));
        publisher.failures = 1;
        store.publishBulk(log, log.length(), StoreTester.write(store.files(), source));
        assertThat(live()).isEmpty();
        // what a view has shown since counts too
        refresh(new LiveChange().clear(source.ids[2]));
        steps.runAll();
        assertThat(live()).hasSize(48).doesNotContain(source.ids[1], source.ids[2]);
        assertThat(store.freezes()).isZero();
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
        assertThatThrownBy(() -> VectorStore.open(root, StoreTester.options(DIMENSION),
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
        refresh(new LiveChange().clear(source.ids[1]).clear(source.ids[2]));
        assertThat(store.isNamedVectorHere(source.ids[1])).isFalse();
        refresh(new LiveChange().set(source.ids[2]));
        long token = source.tokens[7];
        refresh(new LiveChange().delete(TokenIntervals.of(token, token), source.ids[7])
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

    /** No search returns it, its id is not known any more, and the same vector can be added again under it. */
    @Test
    public void testADamagedVectorIsAddedAgain() throws IOException
    {
        open(HEAP, 1000, 30, VectorStore.HeldVectors.ALL);
        long[] added = new long[40];
        List<VectorFloat<?>> vectors = new ArrayList<>();
        for (int i = 0; i < 40; i++)
        {
            added[i] = ids.next();
            vectors.add(vector());
            store.add(added[i], added[i], key(added[i]), vectors.get(i));
        }
        setLive(added);
        steps.runAll();
        VectorView before = store.acquire();
        VectorSegment segment = before.segments().get(0).segment();
        int first;
        try (OnDiskGraphIndex.View graph = segment.graph().getView())
        {
            first = graph.entryNode().node;
        }
        int bad = first == 11 ? 12 : 11;
        FileDamage.flip(segment.paths().get(0), segment.entry.layout.storedVector(bad) + 40, 1);
        assertThat(segment.verify()).isEqualTo(FileState.READY);
        store.replaceSegment(store.files().withoutDamaged(segment));
        assertThat(live()).hasSize(39).doesNotContain(added[bad]);
        VectorView after = store.acquire();
        assertThat(VectorTester.search(after, vectors.get(bad), 40)).hasSize(39).noneMatch(found -> found.id == added[bad]);
        after.release();
        before.release();

        store.add(added[bad], added[bad], key(added[bad]), vectors.get(bad));
        setLive(added);
        for (int round = 0; round < 2; round++)
        {
            VectorView again = store.acquire();
            assertThat(VectorTester.live(again)).hasSize(40);
            assertThat(VectorTester.search(again, vectors.get(bad), 1)).extracting(found -> found.id).containsExactly(added[bad]);
            again.release();
            store.sync();
            VectorTester.crash(store);
            reopen(1000, 30, VectorStore.HeldVectors.ALL);
            setLive(added);
        }
    }

    /** What a repair makes absent is told, also when only its publication fails, and can be added again at once. */
    @Test
    public void testARepairTellsWhatIsNotLiveAnyMore() throws IOException
    {
        for (boolean isPublicationFailed : new boolean[]{ false, true })
        {
            if (store != null)
                after();
            open(HEAP, 1000, 30, VectorStore.HeldVectors.ALL);
            long[] added = add(40);
            // the fourth one is not live before
            setLive(Arrays.stream(added).filter(id -> id != added[3]).toArray());
            steps.runAll();
            VectorView view = store.acquire();
            VectorSegment segment = view.segments().get(0).segment();
            view.release();
            VectorSegment named = store.files().newNames(segment, id -> id == added[3] || id == added[5] || id == added[6]
                                                                        ? null : new VectorNames.Name(id, key(id)));
            if (isPublicationFailed)
                once(VectorStore.Point.FILES_CHANGED, point -> {
                    throw new IOException("test");
                });
            long[] absent = store.replaceSegment(named);
            if (isPublicationFailed)
                assertThat(absent).containsExactlyInAnyOrder(added[3], added[5], added[6]);
            else
                assertThat(absent).containsExactlyInAnyOrder(added[5], added[6]);
            // the store has the segment, which the next one is made from
            VectorFloat<?> again = vector();
            store.add(added[5], added[5], key(added[5]), again);
            refresh(new LiveChange().set(added[5]));
            steps.runAll();
            assertThat(live()).hasSize(38).contains(added[5]).doesNotContain(added[3], added[6]);
            view = store.acquire();
            assertThat(VectorTester.live(view).get(added[5]).stored).isEqualTo(VectorTester.stored(again));
            view.release();
        }
    }

    /** One byte of a record changes before the vector comes to the graph: no segment gets it, and the others go on. */
    @Test
    public void testADamagedRecordIsLost() throws IOException
    {
        open(HEAP, 1000, 30, VectorStore.HeldVectors.ALL);
        long[] added = add(40);
        setLive(added);
        VectorView view = store.acquire();
        VectorLog log = view.recents().get(0).graph().log();
        List<Long> records = new ArrayList<>();
        log.scan(log.length(), (record, position) -> records.add(position));
        FileDamage.flip(log.path(), records.get(5) + 7, 1);
        view.release();
        steps.runAll();
        assertThat(store.hasFailed()).isFalse();
        assertThat(store.lostVectors()).isEqualTo(1);
        assertThat(VectorTester.segments(store)).isEqualTo(1);
        assertThat(live()).hasSize(39).doesNotContain(added[5]);
        assertThat(store.isNamedVectorHere(added[5])).isFalse();

        store.add(added[5], added[5], key(added[5]), vector());
        setLive(added);
        steps.runAll();
        assertThat(live()).hasSize(40);
    }

    /** The bytes of a vector that is live again are those of its first encoding, and its length is known. */
    @Test
    public void testVectorsThatAreLiveAgainKeepTheirBytes() throws IOException
    {
        open(HEAP, 1000, 30, NONE_HELD);
        long[] added = new long[40];
        List<VectorFloat<?>> vectors = new ArrayList<>();
        for (int i = 0; i < 40; i++)
        {
            added[i] = ids.next();
            vectors.add(vector());
            if (i == 3)
                vectors.get(i).set(0, 9);
            store.add(added[i], added[i], key(added[i]), vectors.get(i));
        }
        setLive(Arrays.copyOfRange(added, 20, 40));
        once(VectorStore.Point.SEGMENT_WRITTEN, point -> refresh(setting(Arrays.copyOf(added, 20))));
        steps.runAll();
        assertThat(VectorTester.segments(store)).isEqualTo(1);
        long[] later = add(30);
        refresh(setting(later));
        steps.runAll();
        VectorView view = store.acquire();
        assertThat(view.segments()).hasSize(2);
        assertThat(view.segments().get(0).segment().areUnitLength()).isTrue();
        VectorSegment second = view.segments().get(1).segment();
        assertThat(second.areUnitLength()).isFalse();
        for (int i = 0; i < 20; i++)
        {
            ByteBuffer expected = VectorTester.stored(vectors.get(i));
            int ordinal = second.find(added[i]);
            assertThat(second.newVectorReader().read(ordinal)).isEqualTo(expected);
            assertThat(second.ids().checksum(ordinal)).isEqualTo(StoredVectors.checksum(expected));
        }
        view.release();
    }

    @Test
    public void testTheLengthOfANewVectorIsKept() throws IOException
    {
        open(HEAP, 1000, 30, VectorStore.HeldVectors.ALL);
        add(30);
        long id = ids.next();
        VectorFloat<?> vector = vector();
        vector.set(0, 9);
        store.add(id, id, key(id), vector);
        steps.runAll();
        VectorView view = store.acquire();
        assertThat(view.segments().get(0).segment().areUnitLength()).isFalse();
        view.release();
    }
}
