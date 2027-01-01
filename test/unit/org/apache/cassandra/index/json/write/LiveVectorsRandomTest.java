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
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.function.Function;

import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.index.json.document.Fields;
import org.apache.cassandra.index.json.engine.FieldValue;
import org.apache.cassandra.index.json.engine.ShardEngine;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.engine.IoListener;
import org.apache.cassandra.index.json.shard.DirectoryView;
import org.apache.cassandra.index.json.vector.VectorStore;
import org.apache.cassandra.index.json.vector.VectorTester;
import org.apache.cassandra.utils.concurrent.Ref;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Random writes, deletions, rows that expire, reads of rows, refreshes, failed refreshes, commits, insertions, freezes,
 * cleanups, splits, merges, stores that fail, shards that do not serve for a while, and crashes, one after the other and in
 * the middle of each other. After each of them the live vectors of the last view, and of the views that are held, are those
 * of the documents that they show.
 */
public class LiveVectorsRandomTest
{
    private static final int KEYS = 30;
    private static final int STEPS = Integer.getInteger("cassandra.test.json_index.live_vectors_steps", 3000);
    /** The seeds of {@link #testMoreSeeds}, each over both engines. */
    private static final int MORE_SEEDS = Integer.getInteger("cassandra.test.json_index.live_vectors_seeds", 0);
    private static final int FIRST_SEED = Integer.getInteger("cassandra.test.json_index.live_vectors_first_seed", 100);
    private static final long LARGE_SPACE = 1L << 30;
    /** The recent graphs of both indexes fill it before one of them has the vectors of a full segment. */
    private static final long SMALL_SPACE = 60_000;

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testEverythingIsKept() throws Exception
    {
        run(1, QueueFixture::factory, false, 1, LARGE_SPACE);
    }

    @Test
    public void testDeadVectorsAreLeftOut() throws Exception
    {
        for (long seed = 2; seed <= 4; seed++)
            run(seed, QueueFixture::factory, true, 1, LARGE_SPACE);
    }

    @Test
    public void testTwoIndexesInALittleSpace() throws Exception
    {
        for (long seed = 5; seed <= 6; seed++)
            run(seed, QueueFixture::factory, true, 2, SMALL_SPACE);
    }

    @Test
    public void testOverLucene() throws Exception
    {
        run(7, QueueFixture::lucene, true, 1, LARGE_SPACE);
        run(8, QueueFixture::lucene, true, 2, SMALL_SPACE);
    }

    @Test
    public void testMoreSeeds() throws Exception
    {
        Assume.assumeTrue(MORE_SEEDS > 0);
        for (long seed = FIRST_SEED; seed < FIRST_SEED + MORE_SEEDS; seed++)
        {
            boolean leavesOut = seed % 5 != 0;
            int indexes = 1 + (int) (seed % 2);
            long space = seed % 4 < 2 ? SMALL_SPACE : LARGE_SPACE;
            run(seed, QueueFixture::factory, leavesOut, indexes, space);
            run(seed, QueueFixture::lucene, leavesOut, indexes, space);
        }
    }

    private void run(long seed, Function<IoListener, ShardEngine.Factory> engines, boolean leavesOut, int indexes,
                     long space) throws Exception
    {
        try (VectorTester.Steps steps = new VectorTester.Steps(space))
        {
            Model model = new Model(seed, engines, leavesOut, indexes, steps);
            try
            {
                model.open();
                for (int i = 0; i < STEPS; i++)
                {
                    model.step();
                    model.check(i % 5 == 0, i % 10 == 0);
                }
                model.countFreezes();
                assertThat(model.freezes).isPositive();
                assertThat(model.nested).isPositive();
                if (STEPS >= 3000)
                    assertThat(model.failures).isPositive();
            }
            catch (Throwable t)
            {
                throw new AssertionError("Seed " + seed + ", after: " + String.join("; ", model.last) + "; "
                                         + model.step + ": " + t, t);
            }
            finally
            {
                model.close();
            }
            assertThat(steps.space.used()).isZero();
        }
    }

    private static final class HeldView
    {
        final Ref<DirectoryView> view;
        final Map<Integer, float[][]> expected;
        final Set<Integer> failed;

        HeldView(Ref<DirectoryView> view, Map<Integer, float[][]> expected, Set<Integer> failed)
        {
            this.failed = new HashSet<>(failed);
            this.view = view;
            this.expected = new HashMap<>(expected);
        }
    }

    /** The steps, and what the documents are after them: by key the vector of each index, {@code null} for none. */
    private final class Model
    {
        final Random random;
        final LiveVectorsTester tester;
        final VectorTester.Steps steps;
        final Map<Integer, float[][]> applied = new HashMap<>();
        final Map<Integer, float[][]> shown = new HashMap<>();
        final Map<Integer, float[][]> committed = new HashMap<>();
        /** The rows of the base table, with the vectors of each. */
        final Map<Integer, QueueEntry> rows = new HashMap<>();
        final Map<Integer, float[][]> rowVectors = new HashMap<>();
        final List<HeldView> held = new ArrayList<>();
        final Set<Long> committedIds = new HashSet<>();
        /** Most documents have one of these. */
        final float[][] vectors = new float[8][];
        String step = "open";
        /** The steps before. */
        final Deque<String> last = new ArrayDeque<>();
        long freezes;
        int nested;
        /** Whether a step runs in the middle of another one: one more would not add anything. */
        boolean isNested;
        boolean isInPass;
        /** It applies a batch: no other one can be in the middle of it. */
        QueueFixture.Shard writing;
        /** Whether a batch of it has reads of rows: they can come in a batch after the writes. */
        boolean hasReads;
        boolean isCrashDue;
        /** The indexes whose store has failed since the last crash: it misses what was written after. */
        final Set<Integer> failed = new HashSet<>();
        /**
         * The ids that the committed documents name and that their store, which had failed, did not get back when it opened:
         * these documents had a later version by then. Another crash shows them again.
         */
        final Set<Long> notPutBack = new HashSet<>();
        int failures;
        int stepsWithFailure;

        Model(long seed, Function<IoListener, ShardEngine.Factory> engines, boolean leavesOut, int indexes,
              VectorTester.Steps steps) throws IOException
        {
            this.random = new Random(seed);
            this.steps = steps;
            this.tester = new LiveVectorsTester(folder.newFolder().toPath(), new VectorStore.Limits(15, 1L << 30, 40),
                                                (id, token) -> !leavesOut || committedIds.contains(id), engines, KEYS,
                                                steps);
            tester.indexes = indexes;
            tester.beforePass = this::setHooks;
            for (int i = 0; i < vectors.length; i++)
                vectors[i] = LiveVectorsTester.vector(random);
        }

        void open() throws IOException
        {
            isInPass = true;
            tester.open();
            isInPass = false;
        }

        private void setHooks()
        {
            // the reads come after the writes that they follow here
            tester.fixture.refreshShare.set(0);
            // the base table has lost nothing
            for (QueueEntry row : rows.values())
                tester.fixture.rows.put(row, 0);
            for (VectorStore store : tester.stores)
                VectorTester.hook(store, this::at);
        }

        /** In the middle of a change of a store. */
        private void at(String point) throws IOException
        {
            if (isNested || random.nextInt(4) != 0)
                return;
            boolean isInFreeze = point.equals("SEGMENT_WRITTEN") || point.equals("LIVE_AGAIN_WRITTEN")
                                 || point.equals("FILES_CHANGED");
            if (isInFreeze && random.nextInt(4) == 0)
            {
                isCrashDue = random.nextInt(3) == 0;
                throw new IOException("test");
            }
            if (random.nextInt(50) == 0)
                fail();
            isNested = true;
            nested++;
            step += " " + point;
            try
            {
                // these threads exclude a freeze, and a pass one of the other changes too
                boolean canWork = !isInPass && !point.equals("LIVE_AGAIN_WRITTEN") && !point.equals("FILES_CHANGED")
                                  && !point.equals("PASS_READ");
                QueueFixture.Shard shard = shard();
                if (point.equals("PREPARED") && canWork && random.nextInt(5) == 0)
                {
                    tester.pass(random.nextInt(tester.indexes));
                }
                else if (random.nextInt(3) == 0 && canWork)
                {
                    work(1 + random.nextInt(30));
                }
                else if (point.equals("ADDED"))
                {
                    // in a batch: another shard goes on, and this one can refresh
                    if (shard != writing || !hasReads)
                        refresh(shard);
                }
                else if (shard != writing)
                {
                    write(shard, canWork);
                    // in a refresh: its reader does not have what is written now
                    if (!point.equals("PREPARED"))
                        refresh(shard);
                }
            }
            finally
            {
                isNested = false;
            }
        }

        private QueueFixture.Shard shard()
        {
            return tester.fixture.shards.get(random.nextInt(tester.fixture.shards.size()));
        }

        void step() throws Exception
        {
            last.add(step);
            if (last.size() > 20)
                last.remove();
            int choice = random.nextInt(200);
            if (choice < 90)
            {
                step = "write";
                write(shard(), true);
            }
            else if (choice < 124)
            {
                step = "refresh";
                refresh(shard());
            }
            else if (choice < 138)
            {
                step = "failed refresh";
                failRefresh(shard());
            }
            else if (choice < 166)
            {
                step = "work of the stores";
                work(random.nextInt(12));
            }
            else if (choice < 176)
            {
                step = "commit";
                commit(shard());
            }
            else if (choice < 182)
            {
                step = "cleanup";
                cleanup(shard());
            }
            else if (choice < 194)
            {
                step = "views";
                if (held.size() == 5 || (!held.isEmpty() && random.nextBoolean()))
                    held.remove(random.nextInt(held.size())).view.release();
                else
                    held.add(new HeldView(tester.views.acquire(), shown, failed));
            }
            else if (choice < 196)
            {
                step = "split or merge";
                // not in the middle of it
                isNested = true;
                tester.reshard();
                shown.clear();
                shown.putAll(applied);
                for (QueueFixture.Shard shard : tester.fixture.shards)
                    replace(shard, applied, committed);
                setCommittedIds();
                isNested = false;
            }
            else if (choice == 196)
            {
                step = "shard outside the view";
                serveNotForAWhile(shard());
            }
            else if (choice == 197)
            {
                step = "failed store";
                fail();
            }
            else if (choice == 198)
            {
                step = "liveness pass";
                isInPass = true;
                tester.pass(random.nextInt(tester.indexes));
                isInPass = false;
            }
            else
            {
                step = "crash";
                isCrashDue = true;
            }
            if (!failed.isEmpty() && ++stepsWithFailure == 20)
                isCrashDue = true;
            if (isCrashDue)
                crash();
        }

        private void fail()
        {
            int index = random.nextInt(tester.indexes);
            failed.add(index);
            failures++;
            VectorTester.fail(tester.stores.get(index));
        }

        /** What is live is right again after the pass: no check runs before. */
        private void serveNotForAWhile(QueueFixture.Shard shard) throws IOException
        {
            isNested = true;
            tester.views.replace(List.of(shard.shard), List.of());
            // the engine can have done one that was not published, and the shard comes back with it
            refresh(shard);
            for (int i = random.nextInt(6); i > 0; i--)
            {
                write(shard, true);
                work(random.nextInt(20));
                if (random.nextBoolean())
                    refresh(shard);
            }
            tester.views.replace(List.of(), List.of(shard.shard));
            for (int index = 0; index < tester.indexes; index++)
                tester.pass(index);
            isNested = false;
        }

        void check(boolean isHeldToo, boolean isSearched) throws IOException
        {
            try (LiveVectorsTester.LastView view = tester.view())
            {
                for (int index = 0; index < tester.indexes; index++)
                {
                    assertLive(view.get(), index, shown, failed);
                    if (isSearched && !failed.contains(index))
                        tester.assertFound(view.get(), index);
                }
            }
            if (!isHeldToo)
                return;
            for (HeldView view : held)
            {
                for (int index = 0; index < tester.indexes; index++)
                    assertLive(view.view.get(), index, view.expected, view.failed);
            }
        }

        private void assertLive(DirectoryView view, int index, Map<Integer, float[][]> documents, Set<Integer> failed)
        throws IOException
        {
            if (failed.contains(index))
                tester.assertNamed(view, index);
            else
                tester.assertLive(view, index, ofIndex(documents, index));
        }

        private Map<Integer, float[]> ofIndex(Map<Integer, float[][]> documents, int index)
        {
            Map<Integer, float[]> result = new HashMap<>();
            for (Map.Entry<Integer, float[][]> entry : documents.entrySet())
            {
                if (entry.getValue()[index] != null)
                    result.put(entry.getKey(), entry.getValue()[index]);
            }
            return result;
        }

        private void work(int count)
        {
            while (!steps.retries.isEmpty())
                steps.retries.remove().run();
            for (int i = 0; i < count && !isCrashDue; i++)
                steps.runOne();
        }

        private boolean isFull()
        {
            for (VectorStore store : tester.stores)
            {
                if (store.isFull())
                    return true;
            }
            return false;
        }

        private void refresh(QueueFixture.Shard shard) throws IOException
        {
            // what is written in the middle of it comes after its reader
            Map<Integer, float[][]> before = new HashMap<>(applied);
            shard.queue.refresh();
            replace(shard, before, shown);
        }

        private void replace(QueueFixture.Shard shard, Map<Integer, float[][]> from, Map<Integer, float[][]> to)
        {
            to.keySet().removeIf(key -> tester.shardOf(key) == shard);
            for (Map.Entry<Integer, float[][]> entry : from.entrySet())
            {
                if (tester.shardOf(entry.getKey()) == shard)
                    to.put(entry.getKey(), entry.getValue());
            }
        }

        private void failRefresh(QueueFixture.Shard shard)
        {
            if (random.nextBoolean())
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

        private void commit(QueueFixture.Shard shard) throws IOException
        {
            tester.commit(shard);
            replace(shard, applied, committed);
            setCommittedIds();
        }

        private void setCommittedIds() throws IOException
        {
            committedIds.clear();
            int count = 0;
            for (QueueFixture.Shard each : tester.fixture.shards)
                committedIds.addAll(tester.committed(each));
            for (float[][] document : committed.values())
            {
                for (float[] vector : document)
                    count += vector == null ? 0 : 1;
            }
            assertThat(committedIds).hasSize(count);
        }

        private void cleanup(QueueFixture.Shard shard) throws IOException
        {
            long a = QueueFixture.token(random.nextInt(KEYS)).getLongValue();
            long b = QueueFixture.token(random.nextInt(KEYS)).getLongValue();
            TokenIntervals tokens = TokenIntervals.of(Math.min(a, b), Math.max(a, b));
            shard.queue.deleteTokens(tokens);
            applied.keySet().removeIf(key -> tester.shardOf(key) == shard
                                             && tokens.contains(QueueFixture.token(key).getLongValue()));
        }

        private void crash() throws Exception
        {
            releaseViews();
            countFreezes();
            tester.crash();
            steps.retries.clear();
            assertThat(steps.space.used()).isZero();
            isCrashDue = false;
            applied.clear();
            applied.putAll(committed);
            shown.clear();
            shown.putAll(committed);
            Set<Integer> hadFailed = new HashSet<>(failed);
            Set<Long> expected = new HashSet<>(notPutBack);
            notPutBack.clear();
            failed.clear();
            stepsWithFailure = 0;
            open();
            isNested = true;
            for (int index = 0; index < tester.indexes; index++)
            {
                // it can have failed again while it opened
                if (failed.contains(index))
                    continue;
                Set<Long> missing = tester.missing(index);
                if (!hadFailed.contains(index))
                    assertThat(expected).containsAll(missing);
                if (missing.isEmpty())
                    continue;
                tester.putBack(index, ofIndex(applied, index));
                shown.clear();
                shown.putAll(applied);
                notPutBack.addAll(tester.missing(index));
            }
            isNested = false;
        }

        private void countFreezes()
        {
            for (VectorStore store : tester.stores)
                freezes += store.freezes();
        }

        private void releaseViews()
        {
            for (HeldView view : held)
                view.view.release();
            held.clear();
        }

        void close() throws Exception
        {
            releaseViews();
            tester.close();
        }

        private float[][] randomVectors()
        {
            float[][] result = new float[tester.indexes][];
            for (int index = 0; index < result.length; index++)
            {
                int kind = random.nextInt(9);
                result[index] = kind < 5 ? vectors[random.nextInt(vectors.length)]
                                         : kind < 8 ? LiveVectorsTester.vector(random) : null;
            }
            return result;
        }

        /** A batch of writes and of reads of rows. */
        private void write(QueueFixture.Shard shard, boolean canWork) throws IOException
        {
            // as the shard would wait for it
            while (isFull())
            {
                if (!canWork || isCrashDue)
                    return;
                if (steps.runOne())
                    continue;
                if (steps.retries.isEmpty())
                {
                    // what has the space is in old views
                    assertThat(held).isNotEmpty();
                    releaseViews();
                }
                work(1);
            }
            Map<Integer, float[][]> written = new HashMap<>();
            int count = 1 + random.nextInt(4);
            boolean isReading = false;
            for (int i = 0; i < count; i++)
            {
                int key;
                do
                {
                    // a few keys change most of the time
                    key = random.nextInt(random.nextInt(3) == 0 ? KEYS : 8);
                }
                while (tester.shardOf(key) != shard);
                isReading |= offer(shard, key);
                written.put(key, rowVectors.get(key));
            }
            boolean isRejected = random.nextInt(20) == 0;
            if (isRejected)
            {
                // not the documents without values, which take their place
                shard.reject = update -> update.document() != null
                                         && !update.document().values().contains(FieldValue.mark(Fields.RECHECK));
            }
            int refreshes = isNested || isReading ? 7 : random.nextInt(8);
            if (refreshes == 0 || refreshes == 1)
                shard.hook = updates -> refresh(shard);
            // the replacements of rejected documents are applied after them
            if (!isRejected && (refreshes == 1 || refreshes == 2))
            {
                shard.afterApply = () -> {
                    put(written);
                    refresh(shard);
                };
            }
            QueueFixture.Shard outerWriting = writing;
            boolean outerReads = hasReads;
            writing = shard;
            hasReads = isReading;
            try
            {
                LiveVectorsTester.drain(shard.queue);
            }
            finally
            {
                writing = outerWriting;
                hasReads = outerReads;
                shard.reject = update -> false;
                shard.hook = updates -> {};
                shard.afterApply = () -> {};
            }
            if (isRejected)
            {
                // no row makes a document of them again
                written.replaceAll((key, vector) -> null);
                for (int key : written.keySet())
                    putRow(key, tester.update(key, LiveVectorsTester.json(null), 0), null);
            }
            put(written);
            assertThat(shard.queue.pending()).isZero();
        }

        /**
         * Changes the row, and queues a write or a read of it.
         *
         * @return whether it is a read
         */
        private boolean offer(QueueFixture.Shard shard, int key)
        {
            QueueEntry row = rows.get(key);
            int kind = random.nextInt(20);
            if (kind == 0)
            {
                // it was deleted, and purged
                putRow(key, null, null);
            }
            else if (kind == 1 && row != null && !row.isDeletion())
            {
                rows.put(key, LiveVectorsTester.expired(key, row));
                rowVectors.remove(key);
                tester.fixture.rows.put(rows.get(key), 0);
            }
            else if (kind > 2 || row == null)
            {
                boolean isNoJson = random.nextInt(10) == 0;
                float[][] documentVectors = isNoJson ? null : randomVectors();
                String json = isNoJson ? "not json" : LiveVectorsTester.jsonOf(Arrays.asList(documentVectors));
                PartitionUpdate update = tester.update(key, json, random.nextInt(4) == 0 ? 100_000 : 0);
                putRow(key, update, documentVectors);
                if (kind > 5)
                {
                    shard.queue.offer(LiveVectorsTester.entry(update), Lane.LIVE);
                    return false;
                }
            }
            shard.queue.offer(QueueEntry.refresh(QueueFixture.decorated(key), 0), Lane.REFRESH);
            return true;
        }

        private void putRow(int key, PartitionUpdate update, float[][] vectors)
        {
            if (update == null)
            {
                rows.remove(key);
                tester.fixture.rows.remove(QueueFixture.decorated(key));
            }
            else
            {
                rows.put(key, LiveVectorsTester.entry(update));
                tester.fixture.rows.put(rows.get(key), 0);
            }
            if (vectors == null)
                rowVectors.remove(key);
            else
                rowVectors.put(key, vectors);
        }

        private void put(Map<Integer, float[][]> written)
        {
            for (Map.Entry<Integer, float[][]> entry : written.entrySet())
            {
                if (entry.getValue() == null)
                    applied.remove(entry.getKey());
                else
                    applied.put(entry.getKey(), entry.getValue());
            }
        }
    }
}
