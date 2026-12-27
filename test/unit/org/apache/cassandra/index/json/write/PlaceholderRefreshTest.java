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
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntPredicate;
import javax.annotation.Nullable;

import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.index.json.document.DocumentBuilder;
import org.apache.cassandra.index.json.document.DocumentSettings;
import org.apache.cassandra.index.json.document.PathIndexValues;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.DocumentUpdate;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.engine.StoredDocument;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.concurrent.CountDownLatch;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;

import static org.apache.cassandra.index.json.write.PlaceholderRefresh.FIRST_WAIT_MILLIS;
import static org.apache.cassandra.index.json.write.PlaceholderRefresh.MAX_WAIT_MILLIS;
import static org.apache.cassandra.index.json.write.QueueFixture.COLUMN;
import static org.apache.cassandra.index.json.write.QueueFixture.LIMITS;
import static org.apache.cassandra.index.json.write.QueueFixture.decorated;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The rounds that have the rows of the placeholders read again, their waits, and the counts of the placeholders. The
 * test runs the rounds; the indexer thread is that of the pool.
 */
public class PlaceholderRefreshTest
{
    /** The version of the lost writes, above that of the rows. */
    private static final DocumentVersion LOST = DocumentVersion.of(100, Long.MAX_VALUE, 0, Long.MAX_VALUE,
                                                                   ByteBufferUtil.bytes("{}"));
    private static final long ROW_TIMESTAMP = 10;

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private QueueFixture fixture;
    private QueueFixture.Shard shard;
    private PlaceholderRefresh refresh;
    /** The waits asked for, with the round that follows each one. */
    private final ArrayDeque<Long> waits = new ArrayDeque<>();
    private Runnable next;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void open() throws IOException
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 30, Long.MAX_VALUE, 1, QueueFixture::lucene);
        shard = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        create(TimeUnit.MINUTES.toNanos(1), Runnable::run);
        fixture.pool.start();
    }

    @After
    public void close() throws Exception
    {
        refresh.close();
        fixture.close();
    }

    private void create(long idleNanos, Executor executor)
    {
        refresh = new PlaceholderRefresh(fixture.table, QueueFixture.PARTITIONER, idleNanos, executor,
                                         (task, delay) -> {
                                             waits.add(delay);
                                             next = task;
                                             return ImmediateFuture.success(null);
                                         });
    }

    private static DocumentKey key(int key)
    {
        return DocumentBuilder.key(decorated(key).getKey(), decorated(key).getToken().getLongValue());
    }

    private void addPlaceholders(int count) throws IOException
    {
        DocumentBuilder builder = new DocumentBuilder(DocumentSettings.builder().limits(LIMITS).build(),
                                                      shard.shard.dedicatedPaths());
        List<DocumentUpdate> updates = new ArrayList<>();
        for (int key = 0; key < count; key++)
            updates.add(DocumentUpdate.replace(builder.placeholder(key(key), LOST, false, PathIndexValues.NONE)));
        assertThat(shard.shard.engine().apply(updates).rejections()).isEmpty();
        shard.shard.engine().refresh();
    }

    private void addRow(int key)
    {
        fixture.rows.put(QueueEntry.of(QueueFixture.update(key, "{\"a\":" + key + '}', ROW_TIMESTAMP), COLUMN), 0);
    }

    /** @return the document that the readers see, null when there is none */
    @Nullable
    private VersionMap.Entry stored(int key) throws IOException
    {
        try (ShardReader reader = shard.shard.engine().acquireReader())
        {
            StoredDocument document = reader.lookup(key(key));
            return document == null ? null : VersionMap.Entry.of(document);
        }
    }

    private long left()
    {
        return refresh.placeholders(TokenIntervals.ALL);
    }

    /** More than a window of a search: the documents are those of the rows of the table, though older, or are gone. */
    @Test
    public void testEveryRowIsReadAgain() throws Exception
    {
        int count = 2500;
        IntPredicate hasRow = key -> key % 3 != 0;
        addPlaceholders(count);
        for (int key = 0; key < count; key++)
        {
            if (hasRow.test(key))
                addRow(key);
        }
        refresh.start();
        assertThat(waits).containsExactly(FIRST_WAIT_MILLIS);
        assertThat(left()).isZero();
        for (int key = 0; key < count; key++)
        {
            VersionMap.Entry stored = stored(key);
            if (hasRow.test(key))
            {
                assertThat(stored.isPlaceholder()).isFalse();
                assertThat(stored.version().timestamp()).isEqualTo(ROW_TIMESTAMP);
            }
            else
            {
                assertThat(stored).isNull();
            }
        }
        assertThat(fixture.rows.reads()).isEqualTo(count);

        // only the first call starts rounds, and one that finds nothing reads nothing
        refresh.start();
        assertThat(waits).hasSize(1);
        next.run();
        assertThat(waits).containsExactly(FIRST_WAIT_MILLIS, FIRST_WAIT_MILLIS);
        assertThat(fixture.rows.reads()).isEqualTo(count);
    }

    /** Rows that cannot be read are tried less and less often, and at the first wait again once half of them are. */
    @Test
    public void testWaitsOfAReadThatFails() throws Exception
    {
        addPlaceholders(4);
        for (int key = 0; key < 4; key++)
            addRow(key);
        fixture.rows.fail(decorated(1), new RuntimeException("broken row"));
        fixture.rows.fail(decorated(2), new RuntimeException("broken row"));
        refresh.start();
        assertThat(left()).isEqualTo(2);
        long expected = FIRST_WAIT_MILLIS;
        assertThat(waits.removeLast()).isEqualTo(expected);
        for (int round = 0; round < 10; round++)
        {
            next.run();
            expected = Math.min(2 * expected, MAX_WAIT_MILLIS);
            assertThat(waits.removeLast()).isEqualTo(expected);
        }
        assertThat(expected).isEqualTo(MAX_WAIT_MILLIS);

        fixture.rows.heal(decorated(1));
        next.run();
        assertThat(waits.removeLast()).isEqualTo(FIRST_WAIT_MILLIS);
        assertThat(left()).isEqualTo(1);
        assertThat(stored(1).isPlaceholder()).isFalse();
        fixture.rows.heal(decorated(2));
        next.run();
        assertThat(waits.removeLast()).isEqualTo(FIRST_WAIT_MILLIS);
        assertThat(left()).isZero();
    }

    /** The placeholder of a deletion that the table may purge stays until it has. */
    @Test
    public void testDeletionThatMayBePurged() throws Exception
    {
        addPlaceholders(1);
        PartitionUpdate.SimpleBuilder deletion = PartitionUpdate.simpleBuilder(QueueFixture.TABLE, 0)
                                                                .timestamp(ROW_TIMESTAMP)
                                                                .nowInSec(100);
        deletion.row().delete("doc");
        fixture.rows.put(QueueEntry.of(deletion.build(), COLUMN), 0);
        fixture.rows.gcBefore = 1000;
        refresh.start();
        assertThat(left()).isEqualTo(1);
        assertThat(stored(0).isPlaceholder()).isTrue();

        fixture.rows.remove(decorated(0));
        next.run();
        assertThat(left()).isZero();
        assertThat(stored(0)).isNull();
    }

    @Test
    public void testCountsBySlice() throws Exception
    {
        assertThat(PlaceholderRefresh.sliceOf(Long.MIN_VALUE)).isZero();
        assertThat(PlaceholderRefresh.sliceOf(-1)).isEqualTo(PlaceholderRefresh.SLICES / 2 - 1);
        assertThat(PlaceholderRefresh.sliceOf(0)).isEqualTo(PlaceholderRefresh.SLICES / 2);
        assertThat(PlaceholderRefresh.sliceOf(Long.MAX_VALUE)).isEqualTo(PlaceholderRefresh.SLICES - 1);

        int count = 600;
        long[] expected = new long[PlaceholderRefresh.SLICES];
        addPlaceholders(count);
        for (int key = 0; key < count; key++)
        {
            fixture.rows.fail(decorated(key), new RuntimeException("broken row"));
            expected[PlaceholderRefresh.sliceOf(key(key).token())]++;
        }
        assertThat(left()).isZero();
        refresh.start();
        assertThat(left()).isEqualTo(count);
        assertThat(refresh.placeholders(TokenIntervals.NONE)).isZero();
        long width = 1L << 56;
        for (int slice = 0; slice < PlaceholderRefresh.SLICES; slice++)
        {
            long first = Long.MIN_VALUE + slice * width;
            assertThat(refresh.placeholders(TokenIntervals.of(first, first))).isEqualTo(expected[slice]);
            assertThat(refresh.placeholders(TokenIntervals.of(first + width - 1, first + width - 1)))
            .isEqualTo(expected[slice]);
        }
        assertThat(refresh.placeholders(TokenIntervals.of(-1, 0)))
        .isEqualTo(expected[PlaceholderRefresh.SLICES / 2 - 1] + expected[PlaceholderRefresh.SLICES / 2]);
    }

    /** A shard with too much to do holds no round, and is tried again after the first wait each time. */
    @Test
    public void testBusyShard() throws Exception
    {
        addPlaceholders(2);
        create(TimeUnit.MILLISECONDS.toNanos(1), Runnable::run);
        shard.queue.setPressureFloor(100);
        refresh.start();
        for (int round = 0; round < 3; round++)
        {
            next.run();
            assertThat(waits.removeLast()).isEqualTo(FIRST_WAIT_MILLIS);
        }
        assertThat(left()).isEqualTo(2);
        assertThat(fixture.rows.reads()).isZero();
        shard.queue.setPressureFloor(0);
        next.run();
        assertThat(left()).isZero();
    }

    /**
     * A read that hangs, as on a stuck disk, gives the thread back to the rounds of the other tables. The next rounds
     * queue nothing more, and come later and later; one that is asked for fails.
     */
    @Test
    public void testStuckRead() throws Exception
    {
        addPlaceholders(1);
        CountDownLatch disk = CountDownLatch.newCountDownLatch(1);
        fixture.rows.onRead = key -> disk.awaitUninterruptibly();
        create(TimeUnit.MILLISECONDS.toNanos(20), Runnable::run);
        try
        {
            refresh.start();
            next.run();
            assertThat(waits).containsExactly(2 * FIRST_WAIT_MILLIS, 4 * FIRST_WAIT_MILLIS);
            assertThat(refresh.refresh().cause()).hasMessageContaining("their reads do not end");
            assertThat(shard.queue.pending()).isEqualTo(1);
            assertThat(left()).isEqualTo(1);
        }
        finally
        {
            disk.decrement();
        }
        assertThat(shard.queue.barrier().await(1, TimeUnit.MINUTES)).isTrue();
        assertThat(refresh.refresh().isSuccess()).isTrue();
        assertThat(left()).isZero();
    }

    /** A round that finds the shard busy on its way leaves the rest to the next one, which starts there. */
    @Test
    public void testRoundGoesOnWhereTheLastOneEnded() throws Exception
    {
        int count = 2500;
        addPlaceholders(count);
        List<DecoratedKey> read = Collections.synchronizedList(new ArrayList<>());
        for (int key = 0; key < count; key++)
            fixture.rows.fail(decorated(key), new RuntimeException("broken row"));
        fixture.rows.onRead = key -> {
            read.add(key);
            if (read.size() == 1)
                shard.queue.setPressureFloor(100);
        };
        create(TimeUnit.MILLISECONDS.toNanos(500), Runnable::run);
        // room for more than a page, but not for all of them before the first read
        long taken = fixture.builds.capacity() - 1500 * QueueEntry.refresh(decorated(0), 0).bytes();
        QueueSpace.Share others = fixture.builds.register("others", 0);
        assertThat(others.tryReserve(taken)).isTrue();
        refresh.start();
        others.release(taken);
        assertThat(read).hasSizeBetween(1, 1500);
        assertThat(waits.removeLast()).isEqualTo(FIRST_WAIT_MILLIS);

        shard.queue.setPressureFloor(0);
        next.run();
        assertThat(read).hasSize(count).doesNotHaveDuplicates();
        // no round has read them all without success
        assertThat(waits.removeLast()).isEqualTo(FIRST_WAIT_MILLIS);
        next.run();
        assertThat(read).hasSize(2 * count);
        assertThat(waits.removeLast()).isEqualTo(2 * FIRST_WAIT_MILLIS);
    }

    /** The reader is not held while the shard has too much to do: it keeps the files of the segments merged away. */
    @Test
    public void testNoReaderIsHeldWhileARoundWaits() throws Exception
    {
        addPlaceholders(2);
        shard.queue.setPressureFloor(100);
        AtomicReference<CompletableFuture<Void>> round = new AtomicReference<>();
        create(TimeUnit.HOURS.toNanos(1), task -> round.set(CompletableFuture.runAsync(task)));
        refresh.start();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> left() == 2);
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.builds.waiting() == 1);
        assertThat(shard.openReaders.get()).isZero();
        shard.queue.setPressureFloor(0);
        round.get().get(1, TimeUnit.MINUTES);
        assertThat(left()).isZero();
    }

    /** What the user asks for does not wait for the next round, and reads what the last one could not. */
    @Test
    public void testRefreshAskedFor() throws Exception
    {
        addPlaceholders(3);
        addRow(1);
        fixture.rows.fail(decorated(0), new RuntimeException("broken row"));
        Future<?> early = refresh.refresh();
        assertThat(early.isDone()).isFalse();
        refresh.start();
        assertThat(early.isSuccess()).isTrue();
        assertThat(left()).isEqualTo(1);

        fixture.rows.heal(decorated(0));
        assertThat(refresh.refresh().isSuccess()).isTrue();
        assertThat(left()).isZero();
        assertThat(stored(0)).isNull();
        assertThat(stored(2)).isNull();
        assertThat(stored(1).isPlaceholder()).isFalse();
        refresh.close();
        assertThat(refresh.refresh().isSuccess()).isTrue();
    }

    /** Asked for while a round runs: another one follows it at once. */
    @Test
    public void testRefreshAskedForDuringARound() throws Exception
    {
        addPlaceholders(1);
        AtomicInteger rounds = new AtomicInteger();
        create(TimeUnit.HOURS.toNanos(1), task -> {
            rounds.incrementAndGet();
            CompletableFuture.runAsync(task);
        });
        shard.queue.setPressureFloor(100);
        refresh.start();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> left() == 1);
        Future<?> asked = refresh.refresh();
        assertThat(rounds.get()).isEqualTo(1);
        assertThat(asked.isDone()).isFalse();
        shard.queue.setPressureFloor(0);
        asked.get(1, TimeUnit.MINUTES);
        assertThat(rounds.get()).isEqualTo(2);
        assertThat(left()).isZero();
    }

    @Test
    public void testCloseEndsTheRound() throws Exception
    {
        addPlaceholders(2);
        shard.queue.setPressureFloor(100);
        AtomicReference<CompletableFuture<Void>> round = new AtomicReference<>();
        create(TimeUnit.HOURS.toNanos(1), task -> round.set(CompletableFuture.runAsync(task)));
        refresh.start();
        // the count of the first look
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> left() == 2);
        Future<?> asked = refresh.refresh();
        refresh.close();
        assertThat(asked.isSuccess()).isTrue();
        round.get().get(1, TimeUnit.MINUTES);
        assertThat(waits).isEmpty();
        assertThat(fixture.rows.reads()).isZero();
    }

    @Test
    public void testFailedShard() throws Exception
    {
        addPlaceholders(1);
        shard.queue.fail(new IllegalStateException("broken shard"));
        refresh.start();
        assertThat(waits).isEmpty();
        assertThat(fixture.rows.reads()).isZero();
    }
}
