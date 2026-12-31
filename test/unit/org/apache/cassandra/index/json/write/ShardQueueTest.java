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
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.index.json.document.Fields;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.DocumentUpdate;
import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.FieldValue;
import org.apache.cassandra.index.json.engine.IoListener;
import org.apache.cassandra.index.json.engine.ShardEngine;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.shard.DirectoryView;
import org.apache.cassandra.index.json.shard.ShardCommitData;
import org.apache.cassandra.utils.concurrent.Ref;

import static org.apache.cassandra.index.json.write.QueueFixture.COLUMN;
import static org.apache.cassandra.index.json.write.QueueFixture.decorated;
import static org.apache.cassandra.index.json.write.QueueFixture.update;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The queue of one shard, driven by the test in place of the indexer threads, which are not started.
 */
public class ShardQueueTest
{
    private static final long NO_TARGET = Long.MAX_VALUE;

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private QueueFixture fixture;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @After
    public void close() throws Exception
    {
        if (fixture != null)
            fixture.close();
    }

    private ShardQueue queue(ShardRole role, int threads) throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), threads, 1L << 30, NO_TARGET, 1);
        strictLaneOrder();
        fixture.addShard("data", role, 10);
        fixture.open();
        return fixture.shards.get(0).queue;
    }

    /** The refresh and the build lanes are served after the live one, whatever they took; the shares have own tests. */
    private void strictLaneOrder()
    {
        fixture.refreshShare.set(0);
        fixture.buildShare.set(0);
    }

    private static QueueEntry entry(int key, long epoch)
    {
        QueueEntry entry = QueueEntry.of(update(key, "{}", 1), COLUMN);
        entry.setEpoch(epoch);
        return entry;
    }

    private static List<Integer> keys(List<QueueEntry> entries)
    {
        List<Integer> keys = new ArrayList<>();
        for (QueueEntry entry : entries)
            keys.add(entry.key().getKey().getInt(0));
        return keys;
    }

    @Test
    public void testLanesAreServedInOrder() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        queue.offer(entry(1, 0), Lane.BUILD);
        queue.offer(QueueEntry.refresh(entry(2, 0).key(), 0), Lane.REFRESH);
        queue.offer(entry(3, 5), Lane.LIVE);
        queue.offer(entry(4, 6), Lane.LIVE);
        queue.offer(entry(5, 5), Lane.LIVE);
        // the entries of a memtable being flushed go first, those queued later too
        queue.flushing(6);
        queue.offer(entry(6, 6), Lane.LIVE);
        queue.flushed(6);
        queue.offer(entry(7, 6), Lane.LIVE);

        int part = queue.claim(1, NO_TARGET);
        assertThat(part).isZero();
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        assertThat(keys(batch)).containsExactly(4, 6, 3, 5, 7, 2, 1);
        assertThat(batch.get(0).lane).isEqualTo(Lane.FLUSHING);
        queue.release(part, batch);
        assertThat(queue.pending()).isZero();
    }

    @Test
    public void testBatchIsBoundedByItsParseBound() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        for (int key = 0; key < 5; key++)
            queue.offer(entry(key, 0), Lane.LIVE);
        long bound = queue.parseBound(entry(0, 0));
        int part = queue.claim(1, NO_TARGET);

        List<QueueEntry> batch = queue.take(part, 100, 2 * bound + 1);
        assertThat(batch).hasSize(2);
        queue.release(part, batch);
        // a batch always has one entry
        part = queue.claim(1, NO_TARGET);
        batch = queue.take(part, 100, 1);
        assertThat(batch).hasSize(1);
        queue.release(part, batch);
        part = queue.claim(1, NO_TARGET);
        batch = queue.take(part, 1, Long.MAX_VALUE);
        assertThat(batch).hasSize(1);
        queue.release(part, batch);
        assertThat(queue.pending()).isEqualTo(1);
    }

    @Test
    public void testBarrierCountsTheEntriesInFlight() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        assertThat(queue.barrier().isPassed()).isTrue();

        queue.offer(entry(1, 0), Lane.LIVE);
        queue.offer(entry(2, 0), Lane.BUILD);
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> first = queue.take(part, 1, Long.MAX_VALUE);
        ShardQueue.Barrier barrier = queue.barrier();
        // behind the barrier
        queue.offer(entry(3, 0), Lane.FLUSHING);
        assertThat(barrier.isPassed()).isFalse();

        queue.release(part, first);
        assertThat(barrier.isPassed()).isFalse();
        part = queue.claim(1, NO_TARGET);
        List<QueueEntry> second = queue.take(part, 100, Long.MAX_VALUE);
        assertThat(keys(second)).containsExactly(3, 2);
        assertThat(barrier.isPassed()).isFalse();
        queue.release(part, second);
        assertThat(barrier.isPassed()).isTrue();
    }

    @Test
    public void testDivisionChangesOnlyWithNothingInFlight() throws Exception
    {
        ShardQueue queue = queue(ShardRole.BUILDING, 4);
        for (int key = 0; key < 40; key++)
            queue.offer(entry(key, 0), Lane.BUILD);

        int part = queue.claim(1, NO_TARGET);
        // more threads are idle now, but a part is taken
        assertThat(queue.claim(3, NO_TARGET)).isEqualTo(-1);
        queue.release(part, queue.take(part, 1, Long.MAX_VALUE));

        // a shard being built takes every idle thread
        assertThat(queue.claim(3, NO_TARGET)).isZero();
        assertThat(queue.parts()).isEqualTo(3);
        assertThat(queue.claim(1, NO_TARGET)).isEqualTo(1);
        assertThat(queue.claim(1, NO_TARGET)).isEqualTo(2);
        assertThat(queue.claim(1, NO_TARGET)).isEqualTo(-1);
        assertThat(queue.parts()).isEqualTo(3);

        // the parts hold disjoint buckets
        List<QueueEntry> zero = queue.take(0, 100, Long.MAX_VALUE);
        List<QueueEntry> one = queue.take(1, 100, Long.MAX_VALUE);
        List<QueueEntry> two = queue.take(2, 100, Long.MAX_VALUE);
        assertThat(zero.size() + one.size() + two.size()).isEqualTo(39);
        for (QueueEntry entry : one)
            assertThat(keys(zero)).doesNotContain(entry.key().getKey().getInt(0));
        queue.release(0, zero);
        queue.release(1, one);
        queue.release(2, two);
        assertThat(queue.pending()).isZero();
    }

    @Test
    public void testServingShardAboveHalfTheTargetHasTwoParts() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 4);
        queue.offer(entry(1, 0), Lane.LIVE);
        int part = queue.claim(4, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        queue.apply(batch);
        queue.release(part, batch);
        queue.shard().engine().refresh();
        queue.shard().commit(0, 0);
        queue.measure();

        long size = queue.shard().engine().statistics().diskBytes();
        assertThat(size).isPositive();
        queue.offer(entry(2, 0), Lane.LIVE);
        part = queue.claim(4, 2 * size);
        queue.release(part, queue.take(part, 100, Long.MAX_VALUE));
        queue.offer(entry(3, 0), Lane.LIVE);
        part = queue.claim(4, 2 * size - 1);
        assertThat(queue.parts()).isEqualTo(2);
        queue.release(part, queue.take(part, 100, Long.MAX_VALUE));
    }

    @Test
    public void testFailedShardDropsItsEntries() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        TableQueues table = fixture.table;
        fixture.write(1, "{}");
        fixture.write(2, "{}");
        fixture.write(3, "{}");
        long used = fixture.writes.used();
        assertThat(used).isPositive();

        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> inFlight = queue.take(part, 1, Long.MAX_VALUE);
        ShardQueue.Barrier barrier = queue.barrier();
        queue.fail(new RuntimeException("test"));
        assertThat(queue.hasFailed()).isTrue();
        assertThat(queue.pending()).isEqualTo(1);
        assertThat(fixture.writes.used()).isEqualTo(inFlight.get(0).bytes());
        assertThat(barrier.isPassed()).isFalse();
        assertThat(queue.claim(1, NO_TARGET)).isEqualTo(-1);

        queue.release(part, inFlight);
        assertThat(barrier.isPassed()).isTrue();
        assertThat(fixture.writes.used()).isZero();

        // what comes later is dropped
        fixture.write(4, "{}");
        assertThat(queue.pending()).isZero();
        assertThat(table.droppedEntries()).isEqualTo(1);
        assertThat(fixture.writes.used()).isZero();
    }

    /**
     * A refresh entry follows a write of its key, applied since the last refresh: it replaces the document, on both
     * engines, without keeping the vectors of a document that the key may no longer have.
     */
    @Test
    public void testRefreshAfterWriteInMemory() throws Exception
    {
        testRefreshAfterWrite(QueueFixture::factory);
    }

    @Test
    public void testRefreshAfterWriteOnLucene() throws Exception
    {
        testRefreshAfterWrite(QueueFixture::lucene);
    }

    private void testRefreshAfterWrite(Function<IoListener, ShardEngine.Factory> engines) throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 30, NO_TARGET, 1, engines);
        strictLaneOrder();
        QueueFixture.Shard shard = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        ShardQueue queue = shard.queue;
        int key = shard.key(0);
        // the reads fail, so each refresh entry leaves a placeholder
        fixture.rows.fail(decorated(key), new RuntimeException("unreadable"));
        fixture.write(key, "{\"a\":1}");
        fixture.table.enqueueRefresh(decorated(key), 0);
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> write = queue.take(part, 1, Long.MAX_VALUE);
        assertThat(write).extracting(QueueEntry::kind).containsExactly(QueueEntry.Kind.WRITE);
        queue.apply(write);
        queue.release(part, write);
        part = queue.claim(1, NO_TARGET);
        List<QueueEntry> refresh = queue.take(part, 100, Long.MAX_VALUE);
        assertThat(refresh).extracting(QueueEntry::kind).containsExactly(QueueEntry.Kind.REFRESH);
        queue.apply(refresh);
        queue.release(part, refresh);
        // changed since the last refresh: the vectors of the key are those of the version map
        assertThat(shard.applied).extracting(DocumentUpdate::kind)
                                 .containsExactly(DocumentUpdate.Kind.ADD, DocumentUpdate.Kind.REPLACE);
        assertThat(has(shard.applied.get(1), Fields.REINDEX)).isTrue();
        assertThat(shard.shard.engine().failure()).isNull();
        assertThat(queue.refresh()).isTrue();
        assertThat(shard.shard.engine().statistics().liveDocuments()).isEqualTo(1);

        // unchanged since: the engine keeps the vectors of its view
        fixture.table.enqueueRefresh(decorated(key), 0);
        part = queue.claim(1, NO_TARGET);
        refresh = queue.take(part, 100, Long.MAX_VALUE);
        queue.apply(refresh);
        queue.release(part, refresh);
        assertThat(shard.applied.get(2).kind()).isEqualTo(DocumentUpdate.Kind.REPLACE_KEEPING_VECTORS);
        assertThat(queue.refresh()).isTrue();
        assertThat(shard.shard.engine().statistics().liveDocuments()).isEqualTo(1);
    }

    private static boolean has(DocumentUpdate update, FieldDescription field)
    {
        for (FieldValue value : update.document().values())
        {
            if (value.field().equals(field))
                return true;
        }
        return false;
    }

    private static FieldValue valueOf(DocumentUpdate update, FieldDescription field)
    {
        for (FieldValue value : update.document().values())
        {
            if (value.field().equals(field))
                return value;
        }
        throw new AssertionError(field + " is not in " + update);
    }

    /**
     * The entries that a flush moves to the flushing lane keep their order of arrival among those queued there.
     */
    @Test
    public void testFlushingLaneKeepsTheOrderOfArrival() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        queue.offer(entry(1, 2), Lane.LIVE);
        queue.flushing(1);
        queue.offer(entry(2, 1), Lane.LIVE);
        queue.offer(entry(3, 2), Lane.LIVE);
        queue.offer(entry(4, 1), Lane.LIVE);
        queue.flushing(2);

        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        assertThat(keys(batch)).containsExactly(1, 2, 3, 4);
        assertThat(batch).extracting(entry -> entry.lane).containsOnly(Lane.FLUSHING);
        queue.release(part, batch);
    }

    /**
     * The refresh entries that carry the epoch of a memtable being flushed are served after its write entries and
     * before the live writes, those queued before the flush and after.
     */
    @Test
    public void testRefreshEntriesOfAFlushingMemtableGoFirst() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        queue.offer(entry(1, 0), Lane.LIVE);
        queue.offer(QueueEntry.refresh(decorated(2), 7), Lane.REFRESH);
        queue.offer(entry(3, 7), Lane.LIVE);
        queue.flushing(7);
        queue.offer(QueueEntry.refresh(decorated(4), 7), Lane.REFRESH);
        queue.offer(QueueEntry.refresh(decorated(5), 8), Lane.REFRESH);

        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        assertThat(keys(batch)).containsExactly(3, 2, 4, 1, 5);
        assertThat(batch).extracting(entry -> entry.lane)
                         .containsExactly(Lane.FLUSHING, Lane.FLUSHING_REFRESH, Lane.FLUSHING_REFRESH, Lane.LIVE,
                                          Lane.REFRESH);
        queue.release(part, batch);
    }

    /**
     * An entry that does not fit in the bound of a batch keeps the entries of later lanes of its bucket, which could be
     * of its key, out of the batch: a refresh entry, or a live write behind a flushing one.
     */
    @Test
    public void testEntryThatDoesNotFitHoldsBackItsBucket() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        StringBuilder large = new StringBuilder("{\"t\":\"");
        for (int i = 0; i < 20000; i++)
            large.append('x');
        large.append("\"}");
        QueueEntry small = entry(1, 1);
        QueueEntry write = QueueEntry.of(update(2, large.toString(), 10), COLUMN);
        write.setEpoch(1);
        QueueEntry refresh = QueueEntry.refresh(decorated(2), 2);
        queue.offer(small, Lane.LIVE);
        queue.offer(write, Lane.LIVE);
        queue.offer(refresh, Lane.REFRESH);

        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 100, queue.parseBound(small) + queue.parseBound(refresh));
        assertThat(batch).containsExactly(small);
        queue.release(part, batch);
        part = queue.claim(1, NO_TARGET);
        batch = queue.take(part, 100, Long.MAX_VALUE);
        assertThat(batch).containsExactly(write, refresh);
        queue.release(part, batch);

        QueueEntry flushing = QueueEntry.of(update(3, large.toString(), 10), COLUMN);
        flushing.setEpoch(1);
        queue.offer(flushing, Lane.LIVE);
        queue.flushing(1);
        QueueEntry live = entry(3, 2);
        queue.offer(live, Lane.LIVE);
        part = queue.claim(1, NO_TARGET);
        batch = queue.take(part, 100, queue.parseBound(live));
        assertThat(batch).containsExactly(flushing);
        queue.release(part, batch);
        part = queue.claim(1, NO_TARGET);
        assertThat(queue.take(part, 100, Long.MAX_VALUE)).containsExactly(live);
    }

    /**
     * A batch that is given back goes to the head of its lanes, in the lane that a flush moved its epoch to meanwhile,
     * keeps its charge, and holds the barriers until it is applied.
     */
    @Test
    public void testBatchGivenBackStaysQueued() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        queue.offer(entry(1, 5), Lane.LIVE);
        queue.offer(entry(2, 6), Lane.LIVE);
        queue.offer(entry(3, 6), Lane.LIVE);
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 2, Long.MAX_VALUE);
        assertThat(keys(batch)).containsExactly(1, 2);
        ShardQueue.Barrier barrier = queue.barrier();
        queue.offer(entry(4, 5), Lane.LIVE);
        queue.flushing(6);

        queue.giveBack(part, batch);
        assertThat(barrier.isPassed()).isFalse();
        assertThat(queue.pending()).isEqualTo(4);
        part = queue.claim(1, NO_TARGET);
        assertThat(part).isZero();
        batch = queue.take(part, 100, Long.MAX_VALUE);
        assertThat(keys(batch)).containsExactly(2, 3, 1, 4);
        queue.release(part, batch);
        assertThat(barrier.isPassed()).isTrue();
    }

    /**
     * A closed queue drops what it holds and what comes later, also a batch given back to it; a batch in flight is
     * waited for by its barrier.
     */
    @Test
    public void testClosedQueueDropsItsEntries() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        fixture.write(1, "{}");
        fixture.write(2, "{}");
        fixture.write(3, "{}");
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> inFlight = queue.take(part, 1, Long.MAX_VALUE);
        ShardQueue.Barrier barrier = queue.barrier();

        assertThat(queue.close()).isEqualTo(2);
        assertThat(queue.close()).isZero();
        assertThat(queue.hasFailed()).isFalse();
        assertThat(fixture.writes.used()).isEqualTo(inFlight.get(0).bytes());
        assertThat(barrier.isPassed()).isFalse();
        assertThat(queue.claim(1, NO_TARGET)).isEqualTo(-1);
        fixture.write(4, "{}");
        assertThat(fixture.table.droppedEntries()).isEqualTo(1);

        queue.giveBack(part, inFlight);
        assertThat(barrier.isPassed()).isTrue();
        assertThat(queue.pending()).isZero();
        assertThat(fixture.writes.used()).isZero();
    }

    /**
     * A document that the engine rejects is replaced by a rejected document with the stamp of its entry, which every
     * query rechecks; the other documents of the batch are applied.
     */
    @Test
    public void testRejectedDocumentIsReplaced() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        QueueFixture.Shard shard = fixture.shards.get(0);
        AtomicBoolean once = new AtomicBoolean();
        shard.reject = update -> has(update, Fields.DOCUMENT) && once.compareAndSet(false, true);
        int rejected = shard.key(0);
        int accepted = shard.key(rejected + 1);
        fixture.write(rejected, "{\"a\":1}");
        fixture.write(accepted, "{\"a\":2}");

        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        queue.apply(batch);
        queue.release(part, batch);
        assertThat(queue.rejectedDocuments()).isEqualTo(1);
        assertThat(shard.appliedKeys()).containsExactly(rejected, accepted, rejected);
        DocumentUpdate original = shard.applied.get(0);
        DocumentUpdate replacement = shard.applied.get(2);
        // the key had no document: the rejected document is added
        assertThat(replacement.kind()).isEqualTo(DocumentUpdate.Kind.ADD);
        assertThat(has(replacement, Fields.RECHECK)).isTrue();
        assertThat(has(replacement, Fields.DOCUMENT)).isFalse();
        assertThat(has(replacement, Fields.REINDEX)).isFalse();
        assertThat(valueOf(replacement, Fields.VERSION)).isEqualTo(valueOf(original, Fields.VERSION));
        assertThat(shard.shard.engine().refresh()).isTrue();
        assertThat(shard.shard.engine().statistics().liveDocuments()).isEqualTo(2);
    }

    /**
     * A placeholder, or a rejected document, that the engine rejects fails the batch rather than leave the key with
     * the document it had.
     */
    @Test
    public void testRejectedPlaceholderOrRejectedDocumentFails() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        QueueFixture.Shard shard = fixture.shards.get(0);
        shard.reject = update -> has(update, Fields.REINDEX);
        fixture.rows.fail(decorated(1), new RuntimeException("unreadable"));
        fixture.table.enqueueRefresh(decorated(1), 0);
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> refresh = queue.take(part, 100, Long.MAX_VALUE);
        assertThatThrownBy(() -> queue.apply(refresh)).isInstanceOf(IllegalStateException.class)
                                                       .hasMessageContaining("placeholder");
        queue.release(part, refresh);

        shard.reject = update -> true;
        fixture.write(2, "{}");
        part = queue.claim(1, NO_TARGET);
        List<QueueEntry> write = queue.take(part, 100, Long.MAX_VALUE);
        assertThatThrownBy(() -> queue.apply(write)).isInstanceOf(IllegalStateException.class)
                                                     .hasMessageContaining("rejected document");
        queue.release(part, write);
        assertThat(queue.rejectedDocuments()).isEqualTo(1);
    }

    private static long documentsOfTheView(QueueFixture.Shard shard)
    {
        Ref<DirectoryView> view = shard.views.acquire();
        try
        {
            return view.get().reader(shard.shard).documents();
        }
        finally
        {
            view.release();
        }
    }

    /**
     * What a refresh shows counts as visible, which ends the waits for it, only once a view shows it; until then its
     * keys count as written since the last refresh.
     */
    @Test
    public void testViewIsPublishedBeforeTheWatermark() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        QueueFixture.Shard shard = fixture.shards.get(0);
        shard.views.replace(List.of(), List.of(shard.shard));
        int k = shard.key(0);
        fixture.write(k, "{\"a\":1}");
        applyAll(queue);
        DocumentKey key = shard.applied.get(0).key();
        long written = nanoTime();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread refresh = new Thread(() -> {
            try
            {
                queue.refresh();
            }
            catch (Throwable t)
            {
                failure.set(t);
            }
        });
        // the lock of the swap
        synchronized (shard.views)
        {
            refresh.start();
            Awaitility.await().until(() -> {
                try (ShardReader reader = shard.shard.engine().acquireReader())
                {
                    return reader.documents() == 1 && refresh.getState() == Thread.State.BLOCKED;
                }
            });
            assertThat(documentsOfTheView(shard)).isZero();
            assertThat(queue.isWrittenSinceRefresh(key.key(), key.token())).isTrue();
            queue.advanceIdleWatermark();
            assertThat(queue.visibleBefore() - written).isNegative();
        }
        refresh.join();
        assertThat(failure).hasValue(null);
        assertThat(documentsOfTheView(shard)).isEqualTo(1);
        assertThat(queue.isWrittenSinceRefresh(key.key(), key.token())).isFalse();
        assertThat(queue.visibleBefore() - written).isPositive();
    }

    /** The next refresh publishes what the engine showed already. */
    @Test
    public void testRefreshThatCannotPublish() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        QueueFixture.Shard shard = fixture.shards.get(0);
        shard.views.replace(List.of(), List.of(shard.shard));
        fixture.write(shard.key(0), "{\"a\":1}");
        applyAll(queue);
        DocumentKey key = shard.applied.get(0).key();
        long written = nanoTime();
        shard.readerFailure = new IOException("test");
        assertThatThrownBy(queue::refresh).isSameAs(shard.readerFailure);
        shard.readerFailure = null;
        assertThat(documentsOfTheView(shard)).isZero();
        assertThat(queue.isWrittenSinceRefresh(key.key(), key.token())).isTrue();
        assertThat(queue.visibleBefore() - written).isNegative();

        assertThat(queue.refresh()).isFalse();
        assertThat(documentsOfTheView(shard)).isEqualTo(1);
        assertThat(queue.isWrittenSinceRefresh(key.key(), key.token())).isFalse();
        assertThat(queue.visibleBefore() - written).isPositive();

        fixture.truncate(1, TimeUnit.MINUTES);
        assertThat(queue.hasFailed()).isFalse();
        assertThat(documentsOfTheView(shard)).isZero();
    }

    /**
     * A size that cannot be measured keeps the last one, and does not fail the shard.
     */
    @Test
    public void testFailedMeasureKeepsTheLastSize() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 4);
        QueueFixture.Shard shard = fixture.shards.get(0);
        queue.offer(entry(1, 0), Lane.LIVE);
        int part = queue.claim(4, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        queue.apply(batch);
        queue.release(part, batch);
        queue.shard().engine().refresh();
        queue.shard().commit(0, 0);
        queue.measure();
        long size = queue.shard().engine().statistics().diskBytes();
        assertThat(size).isPositive();

        shard.statisticsFailure = new IllegalStateException("closing");
        queue.measure();
        assertThat(queue.failedMeasures()).isEqualTo(1);
        assertThat(queue.hasFailed()).isFalse();
        queue.offer(entry(2, 0), Lane.LIVE);
        queue.claim(4, 2 * size - 1);
        assertThat(queue.parts()).isEqualTo(2);
    }

    @Test
    public void testEntryKeepsItsEnqueueTime() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        QueueEntry entry = entry(1, 0);
        long before = nanoTime();
        queue.offer(entry, Lane.LIVE);
        long after = nanoTime();
        assertThat(entry.enqueuedNanos()).isBetween(before, after);

        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        queue.giveBack(part, batch);
        assertThat(entry.enqueuedNanos()).isBetween(before, after);
    }

    /**
     * A batch of epoch e taken by a thread before {@code flushing(e)} goes back, after {@code flushed(e)}, to the lane
     * served first, ahead of a newer write of its key queued there meanwhile.
     */
    @Test
    public void testFlushingMovesTheEntriesTaken() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        QueueEntry older = entry(1, 5);
        queue.offer(older, Lane.LIVE);
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        assertThat(batch).containsExactly(older);

        queue.flushing(5);
        QueueEntry newer = entry(1, 5);
        queue.offer(newer, Lane.LIVE);
        queue.flushed(5);
        queue.giveBack(part, batch);

        part = queue.claim(1, NO_TARGET);
        batch = queue.take(part, 100, Long.MAX_VALUE);
        assertThat(batch).containsExactly(older, newer);
        assertThat(older.lane).isEqualTo(Lane.FLUSHING);
        queue.release(part, batch);
    }

    /**
     * The barrier of a flush waits for the entries of the epochs up to its own, queued or taken, also those queued
     * after it, and not for later epochs or for refresh entries of epoch 0.
     */
    @Test
    public void testDrainedWaitsForTheEpochsUpToItsOwn() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        queue.offer(entry(1, 5), Lane.LIVE);
        queue.offer(entry(2, 7), Lane.LIVE);
        queue.offer(QueueEntry.refresh(decorated(3), 0), Lane.REFRESH);
        ShardQueue.Barrier drained = queue.drained(6);
        assertThat(drained.isPassed()).isFalse();
        assertThat(queue.drained(4).isPassed()).isTrue();

        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 1, Long.MAX_VALUE);
        assertThat(keys(batch)).containsExactly(1);
        // taken, not applied yet
        assertThat(drained.isPassed()).isFalse();
        queue.offer(entry(4, 6), Lane.LIVE);
        queue.release(part, batch);
        assertThat(drained.isPassed()).isFalse();

        part = queue.claim(1, NO_TARGET);
        batch = queue.take(part, 1, Long.MAX_VALUE);
        assertThat(keys(batch)).containsExactly(2);
        queue.release(part, batch);
        assertThat(drained.isPassed()).isFalse();
        part = queue.claim(1, NO_TARGET);
        batch = queue.take(part, 1, Long.MAX_VALUE);
        assertThat(keys(batch)).containsExactly(4);
        queue.release(part, batch);
        assertThat(drained.isPassed()).isTrue();
        // the refresh entry of epoch 0 is still queued
        assertThat(queue.pending()).isEqualTo(1);
    }

    /**
     * A failed shard drops what it holds, which passes the barriers of the flushes.
     */
    @Test
    public void testDrainedPassesWhenTheShardFails() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        queue.offer(entry(1, 5), Lane.LIVE);
        ShardQueue.Barrier drained = queue.drained(5);
        queue.fail(new RuntimeException("test"));
        assertThat(drained.isPassed()).isTrue();
    }

    /**
     * A gap drops the entries of its epoch, queued, given back and queued later, as dropped entries, until the epoch
     * ends; the entries of other epochs stay.
     */
    @Test
    public void testGapDropsTheEntriesOfItsEpoch() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        TableQueues table = fixture.table;
        PreparedEntry taken = write(table, 1, 5);
        PreparedEntry queued = write(table, 2, 5);
        PreparedEntry other = write(table, 3, 6);
        assertThat(queued.entry()).isNotNull();
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 1, Long.MAX_VALUE);
        assertThat(batch).containsExactly(taken.entry());
        ShardQueue.Barrier drained = queue.drained(5);

        queue.gap(5);
        assertThat(queue.hasGap(5)).isTrue();
        assertThat(queue.hasGap(6)).isFalse();
        assertThat(table.droppedEntries()).isEqualTo(1);
        assertThat(queue.queuedEntries()).containsExactly(other.entry());
        write(table, 4, 5);
        assertThat(table.droppedEntries()).isEqualTo(2);
        queue.giveBack(part, batch);
        assertThat(table.droppedEntries()).isEqualTo(3);
        assertThat(table.droppedByGaps()).isEqualTo(3);
        // each dropped entry given back once
        assertThat(fixture.writes.used()).isEqualTo(other.entry().bytes());
        assertThat(drained.isPassed()).isTrue();
        assertThat(queue.queuedEntries()).containsExactly(other.entry());
        assertThat(queued.entry().charge).isNull();
        assertThat(taken.entry().charge).isNull();
        assertThat(other.entry().charge).isNotNull();
        // marked once
        queue.gap(5);
        assertThat(table.droppedEntries()).isEqualTo(3);

        queue.endEpoch(5);
        assertThat(queue.hasGap(5)).isFalse();
        write(table, 5, 5);
        assertThat(queue.pending()).isEqualTo(2);
        assertThatThrownBy(() -> queue.gap(0)).isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * An epoch can end while the shard still holds entries of it, which its flush did not wait for: what drops them
     * later leaves no gap of an epoch that nothing ends any more.
     */
    @Test
    public void testNoGapStaysForAnEpochThatEnded() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        TableQueues table = fixture.table;
        for (long epoch = 5; epoch <= 6; epoch++)
        {
            QueueEntry entry = QueueEntry.of(update((int) epoch, "{}", 1), QueueFixture.COLUMN);
            entry.setEpoch(epoch);
            table.enqueue(entry, false);
        }
        queue.notCommitted(5);
        queue.endEpoch(5);
        assertThat(queue.hasGaps()).isFalse();
        assertThat(queue.pending()).isEqualTo(2);

        queue.gapHeldEpochs();
        assertThat(queue.pending()).isZero();
        assertThat(table.droppedEntries()).isEqualTo(2);
        assertThat(queue.hasGap(5)).isFalse();
        assertThat(queue.hasGap(6)).isTrue();
        queue.endEpoch(6);
        assertThat(queue.hasGaps()).isFalse();
    }

    /**
     * A gap drops a queued refresh entry whose writes are all of its epoch, raises the lowest epoch of one whose lowest
     * only is, past the epochs with a gap, out of the lane of the flush, and leaves one whose lowest epoch is earlier;
     * a request of an epoch with a gap is dropped, also when the entry of its key is queued.
     */
    @Test
    public void testGapAndRefreshEntries() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        TableQueues table = fixture.table;
        DecoratedKey only = decorated(1);
        DecoratedKey lowest = decorated(2);
        DecoratedKey earlier = decorated(3);
        table.enqueueRefresh(only, 5);
        table.enqueueRefresh(lowest, 5);
        table.enqueueRefresh(lowest, 8);
        table.enqueueRefresh(earlier, 4);
        table.enqueueRefresh(earlier, 5);
        queue.flushing(5);
        queue.gap(6);
        ShardQueue.Barrier drained = queue.drained(5);

        queue.gap(5);
        assertThat(table.droppedEntries()).isEqualTo(1);
        List<QueueEntry> queued = queue.queuedEntries();
        assertThat(queued).extracting(QueueEntry::key).containsExactlyInAnyOrder(lowest, earlier);
        for (QueueEntry entry : queued)
        {
            if (entry.key().equals(lowest))
            {
                assertThat(entry.epoch()).isEqualTo(7);
                assertThat(entry.lane).isEqualTo(Lane.REFRESH);
            }
            else
            {
                assertThat(entry.epoch()).isEqualTo(4);
            }
        }
        table.enqueueRefresh(earlier, 5);
        table.enqueueRefresh(decorated(4), 5);
        assertThat(table.droppedEntries()).isEqualTo(3);
        assertThat(queue.pending()).isEqualTo(2);

        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        queue.release(part, batch, queue.apply(batch));
        assertThat(drained.isPassed()).isTrue();
        assertThat(queue.pending()).isZero();
    }

    /**
     * A refresh entry whose flush did not wait for it, then parked for a stalled directory, no longer holds the epoch
     * barrier, but the shard still holds a write of the epoch.
     */
    @Test
    public void testParkedRefreshEntryOfAFlushedEpoch() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        fixture.table.enqueueRefresh(decorated(1), 5);
        queue.flushing(5);
        queue.notCommitted(5);
        queue.flushed(5);
        ShardQueue.Barrier drained = queue.drained(5);
        assertThat(drained.isPassed()).isFalse();
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        assertThat(queue.holdsUpTo(5)).isTrue();
        // its read did not start, as for a stalled directory
        queue.release(part, batch, batch);
        assertThat(queue.waitingReads()).isEqualTo(1);
        assertThat(queue.hasGap(5)).isFalse();
        assertThat(drained.isPassed()).isTrue();
        assertThat(queue.holdsUpTo(4)).isFalse();
        assertThat(queue.holdsUpTo(5)).isTrue();

        // nothing would forget the gap once the epoch has ended
        queue.endEpoch(5);
        queue.gap(5);
        assertThat(queue.pending()).isZero();
        assertThat(queue.hasGaps()).isFalse();
    }

    /**
     * A request coalesced into a refresh entry that waits for a stalled directory, which gives the entry the epoch of
     * a memtable being flushed, gives the shard a gap for that epoch, as the flush does not wait for the entry.
     */
    @Test
    public void testCoalesceIntoAParkedRefreshEntryOfAFlushingEpoch() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        TableQueues table = fixture.table;
        DecoratedKey key = decorated(1);
        table.enqueueRefresh(key, 0);
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        // its read did not start, as for a stalled directory
        queue.release(part, batch, batch);
        assertThat(queue.waitingReads()).isEqualTo(1);
        assertThat(queue.holdsUpTo(Long.MAX_VALUE)).isFalse();
        queue.flushing(5);
        assertThat(queue.hasGap(5)).isFalse();

        ShardQueue.Barrier barrier = queue.barrier();
        table.enqueueRefresh(key, 5);
        assertThat(queue.hasGap(5)).isTrue();
        assertThat(queue.hasGap(6)).isFalse();
        assertThat(table.droppedByGaps()).isEqualTo(table.droppedEntries()).isPositive();
        assertThat(barrier.isPassed()).isTrue();
        assertThat(queue.waitingReads()).isZero();
        assertThat(fixture.refreshes.used()).isZero();
    }

    /**
     * A failed shard gives back the space of the refresh entries that wait for a stalled directory.
     */
    @Test
    public void testFailGivesBackTheParkedEntries() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        fixture.table.enqueueRefresh(decorated(1), 0);
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        // its read did not start, as for a stalled directory
        queue.release(part, batch, batch);
        assertThat(queue.waitingReads()).isEqualTo(1);
        assertThat(fixture.refreshes.used()).isPositive();
        ShardQueue.Barrier barrier = queue.barrier();

        queue.fail(new RuntimeException("failed"));
        assertThat(queue.waitingReads()).isZero();
        assertThat(fixture.refreshes.used()).isZero();
        assertThat(barrier.isPassed()).isTrue();
    }

    /**
     * Refresh entries left unread by their batch go back to their lanes, and those whose read did not start wait for
     * their directory, except those of an epoch that got a gap while they were taken, which are dropped by the gap and
     * given back once.
     */
    @Test
    public void testUnreadEntryOfAGappedEpochIsDropped() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        TableQueues table = fixture.table;
        table.enqueueRefresh(decorated(1), 5);
        table.enqueueRefresh(decorated(2), 6);
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        assertThat(batch).hasSize(2);
        QueueEntry kept = batch.get(0).epoch() == 6 ? batch.get(0) : batch.get(1);
        queue.gap(5);
        assertThat(table.droppedEntries()).isZero();

        queue.release(part, batch, List.of(), batch);
        assertThat(queue.queuedEntries()).containsExactly(kept);
        assertThat(table.droppedByGaps()).isEqualTo(table.droppedEntries()).isEqualTo(1);
        assertThat(queue.pending()).isEqualTo(1);
        assertThat(fixture.refreshes.used()).isEqualTo(kept.bytes());
        assertThat(queue.hasFailed()).isFalse();
        part = queue.claim(1, NO_TARGET);
        queue.release(part, queue.take(part, 100, Long.MAX_VALUE), List.of(), List.of());

        // the same for entries whose read did not start, which would otherwise wait for a stalled directory
        table.enqueueRefresh(decorated(3), 7);
        table.enqueueRefresh(decorated(4), 8);
        part = queue.claim(1, NO_TARGET);
        batch = queue.take(part, 100, Long.MAX_VALUE);
        assertThat(batch).hasSize(2);
        QueueEntry parked = batch.get(0).epoch() == 8 ? batch.get(0) : batch.get(1);
        queue.gap(7);
        ShardQueue.Barrier drained = queue.drained(7);

        queue.release(part, batch, batch, List.of());
        assertThat(table.droppedByGaps()).isEqualTo(table.droppedEntries()).isEqualTo(2);
        assertThat(drained.isPassed()).isTrue();
        assertThat(queue.waitingReads()).isEqualTo(1);
        assertThat(queue.pending()).isEqualTo(1);
        assertThat(fixture.refreshes.used()).isEqualTo(parked.bytes());
        assertThat(queue.hasFailed()).isFalse();
    }

    /**
     * An entry that leaves the queue without being counted in its epoch fails the shard, and what left it completes:
     * the queue holds nothing, and a barrier behind the entry passes.
     */
    @Test
    public void testUncountedEntryFailsTheShard() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        queue.offer(entry(1, 5), Lane.LIVE);
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        ShardQueue.Barrier barrier = queue.barrier();
        // counted in epoch 5, it leaves as one of epoch 7
        batch.get(0).setEpoch(7);

        queue.release(part, batch);
        assertThat(queue.hasFailed()).isTrue();
        assertThat(queue.pending()).isZero();
        assertThat(queue.claim(1, NO_TARGET)).isNegative();
        assertThat(barrier.isPassed()).isTrue();
    }

    /**
     * A refresh entry offered for a key whose queued entry is miscounted in its epoch fails the shard at once.
     */
    @Test
    public void testOfferThatFindsAnUncountedEntryFailsTheShard() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        DecoratedKey key = decorated(1);
        fixture.table.enqueueRefresh(key, 7);
        // counted in epoch 7, it is lowered as one of epoch 9
        queue.queuedEntries().get(0).setEpoch(9);

        assertThat(queue.offer(QueueEntry.refresh(key, 5), Lane.REFRESH)).isTrue();
        assertThat(queue.hasFailed()).isTrue();
    }

    /**
     * A write refused by a failed shard is a plain drop, also when the shard has a gap for its epoch.
     */
    @Test
    public void testRefusalOfAFailedShardIsNoGapDrop() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        TableQueues table = fixture.table;
        write(table, 1, 5);
        queue.gap(5);
        assertThat(table.droppedByGaps()).isEqualTo(1);
        write(table, 2, 5);
        assertThat(table.droppedByGaps()).isEqualTo(2);

        queue.fail(new IllegalStateException("test"));
        write(table, 3, 5);
        assertThat(table.droppedEntries()).isEqualTo(3);
        assertThat(table.droppedByGaps()).isEqualTo(2);
    }

    /**
     * A commit runs only when a batch changed the shard since the last one.
     */
    @Test
    public void testCommitOnlyAfterAChange() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        assertThat(queue.commit(1, 0)).isFalse();
        queue.offer(entry(1, 5), Lane.LIVE);
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        queue.apply(batch);
        queue.release(part, batch);
        assertThat(queue.appliedChanges()).isEqualTo(1);
        assertThat(queue.committedChanges()).isZero();

        ShardCommitData before = queue.shard().lastCommit();
        assertThat(queue.commit(1, 0)).isTrue();
        assertThat(queue.committedChanges()).isEqualTo(1);
        assertThat(queue.shard().lastCommit()).isNotSameAs(before);
        assertThat(queue.commit(1, 0)).isFalse();
    }

    /**
     * A truncate drops what is queued, without counting it as dropped, and the gaps; a batch in flight is waited for,
     * and dropped when given back; then the shard is empty, refreshed and committed, the versions of its keys are
     * forgotten, and what was queued meanwhile is applied afterwards.
     */
    @Test
    public void testTruncateEmptiesTheShard() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        TableQueues table = fixture.table;
        QueueFixture.Shard shard = fixture.shards.get(0);
        // applied, not refreshed: its version is kept
        write(table, 1, 5);
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        queue.apply(batch);
        queue.release(part, batch);
        PreparedEntry inFlight = write(table, 2, 5);
        write(table, 3, 6);
        part = queue.claim(1, NO_TARGET);
        batch = queue.take(part, 1, Long.MAX_VALUE);
        assertThat(batch).containsExactly(inFlight.entry());
        queue.gap(5);
        assertThat(queue.hasGap(5)).isTrue();
        long dropped = table.droppedEntries();
        long committed = queue.committedChanges();

        ShardQueue.Barrier barrier = queue.truncating();
        assertThat(queue.hasGap(5)).isFalse();
        assertThat(queue.queuedEntries()).isEmpty();
        assertThat(table.droppedEntries()).isEqualTo(dropped);
        assertThat(barrier.isPassed()).isFalse();
        PreparedEntry later = write(table, 4, 5);
        assertThat(queue.claim(1, NO_TARGET)).isEqualTo(-1);
        queue.giveBack(part, batch);
        assertThat(barrier.isPassed()).isTrue();
        assertThat(queue.queuedEntries()).containsExactly(later.entry());
        assertThat(inFlight.entry().charge).isNull();
        // no thread took the part, yet none may
        assertThat(queue.claim(1, NO_TARGET)).isEqualTo(-1);

        queue.truncate(1, 0);
        assertThat(shard.shard.engine().statistics().liveDocuments()).isZero();
        assertThat(queue.committedChanges()).isGreaterThan(committed);
        assertThat(queue.shard().lastCommit()).isNotNull();
        write(table, 1, 6);
        part = queue.claim(1, NO_TARGET);
        batch = queue.take(part, 100, Long.MAX_VALUE);
        assertThat(batch).hasSize(2);
        int before = shard.applied.size();
        queue.apply(batch);
        queue.release(part, batch);
        // no version of the key is left: it is added, not replaced
        assertThat(shard.applied.subList(before, shard.applied.size())).extracting(DocumentUpdate::kind)
                                                                      .containsOnly(DocumentUpdate.Kind.ADD);
        assertThat(queue.refresh()).isTrue();
        assertThat(shard.shard.engine().statistics().liveDocuments()).isEqualTo(2);
        assertThat(table.droppedEntries()).isEqualTo(dropped);
        assertThat(queue.pending()).isZero();
        assertThat(fixture.writes.used()).isZero();
    }

    /**
     * A thread that took a part before a truncate started takes no entry of it meanwhile: what is queued then is for
     * the emptied shard.
     */
    @Test
    public void testNothingIsTakenDuringATruncate() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        write(fixture.table, 1, 5);
        int part = queue.claim(1, NO_TARGET);
        ShardQueue.Barrier barrier = queue.truncating();
        assertThat(barrier.isPassed()).isTrue();
        PreparedEntry later = write(fixture.table, 2, 5);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        assertThat(batch).isEmpty();
        queue.release(part, batch);

        queue.truncate(1, 0);
        part = queue.claim(1, NO_TARGET);
        batch = queue.take(part, 100, Long.MAX_VALUE);
        assertThat(batch).containsExactly(later.entry());
        queue.release(part, batch);
        assertThat(fixture.writes.used()).isZero();
    }

    /**
     * The refresh entries that a batch leaves unread or does not start while a truncate runs are dropped, without
     * counting as dropped: the truncate does not wait for them.
     */
    @Test
    public void testTruncateDropsWhatABatchLeaves() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        TableQueues table = fixture.table;
        table.enqueueRefresh(decorated(1), 5);
        table.enqueueRefresh(decorated(2), 5);
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        assertThat(batch).hasSize(2);
        ShardQueue.Barrier barrier = queue.truncating();
        assertThat(barrier.isPassed()).isFalse();

        queue.release(part, batch, List.of(batch.get(0)), List.of(batch.get(1)));
        assertThat(barrier.isPassed()).isTrue();
        assertThat(queue.pending()).isZero();
        assertThat(queue.waitingReads()).isZero();
        assertThat(table.droppedEntries()).isZero();
        assertThat(fixture.refreshes.used()).isZero();
        queue.truncate(1, 0);
        assertThat(queue.hasFailed()).isFalse();
    }

    /**
     * A truncate after a refresh that failed forgets every version, those put after that refresh included, which the
     * next refresh alone keeps.
     */
    @Test
    public void testTruncateAfterAFailedRefresh() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        QueueFixture.Shard shard = fixture.shards.get(0);
        write(fixture.table, 1, 5);
        applyAll(queue);
        shard.beforeRefresh = () -> {
            throw new IOException("Input/output error");
        };
        assertThatThrownBy(queue::refresh).hasMessageContaining("Input/output error");
        shard.beforeRefresh = () -> {};
        write(fixture.table, 2, 5);
        applyAll(queue);

        queue.truncating();
        queue.truncate(1, 0);
        int before = shard.applied.size();
        write(fixture.table, 2, 5);
        applyAll(queue);
        assertThat(shard.applied).hasSize(before + 1);
        assertThat(shard.applied.get(shard.applied.size() - 1).kind()).isEqualTo(DocumentUpdate.Kind.ADD);
    }

    /**
     * A truncate fails the shard that it cannot empty and goes on with the others: also with one whose directory was
     * found stalled, as the disk may work again, but not with one whose queue is closed.
     */
    @Test
    public void testTruncateOfAShardThatFails() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 30, NO_TARGET, 4);
        for (int i = 0; i < 4; i++)
            fixture.addShard("data" + i, ShardRole.SERVING, 10);
        fixture.open();
        List<Integer> emptied = new ArrayList<>();
        for (int i = 0; i < 4; i++)
        {
            int number = i;
            fixture.shards.get(i).beforeDeleteAll = () -> {
                emptied.add(number);
                if (number == 0)
                    throw new IOException("Input/output error");
            };
        }
        fixture.shards.get(1).queue.close();
        IndexerPool.DirectoryWork work = fixture.pool.workStarted(fixture.shards.get(2).dataDirectory);
        for (int second = 1; second <= 12; second++)
            fixture.pool.tick(TimeUnit.SECONDS.toNanos(second));
        assertThat(fixture.pool.isStalled(fixture.shards.get(2).dataDirectory)).isTrue();

        fixture.truncate(1, TimeUnit.MINUTES);
        assertThat(emptied).containsExactly(0, 2, 3);
        assertThat(fixture.shards.get(0).queue.hasFailed()).isTrue();
        assertThat(fixture.shards.get(1).queue.hasFailed()).isFalse();
        assertThat(fixture.shards.get(2).queue.hasFailed()).isFalse();
        assertThat(fixture.shards.get(3).queue.hasFailed()).isFalse();
        assertThat(fixture.shards.get(3).shard.lastCommit()).isNotNull();

        // the shard that failed takes no entry any more, and is left alone
        emptied.clear();
        fixture.truncate(1, TimeUnit.MINUTES);
        assertThat(emptied).containsExactly(2, 3);
        work.ended(false);
    }

    /**
     * A shard whose batch still runs after the time of the truncate fails, and is not emptied beside the batch, whose
     * documents would stay.
     */
    @Test
    public void testTruncateDoesNotWaitForABatchForEver() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        List<Integer> emptied = new ArrayList<>();
        fixture.shards.get(0).beforeDeleteAll = () -> emptied.add(0);
        write(fixture.table, 1, 5);
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        assertThat(batch).hasSize(1);
        assertThat(fixture.table.failure()).isNull();

        fixture.truncate(1, TimeUnit.MILLISECONDS);
        assertThat(queue.hasFailed()).isTrue();
        assertThat(emptied).isEmpty();
        assertThat(fixture.table.failure()).contains("failed and takes no entry any more");
        queue.giveBack(part, batch);
        assertThat(fixture.writes.used()).isZero();
    }

    /** Applies the entries queued, as one batch. */
    /** What a build queues, or has read from the table instead, holds its room until it is applied. */
    @Test
    public void testRoomOfTheBuilds() throws Exception
    {
        ShardQueue queue = queue(ShardRole.SERVING, 1);
        long truncates = queue.startedTruncates();
        for (boolean readsRow : new boolean[]{ false, true })
        {
            QueueEntry entry = QueueEntry.of(update(1, "{\"a\":\"a value\"}", 1), COLUMN);
            assertThat(fixture.table.enqueueBuild(queue, entry, () -> readsRow, truncates - 1, () -> false)).isFalse();
            assertThat(fixture.builds.used()).isZero();
            assertThat(fixture.table.enqueueBuild(queue, entry, () -> readsRow, truncates, () -> false)).isTrue();
            long held = readsRow ? QueueEntry.refresh(entry.key(), 0).bytes() : entry.bytes();
            assertThat(fixture.builds.used()).isEqualTo(held);
            applyAll(queue);
            assertThat(fixture.builds.used()).isZero();
        }
    }

    private static void applyAll(ShardQueue queue) throws IOException
    {
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        queue.apply(batch);
        queue.release(part, batch);
    }

    /** Queues a write of the key in a memtable of the epoch, as the write path does when the put returns. */
    private static PreparedEntry write(TableQueues table, int key, long epoch)
    {
        PreparedEntry prepared = table.prepare(update(key, "{}", 1));
        prepared.entry().setEpoch(epoch);
        prepared.begin();
        prepared.completed(true);
        return prepared;
    }
}
