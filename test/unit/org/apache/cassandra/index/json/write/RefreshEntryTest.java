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
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import javax.annotation.Nullable;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.partitions.BTreePartitionUpdate;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.index.json.document.DocumentBuilder;
import org.apache.cassandra.index.json.engine.DocumentKey;
import org.apache.cassandra.index.json.engine.DocumentUpdate;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.engine.StoredDocument;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.utils.concurrent.CountDownLatch;

import static org.apache.cassandra.index.json.write.IndexerPool.STALL_NANOS;
import static org.apache.cassandra.index.json.write.IndexerPool.TICK_NANOS;
import static org.apache.cassandra.index.json.write.QueueFixture.COLUMN;
import static org.apache.cassandra.index.json.write.QueueFixture.decorated;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Refresh entries: the read of the base row, which gives the document and its epoch, its failure, the coalescing of
 * the requests of a key, the stalls of the directories that it reads, and the shares of the lanes.
 */
public class RefreshEntryTest
{
    private static final long NO_TARGET = Long.MAX_VALUE;

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private QueueFixture fixture;
    private final AtomicLong now = new AtomicLong(1);
    private QueueFixture.Shard shard;
    private ShardQueue queue;
    /** The disks that a test blocks, released before the fixture closes when the test fails. */
    private final List<CountDownLatch> gates = new ArrayList<>();

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @After
    public void close() throws Exception
    {
        for (CountDownLatch gate : gates)
            gate.decrement();
        if (fixture != null)
            fixture.close();
    }

    private void open() throws IOException
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 1, 1L << 30, NO_TARGET, 1);
        shard = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        queue = shard.queue;
    }

    /**
     * A write through its handle, as the write path makes it: the row is in the base table, with the epoch of its
     * source, before its entry is queued; a put that fails leaves the row as it was and asks for a refresh entry.
     */
    private void put(int key, long timestamp, boolean succeeds)
    {
        PartitionUpdate update = QueueFixture.update(key, "{\"t\":" + timestamp + "}", timestamp);
        PreparedEntry prepared = fixture.table.prepare(update);
        prepared.begin();
        if (succeeds)
            fixture.rows.put(QueueEntry.of(update, COLUMN), 0);
        prepared.completed(succeeds);
    }

    /** Applies what is queued, refresh entries that the batches ask for included. */
    private void drain() throws IOException
    {
        for (int part = queue.claim(1, NO_TARGET); part >= 0; part = queue.claim(1, NO_TARGET))
        {
            List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
            queue.release(part, batch, queue.apply(batch));
        }
    }

    private static DocumentKey key(int key)
    {
        return DocumentBuilder.key(decorated(key).getKey(), QueueFixture.token(key).getLongValue());
    }

    /** @return what the shard stores for the key, after a refresh; null when nothing */
    @Nullable
    private VersionMap.Entry stored(int key) throws IOException
    {
        queue.refresh();
        try (ShardReader reader = shard.shard.engine().acquireReader())
        {
            StoredDocument document = reader.lookup(key(key));
            return document == null ? null : VersionMap.Entry.of(document);
        }
    }

    /**
     * The read replaces the stored document with the version that the base table keeps, an older one too, stamped
     * with the epoch of its source; a tombstone gives a tombstone document; a key the table has nothing of loses its
     * document, and a later write adds one.
     */
    @Test
    public void testReadReplacesTheDocumentWithTheRow() throws Exception
    {
        open();
        int key = shard.key(0);
        put(key, 50, true);
        drain();
        assertThat(stored(key).version().timestamp()).isEqualTo(50);

        QueueEntry older = QueueEntry.of(QueueFixture.update(key, "{\"t\":30}", 30), COLUMN);
        fixture.rows.put(older, 7);
        fixture.table.enqueueRefresh(decorated(key), 0);
        drain();
        VersionMap.Entry read = stored(key);
        assertThat(read.isPlaceholder()).isFalse();
        assertThat(read.version()).isEqualTo(VersionRules.versionOf(older));
        assertThat(read.epoch()).isEqualTo(7);

        PartitionUpdate deletion = BTreePartitionUpdate.fullPartitionDelete(QueueFixture.TABLE, decorated(key), 40,
                                                                            1000);
        fixture.rows.put(QueueEntry.of(deletion, COLUMN), 0);
        fixture.table.enqueueRefresh(decorated(key), 0);
        drain();
        read = stored(key);
        assertThat(read.version().isDeletion()).isTrue();
        assertThat(read.version().timestamp()).isEqualTo(40);
        assertThat(read.epoch()).isZero();

        fixture.rows.remove(decorated(key));
        fixture.table.enqueueRefresh(decorated(key), 0);
        drain();
        assertThat(shard.applied.get(shard.applied.size() - 1).kind()).isEqualTo(DocumentUpdate.Kind.REMOVE);
        // forgotten before the refresh too
        assertThat(queue.versions().get(key(key)).isRemoved()).isTrue();
        assertThat(stored(key)).isNull();
        put(key, 60, true);
        drain();
        assertThat(shard.applied.get(shard.applied.size() - 1).kind()).isEqualTo(DocumentUpdate.Kind.ADD);
        assertThat(stored(key).version().timestamp()).isEqualTo(60);
        assertThat(fixture.rows.reads()).isEqualTo(3);
    }

    /**
     * A read removes the document of its key in the version map at once: a later write of the batch adds it.
     */
    @Test
    public void testWriteAfterARemovalInTheBatchIsAdded() throws Exception
    {
        open();
        int key = shard.key(0);
        put(key, 50, true);
        drain();
        fixture.rows.remove(decorated(key));
        fixture.table.enqueueRefresh(decorated(key), 0);
        // the bookkeeping of the batch, not a state of the write path: the removal, then a write of the same key
        assertThat(queue.offer(QueueEntry.of(QueueFixture.update(key, "{}", 60), COLUMN), Lane.LIVE)).isTrue();
        drain();
        assertThat(shard.applied).extracting(DocumentUpdate::kind)
                                 .containsExactly(DocumentUpdate.Kind.ADD, DocumentUpdate.Kind.REPLACE);
        assertThat(stored(key).version().timestamp()).isEqualTo(60);
    }

    /**
     * A read that throws an error that is not a failure of the JVM, as an {@link InternalError} of a mapped sstable
     * on a failing disk or an {@link AssertionError} of a damaged one, or a failure to find the sstables of the key,
     * leaves a placeholder without a version, counted, and does not fail the shard. Any other
     * {@link VirtualMachineError} is thrown, and its batch is given back.
     */
    @Test
    public void testErrorsOfTheReadLeaveAPlaceholder() throws Exception
    {
        open();
        int first = shard.key(0);
        int second = shard.key(first + 1);
        int third = shard.key(second + 1);
        fixture.rows.fail(decorated(first), new InternalError("a fault in a mapped sstable"));
        fixture.rows.fail(decorated(second), new AssertionError("damaged sstable"));
        fixture.rows.failDirectories(decorated(third), new RuntimeException("no view"));
        for (int key : new int[]{ first, second, third })
            fixture.table.enqueueRefresh(decorated(key), 0);
        drain();
        assertThat(queue.failedReads()).isEqualTo(3);
        assertThat(queue.hasFailed()).isFalse();
        for (int key : new int[]{ first, second, third })
        {
            assertThat(stored(key).isPlaceholder()).isTrue();
            assertThat(stored(key).version()).isNull();
        }

        int fourth = shard.key(third + 1);
        fixture.rows.fail(decorated(fourth), new StackOverflowError());
        fixture.table.enqueueRefresh(decorated(fourth), 0);
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        assertThatThrownBy(() -> queue.readBase(batch, Long.MAX_VALUE)).isInstanceOf(StackOverflowError.class);
        queue.giveBack(part, batch);
        assertThat(queue.failedReads()).isEqualTo(3);
        assertThat(queue.pending()).isEqualTo(1);
    }

    /**
     * An {@link InternalError} is an error of the disk only when the read opened sstables of one directory: with
     * several, or none known, the disk is not known and the error goes as it is.
     */
    @Test
    public void testInternalErrorBlamesOnlyTheDirectoryRead()
    {
        Path one = folder.getRoot().toPath().resolve("one");
        Path two = folder.getRoot().toPath().resolve("two");
        InternalError error = new InternalError("a fault in a mapped sstable");
        Throwable inspected = ShardQueue.inspected(error, Set.of(one));
        assertThat(inspected).isInstanceOf(FSReadError.class).hasCause(error);
        assertThat(((FSReadError) inspected).file.toPath()).isEqualTo(one);
        assertThat(ShardQueue.inspected(error, Set.of(one, two))).isSameAs(error);
        assertThat(ShardQueue.inspected(error, null)).isSameAs(error);
        AssertionError other = new AssertionError("damaged sstable");
        assertThat(ShardQueue.inspected(other, Set.of(one))).isSameAs(other);
    }

    /**
     * A batch of refresh entries is cut to the bound that its take kept, with the rows read: the entries left out go
     * back to their lanes, still queued for the barriers, and are applied by the next batches.
     */
    @Test
    public void testBatchIsCutToItsBoundAfterTheReads() throws Exception
    {
        open();
        long bound = queue.parseBound(QueueEntry.of(QueueFixture.update(0, largeDocument(), 10), COLUMN));
        fixture.close();
        // one thread, whose share of the space of parsing takes two of the rows
        long maxBound = bound * 5 / 2;
        fixture = new QueueFixture(folder.getRoot().toPath().resolve("small"), 1, maxBound, NO_TARGET, 1);
        shard = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        queue = shard.queue;
        for (int i = 0, key = 0; i < 8; i++)
        {
            key = shard.key(key + 1);
            QueueEntry row = QueueEntry.of(QueueFixture.update(key, largeDocument(), 10), COLUMN);
            assertThat(queue.parseBound(row)).isEqualTo(bound);
            fixture.rows.put(row, 0);
            fixture.table.enqueueRefresh(decorated(key), 0);
        }
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, IndexerPool.MAX_BATCH, maxBound);
        assertThat(batch).hasSize(8);
        ShardQueue.BaseReads reads = queue.readBase(batch, maxBound);
        assertThat(reads.bound).isLessThanOrEqualTo(maxBound);
        assertThat(reads.unread).hasSize(6);
        // the third row was read, then left out; no other is read
        assertThat(fixture.rows.reads()).isEqualTo(3);
        ShardQueue.Barrier barrier = queue.barrier();
        queue.release(part, batch, queue.apply(batch, reads), reads.unread);
        assertThat(shard.applied).hasSize(2);
        assertThat(barrier.isPassed()).isFalse();
        assertThat(queue.queuedEntries()).containsExactlyInAnyOrderElementsOf(reads.unread)
                                         .allMatch(entry -> entry.lane == Lane.REFRESH);
        // a request for a key left out stands for it, also for the one whose row was dropped
        for (QueueEntry entry : reads.unread)
            fixture.table.enqueueRefresh(entry.key(), 0);
        assertThat(queue.queuedEntries()).hasSize(6);

        // the pool applies as many at a time, under a permit of at most the share of its thread
        List<Integer> sizes = new CopyOnWriteArrayList<>();
        AtomicLong held = new AtomicLong();
        shard.hook = updates -> {
            sizes.add(updates.size());
            held.accumulateAndGet(fixture.parseSpace.capacity() - fixture.parseSpace.available(), Math::max);
        };
        fixture.pool.start();
        assertThat(barrier.await(1, TimeUnit.MINUTES)).isTrue();
        assertThat(shard.applied).hasSize(8);
        assertThat(sizes).allMatch(size -> size <= 2);
        assertThat(held.get()).isLessThanOrEqualTo(maxBound);
    }

    private static String largeDocument()
    {
        StringBuilder json = new StringBuilder("{\"a\": [");
        for (int i = 0; i < 20_000; i++)
            json.append(i == 0 ? "" : ",").append(i);
        return json.append("]}").toString();
    }

    /**
     * An error of the JVM in a read of the pool ends its thread, which another one replaces, and the batch is given
     * back: its entries are applied once the read succeeds.
     */
    @Test
    public void testErrorOfTheJvmGivesTheBatchBack() throws Exception
    {
        open();
        int key = shard.key(0);
        put(key, 10, true);
        AtomicBoolean thrown = new AtomicBoolean();
        fixture.rows.onRead = read -> {
            if (thrown.compareAndSet(false, true))
                throw new StackOverflowError();
        };
        fixture.table.enqueueRefresh(decorated(key), 0);
        fixture.pool.start();
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.rows.reads() == 2 && queue.pending() == 0);
        assertThat(fixture.pool.replacedThreads()).isEqualTo(1);
        assertThat(stored(key).version().timestamp()).isEqualTo(10);
        assertThat(fixture.refreshes.used()).isZero();
    }

    /**
     * The read of a refresh entry is done before the permit of its batch is taken, which counts the bound of the
     * document read: a row far larger than the empty description of the entry.
     */
    @Test
    public void testPermitCountsTheDocumentRead() throws Exception
    {
        open();
        int key = shard.key(0);
        PartitionUpdate update = QueueFixture.update(key, largeDocument(), 10);
        QueueEntry row = QueueEntry.of(update, COLUMN);
        fixture.rows.put(row, 0);
        long bound = queue.parseBound(row);
        assertThat(bound).isGreaterThan(100 * queue.parseBound(QueueEntry.refresh(decorated(key), 0)));
        AtomicLong held = new AtomicLong();
        shard.hook = updates -> held.set(fixture.parseSpace.capacity() - fixture.parseSpace.available());
        fixture.table.enqueueRefresh(decorated(key), 0);
        fixture.pool.start();
        await().atMost(1, TimeUnit.MINUTES).until(() -> shard.applied.size() == 1);
        assertThat(held.get()).isGreaterThanOrEqualTo(bound);
    }

    /**
     * A read that fails leaves a placeholder without a version, counted, and does not fail the shard. A write entry
     * that was queued before the placeholder and that reaches it afterwards leaves it and asks for the row again: the
     * base table has V at 50, the put of W at 100 fails, the read of its refresh entry fails, then a hint of X at 60
     * arrives. X is indexed, as the base table keeps it.
     */
    @Test
    public void testWriteAfterAFailedReadIsIndexedFromTheRow() throws Exception
    {
        open();
        int key = shard.key(0);
        put(key, 50, true);
        drain();

        put(key, 100, false);
        fixture.rows.fail(decorated(key), new RuntimeException("unreadable sstable"));
        drain();
        VersionMap.Entry placeholder = stored(key);
        assertThat(placeholder.isPlaceholder()).isTrue();
        assertThat(placeholder.version()).isNull();
        assertThat(queue.failedReads()).isEqualTo(1);
        assertThat(queue.hasFailed()).isFalse();

        fixture.rows.heal(decorated(key));
        put(key, 60, true);
        drain();
        VersionMap.Entry indexed = stored(key);
        assertThat(indexed.isPlaceholder()).isFalse();
        assertThat(indexed.version().timestamp()).isEqualTo(60);
        assertThat(fixture.rows.reads()).isEqualTo(2);
    }

    /**
     * A key has one refresh entry until its read starts: it stands for the later requests, with the lowest and the
     * highest epoch of their writes, a request without a write changing neither, and goes to the lane of a flushing
     * memtable whose epoch becomes its lowest. The requests it stands for take no room.
     */
    @Test
    public void testRequestsOfAKeyAreCoalesced() throws Exception
    {
        open();
        fixture.refreshShare.set(0);
        DecoratedKey key = decorated(shard.key(0));
        fixture.table.enqueueRefresh(key, 0);
        long used = fixture.refreshes.used();
        fixture.table.enqueueRefresh(key, 5);
        fixture.table.enqueueRefresh(key, 9);
        fixture.table.enqueueRefresh(key, 0);
        List<QueueEntry> queued = queue.queuedEntries();
        assertThat(queued).hasSize(1);
        assertThat(queued.get(0).epoch()).isEqualTo(5);
        assertThat(queued.get(0).highestEpoch()).isEqualTo(9);
        assertThat(queued.get(0).lane).isEqualTo(Lane.REFRESH);
        assertThat(fixture.refreshes.used()).isEqualTo(used);

        queue.flushing(3);
        fixture.table.enqueueRefresh(key, 3);
        queued = queue.queuedEntries();
        assertThat(queued).hasSize(1);
        assertThat(queued.get(0).epoch()).isEqualTo(3);
        assertThat(queued.get(0).highestEpoch()).isEqualTo(9);
        assertThat(queued.get(0).lane).isEqualTo(Lane.FLUSHING_REFRESH);
        queue.flushed(3);

        drain();
        assertThat(fixture.rows.reads()).isEqualTo(1);
        // the table has nothing of a key that the shard has no document of
        assertThat(shard.applied).isEmpty();
        assertThat(fixture.refreshes.used()).isZero();
        assertThat(queue.pending()).isZero();
    }

    /**
     * A request that arrives once the read of the entry of its key has started makes another entry, which reads the
     * row again: the read may not see its write.
     */
    @Test
    public void testRequestDuringTheReadMakesAnotherEntry() throws Exception
    {
        open();
        DecoratedKey key = decorated(shard.key(0));
        AtomicBoolean asked = new AtomicBoolean();
        fixture.rows.onRead = read -> {
            if (asked.compareAndSet(false, true))
                fixture.table.enqueueRefresh(key, 0);
        };
        fixture.table.enqueueRefresh(key, 0);
        drain();
        assertThat(fixture.rows.reads()).isEqualTo(2);
        assertThat(queue.pending()).isZero();
        assertThat(fixture.refreshes.used()).isZero();
    }

    /**
     * A read blocked on a stuck disk counts for the data directory of the sstables it reads, not for the one of the
     * shard: that one stalls, and gets the permit back, while the shards of the healthy directory go on. No read of
     * a key with sstables there starts while it is stalled: its entry stays queued, out of its lane, and the barriers
     * wait for it, without holding the other entries. It starts once the stall ends.
     */
    @Test
    public void testReadOfAStalledDirectoryIsNotStarted() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 2, 1L << 30, NO_TARGET, 2);
        QueueFixture.Shard first = fixture.addShard("data", ShardRole.SERVING, 10);
        QueueFixture.Shard second = fixture.addShard("data", ShardRole.SERVING, 10);
        fixture.open();
        Path stuck = folder.getRoot().toPath().resolve("stuck");
        DecoratedKey blocked = decorated(first.key(0));
        DecoratedKey waiting = decorated(second.key(0));
        int live = second.key(second.key(0) + 1);
        fixture.rows.directories(blocked, Set.of(stuck));
        fixture.rows.directories(waiting, Set.of(stuck));
        CountDownLatch disk = CountDownLatch.newCountDownLatch(1);
        gates.add(disk);
        fixture.rows.onRead = key -> {
            if (key.equals(blocked))
                disk.awaitUninterruptibly();
        };
        fixture.pool.start();

        fixture.table.enqueueRefresh(blocked, 0);
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.rows.reads() == 1);
        stall();
        assertThat(fixture.pool.isStalled(stuck)).isTrue();
        assertThat(fixture.pool.isStalled(first.dataDirectory)).isFalse();
        assertThat(fixture.parseSpace.available()).isEqualTo(fixture.parseSpace.capacity());

        fixture.table.enqueueRefresh(waiting, 0);
        await().atMost(1, TimeUnit.MINUTES).until(() -> second.queue.waitingReads() == 1);
        ShardQueue.Barrier barrier = second.queue.barrier();
        fixture.write(live, "{}");
        await().atMost(1, TimeUnit.MINUTES).until(() -> second.appliedKeys().contains(live));
        assertThat(fixture.rows.reads()).isEqualTo(1);
        assertThat(barrier.isPassed()).isFalse();
        assertThat(second.queue.pending()).isEqualTo(1);

        disk.decrement();
        assertThat(barrier.await(1, TimeUnit.MINUTES)).isTrue();
        assertThat(fixture.rows.reads()).isEqualTo(2);
        assertThat(fixture.pool.isStalled(stuck)).isFalse();
        assertThat(second.queue.waitingReads()).isZero();
        // the read that ended the stall is applied on its own
        await().atMost(1, TimeUnit.MINUTES).until(() -> first.queue.pending() == 0);
        assertThat(fixture.refreshes.used()).isZero();
    }

    /**
     * A read in the data directory of its own shard holds no permit: the space is whole while it waits, also once the
     * directory is stalled, and the read that succeeds ends the stall.
     */
    @Test
    public void testReadInTheDirectoryOfTheShardHoldsNoPermit() throws Exception
    {
        open();
        DecoratedKey key = decorated(shard.key(0));
        fixture.rows.directories(key, Set.of(shard.dataDirectory));
        CountDownLatch disk = CountDownLatch.newCountDownLatch(1);
        gates.add(disk);
        fixture.rows.onRead = read -> disk.awaitUninterruptibly();
        fixture.pool.start();
        fixture.table.enqueueRefresh(key, 0);
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.rows.reads() == 1);
        assertThat(fixture.parseSpace.available()).isEqualTo(fixture.parseSpace.capacity());
        stall();
        assertThat(fixture.pool.isStalled(shard.dataDirectory)).isTrue();
        assertThat(fixture.parseSpace.available()).isEqualTo(fixture.parseSpace.capacity());

        disk.decrement();
        await().atMost(1, TimeUnit.MINUTES).until(() -> queue.pending() == 0);
        assertThat(fixture.pool.isStalled(shard.dataDirectory)).isFalse();
    }

    /**
     * With several data directories, the reads of one never take the last indexer thread: a read stuck in a third
     * directory leaves the other thread to the live writes, and a second read there waits until the first one ends.
     */
    @Test
    public void testReadsOfADirectoryLeaveTheLastThread() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 2, 1L << 30, NO_TARGET, 2);
        QueueFixture.Shard first = fixture.addShard("data1", ShardRole.SERVING, 10);
        QueueFixture.Shard second = fixture.addShard("data2", ShardRole.SERVING, 10);
        fixture.open();
        Path stuck = folder.getRoot().toPath().resolve("stuck");
        DecoratedKey blocked = decorated(first.key(0));
        DecoratedKey waiting = decorated(second.key(0));
        fixture.rows.directories(blocked, Set.of(stuck));
        fixture.rows.directories(waiting, Set.of(stuck));
        CountDownLatch disk = CountDownLatch.newCountDownLatch(1);
        gates.add(disk);
        fixture.rows.onRead = key -> disk.awaitUninterruptibly();
        fixture.pool.start();

        fixture.table.enqueueRefresh(blocked, 0);
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.rows.reads() == 1);
        fixture.table.enqueueRefresh(waiting, 0);
        await().atMost(1, TimeUnit.MINUTES).until(() -> second.queue.waitingReads() == 1);
        int live = second.key(second.key(0) + 1);
        fixture.write(live, "{}");
        await().atMost(1, TimeUnit.MINUTES).until(() -> second.appliedKeys().contains(live));
        assertThat(fixture.rows.reads()).isEqualTo(1);

        disk.decrement();
        await().atMost(1, TimeUnit.MINUTES).until(() -> second.queue.pending() == 0 && first.queue.pending() == 0);
        assertThat(fixture.rows.reads()).isEqualTo(2);
    }

    /** A read refused for a thread that applies a batch in its directory starts once that thread leaves. */
    @Test
    public void testReadOfADirectoryWhereABatchIsApplied() throws Exception
    {
        openTwoDirectories();
        QueueFixture.Shard first = fixture.shards.get(0);
        QueueFixture.Shard second = fixture.shards.get(1);
        DecoratedKey waiting = decorated(second.key(0));
        fixture.rows.directories(waiting, Set.of(first.dataDirectory));
        CountDownLatch applying = CountDownLatch.newCountDownLatch(1);
        CountDownLatch apply = CountDownLatch.newCountDownLatch(1);
        gates.add(apply);
        first.hook = updates -> {
            applying.decrement();
            apply.awaitUninterruptibly();
        };
        fixture.pool.start();

        fixture.write(first.key(0), "{}");
        assertThat(applying.await(1, TimeUnit.MINUTES)).isTrue();
        fixture.table.enqueueRefresh(waiting, 0);
        await().atMost(1, TimeUnit.MINUTES).until(() -> second.queue.waitingReads() == 1);
        ShardQueue.Barrier barrier = second.queue.barrier();
        apply.decrement();
        assertThat(barrier.await(1, TimeUnit.MINUTES)).isTrue();
        assertThat(fixture.rows.reads()).isEqualTo(1);
    }

    /** The reads start although batches follow each other in their directory, and few are tried in vain. */
    @Test
    public void testReadsOfADirectoryWithoutAPause() throws Exception
    {
        readsOfADirectoryWithoutAPause(false);
    }

    /** As above, while the thread that reads has batches to apply all the time too. */
    @Test
    public void testReadsOfTwoDirectoriesWithoutAPause() throws Exception
    {
        readsOfADirectoryWithoutAPause(true);
    }

    private void readsOfADirectoryWithoutAPause(boolean both) throws Exception
    {
        openTwoDirectories();
        QueueFixture.Shard first = fixture.shards.get(0);
        QueueFixture.Shard second = fixture.shards.get(1);
        int count = 20 * IndexerPool.MAX_BATCH;
        // each batch queues the next one, and goes on until every read left has been refused
        AtomicBoolean ends = new AtomicBoolean();
        AtomicLong batches = new AtomicLong();
        fixture.rows.onRead = key -> batches.set(first.applied.size());
        for (QueueFixture.Shard busy : both ? List.of(first, second) : List.of(first))
        {
            int live = busy.key(0);
            busy.hook = updates -> {
                if (!ends.get())
                    fixture.write(live, "{}");
                while (busy == first && second.queue.waitingReads() < count - fixture.rows.reads())
                    Thread.yield();
            };
            fixture.write(live, "{}");
        }
        for (int i = 0, key = second.key(1); i < count; i++, key = second.key(key + 1))
        {
            fixture.rows.directories(decorated(key), Set.of(first.dataDirectory));
            fixture.table.enqueueRefresh(decorated(key), 0);
        }
        fixture.pool.start();
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.rows.reads() == count);
        ends.set(true);
        // nor do the batches wait for all the reads
        assertThat(batches.get()).isGreaterThan(count / IndexerPool.MAX_BATCH / 4);
        assertThat(fixture.rows.lookups()).isLessThanOrEqualTo(4 * count);
        await().atMost(1, TimeUnit.MINUTES).until(() -> first.queue.pending() == 0 && second.queue.pending() == 0);
    }

    /**
     * The batches of a directory do not wait for more than a tick for a refused read, when the thread that could start
     * it is stuck in another directory.
     */
    @Test
    public void testPlaceKeptForAReadUntilATick() throws Exception
    {
        openTwoDirectories();
        QueueFixture.Shard first = fixture.shards.get(0);
        QueueFixture.Shard second = fixture.shards.get(1);
        DecoratedKey waiting = decorated(second.key(0));
        fixture.rows.directories(waiting, Set.of(first.dataDirectory));
        CountDownLatch applying = CountDownLatch.newCountDownLatch(2);
        CountDownLatch apply = CountDownLatch.newCountDownLatch(1);
        CountDownLatch stuck = CountDownLatch.newCountDownLatch(1);
        gates.add(apply);
        gates.add(stuck);
        first.hook = updates -> {
            applying.decrement();
            apply.awaitUninterruptibly();
        };
        second.hook = updates -> {
            applying.decrement();
            stuck.awaitUninterruptibly();
        };
        fixture.pool.start();
        fixture.write(first.key(0), "{}");
        await().atMost(1, TimeUnit.MINUTES).until(() -> applying.count() == 1);
        fixture.table.enqueueRefresh(waiting, 0);
        await().atMost(1, TimeUnit.MINUTES).until(() -> second.queue.waitingReads() == 1);
        fixture.write(second.key(second.key(0) + 1), "{}");
        assertThat(applying.await(1, TimeUnit.MINUTES)).isTrue();
        fixture.write(first.key(0), "{}");
        apply.decrement();
        await().atMost(1, TimeUnit.MINUTES).until(() -> {
            fixture.pool.tick(now.addAndGet(TICK_NANOS));
            return first.queue.pending() == 0;
        });
        assertThat(fixture.rows.reads()).isZero();
        stuck.decrement();
        await().atMost(1, TimeUnit.MINUTES).until(() -> second.queue.pending() == 0);
        assertThat(fixture.rows.reads()).isEqualTo(1);
    }

    /** A read refused for a thread in its directory, which then stalls and fails, starts from the next tick. */
    @Test
    public void testReadRefusedBeforeAStall() throws Exception
    {
        openTwoDirectories();
        QueueFixture.Shard second = fixture.shards.get(1);
        Path dead = folder.getRoot().toPath().resolve("dead");
        Path other = folder.getRoot().toPath().resolve("other");
        DecoratedKey waiting = decorated(second.key(0));
        fixture.rows.directories(waiting, Set.of(dead));
        assertThat(fixture.pool.startRead(Set.of(dead), other)).isTrue();
        fixture.pool.start();
        fixture.table.enqueueRefresh(waiting, 0);
        await().atMost(1, TimeUnit.MINUTES).until(() -> second.queue.waitingReads() == 1);
        stall();
        assertThat(fixture.pool.isStalled(dead)).isTrue();

        fixture.pool.endRead(Set.of(dead), other, false);
        applyOne(second);
        assertThat(fixture.rows.reads()).isZero();
        fixture.pool.tick(now.addAndGet(TICK_NANOS));
        await().atMost(1, TimeUnit.MINUTES).until(() -> second.queue.pending() == 0);
        assertThat(fixture.rows.reads()).isEqualTo(1);
        assertThat(fixture.pool.isStalled(dead)).isFalse();
    }

    /**
     * A read refused after a probe that failed, and refused again at the next tick for another thread that is still
     * there, is tried once each time, and starts at the tick after that thread has failed too.
     */
    @Test
    public void testReadRefusedAfterAFailedProbeAndForAThread() throws Exception
    {
        openTwoDirectories(3);
        QueueFixture.Shard second = fixture.shards.get(1);
        Path dead = folder.getRoot().toPath().resolve("dead");
        Path other = folder.getRoot().toPath().resolve("other");
        DecoratedKey waiting = decorated(second.key(0));
        fixture.rows.directories(waiting, Set.of(dead));
        assertThat(fixture.pool.startRead(Set.of(dead), other)).isTrue();
        assertThat(fixture.pool.startRead(Set.of(dead), other)).isTrue();
        stall();
        fixture.pool.endRead(Set.of(dead), other, false);
        fixture.pool.start();
        fixture.table.enqueueRefresh(waiting, 0);
        await().atMost(1, TimeUnit.MINUTES).until(() -> second.queue.waitingReads() == 1);
        applyOne(second);
        assertThat(fixture.rows.lookups()).isEqualTo(1);

        fixture.pool.tick(now.addAndGet(TICK_NANOS));
        await().atMost(1, TimeUnit.MINUTES)
               .until(() -> fixture.rows.lookups() == 2 && second.queue.waitingReads() == 1);
        applyOne(second);
        assertThat(fixture.rows.lookups()).isEqualTo(2);
        fixture.pool.endRead(Set.of(dead), other, false);
        fixture.pool.tick(now.addAndGet(TICK_NANOS));
        await().atMost(1, TimeUnit.MINUTES).until(() -> second.queue.pending() == 0);
        assertThat(fixture.rows.reads()).isEqualTo(1);
    }

    /**
     * After a probe of the directory of a shard that failed, the thread that has a read of the shard refused there does
     * not resume it as it leaves, or it would try it again without a pause: the next tick does.
     */
    @Test
    public void testReadRefusedInTheDirectoryOfTheShardAfterAFailedProbe() throws Exception
    {
        openTwoDirectories();
        QueueFixture.Shard first = fixture.shards.get(0);
        Path other = folder.getRoot().toPath().resolve("other");
        DecoratedKey waiting = decorated(first.key(0));
        fixture.rows.directories(waiting, Set.of(first.dataDirectory));
        assertThat(fixture.pool.startRead(Set.of(first.dataDirectory), other)).isTrue();
        stall();
        fixture.pool.endRead(Set.of(first.dataDirectory), other, false);
        assertThat(fixture.pool.isStalled(first.dataDirectory)).isTrue();
        long resumes = fixture.pool.readResumes();
        fixture.pool.start();
        fixture.table.enqueueRefresh(waiting, 0);
        await().atMost(1, TimeUnit.MINUTES)
               .until(() -> fixture.rows.lookups() > 0 && fixture.pool.busyThreads() == 0);
        assertThat(fixture.pool.readResumes()).isEqualTo(resumes);
        assertThat(fixture.rows.lookups()).isEqualTo(1);

        fixture.pool.tick(now.addAndGet(TICK_NANOS));
        await().atMost(1, TimeUnit.MINUTES).until(() -> first.queue.pending() == 0);
        assertThat(fixture.rows.reads()).isEqualTo(1);
        assertThat(fixture.pool.isStalled(first.dataDirectory)).isFalse();
    }

    /** Applies writes of the shard one after the other: a thread has looked at its queue in between. */
    private void applyOne(QueueFixture.Shard shard)
    {
        int applied = shard.applied.size();
        for (int i = 1; i <= 2; i++)
        {
            int count = applied + i;
            fixture.write(shard.key(shard.key(0) + 1), "{}");
            await().atMost(1, TimeUnit.MINUTES).until(() -> shard.applied.size() == count);
        }
    }

    /**
     * Reads refused for a thread that is stuck in one directory do not hold for ever one that waits for another
     * directory, although they are tried first and more than a batch.
     */
    @Test
    public void testReadsRefusedForDifferentDirectories() throws Exception
    {
        openTwoDirectories();
        QueueFixture.Shard second = fixture.shards.get(1);
        ShardQueue queue = second.queue;
        Path busy = folder.getRoot().toPath().resolve("busy");
        Path left = folder.getRoot().toPath().resolve("left");
        Path other = folder.getRoot().toPath().resolve("other");
        assertThat(fixture.pool.startRead(Set.of(busy), other)).isTrue();
        assertThat(fixture.pool.startRead(Set.of(left), other)).isTrue();
        int count = 2 * IndexerPool.MAX_BATCH;
        int key = second.key(0);
        for (int i = 0; i <= count; i++, key = second.key(key + 1))
        {
            fixture.rows.directories(decorated(key), Set.of(i < count ? busy : left));
            fixture.table.enqueueRefresh(decorated(key), 0);
        }
        fixture.pool.start();
        await().atMost(1, TimeUnit.MINUTES).until(() -> queue.waitingReads() == count + 1);
        fixture.pool.endRead(Set.of(left), other, true);
        // the thread in the other one is stuck
        stall();
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.rows.reads() == 1);
        await().atMost(1, TimeUnit.MINUTES).until(() -> queue.waitingReads() == count);
        fixture.pool.endRead(Set.of(busy), other, true);
        await().atMost(1, TimeUnit.MINUTES).until(() -> queue.pending() == 0);
        assertThat(fixture.rows.reads()).isEqualTo(count + 1);
    }

    /**
     * While the thread that could start the refused reads reads another directory, the batches have the place kept for
     * them: without a tick, they go on for as long as that read takes.
     */
    @Test
    public void testPlaceKeptIsFreedByAReadElsewhere() throws Exception
    {
        openTwoDirectories();
        QueueFixture.Shard first = fixture.shards.get(0);
        QueueFixture.Shard second = fixture.shards.get(1);
        DecoratedKey refused = decorated(second.key(0));
        DecoratedKey before = decorated(second.key(second.key(0) + 1));
        DecoratedKey slow = decorated(second.key(second.key(second.key(0) + 1) + 1));
        Path disk = folder.getRoot().toPath().resolve("disk");
        fixture.rows.directories(refused, Set.of(first.dataDirectory));
        fixture.rows.directories(before, Set.of(disk));
        fixture.rows.directories(slow, Set.of(disk));
        CountDownLatch applying = CountDownLatch.newCountDownLatch(1);
        CountDownLatch apply = CountDownLatch.newCountDownLatch(1);
        CountDownLatch readBefore = CountDownLatch.newCountDownLatch(1);
        CountDownLatch readSlow = CountDownLatch.newCountDownLatch(1);
        gates.add(apply);
        gates.add(readBefore);
        gates.add(readSlow);
        AtomicBoolean ends = new AtomicBoolean();
        int live = first.key(0);
        // each batch queues the next one
        first.hook = updates -> {
            if (!ends.get())
                fixture.write(live, "{}");
            applying.decrement();
            apply.awaitUninterruptibly();
        };
        fixture.rows.onRead = key -> {
            if (key.equals(before))
                readBefore.awaitUninterruptibly();
            else if (key.equals(slow))
                readSlow.awaitUninterruptibly();
        };
        fixture.pool.start();
        fixture.write(live, "{}");
        assertThat(applying.await(1, TimeUnit.MINUTES)).isTrue();
        fixture.table.enqueueRefresh(refused, 0);
        await().atMost(1, TimeUnit.MINUTES).until(() -> second.queue.waitingReads() == 1);
        fixture.table.enqueueRefresh(before, 0);
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.rows.reads() == 1);
        // the batch ends during a read of the other thread, which has another one to do after it
        fixture.table.enqueueRefresh(slow, 0);
        apply.decrement();
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.pool.busyThreads() == 1);
        int batches = first.applied.size();
        readBefore.decrement();
        await().atMost(1, TimeUnit.MINUTES).until(() -> first.applied.size() >= batches + 100);
        assertThat(second.queue.pending()).isPositive();
        ends.set(true);
        readSlow.decrement();
        await().atMost(1, TimeUnit.MINUTES).until(() -> first.queue.pending() == 0 && second.queue.pending() == 0);
        assertThat(fixture.rows.reads()).isEqualTo(3);
    }

    /** A shard has no refused reads any more once a gap or a truncate has dropped them, waiting or taken. */
    @Test
    public void testRefusedReadsThatAreDropped() throws Exception
    {
        openTwoDirectories();
        QueueFixture.Shard first = fixture.shards.get(0);
        ShardQueue queue = fixture.shards.get(1).queue;
        DecoratedKey key = decorated(fixture.shards.get(1).key(0));
        fixture.rows.directories(key, Set.of(first.dataDirectory));
        Path other = folder.getRoot().toPath().resolve("other");
        assertThat(fixture.pool.startRead(Set.of(first.dataDirectory), other)).isTrue();

        fixture.table.enqueueRefresh(key, 3);
        refuse(queue, () -> {});
        assertThat(queue.hasRefusedReads()).isTrue();
        queue.flushing(3);
        assertThat(queue.waitingReads()).isZero();
        assertThat(queue.hasRefusedReads()).isFalse();

        fixture.table.enqueueRefresh(key, 4);
        refuse(queue, () -> queue.gap(4));
        assertThat(queue.waitingReads()).isZero();
        assertThat(queue.hasRefusedReads()).isFalse();

        fixture.table.enqueueRefresh(key, 0);
        refuse(queue, () -> {});
        assertThat(queue.hasRefusedReads()).isTrue();
        queue.truncating();
        assertThat(queue.hasRefusedReads()).isFalse();
        queue.truncate(1, 0);

        fixture.table.enqueueRefresh(key, 0);
        refuse(queue, queue::truncating);
        assertThat(queue.hasRefusedReads()).isFalse();
        queue.truncate(1, 1);
        assertThat(queue.hasRefusedReads()).isFalse();
        fixture.pool.endRead(Set.of(first.dataDirectory), other, true);
    }

    /** Takes a batch whose only read is refused, and releases it after the action. */
    private static void refuse(ShardQueue queue, Runnable beforeRelease) throws Exception
    {
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 10, Long.MAX_VALUE);
        ShardQueue.BaseReads reads = queue.readBase(batch, Long.MAX_VALUE);
        assertThat(reads.notStarted).hasSize(1);
        beforeRelease.run();
        queue.release(part, batch, reads.notStarted, reads.unread);
    }

    /** The place kept goes to the reads refused, before the batch of another shard. */
    @Test
    public void testPlaceKeptIsForTheShardWithRefusedReads() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 2, 1L << 30, NO_TARGET, 4);
        QueueFixture.Shard busy = fixture.addShard("data1", ShardRole.SERVING, 10);
        QueueFixture.Shard other = fixture.addShard("data2", ShardRole.SERVING, 10);
        QueueFixture.Shard reading = fixture.addShard("data2", ShardRole.SERVING, 10);
        QueueFixture.Shard last = fixture.addShard("data3", ShardRole.SERVING, 10);
        fixture.open();
        CountDownLatch applying = CountDownLatch.newCountDownLatch(1);
        CountDownLatch apply = CountDownLatch.newCountDownLatch(1);
        CountDownLatch lastApplying = CountDownLatch.newCountDownLatch(1);
        CountDownLatch lastApply = CountDownLatch.newCountDownLatch(1);
        gates.add(apply);
        gates.add(lastApply);
        busy.hook = updates -> {
            applying.decrement();
            apply.awaitUninterruptibly();
        };
        last.hook = updates -> {
            lastApplying.decrement();
            lastApply.awaitUninterruptibly();
        };
        DecoratedKey waiting = decorated(reading.key(0));
        fixture.rows.directories(waiting, Set.of(busy.dataDirectory));
        AtomicLong appliedBefore = new AtomicLong(-1);
        fixture.rows.onRead = key -> appliedBefore.set(other.applied.size());
        fixture.pool.start();
        fixture.write(busy.key(0), "{}");
        assertThat(applying.await(1, TimeUnit.MINUTES)).isTrue();
        fixture.table.enqueueRefresh(waiting, 0);
        await().atMost(1, TimeUnit.MINUTES)
               .until(() -> reading.queue.waitingReads() == 1 && fixture.pool.busyThreads() == 1);
        // the other thread is held in the last shard, so the search starts again at the first one
        fixture.write(last.key(0), "{}");
        assertThat(lastApplying.await(1, TimeUnit.MINUTES)).isTrue();
        fixture.write(other.key(0), "{}");
        apply.decrement();
        await().atMost(1, TimeUnit.MINUTES)
               .until(() -> reading.queue.pending() == 0 && other.queue.pending() == 0);
        assertThat(appliedBefore.get()).isZero();
        lastApply.decrement();
    }

    /** A place kept for a read that was dropped since does not hold the batches when no thread is busy. */
    @Test
    public void testPlaceKeptForADroppedRead() throws Exception
    {
        openTwoDirectories();
        QueueFixture.Shard first = fixture.shards.get(0);
        QueueFixture.Shard second = fixture.shards.get(1);
        CountDownLatch applying = CountDownLatch.newCountDownLatch(1);
        CountDownLatch apply = CountDownLatch.newCountDownLatch(1);
        gates.add(apply);
        first.hook = updates -> {
            applying.decrement();
            apply.awaitUninterruptibly();
        };
        DecoratedKey waiting = decorated(second.key(0));
        fixture.rows.directories(waiting, Set.of(first.dataDirectory));
        fixture.pool.start();
        fixture.write(first.key(0), "{}");
        assertThat(applying.await(1, TimeUnit.MINUTES)).isTrue();
        fixture.table.enqueueRefresh(waiting, 3);
        await().atMost(1, TimeUnit.MINUTES)
               .until(() -> second.queue.waitingReads() == 1 && fixture.pool.busyThreads() == 1);
        // the gap of the epoch drops the entry
        second.queue.flushing(3);
        assertThat(second.queue.waitingReads()).isZero();
        fixture.write(first.key(0), "{}");
        apply.decrement();
        // no tick comes here
        await().atMost(10, TimeUnit.SECONDS).until(() -> first.queue.pending() == 0);
        assertThat(fixture.rows.reads()).isZero();
    }

    /**
     * When no thread is busy, a shard with refused reads goes before the others of the directory that keeps a place,
     * its own.
     */
    @Test
    public void testPlaceKeptInTheDirectoryOfTheShardWithRefusedReads() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 2, 1L << 30, NO_TARGET, 3);
        QueueFixture.Shard other = fixture.addShard("data1", ShardRole.SERVING, 10);
        QueueFixture.Shard reading = fixture.addShard("data1", ShardRole.SERVING, 10);
        QueueFixture.Shard dropping = fixture.addShard("data2", ShardRole.SERVING, 10);
        fixture.open();
        Path held = folder.getRoot().toPath().resolve("held");
        Path elsewhere = folder.getRoot().toPath().resolve("elsewhere");
        DecoratedKey waiting = decorated(reading.key(0));
        DecoratedKey dropped = decorated(dropping.key(0));
        int live = reading.key(reading.key(0) + 1);
        fixture.rows.directories(waiting, Set.of(held));
        fixture.rows.directories(dropped, Set.of(reading.dataDirectory));
        CountDownLatch applying = CountDownLatch.newCountDownLatch(1);
        CountDownLatch apply = CountDownLatch.newCountDownLatch(1);
        gates.add(apply);
        List<Integer> otherApplied = Collections.synchronizedList(new ArrayList<>());
        reading.hook = updates -> {
            otherApplied.add(other.applied.size());
            applying.decrement();
            apply.awaitUninterruptibly();
        };
        assertThat(fixture.pool.startRead(Set.of(held), elsewhere)).isTrue();
        fixture.pool.start();
        fixture.table.enqueueRefresh(waiting, 0);
        await().atMost(1, TimeUnit.MINUTES)
               .until(() -> reading.queue.waitingReads() == 1 && fixture.pool.busyThreads() == 0);
        fixture.write(live, "{}");
        assertThat(applying.await(1, TimeUnit.MINUTES)).isTrue();
        // refused for that batch, so its directory keeps a place, which nobody needs once the read is dropped
        fixture.table.enqueueRefresh(dropped, 3);
        await().atMost(1, TimeUnit.MINUTES)
               .until(() -> dropping.queue.waitingReads() == 1 && fixture.pool.busyThreads() == 1);
        dropping.queue.flushing(3);
        fixture.write(other.key(0), "{}");
        fixture.write(live, "{}");
        apply.decrement();
        await().atMost(1, TimeUnit.MINUTES).until(() -> other.applied.size() == 1 && reading.applied.size() == 2);
        assertThat(otherApplied).containsExactly(0, 0);
        fixture.pool.endRead(Set.of(held), elsewhere, true);
        await().atMost(1, TimeUnit.MINUTES).until(() -> reading.queue.pending() == 0);
    }

    /**
     * Two shards whose base rows are each in the directory of the other one do not wait for each other for ever. A
     * stress test: whether the threads meet depends on their timing. {@link #testReadOfADirectoryWhereABatchIsApplied}
     * always has a read refused for a batch.
     */
    @Test
    public void testReadsInTheDirectoriesOfEachOther() throws Exception
    {
        openTwoDirectories();
        int count = 0;
        for (QueueFixture.Shard one : fixture.shards)
        {
            QueueFixture.Shard other = fixture.shards.get(one == fixture.shards.get(0) ? 1 : 0);
            for (int k = 0; k < 2000; k++)
            {
                if (!one.queue.slice().contains(QueueFixture.token(k)))
                    continue;
                fixture.rows.directories(decorated(k), Set.of(other.dataDirectory));
                fixture.table.enqueueRefresh(decorated(k), 0);
                count++;
            }
        }
        fixture.pool.start();
        await().atMost(1, TimeUnit.MINUTES)
               .until(() -> fixture.shards.stream().allMatch(one -> one.queue.pending() == 0));
        assertThat(fixture.rows.reads()).isEqualTo(count);
        assertThat(fixture.rows.lookups()).isLessThanOrEqualTo(5 * count);
    }

    /** With two indexer threads, so that one in a directory is all that it may have. */
    private void openTwoDirectories() throws Exception
    {
        openTwoDirectories(2);
    }

    private void openTwoDirectories(int threads) throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), threads, 1L << 30, NO_TARGET, 2);
        fixture.addShard("data1", ShardRole.SERVING, 10);
        fixture.addShard("data2", ShardRole.SERVING, 10);
        fixture.open();
    }

    /**
     * A stalled directory takes one read at a time, a probe; a read that fails there does not end the stall, and the
     * directory is not forgotten for it, although it has no shard: the next read is the next probe, from the next tick
     * of the detector, and only a read that succeeds ends the stall.
     */
    @Test
    public void testOnlyAReadThatSucceedsEndsAStall() throws Exception
    {
        fixture = new QueueFixture(folder.getRoot().toPath(), 2, 1L << 30, NO_TARGET, 2);
        QueueFixture.Shard first = fixture.addShard("data1", ShardRole.SERVING, 10);
        QueueFixture.Shard second = fixture.addShard("data2", ShardRole.SERVING, 10);
        fixture.open();
        Path dead = folder.getRoot().toPath().resolve("dead");
        DecoratedKey failing = decorated(first.key(0));
        DecoratedKey probe = decorated(second.key(0));
        DecoratedKey last = decorated(first.key(first.key(0) + 1));
        for (DecoratedKey key : List.of(failing, probe, last))
            fixture.rows.directories(key, Set.of(dead));
        CountDownLatch failingDisk = CountDownLatch.newCountDownLatch(1);
        CountDownLatch probeDisk = CountDownLatch.newCountDownLatch(1);
        gates.add(failingDisk);
        gates.add(probeDisk);
        fixture.rows.onRead = key -> {
            if (key.equals(failing))
            {
                failingDisk.awaitUninterruptibly();
                throw new RuntimeException("an I/O error after a long hang");
            }
            if (key.equals(probe))
                probeDisk.awaitUninterruptibly();
        };
        fixture.pool.start();

        fixture.table.enqueueRefresh(failing, 0);
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.rows.reads() == 1);
        stall();
        assertThat(fixture.pool.isStalled(dead)).isTrue();
        fixture.table.enqueueRefresh(probe, 0);
        await().atMost(1, TimeUnit.MINUTES).until(() -> second.queue.waitingReads() == 1);

        failingDisk.decrement();
        await().atMost(1, TimeUnit.MINUTES).until(() -> first.queue.failedReads() == 1);
        // the next probe waits for the next tick
        assertThat(fixture.rows.reads()).isEqualTo(1);
        assertThat(second.queue.waitingReads()).isEqualTo(1);
        assertThat(fixture.pool.isStalled(dead)).isTrue();
        fixture.pool.tick(now.addAndGet(TICK_NANOS));
        await().atMost(1, TimeUnit.MINUTES).until(() -> fixture.rows.reads() == 2);
        assertThat(fixture.pool.isStalled(dead)).isTrue();
        fixture.table.enqueueRefresh(last, 0);
        await().atMost(1, TimeUnit.MINUTES).until(() -> first.queue.waitingReads() == 1);
        assertThat(fixture.rows.reads()).isEqualTo(2);
        assertThat(fixture.pool.isStalled(dead)).isTrue();

        probeDisk.decrement();
        await().atMost(1, TimeUnit.MINUTES).until(() -> first.queue.pending() == 0 && second.queue.pending() == 0);
        assertThat(fixture.rows.reads()).isEqualTo(3);
        assertThat(fixture.pool.isStalled(dead)).isFalse();
        assertThat(fixture.refreshes.used()).isZero();
    }

    /**
     * An entry not started, out of its lane, is dropped and uncharged when the queue closes; a request of a flushing
     * memtable coalesced into it leaves a gap for that epoch, which raises its lowest epoch; a request coalesced into
     * an entry taken and then given back moves it to the lane of a flushing memtable when it goes back.
     */
    @Test
    public void testEntriesThatWaitForTheirRead() throws Exception
    {
        open();
        Path stuck = folder.getRoot().toPath().resolve("stuck");
        Path other = folder.getRoot().toPath().resolve("other");
        DecoratedKey parked = decorated(shard.key(0));
        DecoratedKey taken = decorated(shard.key(shard.key(0) + 1));
        fixture.rows.directories(parked, Set.of(stuck));
        // this thread reads in the stuck directory until it stalls
        assertThat(fixture.pool.startRead(Set.of(stuck), other)).isTrue();
        stall();
        assertThat(fixture.pool.isStalled(stuck)).isTrue();
        fixture.table.enqueueRefresh(parked, 0);
        drain();
        assertThat(queue.waitingReads()).isEqualTo(1);
        // no work for the shard while it waits
        assertThat(queue.drainNanos(1_000)).isZero();
        fixture.table.enqueueRefresh(parked, 4);
        queue.flushing(3);
        fixture.table.enqueueRefresh(parked, 3);
        assertThat(queue.hasGap(3)).isTrue();
        assertThat(queue.waitingReads()).isEqualTo(1);
        fixture.pool.endRead(Set.of(stuck), other, true);
        assertThat(fixture.pool.isStalled(stuck)).isFalse();
        assertThat(queue.claim(1, NO_TARGET)).isZero();
        assertThat(queue.drainNanos(1_000)).isEqualTo(1_000);
        assertThat(queue.queuedEntries()).extracting(QueueEntry::epoch).containsExactly(4L);
        assertThat(queue.queuedEntries()).extracting(entry -> entry.lane).containsExactly(Lane.REFRESH);
        queue.release(0, List.of());
        queue.flushed(3);
        queue.endEpoch(3);
        queue.flushing(4);
        assertThat(queue.queuedEntries()).extracting(entry -> entry.lane).containsExactly(Lane.FLUSHING_REFRESH);

        fixture.table.enqueueRefresh(taken, 0);
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        assertThat(batch).extracting(entry -> entry.lane).containsOnly(Lane.FLUSHING_REFRESH, Lane.REFRESH);
        fixture.table.enqueueRefresh(taken, 4);
        queue.giveBack(part, batch);
        assertThat(queue.queuedEntries()).extracting(entry -> entry.lane)
                                         .containsExactly(Lane.FLUSHING_REFRESH, Lane.FLUSHING_REFRESH);

        // parked again once the flush is over, then the queue closes
        queue.flushed(4);
        assertThat(fixture.pool.startRead(Set.of(stuck), other)).isTrue();
        stall();
        drain();
        assertThat(queue.waitingReads()).isEqualTo(1);
        assertThat(queue.hasGap(4)).isFalse();
        assertThat(fixture.refreshes.used()).isPositive();
        fixture.table.close();
        assertThat(queue.waitingReads()).isZero();
        assertThat(queue.drainNanos(1_000)).isZero();
        assertThat(fixture.refreshes.used()).isZero();
        fixture.pool.endRead(Set.of(stuck), other, false);
    }

    /**
     * A flush does not wait for the entries that wait for a stalled directory: the shard gets a gap for the flushing
     * epoch that one of them carries, when the flush starts or when the entry parks. The gap drops an entry whose
     * writes are all of that epoch, raises the lowest epoch of one whose lowest only is, and leaves the others; the
     * barriers of range operations still wait for those that stay.
     */
    @Test
    public void testFlushDoesNotWaitForTheEntriesOfAStalledDirectory() throws Exception
    {
        open();
        Path stuck = folder.getRoot().toPath().resolve("stuck");
        Path other = folder.getRoot().toPath().resolve("other");
        DecoratedKey only = decorated(shard.key(0));
        DecoratedKey lowest = decorated(shard.key(shard.key(0) + 1));
        DecoratedKey around = decorated(shard.key(shard.key(shard.key(0) + 1) + 1));
        for (DecoratedKey key : List.of(only, lowest, around))
            fixture.rows.directories(key, Set.of(stuck));
        assertThat(fixture.pool.startRead(Set.of(stuck), other)).isTrue();
        stall();
        fixture.table.enqueueRefresh(only, 5);
        fixture.table.enqueueRefresh(lowest, 5);
        fixture.table.enqueueRefresh(lowest, 7);
        fixture.table.enqueueRefresh(around, 3);
        fixture.table.enqueueRefresh(around, 9);
        drain();
        await().atMost(1, TimeUnit.MINUTES).until(() -> queue.waitingReads() == 3);
        assertThat(queue.drained(9).isPassed()).isTrue();
        assertThat(queue.hasGap(5)).isFalse();
        ShardQueue.Barrier range = queue.barrier();
        assertThat(range.isPassed()).isFalse();
        long dropped = fixture.table.droppedEntries();

        queue.flushing(5);
        assertThat(queue.hasGap(5)).isTrue();
        assertThat(fixture.table.droppedEntries()).isEqualTo(dropped + 1);
        assertThat(queue.waitingReads()).isEqualTo(2);
        assertThat(queue.drained(9).isPassed()).isTrue();
        assertThat(range.isPassed()).isFalse();
        queue.flushed(5);

        // an entry that parks while its epoch is flushing
        queue.flushing(8);
        DecoratedKey late = decorated(shard.key(shard.key(shard.key(shard.key(0) + 1) + 1) + 1));
        fixture.rows.directories(late, Set.of(stuck));
        fixture.table.enqueueRefresh(late, 8);
        drain();
        await().atMost(1, TimeUnit.MINUTES).until(() -> queue.hasGap(8));
        assertThat(queue.drained(8).isPassed()).isTrue();
        assertThat(fixture.table.droppedEntries()).isEqualTo(dropped + 2);
        assertThat(queue.waitingReads()).isEqualTo(2);
        queue.flushed(8);

        // the stall ends: the entries left are read and applied
        fixture.pool.endRead(Set.of(stuck), other, true);
        assertThat(fixture.pool.isStalled(stuck)).isFalse();
        drain();
        assertThat(range.await(1, TimeUnit.MINUTES)).isTrue();
        await().atMost(1, TimeUnit.MINUTES).until(() -> queue.pending() == 0);
        assertThat(fixture.rows.reads()).isEqualTo(2);
        assertThat(fixture.refreshes.used()).isZero();
        assertThat(queue.hasFailed()).isFalse();
    }

    /**
     * An entry that waited for a stalled directory is counted in its epoch again once it goes back to its lane: a
     * flush of that epoch waits for it, and it leaves the queue counted, without failing the shard.
     */
    @Test
    public void testEntryBackFromAStallIsCountedAgain() throws Exception
    {
        open();
        Path stuck = folder.getRoot().toPath().resolve("stuck");
        Path other = folder.getRoot().toPath().resolve("other");
        DecoratedKey key = decorated(shard.key(0));
        fixture.rows.directories(key, Set.of(stuck));
        assertThat(fixture.pool.startRead(Set.of(stuck), other)).isTrue();
        stall();
        fixture.table.enqueueRefresh(key, 4);
        drain();
        await().atMost(1, TimeUnit.MINUTES).until(() -> queue.waitingReads() == 1);
        // parked: a flush does not wait for it
        assertThat(queue.drained(4).isPassed()).isTrue();

        fixture.pool.endRead(Set.of(stuck), other, true);
        int part = queue.claim(1, NO_TARGET);
        assertThat(part).isZero();
        assertThat(queue.waitingReads()).isZero();
        ShardQueue.Barrier drained = queue.drained(4);
        assertThat(drained.isPassed()).isFalse();
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        assertThat(batch).hasSize(1);
        queue.release(part, batch, queue.apply(batch));
        assertThat(drained.isPassed()).isTrue();
        assertThat(queue.hasFailed()).isFalse();
        assertThat(queue.pending()).isZero();
        assertThat(fixture.refreshes.used()).isZero();
    }

    /** Ticks the detector of stalls until a directory where a thread works without progress is stalled. */
    private void stall()
    {
        for (long ticks = 0; ticks <= STALL_NANOS / TICK_NANOS + 1; ticks++)
            fixture.pool.tick(now.addAndGet(TICK_NANOS));
    }

    /**
     * Below the lanes of a flushing memtable, the refresh and the build lanes go before the live one while they have
     * taken at most their share of the indexer time served lately, and after it beyond.
     */
    @Test
    public void testSharesOrderTheLanesBelowThoseOfAFlush() throws Exception
    {
        open();
        assertThat(queue.laneOrder()).containsExactly(Lane.FLUSHING, Lane.FLUSHING_REFRESH, Lane.REFRESH, Lane.BUILD,
                                                      Lane.LIVE);
        served(entries(9, 0, 0), 90_000, reads(0));
        served(entries(0, 1, 0), 20_000, reads(20_000));
        // refresh 20 of 110: over 10%
        assertThat(queue.laneOrder()).containsExactly(Lane.FLUSHING, Lane.FLUSHING_REFRESH, Lane.BUILD, Lane.LIVE,
                                                      Lane.REFRESH);
        served(entries(0, 0, 1), 30_000, reads(0));
        // build 30 of 140: over 20%, refresh 20 of 140 still over 10%
        assertThat(queue.laneOrder()).containsExactly(Lane.FLUSHING, Lane.FLUSHING_REFRESH, Lane.LIVE, Lane.REFRESH,
                                                      Lane.BUILD);
        served(entries(1, 0, 0), 200_000, reads(0));
        assertThat(queue.laneOrder()).containsExactly(Lane.FLUSHING, Lane.FLUSHING_REFRESH, Lane.REFRESH, Lane.BUILD,
                                                      Lane.LIVE);
        fixture.refreshShare.set(0);
        fixture.buildShare.set(0);
        assertThat(queue.laneOrder()).containsExactly(Lane.FLUSHING, Lane.FLUSHING_REFRESH, Lane.LIVE, Lane.REFRESH,
                                                      Lane.BUILD);
    }

    /**
     * A batch takes the lanes in that order: a refresh entry over its share after the live writes, under it before;
     * those of a flushing memtable always first.
     */
    @Test
    public void testBatchFollowsTheShares() throws Exception
    {
        open();
        served(entries(1, 0, 0), 1000, reads(0));
        queue.offer(QueueEntry.refresh(decorated(1), 0), Lane.REFRESH);
        queue.offer(entry(2, 0), Lane.LIVE);
        queue.offer(entry(3, 4), Lane.LIVE);
        queue.flushing(4);
        assertThat(keys(take())).containsExactly(3, 1, 2);

        served(entries(0, 1, 0), 1000, reads(1000));
        queue.offer(QueueEntry.refresh(decorated(1), 0), Lane.REFRESH);
        queue.offer(entry(2, 0), Lane.LIVE);
        queue.offer(entry(3, 4), Lane.LIVE);
        assertThat(keys(take())).containsExactly(3, 2, 1);
    }

    /**
     * A refresh entry of the build lane counts once, in the time of the build lane, its read included.
     */
    @Test
    public void testRefreshEntryOfTheBuildLaneCountsOnce() throws Exception
    {
        open();
        int key = shard.key(0);
        fixture.rows.put(QueueEntry.of(QueueFixture.update(key, "{}", 10), COLUMN), 0);
        assertThat(queue.offer(QueueEntry.refresh(decorated(key), 0), Lane.BUILD)).isTrue();
        drain();
        assertThat(shard.applied).hasSize(1);
        assertThat(queue.laneOrder()).containsExactly(Lane.FLUSHING, Lane.FLUSHING_REFRESH, Lane.REFRESH, Lane.LIVE,
                                                      Lane.BUILD);
    }

    /**
     * A refresh entry of the build lane that a write asks for too moves to the lane of the refresh entries: what the
     * queue holds counts it there, and counts nothing once it is applied.
     */
    @Test
    public void testEntryThatLeavesTheBuildLaneIsHeldOnce() throws Exception
    {
        open();
        // a refresh entry takes 5 microseconds; one of the build lane is not measured
        served(entries(0, 1, 0), 5_000, reads(0));
        int key = shard.key(0);
        assertThat(queue.offer(QueueEntry.refresh(decorated(key), 0), Lane.BUILD)).isTrue();
        assertThat(queue.drainNanos(1_000)).isEqualTo(1_000);
        assertThat(queue.coalesce(decorated(key), 7)).isTrue();
        assertThat(queue.queuedEntries()).extracting(entry -> entry.lane).containsExactly(Lane.REFRESH);
        assertThat(queue.drainNanos(1_000)).isEqualTo(5_000);
        int part = queue.claim(1, NO_TARGET);
        queue.release(part, queue.take(part, 1, Long.MAX_VALUE));
        assertThat(queue.pending()).isZero();
        assertThat(queue.drainNanos(1_000)).isZero();
    }

    /**
     * A lane that goes before the live one gives at most its share of the entries of a batch before the live writes,
     * and the rest after them.
     */
    @Test
    public void testLaneAheadOfTheLiveOneGivesItsShareFirst() throws Exception
    {
        open();
        for (int key = 100; key < 105; key++)
            queue.offer(QueueEntry.refresh(decorated(key), 0), Lane.REFRESH);
        for (int key = 200; key < 205; key++)
            queue.offer(entry(key, 0), Lane.LIVE);
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 20, Long.MAX_VALUE);
        queue.release(part, batch);
        QueueEntry.Kind refresh = QueueEntry.Kind.REFRESH;
        QueueEntry.Kind write = QueueEntry.Kind.WRITE;
        assertThat(batch).extracting(QueueEntry::kind)
                         .containsExactly(refresh, refresh, write, write, write, write, write, refresh, refresh,
                                          refresh);
    }

    /**
     * The shares count the recent indexer time: after a long time of live writes alone, a short burst of refresh
     * entries is over its share.
     */
    @Test
    public void testSharesFollowTheRecentLoad() throws Exception
    {
        open();
        for (int i = 0; i < 100; i++)
            served(entries(1, 0, 0), ShardQueue.SHARE_WINDOW_NANOS, reads(0));
        served(entries(0, 1, 0), ShardQueue.SHARE_WINDOW_NANOS / 2, reads(ShardQueue.SHARE_WINDOW_NANOS / 2));
        assertThat(queue.laneOrder()).containsSubsequence(Lane.LIVE, Lane.REFRESH);
    }

    private void served(long[] entries, long nanos, long[] reads)
    {
        queue.served(entries, nanos, reads);
    }

    /** @return entries by {@link ShardQueue.Served} kind */
    private static long[] entries(long live, long refresh, long build)
    {
        return new long[]{ live, refresh, build };
    }

    /** @return the time of the base reads, all of refresh entries */
    private static long[] reads(long refreshNanos)
    {
        return new long[]{ 0, refreshNanos, 0 };
    }

    private List<QueueEntry> take()
    {
        int part = queue.claim(1, NO_TARGET);
        List<QueueEntry> batch = queue.take(part, 100, Long.MAX_VALUE);
        queue.release(part, batch);
        return batch;
    }

    private static QueueEntry entry(int key, long epoch)
    {
        QueueEntry entry = QueueEntry.of(QueueFixture.update(key, "{}", 1), COLUMN);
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
}
