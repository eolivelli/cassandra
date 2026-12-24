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

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import javax.annotation.Nullable;

import com.google.common.base.Preconditions;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.index.json.lifecycle.IndexView;
import org.apache.cassandra.index.json.lifecycle.StatementRules;
import org.apache.cassandra.index.json.shard.ShardRing;
import org.apache.cassandra.schema.ColumnMetadata;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * The queues of the open shards of the index of one table, with its shares of the spaces of the queues and the epochs
 * of its memtables.
 * <p>
 * The entries of a write are made on the write thread before the write, charged to the share of the table in
 * {@code queue_space} when there is room, and queued once the memtable holds the write (see {@link PreparedEntry}).
 * What finds no room, or a shard that has failed, is dropped and counted.
 * <p>
 * Its life: {@link #of}, then {@link #open} with the queues of the open shards, which the threads of the pool serve
 * from then on, then {@link #close}, after which every entry is dropped. {@code IndexWrites} opens and closes it with
 * the writes of the index.
 * <p>
 * Thread-safe.
 */
public final class TableQueues implements AutoCloseable
{
    private final String table;
    private final IndexerPool pool;
    private final QueueSpace.Share writes;
    private final QueueSpace.Share refreshes;
    private final MemtableEpochs epochs;
    private final ColumnMetadata column;
    private final BaseRows rows;
    private final LongAdder dropped = new LongAdder();
    private final LongAdder droppedByGaps = new LongAdder();
    /** Set once, by {@link #open}. */
    private volatile ShardRing<ShardQueue> ring;
    /** Guarded by this. */
    private boolean closed;
    /** The shard that a thread looks at first. Guarded by the pool. */
    int nextShard;

    /**
     * @param writes the share of the table in the space of the write entries
     * @param refreshes the share of the table in the space of the refresh entries
     * @param column the column of the documents
     * @param rows the rows of the table, which refresh entries read
     */
    TableQueues(String table,
                IndexerPool pool,
                QueueSpace.Share writes,
                QueueSpace.Share refreshes,
                MemtableEpochs epochs,
                ColumnMetadata column,
                BaseRows rows)
    {
        this.table = table;
        this.pool = pool;
        this.writes = writes;
        this.refreshes = refreshes;
        this.epochs = epochs;
        this.column = column;
        this.rows = rows;
    }

    /**
     * @param bootCounter of the node, the high part of the epochs
     * @return the queues of the table, with its shares of the spaces of the node, without a shard
     */
    public static TableQueues of(ColumnFamilyStore table, IndexView view, IndexerPool pool, long bootCounter)
    {
        String name = table.metadata().toString();
        long minimum = view.limits().maxDocumentBytes + StatementRules.QUEUE_SHARE_MARGIN;
        MemtableEpochs epochs = new MemtableEpochs(bootCounter, () -> table.getTracker().getView().getAllMemtables());
        return new TableQueues(name, pool, QueueSpace.writes().register(name, minimum),
                               QueueSpace.refreshes().register(name, 0), epochs, view.column(),
                               new TableRows(table, view.column(), epochs));
    }

    /**
     * Starts to queue the entries of the table for these shards, which must cover the ring and use the pool of the
     * table: the threads of the pool serve them from now on. Once, and not after {@link #close}.
     *
     * @throws IllegalArgumentException when the queues do not cover the ring once
     */
    public synchronized void open(Collection<ShardQueue> queues, IPartitioner partitioner)
    {
        Preconditions.checkState(ring == null && !closed, "%s is open or closed already", table);
        ring = new ShardRing<>(queues, ShardQueue::slice, partitioner);
        for (ShardQueue queue : queues)
            queue.openIn(this);
        pool.register(this);
    }

    /**
     * Queues nothing more: no thread takes a part of its shards from now on, the queued entries are dropped and given
     * back to the spaces, and so is every entry queued later, by a write that completes afterwards. A thread that
     * applies a batch goes on: the caller waits for the {@link ShardQueue#barrier} of each queue before it closes the
     * shards. Idempotent.
     */
    @Override
    public synchronized void close()
    {
        if (closed)
            return;
        closed = true;
        ShardRing<ShardQueue> current = ring;
        if (current != null)
        {
            pool.unregister(this);
            for (ShardQueue queue : current.shards())
                queue.close();
        }
        writes.close();
        refreshes.close();
    }

    /**
     * Starts a truncate of the table: the entries queued now are dropped, without counting as dropped, and no thread
     * takes an entry of a shard until {@link #truncate} has emptied it. The writes queued meanwhile wait, and are
     * indexed afterwards. Touches no file.
     *
     * @return for each shard, in the order of {@link #queues}, what passes once the batches that run now have ended
     */
    public List<ShardQueue.Barrier> truncating()
    {
        List<ShardQueue.Barrier> barriers = new ArrayList<>();
        for (ShardQueue queue : queues())
            barriers.add(queue.truncating());
        return barriers;
    }

    /**
     * Empties the shards for the truncate that {@link #truncating} started, one after the other: waits for the batches
     * that ran then, deletes the documents and commits. The disk can hold it for ever. A shard whose batch still runs
     * after the timeout and one that fails to empty itself fail, as they keep documents of truncated rows; one that has
     * failed, as those that {@link #failTruncate} gave up, and one whose queue is closed are left as they are.
     *
     * @param barriers what {@link #truncating} returned
     * @param timeout for the batches, shared by the shards
     * @param bootCounter written in the commits
     * @param journalSequence written in the commits
     */
    public void truncate(List<ShardQueue.Barrier> barriers,
                         long timeout,
                         TimeUnit unit,
                         long bootCounter,
                         long journalSequence) throws InterruptedException
    {
        long deadline = nanoTime() + unit.toNanos(timeout);
        List<ShardQueue> all = queues();
        for (int i = 0; i < all.size(); i++)
        {
            ShardQueue queue = all.get(i);
            if (queue.hasFailed() || queue.isClosed())
                continue;
            if (barriers.get(i).await(Math.max(0, deadline - nanoTime()), TimeUnit.NANOSECONDS))
                queue.truncate(bootCounter, journalSequence);
            else
                queue.fail(new IllegalStateException("A truncate could not empty the shard: a batch still ran after " +
                                                     unit.toMillis(timeout) + " ms"));
        }
    }

    /**
     * Fails the shards that the truncate which runs has not emptied. Touches no file.
     */
    public void failTruncate(String reason)
    {
        for (ShardQueue queue : queues())
        {
            if (queue.isTruncating() && !queue.isClosed())
                queue.fail(new IllegalStateException("A truncate could not empty the shard: " + reason));
        }
    }

    /**
     * @return why the shards of the table miss documents, null when they miss none
     */
    @Nullable
    public String failure()
    {
        for (ShardQueue queue : queues())
        {
            if (queue.hasFailed())
                return "The shard " + queue + " failed and takes no entry any more";
        }
        long dropped = droppedEntries();
        long byGaps = droppedByGaps();
        if (dropped > 0 && byGaps > 0)
            return dropped + " writes of the table were dropped without being indexed, " + byGaps + " of them " +
                   "because a flush of the table could not wait for the index";
        if (dropped > 0)
            return dropped + " writes of the table were dropped without being indexed";
        return null;
    }

    public boolean hasShards()
    {
        return ring != null;
    }

    /**
     * @return the queues of the open shards, in the order of the ring; none before {@link #open}
     */
    public List<ShardQueue> queues()
    {
        ShardRing<ShardQueue> current = ring;
        return current == null ? List.of() : current.shards();
    }

    public ShardQueue queueOf(DecoratedKey key)
    {
        return ring.route(key.getToken());
    }

    public long epochOf(Memtable memtable)
    {
        return epochs.epochOf(memtable);
    }

    /**
     * Makes the handle of a write before the write, with its entry charged to the space when there is room. Called
     * on the write thread; it never waits.
     */
    PreparedEntry prepare(PartitionUpdate update)
    {
        QueueEntry entry = QueueEntry.of(update, column);
        if (entry == null)
            return new PreparedEntry(this, null, false);
        boolean reserved = writes.tryReserve(entry.bytes());
        if (reserved)
            entry.charge = writes;
        return new PreparedEntry(this, entry, reserved);
    }

    /**
     * Queues a charged write entry in the live lane of its shard, or drops it when the shard has failed or has a gap
     * for its epoch.
     */
    void enqueue(QueueEntry entry)
    {
        dropRefused(queueOf(entry.key()).place(entry, Lane.LIVE), entry);
    }

    /** Drops an entry that the queue did not take, as a gap drop when a gap refused it. */
    private void dropRefused(ShardQueue.Placement placement, QueueEntry entry)
    {
        if (placement == ShardQueue.Placement.GAP)
            dropForGap(entry);
        else if (placement == ShardQueue.Placement.REFUSED)
            drop(entry);
    }

    BaseRows rows()
    {
        return rows;
    }

    /**
     * Queues a refresh entry of the key, or drops it when there is no room. A key whose refresh entry has not started
     * its read has no other: that one stands for this request too, without room.
     *
     * @param epoch of the write that it stands for, 0 when none
     */
    void enqueueRefresh(DecoratedKey key, long epoch)
    {
        if (queueOf(key).coalesce(key, epoch))
            return;
        QueueEntry entry = QueueEntry.refresh(key, epoch);
        if (!refreshes.tryReserve(entry.bytes()))
        {
            dropped.increment();
            return;
        }
        entry.charge = refreshes;
        dropRefused(queueOf(key).place(entry, Lane.REFRESH), entry);
    }

    /**
     * Gives back what the entry is charged to; it is not queued.
     */
    void release(QueueEntry entry)
    {
        if (entry.charge != null)
        {
            entry.charge.release(entry.bytes());
            entry.charge = null;
        }
    }

    /**
     * Drops an entry that is not queued.
     */
    void drop(QueueEntry entry)
    {
        release(entry);
        dropped.increment();
    }

    /**
     * Drops an entry that is not queued, as a gap of its shard for its epoch tells: a flush did not wait for it.
     */
    void dropForGap(QueueEntry entry)
    {
        drop(entry);
        droppedByGaps.increment();
    }

    /** @return the entries dropped so far */
    public long droppedEntries()
    {
        return dropped.sum();
    }

    /** @return the entries dropped so far by gaps, which {@link #droppedEntries} counts too */
    public long droppedByGaps()
    {
        return droppedByGaps.sum();
    }

    @Override
    public String toString()
    {
        return table;
    }
}
