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
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Throwables;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.index.json.lifecycle.IndexView;
import org.apache.cassandra.index.json.lifecycle.StatementRules;
import org.apache.cassandra.index.json.metrics.WriteMetrics;
import org.apache.cassandra.index.json.shard.ShardRing;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * The queues of the open shards of the index of one table, with its shares of the spaces of the queues and the epochs
 * of its memtables.
 * <p>
 * The entries of a write are made on the write thread before the write, charged to the share of the table in
 * {@code queue_space} when there is room, and queued once the memtable holds the write (see {@link PreparedEntry}).
 * What finds no room, a shard that has failed or a full one, unless it was admitted before the shard was full, is
 * dropped and counted, and a dropped write entry is a gap of its epoch in the memory of its shard. Only the commit log
 * replay waits for room.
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
    private final QueueSpace.Share builds;
    private final MemtableEpochs epochs;
    private final ColumnMetadata column;
    private final BaseRows rows;
    private final WriteMetrics metrics;
    private final SpaceAdmission spaceAdmission = new SpaceAdmission();
    /** The least part of the space that the table holds, in percent, for tests. */
    private volatile int spaceFloor;
    private final LongAdder dropped = new LongAdder();
    private final LongAdder droppedByGaps = new LongAdder();
    private final LongAdder droppedOverCeiling = new LongAdder();
    private final LongAdder droppedWithoutRoom = new LongAdder();
    /** The writes of the commit log replay that stopped waiting for room. */
    private final LongAdder droppedInReplay = new LongAdder();
    /** What these count when the shards last came to miss no write. */
    private volatile long droppedBefore;
    private volatile long droppedByGapsBefore;
    private volatile long droppedOverCeilingBefore;
    private volatile long droppedWithoutRoomBefore;
    private volatile long droppedInReplayBefore;
    /** Set once, by {@link #open}. */
    private volatile ShardRing<ShardQueue> ring;
    /** Guarded by this. */
    private boolean closed;
    /** Told of each gap, with the lock of its queue held. Set before the first entry. */
    private volatile GapListener gapListener = (queue, epoch) -> {};
    /** The shard that a thread looks at first. Guarded by the pool. */
    int nextShard;

    /**
     * @param writes the share of the table in the space of the write entries
     * @param refreshes the share of the table in the space of the refresh entries
     * @param builds the share of the table in the space of the entries of builds
     * @param column the column of the documents
     * @param rows the rows of the table, which refresh entries read
     * @param metrics what the threads that apply and commit measure
     */
    TableQueues(String table,
                IndexerPool pool,
                QueueSpace.Share writes,
                QueueSpace.Share refreshes,
                QueueSpace.Share builds,
                MemtableEpochs epochs,
                ColumnMetadata column,
                BaseRows rows,
                WriteMetrics metrics)
    {
        this.table = table;
        this.pool = pool;
        this.writes = writes;
        this.refreshes = refreshes;
        this.builds = builds;
        this.epochs = epochs;
        this.column = column;
        this.rows = rows;
        this.metrics = metrics;
    }

    /**
     * @param bootCounter of the node, the high part of the epochs
     * @param metrics of the index
     * @return the queues of the table, with its shares of the spaces of the node, without a shard
     */
    public static TableQueues of(ColumnFamilyStore table,
                                 IndexView view,
                                 IndexerPool pool,
                                 long bootCounter,
                                 WriteMetrics metrics)
    {
        String name = table.metadata().toString();
        long minimum = view.limits().maxDocumentBytes + StatementRules.QUEUE_SHARE_MARGIN;
        MemtableEpochs epochs = new MemtableEpochs(bootCounter, () -> table.getTracker().getView().getAllMemtables());
        return new TableQueues(name, pool, QueueSpace.writes().register(name, minimum),
                               QueueSpace.refreshes().register(name, 0), QueueSpace.builds().register(name, 0),
                               epochs, view.column(),
                               new TableRows(table, view.column(), epochs), metrics);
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
        builds.close();
    }

    /**
     * Starts a truncate of the table: the entries queued now are dropped, without counting as dropped, and no thread
     * takes an entry of a shard until {@link #truncate} has emptied it. The writes queued meanwhile wait, and are
     * indexed afterwards. The shards miss no write any more, as the caller indexes the rows that the table still has
     * from the table. Touches no file.
     *
     * @return for each shard, in the order of {@link #queues}, what passes once the batches that run now have ended
     */
    public List<ShardQueue.Barrier> truncating()
    {
        forgetDrops();
        List<ShardQueue.Barrier> barriers = new ArrayList<>();
        for (ShardQueue queue : queues())
            barriers.add(queue.truncating());
        return barriers;
    }

    /** The shards miss no write any more: {@link #losses} does not count those dropped until now. */
    public void forgetDrops()
    {
        droppedByGapsBefore = droppedByGaps();
        droppedOverCeilingBefore = droppedOverCeiling();
        droppedWithoutRoomBefore = droppedWithoutRoom.sum();
        droppedInReplayBefore = droppedInReplay.sum();
        droppedBefore = droppedEntries();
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

    /** @return the failure of a shard, null when none has failed: only a new start of the node ends it */
    @Nullable
    public String failure()
    {
        for (ShardQueue queue : queues())
        {
            if (queue.hasFailed())
                return "The shard " + queue + " failed and takes no entry any more: " +
                       Throwables.getRootCause(queue.failure());
        }
        return null;
    }

    /**
     * An entry that is dropped is told here before it stops holding the watermark of its shard: a caller that reads
     * {@link ShardQueue#visibleBefore} first and this next misses no drop.
     *
     * @param of the shards to look at
     * @return why these shards miss documents that they were given, null when they miss none. The number of writes is
     * that of the table, and can be off by those dropped while the shards came to miss none, and by the keys to read
     * again that no write asked for
     */
    @Nullable
    public String losses(Collection<ShardQueue> of)
    {
        for (ShardQueue queue : of)
        {
            if (!queue.missesWrites())
                continue;
            long byGaps = droppedByGaps() - droppedByGapsBefore;
            long overCeiling = droppedOverCeiling() - droppedOverCeilingBefore;
            long dropped = droppedEntries() - droppedBefore;
            if (dropped > 0)
            {
                String reason = dropped + " writes of the table were dropped without being indexed";
                if (overCeiling > 0)
                    reason += ", " + overCeiling + " of them because an older write of their shard had waited as " +
                              "long as a flush waits";
                long withoutRoom = droppedWithoutRoom.sum() - droppedWithoutRoomBefore;
                if (withoutRoom > 0)
                    reason += ", " + withoutRoom + " of them because the table had no room left for its queued writes";
                long inReplay = droppedInReplay.sum() - droppedInReplayBefore;
                if (inReplay > 0)
                    reason += ", " + inReplay + " of them because the replay of the commit log stopped waiting for " +
                              "the shards to apply what they held";
                if (byGaps > 0)
                    reason += ", " + byGaps + " of them because their shard misses other writes of the same memtable";
                return reason;
            }
            return "The shard " + queue + " drops writes without indexing them";
        }
        return null;
    }

    /** @return as {@link #losses(Collection)}, for every shard */
    @Nullable
    public String losses()
    {
        return losses(queues());
    }

    /** @return whether a shard has failed, which only a new start of the node ends */
    public boolean hasFailedShard()
    {
        for (ShardQueue queue : queues())
        {
            if (queue.hasFailed())
                return true;
        }
        return false;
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

    /** @return the epochs of the memtables of the table, and which have ended */
    public MemtableEpochs epochs()
    {
        return epochs;
    }

    /**
     * The epoch has ended: the shards forget their gaps for it, and skip a write that they hold with this epoch.
     */
    public void endEpoch(long epoch)
    {
        epochs.end(epoch);
        for (ShardQueue queue : queues())
            queue.endEpoch(epoch);
    }

    /** What keeps the gaps of the shards until the flush of their epoch. */
    public interface GapListener
    {
        /**
         * A shard misses writes of an epoch, or the flush of the epoch did not wait for its commit. Told at most twice
         * for the two. The lock of the queue is held: takes no lock of a queue, and touches no file.
         */
        void gapMarked(ShardQueue queue, long epoch);

        /**
         * The flush of the epoch did not wait for the commit of the shard, which has no gap for the epoch so far. Told
         * as {@link #gapMarked}.
         */
        default void notCommitted(ShardQueue queue, long epoch)
        {
            gapMarked(queue, epoch);
        }

        /**
         * A shard is about to miss a write that it was given, or no longer misses any, as it is emptied or their rows
         * are built. Told as {@link #gapMarked}, before a query can see the shard without the write.
         */
        default void missesWrites(ShardQueue queue, boolean isMissing)
        {
        }
    }

    /** Before the first write is queued. */
    public void listenToGaps(GapListener listener)
    {
        gapListener = listener;
    }

    void gapMarked(ShardQueue queue, long epoch)
    {
        gapListener.gapMarked(queue, epoch);
    }

    void missesWrites(ShardQueue queue, boolean isMissing)
    {
        gapListener.missesWrites(queue, isMissing);
    }

    void notCommitted(ShardQueue queue, long epoch)
    {
        gapListener.notCommitted(queue, epoch);
    }

    /**
     * Makes the handle of a write before the write, with its entry charged to the space when there is room. Called
     * on the write thread; it never waits.
     */
    PreparedEntry prepare(PartitionUpdate update)
    {
        return prepare(update, false);
    }

    /**
     * As {@link #prepare(PartitionUpdate)}; a write of the commit log replay waits for room, and while its shard is
     * full by the time that it needs, so what a flush finds queued fits in its wait. It waits as long as the shard
     * makes progress: until the data directory of the shard is stalled, or no batch has left it for
     * {@code flush_wait_timeout}.
     *
     * @param replayed whether the write comes from the commit log replay
     */
    PreparedEntry prepare(PartitionUpdate update, boolean replayed)
    {
        pool.writePrepared(replayed);
        QueueEntry entry = QueueEntry.of(update, column);
        if (entry == null)
            return new PreparedEntry(this, null, false, replayed);
        boolean reserved = replayed ? reserveReplayed(entry) : writes.tryReserve(entry.bytes());
        if (reserved)
            entry.charge = writes;
        return new PreparedEntry(this, entry, reserved, replayed);
    }

    private boolean reserveReplayed(QueueEntry entry)
    {
        ShardQueue queue = queueOf(entry.key());
        try
        {
            long start = nanoTime();
            return writes.reserve(entry.bytes(), () -> !queue.isFullByTime(),
                                  () -> stopsReplay(queue, start, nanoTime()));
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * Another shard of the table that is stuck gets a gap for the epochs that it holds: it gives its room back, so it
     * does not hold up the writes of this one.
     *
     * @param queue of the shard of a replayed write that waits
     * @param start when the wait started
     * @param now the time
     * @return whether the wait ends: this shard is stuck, or no shard of the table has moved for
     * {@code flush_wait_timeout}
     */
    @VisibleForTesting
    boolean stopsReplay(ShardQueue queue, long start, long now)
    {
        long timeout = pool.flushWaitNanos();
        if (pool.isStalled(queue.dataDirectory()) || queue.hasStopped(now, timeout))
            return true;
        // it waits for its own shard only
        if (queue.isFullByTime())
            return false;
        long lastMove = start;
        for (ShardQueue other : queues())
        {
            if (pool.isStalled(other.dataDirectory()) || other.hasStopped(now, timeout))
                other.gapHeldEpochs();
            else if (other.lastMoveNanos() - lastMove > 0)
                lastMove = other.lastMoveNanos();
        }
        return now - lastMove >= timeout;
    }

    /**
     * Queues a charged write entry in the live lane of its shard, or drops it when the shard has failed or has a gap
     * for its epoch, or is full in a way that counts for the entry.
     *
     * @param replayed whether the write comes from the commit log replay, which has waited for the time that the shard
     * needs: only the merge backlog drops it
     */
    void enqueue(QueueEntry entry, boolean replayed)
    {
        ShardQueue queue = queueOf(entry.key());
        if (replayed ? queue.isBacklogFull() : queue.dropsLiveEntries())
            dropFull(queue, entry);
        else
            dropRefused(queue.place(entry, Lane.LIVE), entry);
    }

    /** Drops an entry that its shard is too full for, counted apart when that is for the time that its writes wait. */
    private void dropFull(ShardQueue queue, QueueEntry entry)
    {
        // before the drop: the failure that the drop makes tells it
        if (!queue.isBacklogFull())
            droppedOverCeiling.increment();
        dropWithGap(entry);
    }

    /** Drops an entry that the queue did not take, as a gap drop when a gap refused it. */
    private void dropRefused(ShardQueue.Placement placement, QueueEntry entry)
    {
        if (placement == ShardQueue.Placement.GAP)
            dropForGap(entry);
        else if (placement == ShardQueue.Placement.REFUSED)
            dropWithGap(entry);
    }

    WriteMetrics metrics()
    {
        return metrics;
    }

    /**
     * Queues what a build read from an sstable, or a key whose row it has read again, in the build lane of the shard.
     * Waits for room in the space of the builds, and until the shard {@linkplain ShardQueue#takesBuild takes} it.
     *
     * @param queue of the shard of the key
     * @param entry without an epoch
     * @param readsRow whether to have the row of the key read from the table instead, asked once there is room, as the
     * wait for it can be long
     * @param truncates {@link ShardQueue#startedTruncates} of the shard before the sstables were chosen
     * @param stop whether to stop waiting, asked from time to time
     * @return false when the entry is not queued: the wait was stopped, a truncate has started since, or the shard
     * takes no entry
     */
    public boolean enqueueBuild(ShardQueue queue,
                                QueueEntry entry,
                                BooleanSupplier readsRow,
                                long truncates,
                                BooleanSupplier stop)
    throws InterruptedException
    {
        if (!builds.reserve(entry.bytes(), queue::takesBuild, stop))
            return false;
        entry.charge = builds;
        QueueEntry queued = entry;
        try
        {
            if (readsRow.getAsBoolean())
            {
                queued = QueueEntry.refresh(entry.key(), 0);
                // it takes no more than the entry
                builds.release(entry.bytes() - queued.bytes());
                entry.charge = null;
                queued.charge = builds;
            }
            if (queue.placeBuild(queued, truncates))
            {
                queued = null;
                return true;
            }
            return false;
        }
        finally
        {
            if (queued != null)
                release(queued);
        }
    }

    /** @return whether a compaction may purge the write from the table: a deletion, or a value that has expired */
    public boolean mayBePurged(QueueEntry entry)
    {
        long nowInSeconds = FBUtilities.nowInSeconds();
        return VersionRules.mayBePurged(VersionRules.versionOf(entry), nowInSeconds, rows.gcBefore(nowInSeconds));
    }

    BaseRows rows()
    {
        return rows;
    }

    /**
     * Queues a refresh entry of the key, or drops it when there is no room. A key whose refresh entry has not started
     * its read has no other: that one stands for this request too, without room.
     *
     * @param epoch of the write that it stands for, 0 when none: the document stored then hides no row, and is a
     * placeholder, which {@link PlaceholderRefresh} has read again
     */
    void enqueueRefresh(DecoratedKey key, long epoch)
    {
        ShardQueue queue = queueOf(key);
        if (queue.coalesce(key, epoch))
            return;
        QueueEntry entry = QueueEntry.refresh(key, epoch);
        if (queue.dropsLiveEntries())
        {
            dropFull(queue, entry);
            return;
        }
        if (!refreshes.tryReserve(entry.bytes()))
        {
            dropWithoutRoom(entry, false);
            return;
        }
        entry.charge = refreshes;
        dropRefused(queue.place(entry, Lane.REFRESH), entry);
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
     * Drops an entry that found no room in the space of its kind.
     *
     * @param replayed whether the write comes from the commit log replay, which waits until its shard is stuck
     */
    void dropWithoutRoom(QueueEntry entry, boolean replayed)
    {
        // before the drop: the failure that the drop makes tells it
        (replayed ? droppedInReplay : droppedWithoutRoom).increment();
        dropWithGap(entry);
    }

    /**
     * Drops an entry that found no room, a full shard or one that takes no entry. A write entry, or a refresh entry
     * that stands for a write, leaves a gap of its epoch in its shard, which drops the other entries of the epoch too.
     * One that stands for none leaves nothing.
     */
    void dropWithGap(QueueEntry entry)
    {
        if (entry.kind() != QueueEntry.Kind.REFRESH || entry.epoch() != 0)
            queueOf(entry.key()).missWrite(entry.epoch());
        drop(entry);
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
     * @return the bytes that the table holds in the space of the write entries, over what it can hold now, in percent
     */
    public int spaceFill()
    {
        return Math.max(writes.fill(), spaceFloor);
    }

    /**
     * @return whether the writes are to be refused for this node alone, as the table has little room left, see
     * {@link SpaceAdmission}
     */
    boolean closesAdmission()
    {
        return spaceAdmission.isClosed(spaceFill(), DatabaseDescriptor.getRawConfig().json_index.admission_high_mark,
                                       nanoTime());
    }

    /** @return how long {@link #closesAdmission} was true so far, in nanoseconds */
    public long admissionClosedNanos()
    {
        // it can have ended with no write since
        closesAdmission();
        return spaceAdmission.closedNanos(nanoTime());
    }

    /** Makes the table hold at least this part of the space, in percent. */
    @VisibleForTesting
    public void setSpaceFloor(int percent)
    {
        spaceFloor = percent;
    }

    /**
     * Drops an entry that is not queued, as a gap of its shard for its epoch tells: the shard misses other writes of
     * the epoch already.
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

    /**
     * @return the entries dropped so far because the oldest live write of their shard had waited as long as a flush
     * waits, which {@link #droppedEntries} counts too
     */
    public long droppedOverCeiling()
    {
        return droppedOverCeiling.sum();
    }

    /** @return the highest pressure that a shard of the table reports to coordinators, in percent */
    public int reportedPressure()
    {
        int highest = 0;
        for (ShardQueue queue : queues())
            highest = Math.max(highest, queue.reportedPressure());
        return highest;
    }

    /**
     * @return the time since every write queued before was visible or dropped, of the shard where it is the longest,
     * in nanoseconds; the failed shards, whose refreshes have stopped, do not count
     */
    public long refreshLagNanos()
    {
        long now = nanoTime();
        long lag = 0;
        for (ShardQueue queue : queues())
        {
            if (!queue.hasFailed())
                lag = Math.max(lag, now - queue.visibleBefore());
        }
        return lag;
    }

    @Override
    public String toString()
    {
        return table;
    }
}
