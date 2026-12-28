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

package org.apache.cassandra.index.json.lifecycle;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.index.json.journal.CodedValue;
import org.apache.cassandra.index.json.journal.Gap;
import org.apache.cassandra.index.json.journal.Journal;
import org.apache.cassandra.index.json.journal.JournalRecord;
import org.apache.cassandra.index.json.journal.KnownSSTable;
import org.apache.cassandra.index.json.journal.PendingEntry;
import org.apache.cassandra.index.json.journal.ReplacingEntry;
import org.apache.cassandra.index.json.journal.SSTableIdentity;
import org.apache.cassandra.index.json.write.MemtableEpochs;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.index.json.write.TableFlushes;
import org.apache.cassandra.index.json.write.TableQueues;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;

/**
 * The epochs of the memtables of a table in its journal. The {@code flush} record of an epoch, written before the flush
 * commits, names its sstables and makes them pending for each shard that misses a write of the epoch or takes none. The
 * epoch ends when that record is durable and its sstables are in the table, which a {@code confirmed} record says; one
 * whose memtable had no row, or was dropped by a truncate, is retired. The epoch of a flush that failed stays open until
 * the node restarts.
 * <p>
 * The flush waits for its record (see {@link TableFlushes#awaitRecord}), but goes on when that takes too long: the epoch
 * then ends later, which a scheduled poll sees. Nothing here hands a failure to the
 * {@link org.apache.cassandra.utils.JVMStabilityInspector}, as the hook runs inside the commit of the flush.
 * <p>
 * Thread-safe. The locks are taken in this order: that of a queue, that of this object, that of the journal.
 */
final class FlushRecords implements TableQueues.GapListener
{
    private static final Logger logger = LoggerFactory.getLogger(FlushRecords.class);

    /** How often it looks whether a record that a flush did not wait for is durable. */
    private static final long POLL_MILLIS = 100;

    private final String table;
    private final Journal journal;
    private final TableQueues queues;
    private final TableFlushes flushes;
    private final Unrecorded unrecorded;
    private final MemtableEpochs epochs;
    /** The flushes whose record is written and whose epoch has not ended, by epoch. Guarded by this. */
    private final Map<Long, Flush> recorded = new HashMap<>();
    /** The epochs of the memtables that truncates dropped. Guarded by this. */
    private final Set<Long> truncated = new HashSet<>();
    /** Guarded by this. */
    private boolean isPolling;
    /** Guarded by this. */
    private boolean isClosed;

    /**
     * @param unrecorded told of a gap that is not recorded; a flush that is not leaves its epoch open, and its rows
     * are in the shards
     */
    FlushRecords(String table, Journal journal, TableQueues queues, TableFlushes flushes, Unrecorded unrecorded)
    {
        this.table = table;
        this.journal = journal;
        this.queues = queues;
        this.flushes = flushes;
        this.unrecorded = unrecorded;
        this.epochs = queues.epochs();
    }

    /** A flush whose record is written. */
    private static final class Flush
    {
        final TimeUUID transaction;
        final long sequence;
        final List<SSTableId> sstables;
        /** Whether its sstables are in the table. Guarded by the records. */
        boolean isLive;

        Flush(TimeUUID transaction, long sequence, List<SSTableId> sstables)
        {
            this.transaction = transaction;
            this.sequence = sequence;
            this.sstables = sstables;
        }
    }

    /**
     * A shard dropped a write of the epoch, or has not committed all of it when its flush stops waiting: the record of
     * the flush carries the gap or, when it is written already, a {@code pending} record does.
     */
    @Override
    public synchronized void gapMarked(ShardQueue queue, long epoch)
    {
        if (isClosed)
            return;
        try
        {
            markGap(queue, epoch);
            Flush flush = recorded.get(epoch);
            if (flush != null)
                recordGaps(flush, epoch);
        }
        catch (Throwable t)
        {
            // the write that was dropped goes on
            failed("A gap", t);
            unrecorded.mark("A gap");
            SSTableRecords.recordUnknown(journal, queue.slice().left.getPartitioner());
        }
    }

    /** Guarded by this. What the record of the flush names already is added again, which changes nothing. */
    private void recordGaps(Flush flush, long epoch)
    {
        List<ReplacingEntry> entries = new ArrayList<>();
        for (Gap gap : journal.gaps(epoch))
        {
            for (SSTableId sstable : flush.sstables)
                entries.add(new ReplacingEntry(new PendingEntry(gap.target(), gap.ranges(), sstable, null,
                                                                CodedValue.of(PendingEntry.Cause.GAP),
                                                                CodedValue.of(PendingEntry.Report.NOT_INDEXED),
                                                                currentTimeMillis()), List.of()));
        }
        if (!entries.isEmpty())
            journal.append(new JournalRecord.Pending(entries, null));
    }

    /**
     * What the caller does goes on without the record: its epoch stays open, and nothing is taken for indexed.
     */
    private void failed(String what, Throwable t)
    {
        if (t instanceof OutOfMemoryError)
            throw (OutOfMemoryError) t;
        logger.error("{} of {} is not recorded in the journal of its JSON index", what, table, t);
    }

    private void markGap(ShardQueue queue, long epoch)
    {
        journal.markGap(epoch, queue.shard().lastCommit().shard(), List.of(queue.slice()));
    }

    /**
     * The flush of the memtable is about to commit: writes its record, and waits for it as long as the flush may.
     *
     * @param sstables that it wrote, none of them in the table yet
     */
    void committing(TimeUUID transaction, Memtable memtable, Collection<SSTableReader> sstables)
    {
        try
        {
            recordAndWait(transaction, memtable, sstables);
        }
        catch (Throwable t)
        {
            failed("The flush " + transaction, t);
        }
    }

    private void recordAndWait(TimeUUID transaction, Memtable memtable, Collection<SSTableReader> sstables)
    {
        long epoch = queues.epochOf(memtable);
        // else the shards opened after its flush task, and committed nothing for it
        boolean isWaitedFor = flushes.budgetOf(memtable) != null;
        Flush flush = record(transaction, epoch, sstables, isWaitedFor);
        if (flush == null)
            return;
        boolean isDurable = flushes.awaitRecord(new TableFlushes.FlushRecord()
        {
            @Override
            public boolean isSynced(boolean byOne)
            {
                return journal.isSynced(flush.sequence, byOne);
            }

            @Override
            public boolean isExpected()
            {
                return journal.isAvailable();
            }
        });
        if (!isDurable)
            logger.debug("The flush of {} goes on before its record in the journal of the JSON index is durable", table);
    }

    /**
     * @param isWaitedFor whether the flush waited for the shards, those left out having their gap; else every shard has
     * one
     * @return null when nothing is written, as the shards close or the epoch has its record
     */
    private Flush record(TimeUUID transaction, long epoch, Collection<SSTableReader> sstables, boolean isWaitedFor)
    {
        // reads files, and takes the locks of the queues: before the lock
        List<KnownSSTable> known = new ArrayList<>(sstables.size());
        List<SSTableId> ids = new ArrayList<>(sstables.size());
        for (SSTableReader sstable : sstables)
        {
            known.add(SSTableIdentity.of(sstable));
            ids.add(sstable.descriptor.id);
        }
        List<ShardQueue> missing = new ArrayList<>();
        for (ShardQueue queue : queues.queues())
        {
            if (!isWaitedFor || queue.hasFailed())
                missing.add(queue);
        }
        synchronized (this)
        {
            if (isRecorded(epoch))
                return null;
            for (ShardQueue queue : missing)
                markGap(queue, epoch);
            long sequence = journal.append(new JournalRecord.Flush(transaction, epoch, known, journal.gaps(epoch)));
            Flush flush = new Flush(transaction, sequence, ids);
            recorded.put(epoch, flush);
            return flush;
        }
    }

    /**
     * The transaction failed after {@link #committing}: its epoch stays open. Nothing for one that is no flush.
     */
    void aborted(TimeUUID transaction)
    {
        try
        {
            recordAbort(transaction);
        }
        catch (Throwable t)
        {
            failed("The abort of " + transaction, t);
        }
    }

    private synchronized void recordAbort(TimeUUID transaction)
    {
        if (isClosed)
            return;
        for (Map.Entry<Long, Flush> entry : recorded.entrySet())
        {
            if (!entry.getValue().transaction.equals(transaction))
                continue;
            recorded.remove(entry.getKey());
            journal.append(new JournalRecord.Abort(transaction));
            journal.endTransaction(transaction, false, Set.of());
            return;
        }
    }

    /**
     * The table has received the sstables of the flush of the memtable. A flush whose record is missing, as its hook
     * failed or came before the index listened, is recorded now, with a gap for every shard.
     */
    void flushed(Memtable memtable, Collection<SSTableReader> sstables)
    {
        long epoch = epochs.knownEpochOf(memtable);
        if (epoch == 0 || isRecorded(epoch))
            return;
        try
        {
            recordLate(epoch, sstables);
        }
        catch (Throwable t)
        {
            failed("The flush of epoch " + epoch, t);
        }
    }

    /** @return whether nothing is left to record of the flush of the epoch */
    private synchronized boolean isRecorded(long epoch)
    {
        return isClosed || epochs.hasEnded(epoch) || recorded.containsKey(epoch);
    }

    private void recordLate(long epoch, Collection<SSTableReader> sstables)
    {
        if (record(TimeUUID.Generator.nextTimeUUID(), epoch, sstables, false) != null)
            live(epoch);
    }

    /**
     * The table no longer lists the memtable: after its flush, whose sstables it has received, or without one.
     */
    void discarded(Memtable memtable)
    {
        long epoch = epochs.knownEpochOf(memtable);
        try
        {
            discarded(memtable, epoch);
        }
        catch (Throwable t)
        {
            failed("The end of epoch " + epoch, t);
        }
    }

    private void discarded(Memtable memtable, long epoch)
    {
        // no write, no document
        if (epoch == 0 || live(epoch) || epochs.hasEnded(epoch))
            return;
        if (memtable.isClean())
        {
            retire(List.of(epoch));
            return;
        }
        synchronized (this)
        {
            truncated.add(epoch);
        }
    }

    /**
     * @return whether the epoch has a record; it then ends once this is durable
     */
    private boolean live(long epoch)
    {
        synchronized (this)
        {
            Flush flush = isClosed ? null : recorded.get(epoch);
            if (flush == null)
                return false;
            flush.isLive = true;
            journal.endTransaction(flush.transaction, true, Set.of());
        }
        confirm();
        return true;
    }

    /**
     * Once the index listens to the table: what the flushes that ended before did.
     *
     * @param missed the epochs that had not ended and whose memtable the table no longer listed
     * @param unknown the sstables, listed after them, of the table that the journal does not name
     */
    void listening(List<Long> missed, Collection<SSTableReader> unknown)
    {
        if (unknown.isEmpty())
        {
            synchronized (this)
            {
                truncated.addAll(missed);
            }
            return;
        }
        try
        {
            for (long epoch : missed)
                recordLate(epoch, unknown);
        }
        catch (Throwable t)
        {
            failed("A flush of one of the epochs " + missed, t);
        }
    }

    /**
     * Before a truncate empties the shards.
     *
     * @return the epochs whose memtables were dropped, for {@link #retire} once the shards are empty
     */
    synchronized List<Long> truncatedEpochs()
    {
        return new ArrayList<>(truncated);
    }

    /**
     * Ends epochs that no sstable will ever confirm, and of which no document is left.
     */
    void retire(List<Long> retired)
    {
        synchronized (this)
        {
            if (isClosed)
                return;
            for (long epoch : retired)
                journal.append(new JournalRecord.Retired(CodedValue.of(JournalRecord.RetiredKind.EPOCH), epoch));
            truncated.removeAll(retired);
        }
        for (long epoch : retired)
            flushes.epochEnded(epoch);
    }

    /**
     * Ends the epochs whose sstables are in the table and whose record is durable, and looks again later for the others.
     */
    private void confirm()
    {
        List<Long> confirmed = new ArrayList<>();
        synchronized (this)
        {
            if (isClosed)
                return;
            boolean isAnyLeft = false;
            for (Map.Entry<Long, Flush> entry : recorded.entrySet())
            {
                Flush flush = entry.getValue();
                if (!flush.isLive)
                    continue;
                if (journal.isSynced(flush.sequence, false))
                    confirmed.add(entry.getKey());
                else
                    isAnyLeft = true;
            }
            for (long epoch : confirmed)
            {
                journal.append(new JournalRecord.Confirmed(epoch));
                recorded.remove(epoch);
            }
            if (isAnyLeft && !isPolling)
            {
                isPolling = true;
                ScheduledExecutors.optionalTasks.schedule(this::poll, POLL_MILLIS, TimeUnit.MILLISECONDS);
            }
        }
        for (long epoch : confirmed)
            flushes.epochEnded(epoch);
    }

    private void poll()
    {
        synchronized (this)
        {
            isPolling = false;
        }
        try
        {
            confirm();
        }
        catch (Throwable t)
        {
            logger.error("The epochs of the flushes of {} did not end in the journal of its JSON index", table, t);
        }
    }

    /** Nothing is written from now on, and no record is waited for. */
    synchronized void close()
    {
        isClosed = true;
    }
}
