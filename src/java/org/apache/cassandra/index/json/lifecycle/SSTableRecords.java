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

import java.io.IOError;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.builds.BuildRecords;
import org.apache.cassandra.index.json.builds.TableBuilds;
import org.apache.cassandra.index.json.builds.UnbuiltRanges;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.journal.AddedSSTable;
import org.apache.cassandra.index.json.journal.CodedValue;
import org.apache.cassandra.index.json.journal.Journal;
import org.apache.cassandra.index.json.journal.JournalRecord;
import org.apache.cassandra.index.json.journal.JournalState;
import org.apache.cassandra.index.json.journal.KnownSSTable;
import org.apache.cassandra.index.json.journal.PendingEntry;
import org.apache.cassandra.index.json.journal.ReplacingEntry;
import org.apache.cassandra.index.json.journal.SSTableIdentity;
import org.apache.cassandra.index.json.journal.Target;
import org.apache.cassandra.index.json.read.UnbuiltTokens;
import org.apache.cassandra.index.json.write.FlushBudget;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.notifications.SSTableListChangedNotification;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.Ref;
import org.apache.cassandra.utils.concurrent.Refs;

import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * The sstables that a table gets and loses other than by its flushes, in the journal of its index. The hook of the
 * transaction writes the record before the transaction commits: {@code add} for a stream or an import, whose sstables
 * become pending in the ranges where they have keys (see {@link ReceivedSSTables}), {@code replace} for a compaction or
 * another rewrite, which changes nothing of what is pending, and {@code drop} for sstables removed without a rewrite,
 * whose ranges have to be checked; a truncate makes the whole ring pending instead, see {@link #truncating}. The
 * notifications of the tracker, or an {@code abort}, end the transaction.
 * <p>
 * A small sstable that is pending is referenced from its entry in the tracker until it is no longer pending, so that
 * its rows can be read, with the deletions that a compaction purges. When another one leaves the table, a
 * {@code pending} record turns its entries into ranges to check. What the builds read is no longer pending, but for the
 * ranges to check: a build adds the rows that the index lacks, and removes no document. One into shards that were
 * emptied before (see {@link #emptied}) ends those too.
 * <p>
 * The queries take from here the tokens for which the index lacks rows, see {@link #reported}: those pending for a
 * stream, but for a bootstrap, or for an import, not indexed or incomplete as their entries say. The rows of a range to
 * check are there once a build of the whole table has read them that began when the table had the sstable already: it
 * is reported until then only.
 * <p>
 * The operation waits for its record at most {@code flush_wait_timeout}, after the reads that make the one of received
 * sstables, which have a limit of their own. It goes on without it: a record that a crash loses is work for the next
 * start. The operations that rewrite the sstables one by one have a budget for these waits, see {@link WaitBudget}.
 * Nothing here fails the operation.
 * <p>
 * A drop of the table is not recorded, as it deletes the journal.
 * <p>
 * Thread-safe. The locks are taken in this order: {@link #receiving}, that of this object, that of the builds or of the
 * journal.
 */
final class SSTableRecords implements BuildRecords
{
    private static final Logger logger = LoggerFactory.getLogger(SSTableRecords.class);

    /** The operations that remove sstables, and whose rows are nowhere else in the table. */
    private static final Set<OperationType> DROPS = EnumSet.of(OperationType.TRUNCATE_TABLE,
                                                               OperationType.REMOVE_UNREADEABLE,
                                                               OperationType.SSTABLE_DISCARD);

    /** What the index has: its only generation. */
    static final Target TARGET = Target.generation(IndexJournal.FIRST_GENERATION);

    /** For the reads that find where received sstables have keys, and how many: they come before a commit. */
    private static final long RECEIVED_READS_NANOS = TimeUnit.SECONDS.toNanos(1);

    private final ColumnFamilyStore table;
    private final Journal journal;
    private final Unrecorded unrecorded;
    private final WaitBudget rewrites;
    /** Held to compare the keys received with those of the table and to record them, which reads files. */
    private final Object receiving = new Object();
    /**
     * The pending sstables that no build was given: those of the {@code add} records whose transactions are open, and
     * of the streams and imports that failed once the table had them. They are not referenced. Guarded by this.
     */
    private final Map<SSTableId, SSTableReader> arriving = new HashMap<>();
    /** What the queries have to know of what is pending. Written with this held. */
    private final UnbuiltRanges reported;
    /** Counts the builds that begin and the sstables that the table is found to have. Guarded by this. */
    private long order;
    /**
     * For the pending sstables that the table was found to have: a build of the whole table that began after this
     * {@link #order} has read their rows, also when a compaction had replaced them. Guarded by this.
     */
    private final Map<SSTableId, Long> inTableSince = new HashMap<>();
    /** When the last build of the whole table that read a slice began, in the {@link #order}. Guarded by this. */
    private final Map<Range<Token>, Long> lastRead = new HashMap<>();
    /** What the ranges to check come from, without those that such a build has read. Guarded by this. */
    private List<Unread> unread = new ArrayList<>();
    /**
     * The sstables of flushes that a shard had not committed, or missed writes of, when an earlier run of the node
     * ended, until they are built. For those of this run the shards tell what they miss. Guarded by this.
     */
    private final Set<SSTableId> gapsLeft = new HashSet<>();
    /** Whether an entry was removed or cut, or its rows read, since the last {@link #report}. Guarded by this. */
    private boolean isReportStale;
    /** Set once, before the table tells of its sstables. */
    @Nullable
    private TableBuilds builds;
    /** The references to small pending sstables. Guarded by this. */
    private final Map<SSTableId, Ref<SSTableReader>> references = new HashMap<>();
    /**
     * The ranges to check of the records before this sequence hold no document that the table lacks: the shards were
     * emptied after them. 0 before the first time. Guarded by this.
     */
    private long emptiedBefore;
    /** Guarded by this. */
    private boolean isClosed;

    /**
     * @param unrecorded told of what is not recorded
     */
    SSTableRecords(ColumnFamilyStore table, Journal journal, Unrecorded unrecorded)
    {
        this(table, journal, unrecorded, new WaitBudget(Clock.Global.clock()));
    }

    @VisibleForTesting
    SSTableRecords(ColumnFamilyStore table, Journal journal, Unrecorded unrecorded, WaitBudget rewrites)
    {
        this.table = table;
        this.journal = journal;
        this.unrecorded = unrecorded;
        this.rewrites = rewrites;
        this.reported = new UnbuiltRanges(table.metadata().toString());
        synchronized (this)
        {
            for (PendingEntry entry : pending())
            {
                if (entry.source() == null && ReceivedSSTables.Kind.isReported(entry.cause()))
                    unread.add(new Unread(entry, 0));
            }
            report();
        }
    }

    /**
     * @param builds that read the sstables, whose references to them count
     */
    synchronized void builtBy(TableBuilds builds)
    {
        this.builds = builds;
    }

    /** @return the tokens for which the index lacks rows, for the queries */
    UnbuiltRanges reported()
    {
        return reported;
    }

    /** After a start: reports the tokens of the sstables pending for a gap, which the earlier runs left. */
    synchronized void reportGapsLeft()
    {
        for (PendingEntry entry : pending())
        {
            if (entry.source() != null && isGap(entry))
                gapsLeft.add(entry.source());
        }
        report();
    }

    /**
     * @return whether some of the {@link #reported} tokens are not only those of streams and imports that still run,
     * whose sstables the table does not have
     */
    synchronized boolean isAnyReportedInTheTable()
    {
        UnbuiltTokens unbuilt = reported.tokens();
        TokenIntervals tokens = TokenIntervals.union(unbuilt.notIndexed(), unbuilt.incomplete());
        if (tokens.intervals().isEmpty() || arriving.isEmpty())
            return !tokens.intervals().isEmpty();
        Set<SSTableId> committing = new HashSet<>();
        for (Map.Entry<SSTableId, SSTableReader> sstable : arriving.entrySet())
        {
            // a compaction has replaced one whose files are closed
            if (sstable.getValue().selfRef().globalCount() > 0)
                committing.add(sstable.getKey());
        }
        committing.removeAll(ids(table.getLiveSSTables()));
        List<Range<Token>> ranges = new ArrayList<>();
        for (PendingEntry entry : pending())
        {
            if (committing.contains(entry.source()))
                ranges.addAll(entry.ranges());
        }
        return !TokenIntervals.difference(tokens, UnbuiltRanges.tokensOf(ranges)).intervals().isEmpty();
    }

    /**
     * After an entry was removed, cut or read. This goes over all of them: what adds an entry only adds its tokens, see
     * {@link #reportAdded}. Guarded by this.
     */
    private void report()
    {
        List<PendingEntry> pending = pending();
        List<Unread> left = new ArrayList<>(unread.size());
        for (Unread from : unread)
        {
            TokenIntervals tokens = TokenIntervals.difference(from.tokens, readAfter(from.since));
            if (!tokens.intervals().isEmpty())
                left.add(new Unread(from.cause, tokens, from.since));
        }
        unread = left;
        List<TokenIntervals.Interval> notIndexed = new ArrayList<>();
        List<TokenIntervals.Interval> incomplete = new ArrayList<>();
        for (ReceivedSSTables.Kind kind : ReceivedSSTables.Kind.values())
        {
            if (!kind.isReported())
                continue;
            List<PendingEntry> large = new ArrayList<>();
            List<PendingEntry> small = new ArrayList<>();
            for (PendingEntry entry : pending)
            {
                if (entry.cause().is(kind.cause))
                    (entry.report().is(PendingEntry.Report.INCOMPLETE) ? small : large).add(entry);
            }
            notIndexed.addAll(tokens(large, kind.cause).intervals());
            incomplete.addAll(tokens(small, kind.cause).intervals());
        }
        List<PendingEntry> ofGaps = new ArrayList<>();
        for (PendingEntry entry : pending)
        {
            if (isGap(entry))
                ofGaps.add(entry);
        }
        notIndexed.addAll(tokens(ofGaps, PendingEntry.Cause.GAP).intervals());
        reported.set(TokenIntervals.of(notIndexed), TokenIntervals.of(incomplete));
        isReportStale = false;
    }

    /** @return the tokens of these entries, all of the cause, whose rows no build has read. Guarded by this. */
    private TokenIntervals tokens(List<PendingEntry> entries, PendingEntry.Cause cause)
    {
        List<Range<Token>> ofSSTables = new ArrayList<>();
        List<Range<Token>> toCheck = new ArrayList<>();
        List<TokenIntervals.Interval> tokens = new ArrayList<>();
        for (PendingEntry entry : entries)
        {
            if (entry.source() == null)
            {
                toCheck.addAll(entry.ranges());
                continue;
            }
            if (cause == PendingEntry.Cause.GAP && !gapsLeft.contains(entry.source()))
                continue;
            TokenIntervals read = readAfter(inTableSince.get(entry.source()));
            if (read.intervals().isEmpty())
                ofSSTables.addAll(entry.ranges());
            else
                tokens.addAll(TokenIntervals.difference(UnbuiltRanges.tokensOf(entry.ranges()), read).intervals());
        }
        tokens.addAll(UnbuiltRanges.tokensOf(ofSSTables).intervals());
        List<TokenIntervals.Interval> lacking = new ArrayList<>();
        for (Unread from : unread)
        {
            if (from.cause == cause)
                lacking.addAll(from.tokens.intervals());
        }
        // some were built since from emptied shards
        TokenIntervals leftToCheck = UnbuiltRanges.tokensOf(toCheck);
        tokens.addAll(TokenIntervals.intersection(TokenIntervals.of(lacking), leftToCheck).intervals());
        return TokenIntervals.of(tokens);
    }

    /**
     * @param since in the {@link #order}, null for what the table was not found to have
     * @return the tokens that a build of the whole table which began later has read. Guarded by this.
     */
    private TokenIntervals readAfter(@Nullable Long since)
    {
        if (since == null)
            return TokenIntervals.NONE;
        List<Range<Token>> slices = new ArrayList<>();
        for (Map.Entry<Range<Token>, Long> read : lastRead.entrySet())
        {
            if (read.getValue() > since)
                slices.add(read.getKey());
        }
        return UnbuiltRanges.tokensOf(slices);
    }

    /**
     * Before the table has the sstables. Guarded by this.
     *
     * @param report of what is added
     * @param notIndexed where all that is pending for the cause is not indexed from now on
     */
    private void reportAdded(ReceivedSSTables.Kind kind, PendingEntry.Report report, List<AddedSSTable> added,
                             List<Range<Token>> notIndexed)
    {
        List<Range<Token>> ranges = new ArrayList<>();
        for (AddedSSTable sstable : added)
        {
            inTableSince.remove(sstable.sstable().id());
            ranges.addAll(sstable.ranges());
        }
        if (!kind.isReported())
            return;
        TokenIntervals tokens = UnbuiltRanges.tokensOf(ranges);
        UnbuiltTokens unbuilt = reported.unbuilt();
        if (!notIndexed.isEmpty())
            report();
        else if (report == PendingEntry.Report.INCOMPLETE)
            reported.set(unbuilt.notIndexed(), TokenIntervals.union(unbuilt.incomplete(), tokens));
        else
            reported.set(TokenIntervals.union(unbuilt.notIndexed(), tokens), unbuilt.incomplete());
    }

    /** The table has these, or had them. Guarded by this. */
    private void foundInTable(Collection<SSTableId> sstables)
    {
        long now = ++order;
        for (SSTableId id : sstables)
            inTableSince.putIfAbsent(id, now);
    }

    private static JsonIndexOptions options()
    {
        return DatabaseDescriptor.getRawConfig().json_index;
    }

    private static long timeoutNanos()
    {
        return TimeUnit.MILLISECONDS.toNanos(options().flush_wait_timeout.toMilliseconds());
    }

    /**
     * What the caller does goes on without the record: the index does not know what it lacks, and refuses its queries
     * until it is built from empty shards. The next start has to know too, so this waits for that record, but not
     * longer than a flush does: without it the start still finds the sstables that came and went.
     */
    private void failed(String what, Throwable t)
    {
        notRecorded(what, t);
        unrecorded.mark(what);
        await(recordUnknown(journal, table.getPartitioner()), FlushBudget.RECORD_NANOS);
    }

    /**
     * After a change that is not recorded, for the next start of the node, which does not know of it: no shard can be
     * opened as it is.
     *
     * @return the sequence of the record, 0 when it cannot be written either
     */
    static long recordUnknown(Journal journal, IPartitioner partitioner)
    {
        Token minimum = partitioner.getMinimumToken();
        try
        {
            return journal.append(state -> {
                List<ReplacingEntry> entries = new ArrayList<>();
                for (PendingEntry entry : state.checkedEntries(List.of(new Range<>(minimum, minimum)),
                                                               CodedValue.of(PendingEntry.Cause.RECONCILE),
                                                               CodedValue.of(PendingEntry.Report.NOT_INDEXED),
                                                               currentTimeMillis()))
                    entries.add(new ReplacingEntry(entry, List.of()));
                return new JournalRecord.Pending(entries, null);
            });
        }
        catch (RuntimeException e)
        {
            logger.error("The next start of the node may open a JSON index that lacks rows: rebuild it before", e);
            return 0;
        }
    }

    private void notRecorded(String what, Throwable t)
    {
        if (t instanceof OutOfMemoryError)
            throw (OutOfMemoryError) t;
        logger.error("{} of {} is not recorded in the journal of its JSON index", what, table.metadata(), t);
    }

    /**
     * A transaction that is no flush is about to commit: writes its record and waits for it.
     *
     * @return whether what it adds is recorded, and so {@link #reported}, already
     */
    boolean committing(TimeUUID transaction,
                       OperationType operation,
                       @Nullable StreamOperation stream,
                       Collection<SSTableReader> inputs,
                       Collection<SSTableReader> outputs)
    {
        if (operation == OperationType.DROP_TABLE || inputs.isEmpty() && outputs.isEmpty())
            return true;
        // a transaction that removes nothing brings rows that the index has not seen
        boolean isReceived = stream != null || inputs.isEmpty();
        try
        {
            if (isReceived)
            {
                long sequence = recordReceived(transaction, ReceivedSSTables.kindOf(stream), outputs, false);
                await(sequence, timeoutNanos());
                // nothing is written once this is closed
                return sequence != 0;
            }
            if (DROPS.contains(operation))
                await(recordDropped(transaction, operation, inputs), timeoutNanos());
            else
                awaitRewrite(recordRewritten(transaction, inputs, outputs));
            return true;
        }
        catch (Throwable t)
        {
            String what = "The operation " + operation + ' ' + transaction;
            // what is received is recorded once the table has it
            if (isReceived)
                notRecorded(what, t);
            else
                failed(what, t);
            return false;
        }
    }

    private void awaitRewrite(long sequence)
    {
        long started = rewrites.now();
        await(sequence, rewrites.available(timeoutNanos()));
        rewrites.waited(started);
    }

    /**
     * @param sequence 0 when nothing was written
     */
    private void await(long sequence, long nanos)
    {
        if (sequence != 0 && !journal.awaitDurable(sequence, nanos, false))
            logger.debug("A change of the sstables of {} goes on before its record in the journal of the JSON index " +
                         "is durable", table.metadata());
    }

    /**
     * An input that is not known had rows that the index may lack, and the outputs hold them: they are to be checked.
     */
    private long recordRewritten(TimeUUID transaction, Collection<SSTableReader> inputs,
                                 Collection<SSTableReader> outputs)
    {
        List<KnownSSTable> known = new ArrayList<>(outputs.size());
        for (SSTableReader sstable : outputs)
            known.add(SSTableIdentity.of(sstable));
        synchronized (this)
        {
            if (isClosed)
                return 0;
            List<SSTableReader> unknown = new ArrayList<>();
            for (SSTableReader sstable : inputs)
            {
                if (!journal.read(state -> state.isKnown(sstable.descriptor.id)))
                    unknown.add(sstable);
            }
            toCheck(unknown, PendingEntry.Cause.RECONCILE);
            return journal.append(new JournalRecord.Replace(transaction, ids(inputs), known));
        }
    }

    /**
     * The index may hold the rows of dropped sstables. A truncate empties it, also of the rows that the table keeps.
     */
    private long recordDropped(TimeUUID transaction, OperationType operation, Collection<SSTableReader> dropped)
    {
        List<SSTableId> ids = ids(dropped);
        boolean isTruncate = operation == OperationType.TRUNCATE_TABLE;
        List<Range<Token>> ranges = isTruncate ? List.of() : wholeOf(dropped);
        synchronized (this)
        {
            if (isClosed)
                return 0;
            return journal.append(state -> new JournalRecord.Drop(
                transaction, ids, isTruncate ? List.of(truncated())
                                             : state.checkedEntries(ranges,
                                                                    CodedValue.of(PendingEntry.Cause.RECONCILE),
                                                                    CodedValue.of(PendingEntry.Report.INCOMPLETE),
                                                                    currentTimeMillis())));
        }
    }

    /** @return the entry of the whole ring, not indexed, that a truncate leaves until the build that follows it */
    private PendingEntry truncated()
    {
        Token minimum = table.getPartitioner().getMinimumToken();
        return new PendingEntry(TARGET, List.of(new Range<>(minimum, minimum)), null,
                                CodedValue.of(PendingEntry.Mode.PLAIN), CodedValue.of(PendingEntry.Cause.TRUNCATE),
                                CodedValue.of(PendingEntry.Report.NOT_INDEXED), currentTimeMillis());
    }

    private static List<Range<Token>> wholeOf(Collection<SSTableReader> sstables)
    {
        List<Range<Token>> ranges = new ArrayList<>(sstables.size());
        for (SSTableReader sstable : sstables)
            ranges.add(wholeOf(sstable));
        return ranges;
    }

    /** @return the range from its first to its last token, known without a read */
    private static Range<Token> wholeOf(SSTableReader sstable)
    {
        return new Range<>(sstable.getFirst().getToken().prevValidToken(), sstable.getLast().getToken());
    }

    /**
     * Records sstables that become pending. This reads their partition indexes and those of the table for at most
     * {@link #RECEIVED_READS_NANOS}, the wait for other calls included: when it takes longer, or fails, they are pending
     * from their first to their last token, and not indexed. So are, however few their keys, those that the journal did
     * not know when the table had them already.
     *
     * @param received that the caller holds
     * @param isLate whether the table has them already, so that a compaction can take them meanwhile
     */
    private long recordReceived(TimeUUID transaction, ReceivedSSTables.Kind kind, Collection<SSTableReader> received,
                                boolean isLate)
    {
        long deadline = nanoTime() + RECEIVED_READS_NANOS;
        BooleanSupplier isExpired = () -> nanoTime() - deadline > 0;
        Map<SSTableReader, List<Range<Token>>> withKeys = piecesWithKeys(received, isExpired);
        synchronized (receiving)
        {
            PendingEntry.Report report = PendingEntry.Report.NOT_INDEXED;
            List<Range<Token>> notIndexed = List.of();
            // nothing says where the others came from: their rows can be acknowledged writes, however few
            if (kind.isBySize && !isLate)
            {
                report = PendingEntry.Report.INCOMPLETE;
                notIndexed = withKeys == null ? wholeOf(received) : largeNow(kind, withKeys, isExpired);
            }
            synchronized (this)
            {
                if (isClosed)
                    return 0;
                Collection<SSTableReader> present = isLate ? recordCompacted(received) : received;
                if (present.isEmpty())
                    return 0;
                List<AddedSSTable> added = new ArrayList<>(present.size());
                for (SSTableReader sstable : present)
                {
                    List<Range<Token>> ranges = withKeys == null
                                                ? List.of(wholeOf(sstable))
                                                : ReceivedSSTables.cut(sstable, withKeys.get(sstable));
                    added.add(new AddedSSTable(SSTableIdentity.of(sstable), ranges, CodedValue.of(report)));
                }
                long sequence = journal.append(new JournalRecord.Add(transaction, CodedValue.of(kind.cause), added,
                                                                     Range.normalize(notIndexed)));
                for (SSTableReader sstable : present)
                    arriving.put(sstable.descriptor.id, sstable);
                reportAdded(kind, report, added, notIndexed);
                return sequence;
            }
        }
    }

    /** @return the pieces of the ring where each sstable has keys, null when they cannot be read in time */
    @Nullable
    private Map<SSTableReader, List<Range<Token>>> piecesWithKeys(Collection<SSTableReader> sstables,
                                                                  BooleanSupplier isExpired)
    {
        try
        {
            List<Range<Token>> pieces = pieces();
            Map<SSTableReader, List<Range<Token>>> withKeys = new HashMap<>();
            for (SSTableReader sstable : sstables)
            {
                List<Range<Token>> found = ReceivedSSTables.piecesWithKeys(sstable, pieces, isExpired);
                if (found == null)
                    return null;
                withKeys.put(sstable, found);
            }
            return withKeys;
        }
        catch (RuntimeException | IOError e)
        {
            logger.warn("The ranges with keys of {}, which {} receives, cannot be read: the JSON index lacks all " +
                        "that is between their first and last keys until they are built", sstables, table.metadata(), e);
            return null;
        }
    }

    /**
     * Some of the sstables may have been compacted before this heard of them, into others that hold their rows, and
     * that are known with nothing pending: what is between their first and last tokens is to be checked. Guarded by
     * this, which the record of a later compaction waits for.
     *
     * @return those that the table still has
     */
    private List<SSTableReader> recordCompacted(Collection<SSTableReader> sstables)
    {
        Set<SSTableReader> live = table.getTracker().getView().liveSSTables();
        List<SSTableReader> present = new ArrayList<>(sstables.size());
        List<SSTableReader> compacted = new ArrayList<>();
        for (SSTableReader sstable : sstables)
            (live.contains(sstable) ? present : compacted).add(sstable);
        toCheck(compacted, PendingEntry.Cause.IMPORT);
        return present;
    }

    /** Records that the index may lack rows of these sstables, which it does not know. Guarded by this. */
    private void toCheck(Collection<SSTableReader> sstables, PendingEntry.Cause cause)
    {
        if (sstables.isEmpty())
            return;
        List<Range<Token>> ranges = wholeOf(sstables);
        journal.append(state -> {
            List<ReplacingEntry> entries = new ArrayList<>();
            for (PendingEntry entry : state.checkedEntries(ranges, CodedValue.of(cause),
                                                           CodedValue.of(PendingEntry.Report.NOT_INDEXED),
                                                           currentTimeMillis()))
                entries.add(new ReplacingEntry(entry, List.of()));
            return new JournalRecord.Pending(entries, null);
        });
    }

    /** @return the entries of the sstables pending for the cause of the kind */
    private List<PendingEntry> pendingFor(ReceivedSSTables.Kind kind)
    {
        List<PendingEntry> entries = new ArrayList<>();
        for (PendingEntry entry : pending())
        {
            if (entry.source() != null && entry.cause().is(kind.cause))
                entries.add(entry);
        }
        return entries;
    }

    /** @return as {@link #large}, and all the pieces of the sstables received when their keys cannot be counted */
    private List<Range<Token>> largeNow(ReceivedSSTables.Kind kind, Map<SSTableReader, List<Range<Token>>> received,
                                        BooleanSupplier isExpired)
    {
        Set<Range<Token>> withKeys = new HashSet<>();
        for (List<Range<Token>> ofSSTable : received.values())
            withKeys.addAll(ofSSTable);
        try
        {
            return large(kind, withKeys, received, isExpired);
        }
        catch (RuntimeException | IOError e)
        {
            logger.warn("The keys that {} receives cannot be counted: its JSON index does not answer for their " +
                        "ranges until they are built", table.metadata(), e);
            return new ArrayList<>(withKeys);
        }
    }

    /**
     * @param withKeys the pieces where the sstables received have keys
     * @return the pieces where these, with those pending for the same kind, hold more keys than its limit (see
     * {@link ReceivedSSTables#large}), and those where they cannot be counted or are not indexed already. The pieces
     * without a key of the sstables received are counted last, see {@link ReceivedSSTables#largeWithoutNewKeys}.
     */
    private List<Range<Token>> large(ReceivedSSTables.Kind kind, Set<Range<Token>> withKeys,
                                     Map<SSTableReader, List<Range<Token>>> received, BooleanSupplier isExpired)
    {
        // in this order: the entry of an sstable that leaves the table meanwhile is in one of the two
        List<PendingEntry> entries = pendingFor(kind);
        List<TokenIntervals.Interval> notCounted = new ArrayList<>(unread(kind).intervals());
        Map<SSTableId, SSTableReader> readable = new HashMap<>();
        List<Ref<SSTableReader>> referenced = new ArrayList<>();
        try (ColumnFamilyStore.RefViewFragment live =
                 table.selectAndReference(View.selectFunction(SSTableSet.CANONICAL)))
        {
            Set<SSTableId> sources = new HashSet<>();
            for (PendingEntry entry : entries)
                sources.add(entry.source());
            // those that are pending and in the table no more, or not yet
            for (SSTableReader sstable : outsideTheTable())
            {
                Ref<SSTableReader> reference = sources.contains(sstable.descriptor.id) ? sstable.tryRef() : null;
                if (reference == null)
                    continue;
                referenced.add(reference);
                readable.put(sstable.descriptor.id, sstable);
            }
            for (SSTableReader sstable : live.sstables)
                readable.put(sstable.descriptor.id, sstable);
            for (SSTableReader sstable : received.keySet())
                readable.put(sstable.descriptor.id, sstable);

            Map<SSTableId, List<Range<Token>>> rangesBySource = new HashMap<>();
            List<Range<Token>> notIndexed = new ArrayList<>();
            List<Range<Token>> incomplete = new ArrayList<>();
            for (PendingEntry entry : entries)
            {
                boolean isCounted = readable.containsKey(entry.source())
                                    && !entry.report().is(PendingEntry.Report.NOT_INDEXED);
                (isCounted ? incomplete : notIndexed).addAll(entry.ranges());
                if (entry.source() != null)
                    rangesBySource.computeIfAbsent(entry.source(), id -> new ArrayList<>()).addAll(entry.ranges());
            }
            notCounted.addAll(UnbuiltRanges.tokensOf(notIndexed).intervals());

            List<ReceivedSSTables.Pending> earlier = new ArrayList<>();
            List<SSTableReader> others = new ArrayList<>();
            for (Map.Entry<SSTableId, SSTableReader> sstable : readable.entrySet())
            {
                List<Range<Token>> ranges = rangesBySource.get(sstable.getKey());
                if (received.containsKey(sstable.getValue()))
                    continue;
                if (ranges == null)
                    others.add(sstable.getValue());
                else
                    earlier.add(new ReceivedSSTables.Pending(sstable.getValue(), ranges));
            }
            List<ReceivedSSTables.Pending> pending = new ArrayList<>(earlier);
            for (Map.Entry<SSTableReader, List<Range<Token>>> sstable : received.entrySet())
                pending.add(new ReceivedSSTables.Pending(sstable.getKey(),
                                                         ReceivedSSTables.cut(sstable.getKey(), sstable.getValue())));
            int percent = kind.limitPercent(options());
            TokenIntervals known = TokenIntervals.of(notCounted);

            List<Range<Token>> pieces = new ArrayList<>(withKeys);
            pieces.sort((a, b) -> a.left.compareTo(b.left));
            List<Range<Token>> large = meeting(pieces, known);
            pieces.removeAll(new HashSet<>(large));
            large.addAll(ReceivedSSTables.large(pieces, pending, others, percent, isExpired));

            List<Range<Token>> withoutNewKeys = meeting(pieces(), UnbuiltRanges.tokensOf(incomplete));
            withoutNewKeys.removeAll(withKeys);
            withoutNewKeys.removeAll(new HashSet<>(meeting(withoutNewKeys, known)));
            large.addAll(ReceivedSSTables.largeWithoutNewKeys(withoutNewKeys, earlier, pending, others, percent,
                                                              isExpired));
            return large;
        }
        finally
        {
            for (Ref<SSTableReader> reference : referenced)
                reference.release();
        }
    }

    /** @return the tokens to check of the kind, of sstables whose rows no build has read and that nothing references */
    private synchronized TokenIntervals unread(ReceivedSSTables.Kind kind)
    {
        List<TokenIntervals.Interval> tokens = new ArrayList<>();
        for (Unread from : unread)
        {
            if (from.cause == kind.cause)
                tokens.addAll(TokenIntervals.difference(from.tokens, readAfter(from.since)).intervals());
        }
        return TokenIntervals.of(tokens);
    }

    /**
     * @param pieces in ring order
     * @return those that have one of the tokens
     */
    private static List<Range<Token>> meeting(List<Range<Token>> pieces, TokenIntervals tokens)
    {
        List<Range<Token>> meeting = new ArrayList<>();
        List<TokenIntervals.Interval> intervals = tokens.intervals();
        int next = 0;
        for (Range<Token> piece : pieces)
        {
            TokenIntervals.Interval ofPiece = UnbuiltRanges.tokensOf(List.of(piece)).intervals().get(0);
            while (next < intervals.size() && intervals.get(next).last() < ofPiece.first())
                next++;
            if (next < intervals.size() && intervals.get(next).first() <= ofPiece.last())
                meeting.add(piece);
        }
        return meeting;
    }

    /** @return the pieces of the ring now, see {@link ReceivedSSTables#pieces} */
    private List<Range<Token>> pieces()
    {
        return ReceivedSSTables.pieces(table.getLocalRanges().getRanges(), table.getPartitioner().getMinimumToken());
    }

    private synchronized List<SSTableReader> outsideTheTable()
    {
        List<SSTableReader> sstables = new ArrayList<>();
        for (Ref<SSTableReader> reference : references.values())
            sstables.add(reference.get());
        sstables.addAll(arriving.values());
        return sstables;
    }

    private static List<SSTableId> ids(Collection<SSTableReader> sstables)
    {
        List<SSTableId> ids = new ArrayList<>(sstables.size());
        for (SSTableReader sstable : sstables)
            ids.add(sstable.descriptor.id);
        return ids;
    }

    /**
     * The transaction failed after its hook; nothing for one without an open record here, as a flush. The caller holds
     * the lock of the index, so nothing waits here: a start finds out by the sstables that the table has.
     */
    void aborted(TimeUUID transaction)
    {
        try
        {
            synchronized (this)
            {
                JournalRecord.TransactionRecord record = openTransaction(transaction);
                if (record == null)
                    return;
                Set<SSTableId> live = new HashSet<>();
                // a drop puts the sstables back
                if (record instanceof JournalRecord.Drop)
                    live.addAll(ids(table.getLiveSSTables()));
                journal.append(new JournalRecord.Abort(transaction));
                isReportStale = true;
                journal.endTransaction(transaction, false, live);
                if (record instanceof JournalRecord.Add)
                    arriving.keySet().removeAll(idsOf((JournalRecord.Add) record));
                sourcesChanged();
            }
        }
        catch (Throwable t)
        {
            String what = "The abort of " + transaction;
            notRecorded(what, t);
            unrecorded.mark(what);
            recordUnknown(journal, table.getPartitioner());
        }
    }

    /** Guarded by this. */
    @Nullable
    private JournalRecord.TransactionRecord openTransaction(TimeUUID transaction)
    {
        if (isClosed)
            return null;
        JournalRecord.TransactionRecord record = journal.read(state -> state.openTransaction(transaction));
        return record instanceof JournalRecord.Flush ? null : record;
    }

    /**
     * The table has received sstables, by a flush or not. Those of a stream or an import whose record is missing, as
     * its hook failed or came before the index was open, are recorded now as an import. They count as referenced until
     * {@link #handedOver}: a compaction may have replaced them already.
     */
    void added(List<SSTableReader> sstables, boolean isFlush)
    {
        try
        {
            if (!isFlush)
                recordMissing(sstables);
            synchronized (this)
            {
                if (isClosed)
                    return;
                if (!isFlush)
                {
                    journal.sstablesAdded(ids(sstables));
                    foundInTable(ids(sstables));
                }
                arrived(sstables);
            }
        }
        catch (Throwable t)
        {
            failed("The addition of " + sstables, t);
        }
    }

    private void recordMissing(List<SSTableReader> sstables)
    {
        List<SSTableReader> missing = new ArrayList<>();
        // one that a compaction has replaced already is not known any more, and is pending as its hook recorded it
        Set<SSTableId> pending = journal.read(JournalState::pendingSources);
        for (SSTableReader sstable : sstables)
        {
            SSTableId id = sstable.descriptor.id;
            if (!pending.contains(id) && !journal.read(state -> state.isKnown(id)))
                missing.add(sstable);
        }
        if (missing.isEmpty())
            return;
        List<SSTableReader> readable = new ArrayList<>(missing.size());
        List<SSTableReader> compacted = new ArrayList<>();
        List<Ref<SSTableReader>> held = new ArrayList<>(missing.size());
        try
        {
            for (SSTableReader sstable : missing)
            {
                Ref<SSTableReader> reference = sstable.tryRef();
                if (reference != null)
                    held.add(reference);
                (reference == null ? compacted : readable).add(sstable);
            }
            synchronized (this)
            {
                if (!isClosed)
                    toCheck(compacted, PendingEntry.Cause.IMPORT);
            }
            if (!readable.isEmpty())
                recordReceived(TimeUUID.Generator.nextTimeUUID(), ReceivedSSTables.Kind.IMPORT, readable, true);
        }
        finally
        {
            for (Ref<SSTableReader> reference : held)
                reference.release();
        }
    }

    /**
     * The builds have the sstables {@link #added}.
     */
    synchronized void handedOver(Collection<SSTableReader> sstables)
    {
        if (isClosed)
            return;
        arriving.keySet().removeAll(ids(sstables));
        try
        {
            sourcesChanged();
        }
        catch (Throwable t)
        {
            // their entries stay
            notRecorded("The arrival of " + sstables, t);
        }
    }

    /** The table has the sstables: references the small ones that are pending. Guarded by this. */
    private void arrived(Collection<SSTableReader> sstables)
    {
        Set<SSTableId> pending = journal.read(JournalState::pendingSources);
        JsonIndexOptions options = options();
        long window = options.build_window_bytes;
        long held = referencedBytes();
        for (SSTableReader sstable : sstables)
        {
            SSTableId id = sstable.descriptor.id;
            if (sstable.onDiskLength() > window || held / options.build_threads >= window || !pending.contains(id)
                || references.containsKey(id))
                continue;
            Ref<SSTableReader> reference = sstable.tryRef();
            if (reference == null)
                continue;
            references.put(id, reference);
            held += sstable.onDiskLength();
        }
        sourcesChanged();
    }

    /**
     * Releases the references to sstables that are no longer pending, and turns the entries of the sstables that have
     * left the table, and that nothing references any more, into ranges to check. Guarded by this.
     */
    private void sourcesChanged()
    {
        Set<SSTableId> pending = journal.read(JournalState::pendingSources);
        arriving.keySet().retainAll(pending);
        // one of an import or a stream that failed is told by nothing but its closed files
        arriving.values().removeIf(sstable -> sstable.selfRef().globalCount() == 0);
        for (SSTableId id : new ArrayList<>(references.keySet()))
        {
            if (!pending.contains(id))
                references.remove(id).release();
        }
        Set<SSTableId> referenced = new HashSet<>(references.keySet());
        referenced.addAll(arriving.keySet());
        if (builds != null)
            referenced.addAll(builds.held());
        List<ReplacingEntry> gone = new ArrayList<>();
        journal.append(state -> {
            gone.clear();
            gone.addAll(state.goneSources(referenced));
            return gone.isEmpty() ? null : new JournalRecord.Pending(gone, null);
        });
        isReportStale |= !gone.isEmpty();
        for (ReplacingEntry entry : gone)
        {
            // one that no notification told of was in the table until now at most
            foundInTable(entry.replaces());
            if (ReceivedSSTables.Kind.isReported(entry.entry().cause())
                || !Collections.disjoint(entry.replaces(), gapsLeft))
                unread.add(new Unread(entry.entry(), inTableSince.get(entry.replaces().get(0))));
        }
        inTableSince.keySet().retainAll(pending);
        // to keep the set small: nothing looks for an sstable that no entry tells of
        gapsLeft.retainAll(pending);
        if (isReportStale)
            report();
    }

    /**
     * The sstables of the table have changed. A transaction that aborts tells it too, before its
     * {@link #aborted abort}: it gives back the sstables that it was to remove, or takes those that it was to add.
     */
    void changed(SSTableListChangedNotification notification)
    {
        if (!notification.operationId.isPresent())
            return;
        TimeUUID transaction = notification.operationId.get();
        try
        {
            synchronized (this)
            {
                JournalRecord.TransactionRecord record = openTransaction(transaction);
                if (record == null || !isCommitted(record, notification))
                    return;
                if (record instanceof JournalRecord.Replace)
                    foundInTable(((JournalRecord.Replace) record).inputs());
                if (record instanceof JournalRecord.Drop)
                {
                    // the files cannot be read, or their rows are not wanted
                    for (SSTableId id : ((JournalRecord.Drop) record).ids())
                    {
                        arriving.remove(id);
                        Ref<SSTableReader> reference = references.remove(id);
                        if (reference != null)
                            reference.release();
                    }
                }
                journal.endTransaction(transaction, true, Set.of());
                arrived(notification.added);
            }
        }
        catch (Throwable t)
        {
            failed("The end of " + transaction, t);
        }
    }

    private static boolean isCommitted(JournalRecord.TransactionRecord record,
                                       SSTableListChangedNotification notification)
    {
        List<SSTableId> removed = List.of();
        Set<SSTableId> added = new HashSet<>();
        if (record instanceof JournalRecord.Drop)
            removed = ((JournalRecord.Drop) record).ids();
        else if (record instanceof JournalRecord.Replace)
            removed = ((JournalRecord.Replace) record).inputs();
        else
            added.addAll(idsOf((JournalRecord.Add) record));
        // without inputs, only what it adds tells
        if (removed.isEmpty())
            return ids(notification.added).containsAll(added);
        return !ids(notification.added).contains(removed.get(0));
    }

    private static List<SSTableId> idsOf(JournalRecord.Add record)
    {
        List<SSTableId> ids = new ArrayList<>(record.sstables().size());
        for (AddedSSTable sstable : record.sstables())
            ids.add(sstable.sstable().id());
        return ids;
    }

    /**
     * The table was truncated, and its shards are about to be emptied, also of the rows of the sstables and of the
     * memtable that the truncate keeps: the whole ring is not indexed, until the build that follows. The record of the
     * dropped sstables says so already, but there is none when the truncate drops no sstable. Waits for the record, as
     * a crash before that build ends would leave those rows out of the index, but only for a part of the time that the
     * truncate has. The pending sstables that a compaction had replaced are no longer referenced: their rows are not to
     * be built.
     *
     * @return the sequence without which the emptied shards cannot be opened again: that of the record, or one that no
     * journal reaches when it is not written; 0 once closed
     */
    long truncating()
    {
        try
        {
            long sequence;
            synchronized (this)
            {
                if (isClosed)
                    return 0;
                sequence = recordTruncated();
                Set<SSTableId> live = new HashSet<>(ids(table.getLiveSSTables()));
                for (SSTableId id : new ArrayList<>(references.keySet()))
                {
                    if (!live.contains(id))
                        references.remove(id).release();
                }
                sourcesChanged();
            }
            await(sequence, FlushBudget.RECORD_NANOS);
            return sequence;
        }
        catch (Throwable t)
        {
            failed("The truncate", t);
            return Long.MAX_VALUE;
        }
    }

    /** Guarded by this. */
    private long recordTruncated()
    {
        return journal.append(new JournalRecord.Pending(List.of(new ReplacingEntry(truncated(), List.of())), null));
    }

    /** @return whether the record that no row is indexed is durable, after this time at most */
    boolean recordEmptying(long timeoutNanos)
    {
        long sequence;
        synchronized (this)
        {
            if (isClosed)
                return false;
            sequence = recordTruncated();
        }
        return journal.awaitDurable(sequence, timeoutNanos, false);
    }

    /** Guarded by this. */
    private long referencedBytes()
    {
        long bytes = 0;
        for (Ref<SSTableReader> reference : references.values())
            bytes += reference.get().onDiskLength();
        return bytes;
    }

    @Override
    public synchronized Begin begin()
    {
        if (!arriving.isEmpty())
        {
            // those of a stream or an import that failed too: the build reads them
            Set<SSTableId> live = new HashSet<>(ids(table.getTracker().getView().liveSSTables()));
            live.retainAll(arriving.keySet());
            foundInTable(live);
        }
        return new Begin(nextSequence(), ++order);
    }

    /** @return the {@link #order} of a look at the table that comes next, for {@link #tableIsEmpty} */
    synchronized long look()
    {
        return ++order;
    }

    /** @return the sequence of the next record */
    long nextSequence()
    {
        return journal.read(JournalState::lastSequence) + 1;
    }

    @Override
    public synchronized Refs<SSTableReader> referencePending()
    {
        Refs<SSTableReader> pending = new Refs<>();
        for (Ref<SSTableReader> reference : references.values())
            pending.tryRef(reference.get());
        return pending;
    }

    /**
     * Takes first the references to the small sstables that wait for this, as a gap can come after its flush.
     *
     * @return the pending entries of the sstables of flushes that a shard misses writes of, by sstable that can be read
     */
    synchronized Map<SSTableReader, List<Range<Token>>> gaps()
    {
        if (isClosed)
            return Map.of();
        Map<SSTableId, SSTableReader> readable = new HashMap<>();
        for (SSTableReader sstable : table.getLiveSSTables())
            readable.put(sstable.descriptor.id, sstable);
        arrived(readable.values());
        for (Map.Entry<SSTableId, Ref<SSTableReader>> reference : references.entrySet())
            readable.put(reference.getKey(), reference.getValue().get());
        Map<SSTableReader, List<Range<Token>>> gaps = new HashMap<>();
        for (PendingEntry entry : pending())
        {
            SSTableReader sstable = isGap(entry) && entry.source() != null ? readable.get(entry.source()) : null;
            if (sstable != null)
                gaps.computeIfAbsent(sstable, s -> new ArrayList<>()).addAll(entry.ranges());
        }
        return gaps;
    }

    /**
     * @return whether nothing in the slice is pending as a shard misses writes of a flush. Takes the lock of the
     * journal alone
     */
    boolean hasNoGap(Range<Token> slice)
    {
        for (PendingEntry entry : pending())
        {
            if (isGap(entry) && slice.intersects(entry.ranges()))
                return false;
        }
        return true;
    }

    /**
     * @return whether the slice misses writes whose sstable has left the table before it was built: only a build into
     * empty shards ends that. Takes the lock of the journal alone
     */
    boolean hasGapToCheck(Range<Token> slice)
    {
        for (PendingEntry entry : pending())
        {
            if (isGap(entry) && entry.source() == null && slice.intersects(entry.ranges()))
                return true;
        }
        return false;
    }

    private static boolean isGap(PendingEntry entry)
    {
        return entry.cause().is(PendingEntry.Cause.GAP);
    }

    /**
     * The build does not wait for the records: one that a crash loses is work for the next start.
     */
    @Override
    public void built(Range<Token> slice, boolean isWhole, Set<SSTableId> read, Begin begun)
    {
        try
        {
            synchronized (this)
            {
                if (isClosed)
                    return;
                Set<SSTableId> built = journal.read(JournalState::pendingSources);
                built.retainAll(read);
                // also when a part of this fails: a later change then makes up for it
                isReportStale = true;
                if (!built.isEmpty())
                    journal.append(new JournalRecord.Built(CodedValue.of(JournalRecord.BuiltKind.SOURCE_SCAN), TARGET,
                                                           List.of(slice), List.copyOf(built), begun.sequence));
                if (isWhole)
                {
                    recordRangeBuilt(slice, begun.sequence);
                    lastRead.merge(slice, begun.order, Math::max);
                }
                sourcesChanged();
            }
        }
        catch (Throwable t)
        {
            // the entries stay
            notRecorded("The build of " + slice, t);
        }
    }

    /**
     * The table was found without a row while the index listened to it: there was nothing to build. An sstable that
     * came after the look is not read by it, also when a compaction has replaced it since.
     *
     * @param looked given by {@link #look} before the look at the table
     */
    void tableIsEmpty(long looked)
    {
        try
        {
            Token minimum = table.getPartitioner().getMinimumToken();
            Range<Token> ring = new Range<>(minimum, minimum);
            synchronized (this)
            {
                if (!isClosed)
                {
                    // the rows are read, also when this cannot be recorded: a later change then makes up for it
                    lastRead.clear();
                    lastRead.put(ring, looked);
                    isReportStale = true;
                    recordRangeBuilt(ring, nextSequence());
                    report();
                }
            }
        }
        catch (Throwable t)
        {
            notRecorded("The absence of rows", t);
        }
    }

    /**
     * The shards were emptied, and what they had for the entries before the sequence is gone: the next builds end the
     * ranges to check among them.
     *
     * @param before the {@link #nextSequence} before the shards were emptied
     */
    synchronized void emptied(long before)
    {
        emptiedBefore = before;
    }

    /**
     * Records first which sstables have left the table: no notification tells that the last reference to one is given
     * back.
     *
     * @return as {@link #hasRangesToCheck}, but for the ranges that the shards were emptied after
     */
    synchronized boolean recordGoneAndNeedsCheck()
    {
        if (isClosed)
            return false;
        try
        {
            sourcesChanged();
        }
        catch (Throwable t)
        {
            notRecorded("The sstables that have left the table", t);
        }
        long since = emptiedBefore;
        return journal.read(state -> state.hasRangesToCheck(TARGET, since));
    }

    /** @return whether the shards may hold documents of rows that the table lacks */
    boolean hasRangesToCheck()
    {
        return journal.read(state -> state.hasRangesToCheck(TARGET, 0));
    }

    /** Guarded by this. */
    private void recordRangeBuilt(Range<Token> range, long begun)
    {
        if (emptiedBefore > 0 && hasRangesToCheck())
        {
            journal.append(new JournalRecord.Built(CodedValue.of(JournalRecord.BuiltKind.RANGE_BUILD), TARGET,
                                                   List.of(range), List.of(), Math.min(emptiedBefore, begun)));
            // a replay does not know that the drops have ended, and leaves their ranges to check
            if (!hasRangesToCheck())
                journal.requireNewFiles();
        }
        journal.append(state -> {
            List<Range<Token>> built = state.withoutThoseToCheck(TARGET, List.of(range));
            return built.isEmpty() ? null
                                   : new JournalRecord.Built(CodedValue.of(JournalRecord.BuiltKind.RANGE_BUILD),
                                                             TARGET, built, List.of(), begun);
        });
    }

    /** Nothing is written from now on, and nothing is referenced. */
    synchronized void close()
    {
        isClosed = true;
        arriving.clear();
        inTableSince.clear();
        for (Ref<SSTableReader> reference : references.values())
            reference.release();
        references.clear();
    }

    /** @return what the index lacks, see {@link LiveShards#pending} */
    List<PendingEntry> pending()
    {
        return journal.read(state -> state.pendingOf(TARGET));
    }

    /** @return the ids of the pending sstables that no build was given */
    @VisibleForTesting
    synchronized Set<SSTableId> arriving()
    {
        return new HashSet<>(arriving.keySet());
    }

    /** @return the ids of the sstables referenced */
    @VisibleForTesting
    synchronized Set<SSTableId> referenced()
    {
        return new HashSet<>(references.keySet());
    }

    /** Tokens to check, for the rows of an sstable that has left the table. */
    private static final class Unread
    {
        final PendingEntry.Cause cause;
        final TokenIntervals tokens;
        /** As {@link #inTableSince}. */
        final long since;

        Unread(PendingEntry toCheck, long since)
        {
            this(toCheck.cause().known(), UnbuiltRanges.tokensOf(toCheck.ranges()), since);
        }

        Unread(PendingEntry.Cause cause, TokenIntervals tokens, long since)
        {
            this.cause = cause;
            this.tokens = tokens;
            this.since = since;
        }
    }

    /**
     * How long the rewrites of the sstables of a table may wait for their records: {@code flush_wait_timeout} in all,
     * and a tenth of the time that passes. Scrub, cleanup, {@code upgradesstables}, garbage collection and relocation
     * have a transaction, and so a wait, for each sstable: thousands of them are held up at most that much by a slow
     * disk, and not at all once the budget is spent.
     */
    @VisibleForTesting
    static final class WaitBudget
    {
        private static final int SHARE = 10;

        private final Clock clock;
        /** The waits that the time has not paid back yet. Guarded by this. */
        private long spent;
        /** When {@link #spent} was computed. Guarded by this. */
        private long computedAt;

        WaitBudget(Clock clock)
        {
            this.clock = clock;
            this.computedAt = clock.nanoTime();
        }

        long now()
        {
            return clock.nanoTime();
        }

        /** @return how long a rewrite may wait now, in nanoseconds */
        synchronized long available(long timeoutNanos)
        {
            payBack();
            return Math.max(0, timeoutNanos - spent);
        }

        synchronized void waited(long startedAt)
        {
            payBack();
            spent += Math.max(0, computedAt - startedAt);
        }

        /** Guarded by this. */
        private void payBack()
        {
            long now = clock.nanoTime();
            spent = Math.max(0, spent - (now - computedAt) / SHARE);
            computedAt = now;
        }
    }
}
