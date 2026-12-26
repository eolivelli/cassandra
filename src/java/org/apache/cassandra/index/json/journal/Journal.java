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

package org.apache.cassandra.index.json.journal;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.LongSupplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.TimeUUID;

/**
 * The journal of the JSON indexes of a table: the {@link JournalState} in memory, and its files in two copies, on two
 * data directories, or in two files of a single one. A caller changes the state and hands the record to the copies
 * under one lock; the {@link JournalDisk} threads write and sync them, and a record is durable once every copy in use
 * has synced it. Callers never touch the disk, and the waits are bounded.
 * <p>
 * Every new file starts with a checkpoint of the state in memory, which holds every record handed before it: after a
 * failed write or sync, a record too large for a frame, an undone switch, a rotation. The checkpoint has the sequence
 * of the last record it holds, except at the opening and after an undone switch, where it takes one of its own. No
 * checkpoint is written while a switch waits. An {@code abort} record for each open transaction that had one follows
 * the checkpoint, in the new file before its sync, and is handed to the other copies as any record.
 * <p>
 * A copy that has not synced a record {@code flush_wait_timeout} after it was handed to its thread is dropped, and so
 * is a copy whose directory failed; the journal then goes on with the other one, and adds a copy on another directory
 * when there is one. With no copy left the journal is unavailable: the state goes on in memory, no caller waits, a
 * switch is refused, except a disable, a {@code pause} and its {@code resume}, and new files are tried with back-off.
 */
public final class Journal implements AutoCloseable
{
    private static final Logger logger = LoggerFactory.getLogger(Journal.class);

    static final long MIN_RETRY_NANOS = TimeUnit.SECONDS.toNanos(1);
    static final long MAX_RETRY_NANOS = TimeUnit.MINUTES.toNanos(1);
    /** A copy that fails again before it was written for this long waits longer for its next try. */
    static final long HEALTHY_NANOS = TimeUnit.MINUTES.toNanos(1);
    private static final int COPIES = 2;
    private static final long CHECK_NANOS = TimeUnit.MILLISECONDS.toNanos(JournalDisks.CHECK_PERIOD_MILLIS);

    /** What the caller of a record waits for. */
    public enum RecordClass
    {
        /** It waits until the record is durable, and the change is undone when it cannot be. */
        SWITCH,
        /** It waits at most for its own budget; the record stays queued. */
        NOTE,
        /** It does not wait, and the record has no sync of its own. */
        LAZY;

        public static RecordClass of(JournalRecord record)
        {
            if (record instanceof JournalRecord.GenerationChange || record instanceof JournalRecord.Shards
                || record instanceof JournalRecord.SettingsChange)
                return SWITCH;
            if (record instanceof JournalRecord.Abort || record instanceof JournalRecord.Confirmed)
                return LAZY;
            if (record instanceof JournalRecord.Retired)
                return ((JournalRecord.Retired) record).kind().known() == JournalRecord.RetiredKind.BOOTS ? NOTE : LAZY;
            return NOTE;
        }
    }

    /** What became of a switch. */
    public enum SwitchResult
    {
        /** The state holds the change and it is durable. */
        DURABLE,
        /**
         * The state holds the change, a disable, a {@code pause} or its {@code resume}, but it is not durable: it may
         * not survive a restart.
         */
        IN_MEMORY,
        /** The change was not made, and no file holds it. */
        REFUSED,
        /**
         * The change was made and undone. The files may still hold it: see {@link #checkNoUndoneSwitchOnDisk}.
         */
        UNDONE;

        /** @return whether the state holds the change */
        public boolean isApplied()
        {
            return this == DURABLE || this == IN_MEMORY;
        }
    }

    /** What the header of every file of the journal says, but its number and the sequence of its checkpoint. */
    public static final class Identity
    {
        final TableId tableId;
        final String nonce;
        final String definitionHash;
        final int bootCounter;

        public Identity(TableId tableId, String nonce, String definitionHash, int bootCounter)
        {
            this.tableId = Objects.requireNonNull(tableId);
            this.nonce = Objects.requireNonNull(nonce);
            this.definitionHash = Objects.requireNonNull(definitionHash);
            this.bootCounter = bootCounter;
        }
    }

    /** A data directory of the table, and the directory of the journal there. */
    public static final class Location
    {
        final Path dataDirectory;
        final Path directory;

        /**
         * @param dataDirectory the data directory, whose thread writes the copy
         * @param directory {@code json_index/<nonce>/journal} under the directory of the table there
         */
        public Location(Path dataDirectory, Path directory)
        {
            this.dataDirectory = Objects.requireNonNull(dataDirectory);
            this.directory = Objects.requireNonNull(directory);
            if (!directory.startsWith(dataDirectory) || directory.equals(dataDirectory))
                throw new IllegalArgumentException(directory + " is not below " + dataDirectory);
        }

        /** @return what names the copy: the two of a single directory fail apart */
        private Path copy(String name)
        {
            return name.isEmpty() ? directory : directory.resolve(name);
        }

        @Override
        public String toString()
        {
            return directory.toString();
        }
    }

    /** What a copy writes at the start of a new file. */
    final class Snapshot
    {
        final long fileNumber;
        final long sequence;
        final long durable;
        final long wallClock;
        final Checkpoint checkpoint;
        /** What follows the checkpoint before any other record. */
        final List<JournalEntry> aborts;

        Snapshot(long fileNumber, long sequence, long durable, long wallClock, Checkpoint checkpoint,
                 List<JournalEntry> aborts)
        {
            this.fileNumber = fileNumber;
            this.sequence = sequence;
            this.durable = durable;
            this.wallClock = wallClock;
            this.checkpoint = checkpoint;
            this.aborts = aborts;
        }

        /**
         * @return a header with a salt of its own
         */
        JournalHeader header()
        {
            return JournalHeader.forNewFile(checkpoint.settings().formatWritten(), identity.tableId, identity.nonce,
                                            identity.definitionHash, fileNumber, identity.bootCounter, sequence);
        }

        long lastSequence()
        {
            return sequence + aborts.size();
        }
    }

    /** The last failure of a copy whose new file failed: it is tried again after a back-off. */
    private static final class Failed
    {
        final long retryAt;
        final long backoff;
        /** Whether the copy is written again, and since when. */
        boolean isWritten;
        long writtenSince;

        Failed(long retryAt, long backoff)
        {
            this.retryAt = retryAt;
            this.backoff = backoff;
        }
    }

    private final Identity identity;
    private final JournalState state;
    private final List<Location> locations;
    private final JournalDisks disks;
    private final Clock clock;
    private final long fileSize;
    private final LongSupplier timeoutNanos;

    // guarded by this
    private final List<JournalCopy> copies = new ArrayList<>(COPIES);
    /** The copies removed whose threads have not closed their files yet. */
    private final Set<JournalCopy> closing = new HashSet<>();
    private final Map<Path, Failed> failed = new HashMap<>();
    /** Why a copy failed last, or why the journal is broken; null when nothing failed. */
    @Nullable
    private Throwable lastFailure;
    private long nextFileNumber;
    private boolean isOpen;
    private boolean isClosed;
    /** Set when no copy is left, until one has written a new file. */
    private boolean isUnavailable;
    /**
     * Set for good by an error in a change of the state, which may lack something that happened: nothing is written
     * from it any more, and the next start reads the files.
     */
    private boolean isBroken;
    /** Whether the checkpoint of the opening has not taken its own sequence yet. */
    private boolean isOwnSequenceNeeded;
    /** The sequence of the checkpoint that follows the last undone switches, 0 before. */
    private long undoneBefore;
    /** The switches undone whose caller does not know it yet. */
    private final Set<Long> undone = new HashSet<>();

    private volatile long durable;
    private volatile Runnable availabilityListener = () -> {};

    /**
     * @param state the state read at startup, or that of a new index
     * @param firstFileNumber above the number of every file in every directory of the table
     * @param locations the data directories of the table, in the order of the configuration
     * @param fileSize {@code journal_file_size}
     * @param timeoutNanos {@code flush_wait_timeout}, read at each use
     */
    public Journal(Identity identity,
                   JournalState state,
                   long firstFileNumber,
                   List<Location> locations,
                   JournalDisks disks,
                   long fileSize,
                   LongSupplier timeoutNanos)
    {
        if (locations.isEmpty())
            throw new IllegalArgumentException("No data directory");
        this.identity = identity;
        this.state = state;
        this.nextFileNumber = Ids.check(firstFileNumber);
        this.locations = List.copyOf(locations);
        this.disks = disks;
        this.clock = disks.clock();
        this.fileSize = fileSize;
        this.timeoutNanos = timeoutNanos;
        this.durable = state.lastSequence();
    }

    /**
     * Writes the first file of each copy: a checkpoint of the state with a sequence of its own. Waits until each copy
     * has written it or failed, at most {@code flush_wait_timeout}.
     *
     * @return the number of copies written
     * @throws IOException when no copy could be written, with the reason: the journal is closed
     */
    public int open() throws IOException
    {
        long timeout = timeoutNanos.getAsLong();
        Throwable failure;
        start();
        synchronized (this)
        {
            await(this::isOpened, deadline(timeout));
            int written = 0;
            for (JournalCopy copy : copies)
            {
                if (copy.isReady())
                    written++;
            }
            if (written > 0)
                return written;
            failure = lastFailure;
        }
        close();
        throw new IOException("No copy of the journal of " + identity.tableId + " could be written in " + locations +
                              " within " + TimeUnit.NANOSECONDS.toMillis(timeout) + " ms: " +
                              (failure == null ? "the disks did not answer" : failure), failure);
    }

    /**
     * Asks the threads for the first files, without waiting.
     */
    @VisibleForTesting
    synchronized void start()
    {
        if (isOpen || isClosed)
            throw new IllegalStateException("Opened twice");
        isOpen = true;
        isOwnSequenceNeeded = true;
        disks.register(this);
        addCopies(clock.nanoTime());
    }

    private boolean isOpened()
    {
        for (JournalCopy copy : copies)
        {
            if (!copy.isReady() && !copy.isDropped())
                return false;
        }
        return true;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // records

    /**
     * Applies a note or a lazy record and hands it to the copies, without waiting. A transaction above the size of a
     * frame is handed in parts, which take consecutive sequences.
     *
     * @return the sequence of the record, that of its last part, for {@link #awaitDurable}
     */
    public long append(JournalRecord record)
    {
        RecordClass recordClass = RecordClass.of(record);
        if (recordClass == RecordClass.SWITCH)
            throw new IllegalArgumentException("A switch is written by writeSwitch: " + record);
        record = withEntriesCut(record);
        List<JournalRecord.TransactionRecord> parts = record instanceof JournalRecord.TransactionRecord
                                                      ? TransactionParts.split((JournalRecord.TransactionRecord) record)
                                                      : null;
        boolean isTooLarge = parts == null && isTooLarge(record);
        synchronized (this)
        {
            checkOpen();
            return handOut(record, parts, recordClass, isTooLarge).sequence();
        }
    }

    /**
     * As {@link #append(JournalRecord)}, for a small record made from the state it is applied to.
     *
     * @param record makes the record under the lock of the journal, or gives {@code null} for none; it must not wait
     * @return the sequence of the record, 0 without one
     */
    public synchronized long append(Function<JournalState, JournalRecord> record)
    {
        JournalRecord made = record.apply(state);
        return made == null ? 0 : append(made);
    }

    /**
     * Applies a note and waits until it is durable, at most for the timeout.
     *
     * @return whether it is durable; the record stays queued anyway
     */
    public boolean note(JournalRecord record, long timeoutNanos)
    {
        return awaitDurable(append(record), timeoutNanos, false);
    }

    /**
     * Applies a switch and waits until it is durable. When it cannot be made durable it is undone: the state becomes
     * what the other records alone give, but for a disable, of the index or of its reads, a {@code pause} and its
     * {@code resume}, which stay in memory. While the journal is unavailable a switch is refused at once, but those.
     * It waits at most for two timeouts: one until the copies can take the switch, one until they have synced it.
     * <p>
     * The files may hold an undone switch until the copies have written the next ones: a crash meanwhile may bring it
     * back. After {@link SwitchResult#UNDONE} the caller deletes nothing that the switch names, the files it was to
     * replace nor its new ones, before {@link #sync} returns true; {@link #checkNoUndoneSwitchOnDisk} enforces it.
     * An exception must be treated as {@link SwitchResult#UNDONE}.
     */
    public SwitchResult writeSwitch(JournalRecord record)
    {
        if (RecordClass.of(record) != RecordClass.SWITCH)
            throw new IllegalArgumentException("Not a switch: " + record);
        if (record instanceof JournalRecord.SettingsChange)
        {
            FormatVersion format = ((JournalRecord.SettingsChange) record).settings().formatWritten();
            if (!format.isReadable())
                throw new IllegalArgumentException("This release does not write the format " + format);
        }
        record = withEntriesCut(record);
        if (isTooLarge(record))
        {
            // a checkpoint cannot hold it while it waits
            logger.error("A switch of the journal of {} is above the size of a frame, it is refused: {}",
                         identity.tableId, record.type());
            return SwitchResult.REFUSED;
        }
        synchronized (this)
        {
            checkOpen();
            // a copy that must write a checkpoint first would wait for this switch, and the switch for the copy
            await(() -> isUnavailable || isClosed || canWriteSwitch(), switchDeadline());
            checkOpen();
            if (!canWriteSwitch())
                check();
            boolean isKept = isKeptInMemory(record);
            if (isUnavailable || !canWriteSwitch())
            {
                if (!isKept)
                    return SwitchResult.REFUSED;
                // the next checkpoint holds what an undo keeps of it
                long sequence = apply(record, 1).sequence();
                undoWaiting();
                undone.remove(sequence);
                return SwitchResult.IN_MEMORY;
            }
            // the timeout of the copies starts here too
            long deadline = switchDeadline();
            long sequence = state.lastSequence() + 1;
            try
            {
                handOut(record, null, RecordClass.SWITCH, false);
            }
            catch (Throwable t)
            {
                undone.remove(sequence);
                throw t;
            }
            await(() -> durable >= sequence || undone.contains(sequence) || isBroken || isClosed, deadline);
            if (durable < sequence)
                check();
            if (durable < sequence && !undone.contains(sequence))
                undoWaiting();
            if (!undone.remove(sequence) && durable >= sequence)
                return SwitchResult.DURABLE;
            return isKept ? SwitchResult.IN_MEMORY : SwitchResult.UNDONE;
        }
    }

    /** Just after the one of the copies, for a record handed now. */
    private long switchDeadline()
    {
        return deadline(timeoutNanos.getAsLong() + CHECK_NANOS);
    }

    private long deadline(long timeoutNanos)
    {
        // the times are compared by their difference
        return clock.nanoTime() + Math.min(timeoutNanos, Long.MAX_VALUE / 2);
    }

    /**
     * For what deletes files of shards: a start must not find a switch, undone since, that names them.
     *
     * @throws IllegalStateException when the files of the journal may hold an undone switch: {@link #sync} must return
     * true first
     */
    public synchronized void checkNoUndoneSwitchOnDisk()
    {
        if (durable < undoneBefore)
            throw new IllegalStateException("The files of the journal of " + identity.tableId + " may hold a switch " +
                                            "undone before " + undoneBefore + ", only " + durable + " is durable: " +
                                            "nothing it names can be deleted");
    }

    /**
     * @return whether a copy goes on in the file it has, or in the one it is writing, and every copy that counts for
     * the durability does
     */
    @VisibleForTesting
    synchronized boolean canWriteSwitch()
    {
        boolean isAny = false;
        for (JournalCopy copy : copies)
        {
            if (!copy.isCheckpointComing())
                isAny = true;
            else if (copy.isReady())
                return false;
        }
        return isAny;
    }

    /**
     * @param isOneCopyEnough whether one copy that has synced the record ends the wait
     * @return whether the record is durable, or synced by a copy when that is enough; false at once when the journal
     * is unavailable
     */
    public synchronized boolean awaitDurable(long sequence, long timeoutNanos, boolean isOneCopyEnough)
    {
        BooleanSupplier isSynced = () -> durable >= sequence || isOneCopyEnough && isSyncedByOne(sequence);
        await(() -> isSynced.getAsBoolean() || isUnavailable || isClosed, deadline(timeoutNanos));
        // a copy that holds the others back is dropped here too, not only by the periodic check
        if (!isSynced.getAsBoolean())
            check();
        return isSynced.getAsBoolean();
    }

    /**
     * @param byOne whether one copy that has synced the record is enough
     * @return whether the record is durable now, or synced by a copy when that is enough
     */
    public boolean isSynced(long sequence, boolean byOne)
    {
        if (durable >= sequence)
            return true;
        if (!byOne)
            return false;
        synchronized (this)
        {
            return isSyncedByOne(sequence);
        }
    }

    /**
     * @param listener called when {@link #isAvailable} changes, but for the close, under the lock of the journal: it
     * must neither wait nor take a lock. Before the opening
     */
    public void listenToAvailability(Runnable listener)
    {
        availabilityListener = listener;
    }

    private boolean isSyncedByOne(long sequence)
    {
        for (JournalCopy copy : copies)
        {
            if (copy.isReady() && copy.synced() >= sequence)
                return true;
        }
        return false;
    }

    /**
     * Applies a record and hands it to the copies, under the lock.
     *
     * @param parts the parts that a transaction is written in, or {@code null}
     * @param isTooLarge whether the record does not fit in a frame: a new file holds it
     */
    JournalEntry handOut(JournalRecord record, @Nullable List<JournalRecord.TransactionRecord> parts,
                         RecordClass recordClass, boolean isTooLarge)
    {
        JournalEntry entry = apply(record, parts == null ? 1 : parts.size());
        if (isBroken)
            return entry;
        try
        {
            if (copies.isEmpty())
                addCopies(clock.nanoTime());
            else
                enqueue(new JournalCopy.Queued(entry, parts, recordClass, isTooLarge, clock.nanoTime()));
            return entry;
        }
        catch (Throwable t)
        {
            // the state holds the record, a copy may not: the checkpoints of new files stand for it
            try
            {
                for (JournalCopy copy : copies)
                    copy.requireNewFile();
                afterLoss();
            }
            catch (Throwable next)
            {
                broken(next);
                t.addSuppressed(next);
            }
            throw t;
        }
    }

    /**
     * Applies a record to the state. One that the state refuses changes nothing; any other failure breaks the journal.
     */
    private JournalEntry apply(JournalRecord record, int parts)
    {
        state.check(record);
        try
        {
            return state.append(record, parts, durable, clock.currentTimeMillis());
        }
        catch (Throwable t)
        {
            broken(t);
            throw t;
        }
    }

    /**
     * The state may lack something that happened. No copy is written any more until the node starts again, from the
     * files, and the switches that wait are undone.
     */
    private void broken(Throwable cause)
    {
        if (isBroken)
            return;
        // first, and without an allocation: whatever fails below, nothing more becomes durable
        isBroken = true;
        isUnavailable = true;
        lastFailure = cause;
        try
        {
            logger.error("The journal of {} failed, nothing is written to it until a restart", identity.tableId,
                         cause);
            for (JournalCopy copy : new ArrayList<>(copies))
                remove(copy);
            undoWaiting();
            availabilityListener.run();
        }
        catch (Throwable t)
        {
            if (t != cause)
                cause.addSuppressed(t);
        }
        finally
        {
            notifyAll();
        }
    }

    private void enqueue(JournalCopy.Queued queued)
    {
        for (JournalCopy copy : copies)
            copy.enqueue(queued);
    }

    /**
     * A transaction is cut in parts that fit.
     */
    private static boolean isTooLarge(JournalRecord record)
    {
        return !(record instanceof JournalRecord.TransactionRecord)
               && RecordSerializer.serialize(record).remaining() > JournalFormat.MAX_PAYLOAD_BYTES;
    }

    /**
     * Whether an undo keeps the whole record in memory: a disable, of the index or of its reads, a {@code pause} or its
     * {@code resume}, and nothing else.
     */
    private boolean isKeptInMemory(JournalRecord record)
    {
        if (!(record instanceof JournalRecord.SettingsChange))
            return false;
        Settings now = state.settings();
        Settings next = ((JournalRecord.SettingsChange) record).settings();
        boolean isEnable = now.isDisabled() && !next.isDisabled() || now.areReadsDisabled() && !next.areReadsDisabled();
        return !isEnable && next.overrides().equals(now.overrides())
               && next.formatWritten().equals(now.formatWritten());
    }

    /**
     * Cuts the pending entries of more than {@link JournalState#MAX_ENTRY_RANGES} ranges in several, which the state
     * merges again.
     */
    @VisibleForTesting
    static JournalRecord withEntriesCut(JournalRecord record)
    {
        if (record instanceof JournalRecord.Drop)
        {
            JournalRecord.Drop drop = (JournalRecord.Drop) record;
            List<PendingEntry> entries = cut(drop.entries());
            return entries == null ? record : new JournalRecord.Drop(drop.transaction(), drop.ids(), entries);
        }
        if (record instanceof JournalRecord.Shards)
        {
            JournalRecord.Shards shards = (JournalRecord.Shards) record;
            List<PendingEntry> entries = cut(shards.entries());
            return entries == null ? record : new JournalRecord.Shards(shards.removed(), shards.added(),
                                                                       shards.generationSwitched(), entries,
                                                                       shards.moved());
        }
        if (record instanceof JournalRecord.Truncate)
        {
            JournalRecord.Truncate truncate = (JournalRecord.Truncate) record;
            List<PendingEntry> entries = cut(truncate.entries());
            return entries == null ? record : new JournalRecord.Truncate(truncate.step(),
                                                                         truncate.truncatedAt(), truncate.sstables(),
                                                                         entries, truncate.removed(),
                                                                         truncate.added(), truncate.retired());
        }
        return record;
    }

    /**
     * @return the entries cut, or {@code null} when none has too many ranges
     */
    @Nullable
    private static List<PendingEntry> cut(List<PendingEntry> entries)
    {
        boolean isCut = false;
        for (PendingEntry entry : entries)
            isCut |= entry.ranges().size() > JournalState.MAX_ENTRY_RANGES;
        if (!isCut)
            return null;
        List<PendingEntry> cut = new ArrayList<>(entries.size() + 1);
        for (PendingEntry entry : entries)
        {
            List<Range<Token>> ranges = entry.ranges();
            if (ranges.size() <= JournalState.MAX_ENTRY_RANGES)
            {
                cut.add(entry);
                continue;
            }
            for (int from = 0; from < ranges.size(); from += JournalState.MAX_ENTRY_RANGES)
            {
                int to = Math.min(ranges.size(), from + JournalState.MAX_ENTRY_RANGES);
                cut.add(new PendingEntry(entry.target(), ranges.subList(from, to), entry.source(), entry.mode(),
                                         entry.cause(), entry.report(), entry.since()));
            }
        }
        return cut;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // changes of the state without a record

    public synchronized boolean endTransaction(TimeUUID transaction, boolean isCommitted, Set<SSTableId> live)
    {
        try
        {
            return state.endTransaction(transaction, isCommitted, live);
        }
        catch (Throwable t)
        {
            broken(t);
            throw t;
        }
    }

    public synchronized void sstablesAdded(Collection<SSTableId> ids)
    {
        try
        {
            state.sstablesAdded(ids);
        }
        catch (Throwable t)
        {
            broken(t);
            throw t;
        }
    }

    public synchronized void markGap(long epoch, long shard, List<Range<Token>> ranges)
    {
        try
        {
            state.markGap(epoch, shard, ranges);
        }
        catch (Throwable t)
        {
            broken(t);
            throw t;
        }
    }

    public synchronized void resolve(Set<SSTableId> live)
    {
        state.resolve(live);
    }

    public synchronized List<Gap> gaps(long epoch)
    {
        return state.gaps(epoch);
    }

    /**
     * Reads the state under the lock of the journal; the function must not keep what it reads, nor wait.
     */
    public synchronized <T> T read(Function<JournalState, T> reader)
    {
        return reader.apply(state);
    }

    /**
     * @return whether a switch waits to be durable: no window starts meanwhile
     */
    public synchronized boolean isSwitchWaiting()
    {
        return !state.waitingSwitches().isEmpty();
    }

    /**
     * @return the highest sequence that every copy in use has synced
     */
    public long durableSequence()
    {
        return durable;
    }

    /**
     * @return whether the records can become durable; else the indexes of the table are not queryable. False for good
     * after an error in a change of the state
     */
    public synchronized boolean isAvailable()
    {
        return isOpen && !isClosed && !isUnavailable;
    }

    /**
     * @return for an operator, why the journal is not {@linkplain #isAvailable available}, with the last error;
     * {@code null} when it is
     */
    @Nullable
    public synchronized String failure()
    {
        if (isAvailable())
            return null;
        if (isBroken)
            return "The journal of the index failed and is not written any more, see the log: restart the node, or " +
                   "drop the index and create it again (" + lastFailure + ')';
        return "The journal of the index cannot be written, its files are tried again (" + lastFailure + ')';
    }

    /**
     * Makes every record handed durable, the lazy ones too, and the undo of every switch undone: before the node stops,
     * and before files that an undone switch names are deleted.
     *
     * @return whether they are; false while the journal is unavailable
     */
    public boolean sync(long timeoutNanos)
    {
        return awaitDurable(requestSync(), timeoutNanos, false);
    }

    /**
     * @return the sequence of the last record
     */
    @VisibleForTesting
    synchronized long requestSync()
    {
        long last = state.lastSequence();
        for (JournalCopy copy : copies)
            copy.requestSync(last);
        return last;
    }

    /**
     * @return whether the switch is undone and its caller does not know it yet
     */
    @VisibleForTesting
    synchronized boolean isUndone(long sequence)
    {
        return undone.contains(sequence);
    }

    @VisibleForTesting
    synchronized List<JournalCopy> copies()
    {
        return new ArrayList<>(copies);
    }

    // ---------------------------------------------------------------------------------------------------------------
    // the copies

    /**
     * Drops the copies that have not synced a record in time, or whose thread is stuck, and adds copies where some
     * are missing.
     */
    public synchronized void check()
    {
        if (!isOpen || isClosed || isBroken)
            return;
        long now = clock.nanoTime();
        long timeout = timeoutNanos.getAsLong();
        for (JournalCopy copy : new ArrayList<>(copies))
        {
            // one that waits for a switch to write its checkpoint is held by the other copy
            boolean isHeld = copy.isCheckpointNeeded() && !state.waitingSwitches().isEmpty();
            if (copy.disk.isStuck(timeout) || !isHeld && copy.isLate(now, timeout))
            {
                logger.error("The journal copy of {} in {} has not synced a record in {} ms, it is dropped",
                             identity.tableId, copy.directory, TimeUnit.NANOSECONDS.toMillis(timeout));
                lastFailure = new IOException(copy.directory + " did not answer in " +
                                              TimeUnit.NANOSECONDS.toMillis(timeout) + " ms");
                remove(copy);
            }
        }
        afterLoss();
        addCopies(now);
    }

    private void remove(JournalCopy copy)
    {
        copies.remove(copy);
        Failed failure = failed.get(copy.key());
        if (failure != null)
            failure.isWritten = false;
        closing.add(copy);
        copy.drop();
        notifyAll();
    }

    /** Called by the thread of a copy that is dropped, once its file is closed. */
    synchronized void closed(JournalCopy copy)
    {
        if (closing.remove(copy))
            notifyAll();
    }

    /**
     * Called by the thread of a copy whose directory failed: it cannot write a new file even without its spare file.
     */
    synchronized void copyFailed(JournalCopy copy, Throwable cause)
    {
        if (!copies.contains(copy))
            return;
        logger.error("The journal copy of {} in {} failed, it is dropped", identity.tableId, copy.directory, cause);
        lastFailure = cause;
        long now = clock.nanoTime();
        Path key = copy.key();
        Failed before = failed.get(key);
        boolean isFirst = before == null || before.isWritten && now - before.writtenSince >= HEALTHY_NANOS;
        long backoff = isFirst ? MIN_RETRY_NANOS : Math.min(MAX_RETRY_NANOS, before.backoff * 2);
        failed.put(key, new Failed(now + backoff, backoff));
        remove(copy);
        afterLoss();
        addCopies(now);
    }

    /**
     * Called by the thread of a copy whose file failed, before it writes a new one.
     */
    synchronized void fileLost()
    {
        afterLoss();
    }

    /**
     * When no copy can make the switches that wait durable, they are undone, and the copies write new files.
     */
    private void afterLoss()
    {
        if (isBroken)
            return;
        if (copies.isEmpty() && !isUnavailable && isOpen && !isClosed)
        {
            isUnavailable = true;
            logger.error("No copy of the journal of {} can be written, new files are tried again", identity.tableId);
            availabilityListener.run();
        }
        updateDurable();
        for (JournalCopy copy : copies)
        {
            if (!copy.isCheckpointNeeded())
                return;
        }
        undoWaiting();
    }

    /**
     * Undoes every switch that waits. The files that hold them are not written again: every copy writes a new file,
     * whose checkpoint has a sequence of its own.
     */
    private void undoWaiting()
    {
        List<Long> waiting = state.waitingSwitches();
        if (waiting.isEmpty())
            return;
        logger.warn("The switches of the journal of {} at {} cannot be made durable, they are undone",
                    identity.tableId, waiting);
        // told to the callers even when the undo fails
        undone.addAll(waiting);
        undoneBefore = state.lastSequence() + 1;
        try
        {
            for (int i = waiting.size() - 1; i >= 0; i--)
                state.undo(waiting.get(i));
            // taken now, so that a caller can wait for the file that no longer holds the switches
            state.checkpointSequence(undoneBefore);
        }
        catch (Throwable t)
        {
            broken(t);
            throw t;
        }
        long now = clock.nanoTime();
        for (JournalCopy copy : copies)
        {
            copy.requireNewFile();
            copy.freed(now);
        }
        notifyAll();
    }

    /**
     * Adds copies up to two, on the directories in use: two directories, or two files in a single one.
     */
    private void addCopies(long now)
    {
        if (!isOpen || isClosed || isBroken)
            return;
        if (locations.size() == 1)
        {
            Location location = locations.get(0);
            for (String name : new String[]{ "a", "b" })
            {
                if (isUsable(location, name, now) && !isUsed(location, name))
                    add(location, name);
            }
            return;
        }
        for (Location location : locations)
        {
            if (copies.size() >= COPIES)
                return;
            if (isUsable(location, "", now) && !isUsed(location, ""))
                add(location, "");
        }
    }

    private boolean isUsable(Location location, String name, long now)
    {
        Failed failure = failed.get(location.copy(name));
        if (failure != null && now - failure.retryAt < 0)
            return false;
        return !disks.disk(location.dataDirectory).isStuck(timeoutNanos.getAsLong());
    }

    private boolean isUsed(Location location, String name)
    {
        for (JournalCopy copy : copies)
        {
            if (copy.directory.equals(location.directory) && copy.name.equals(name))
                return true;
        }
        return false;
    }

    private void add(Location location, String name)
    {
        JournalCopy copy = new JournalCopy(this, disks.disk(location.dataDirectory), location.directory, name);
        copies.add(copy);
        copy.wakeUp();
    }

    /**
     * Called by the thread of a copy that synced records or wrote a new file.
     */
    synchronized void synced(JournalCopy copy)
    {
        if (isBroken || !copies.contains(copy))
            return;
        Failed failure = failed.get(copy.key());
        if (failure != null && !failure.isWritten)
        {
            failure.isWritten = true;
            failure.writtenSince = clock.nanoTime();
        }
        if (isUnavailable && copy.isReady())
        {
            isUnavailable = false;
            logger.info("The journal of {} is written again in {}", identity.tableId, copy.directory);
            availabilityListener.run();
        }
        updateDurable();
        // the waits for one copy, and that of the opening
        notifyAll();
    }

    private void updateDurable()
    {
        long min = Long.MAX_VALUE;
        for (JournalCopy copy : copies)
        {
            if (copy.isReady())
                min = Math.min(min, copy.synced());
        }
        if (isBroken || min == Long.MAX_VALUE || min <= durable)
            return;
        boolean wasWaiting = !state.waitingSwitches().isEmpty();
        durable = min;
        state.durable(min);
        if (wasWaiting && state.waitingSwitches().isEmpty())
        {
            // the rotations and the new files that waited for the switches
            long now = clock.nanoTime();
            for (JournalCopy other : copies)
                other.freed(now);
        }
    }

    /**
     * Called by the thread of a copy for the checkpoint of its new file, which holds every record handed before it.
     * The {@code abort} records that follow it take their sequences here: the copy writes them in the new file, the
     * others as any record.
     *
     * @return {@code null} while a switch waits, or once the journal is closed or broken
     */
    @Nullable
    synchronized Snapshot snapshot(JournalCopy copy)
    {
        if (isClosed || isBroken || !copies.contains(copy) || !state.waitingSwitches().isEmpty())
            return null;
        if (isOwnSequenceNeeded)
        {
            state.checkpointSequence(state.lastSequence() + 1);
            isOwnSequenceNeeded = false;
        }
        long sequence = state.lastSequence();
        long now = clock.currentTimeMillis();
        Checkpoint checkpoint = state.checkpoint();
        List<JournalEntry> aborts = new ArrayList<>();
        for (TimeUUID transaction : state.abortedTransactions())
            aborts.add(handOut(new JournalRecord.Abort(transaction), null, RecordClass.LAZY, false));
        copy.covered(state.lastSequence());
        return new Snapshot(nextFileNumber++, sequence, Math.min(durable, sequence - 1), now, checkpoint, aborts);
    }

    /**
     * Asks every copy for a new file, whatever the size of the one it has. Its checkpoint has what no record says: the
     * ends of the transactions.
     */
    public synchronized void requireNewFiles()
    {
        for (JournalCopy copy : copies)
            copy.requireNewFile();
    }

    /**
     * @return whether a file of this size, whose checkpoint took this many bytes, is replaced
     */
    boolean isRotationDue(long size, long checkpointBytes)
    {
        return size > fileSize && size > 2 * checkpointBytes;
    }

    long fileSize()
    {
        return fileSize;
    }

    private void checkOpen()
    {
        if (!isOpen || isClosed)
            throw new IllegalStateException("The journal of " + identity.tableId + " is not open");
    }

    /**
     * Waits, under the lock, for a condition that the threads of the copies change, or until the deadline. The wait is
     * bounded and is not interrupted: the state must not keep a switch whose caller has left.
     */
    private void await(BooleanSupplier condition, long deadline)
    {
        boolean isInterrupted = false;
        try
        {
            while (!condition.getAsBoolean())
            {
                long left = deadline - clock.nanoTime();
                if (left <= 0)
                    return;
                try
                {
                    TimeUnit.NANOSECONDS.timedWait(this, Math.min(left, CHECK_NANOS));
                }
                catch (InterruptedException e)
                {
                    isInterrupted = true;
                }
            }
        }
        finally
        {
            if (isInterrupted)
                Thread.currentThread().interrupt();
        }
    }

    /**
     * Stops writing, without waiting: the copies close their files once their threads have ended what they do, see
     * {@link #awaitClosed}. The records that are not durable yet are lost, so {@link #sync} comes first. No file is
     * created once the copies are closed.
     */
    @Override
    public void close()
    {
        synchronized (this)
        {
            if (isClosed)
                return;
            isClosed = true;
            for (JournalCopy copy : new ArrayList<>(copies))
                remove(copy);
        }
        disks.unregister(this);
    }

    /**
     * Waits until the threads have closed the files of a closed journal: its directories can then be deleted or
     * renamed.
     *
     * @return false when a disk still holds one after the time
     */
    public synchronized boolean awaitClosed(long timeoutNanos)
    {
        if (!isClosed)
            throw new IllegalStateException("The journal of " + identity.tableId + " is not closed");
        await(closing::isEmpty, deadline(timeoutNanos));
        return closing.isEmpty();
    }

    @Override
    public String toString()
    {
        return "Journal{" + identity.tableId + '}';
    }
}
