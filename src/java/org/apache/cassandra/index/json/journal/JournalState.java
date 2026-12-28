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

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import javax.annotation.Nullable;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.utils.TimeUUID;

/**
 * The state that the journal of a table logs: what a checkpoint holds, the gaps marked for the open epochs, and the
 * switches that wait to be durable. A replay of the records from a checkpoint ends in the state that applying them in
 * memory gave, the open transactions once a startup has resolved them.
 * <p>
 * A record takes its sequence and changes the state in one call. Nothing here does I/O or waits; the caller holds the
 * lock of the journal's state around every call. A transaction written in parts is applied once, merged, with the
 * sequence of its last part.
 * <p>
 * The pending set holds one entry per target, source or mode, cause and report, with the oldest time of the entries
 * it joins. A checkpoint writes an entry of more than {@link #MAX_ENTRY_RANGES} ranges as several, which the
 * constructor joins again. Each range keeps the sequence of the record that added it or moved it to its target.
 * <p>
 * While a switch ({@code generation}, {@code shards}, {@code settings}) waits to be durable, the state keeps what it
 * was before it and what came since, so that {@link #undo} gives what the other records alone give, and the gap marks
 * for the targets as they were before it.
 */
public final class JournalState
{
    /** The most ranges a checkpoint writes in one pending entry. */
    public static final int MAX_ENTRY_RANGES = 16_384;

    private long sequence;
    private long time;
    private long nextGenerationId;
    private long nextShardId;
    private TreeMap<Long, Generation> generations = new TreeMap<>();
    private TreeMap<Long, Shard> shards = new TreeMap<>();
    private long lowWaterMark;
    private TreeSet<Long> endedEpochs = new TreeSet<>();
    /** By id; never sorted, since an id of an unknown kind has no order. */
    private LinkedHashMap<SSTableId, KnownSSTable> known = new LinkedHashMap<>();
    private LinkedHashMap<Key, Entry> pending = new LinkedHashMap<>();
    @Nullable
    private TruncateMarker truncate;
    private Settings settings;
    private LinkedHashMap<TimeUUID, Open> open = new LinkedHashMap<>();
    /** Open transactions of a type this release does not know: kept and written again, never ended. */
    private List<OpenTransaction> unknownOpen = new ArrayList<>();
    private List<JournalRecord.CheckpointItem> unknownItems;
    /** The new sstables of the open transactions, with the number of transactions that name each. */
    private HashMap<SSTableId, Integer> openOutputs = new HashMap<>();
    /** The new sstables of open transactions that a later record proves were live. */
    private Set<SSTableId> wereLive = new HashSet<>();
    /** The gap marks of the open epochs, by epoch and target, for the targets as they are. */
    private TreeMap<Long, Map<Target, TokenRanges>> marks = new TreeMap<>();
    /** The switches that wait to be durable, oldest first. */
    private final List<Waiting> waiting = new ArrayList<>();

    /**
     * @param sequence that of the checkpoint: the next record has a higher one
     */
    public JournalState(Checkpoint checkpoint, long sequence)
    {
        this.sequence = Ids.check(sequence);
        time = checkpoint.time();
        nextGenerationId = checkpoint.nextGenerationId();
        nextShardId = checkpoint.nextShardId();
        for (Generation generation : checkpoint.generations())
            generations.put(generation.id(), generation);
        for (Shard shard : checkpoint.shards())
            shards.put(shard.id(), shard);
        lowWaterMark = checkpoint.lowWaterMark();
        endedEpochs.addAll(checkpoint.endedEpochs());
        for (KnownSSTable sstable : checkpoint.known())
            known.put(sstable.id(), sstable);
        for (CheckpointEntry entry : checkpoint.pending())
            addEntry(Key.of(entry.entry()), TokenRanges.of(entry.entry().ranges(), entry.sequences()),
                     entry.entry().since());
        truncate = checkpoint.truncate();
        settings = checkpoint.settings();
        for (OpenTransaction transaction : checkpoint.openTransactions())
        {
            if (transaction.record() instanceof JournalRecord.TransactionRecord)
                opened(transaction.sequence(), (JournalRecord.TransactionRecord) transaction.record());
            else
                unknownOpen.add(transaction);
        }
        unknownItems = new ArrayList<>(checkpoint.unknownItems());
    }

    /**
     * A copy of the state without the switches that wait.
     */
    private JournalState(JournalState from)
    {
        replaceBy(from);
        generations = new TreeMap<>(from.generations);
        shards = new TreeMap<>(from.shards);
        endedEpochs = new TreeSet<>(from.endedEpochs);
        known = new LinkedHashMap<>(from.known);
        pending = new LinkedHashMap<>(from.pending);
        open = new LinkedHashMap<>(from.open);
        unknownOpen = new ArrayList<>(from.unknownOpen);
        unknownItems = new ArrayList<>(from.unknownItems);
        openOutputs = new HashMap<>(from.openOutputs);
        wereLive = new HashSet<>(from.wereLive);
        marks = copy(from.marks);
    }

    /**
     * Takes what a copy holds, which is not used any more, but not the switches that wait. It allocates nothing, so it
     * does not fail half way.
     */
    private void replaceBy(JournalState from)
    {
        sequence = from.sequence;
        time = from.time;
        nextGenerationId = from.nextGenerationId;
        nextShardId = from.nextShardId;
        generations = from.generations;
        shards = from.shards;
        lowWaterMark = from.lowWaterMark;
        endedEpochs = from.endedEpochs;
        known = from.known;
        pending = from.pending;
        truncate = from.truncate;
        settings = from.settings;
        open = from.open;
        unknownOpen = from.unknownOpen;
        unknownItems = from.unknownItems;
        openOutputs = from.openOutputs;
        wereLive = from.wereLive;
        marks = from.marks;
    }

    /**
     * Gives the record the next sequences, one per part when it is a transaction written in parts, and applies it. A
     * failure leaves the state as it was before the record.
     *
     * @param parts the number of records the writer writes it in: 1 except for a transaction written in parts
     * @return the record with the sequence it took, that of its last part
     */
    public JournalEntry append(JournalRecord record, int parts, long durableSequence, long wallClock)
    {
        if (parts < 1 || parts > 1 && !(record instanceof JournalRecord.TransactionRecord))
            throw new IllegalArgumentException(parts + " parts for " + record);
        check(record);
        JournalEntry entry = new JournalEntry(sequence + parts, durableSequence, wallClock, record);
        JournalState before = new JournalState(this);
        try
        {
            apply(entry, before);
        }
        catch (Throwable t)
        {
            for (int i = waiting.size() - 1; i >= 0; i--)
            {
                Waiting w = waiting.get(i);
                if (w.sequence == entry.sequence())
                    waiting.remove(i);
                else if (!w.since.isEmpty() && w.since.get(w.since.size() - 1) == entry)
                    w.since.remove(w.since.size() - 1);
            }
            replaceBy(before);
            throw t;
        }
        return entry;
    }

    /**
     * Applies a record with a sequence above that of the last one, as read by a replay. A failure may leave the state
     * half changed.
     */
    public void apply(JournalEntry entry)
    {
        if (entry.sequence() <= sequence)
            throw new IllegalStateException("The record at " + entry.sequence() + " comes after " + sequence);
        check(entry.record());
        apply(entry, isSwitch(entry.record()) ? new JournalState(this) : null);
    }

    /**
     * Refuses, before anything changes, a record that the state cannot take.
     */
    void check(JournalRecord record)
    {
        if (record.type() == JournalRecord.Type.CHECKPOINT || record.type() == JournalRecord.Type.CHECKPOINT_DATA
            || record.type() == JournalRecord.Type.CHECKPOINT_END)
            throw new IllegalArgumentException("A part of a checkpoint is not a record of the state: " + record);
        if (record instanceof JournalRecord.TransactionRecord && !((JournalRecord.TransactionRecord) record).isWhole())
            throw new IllegalArgumentException("A part of a transaction, not the whole one: " + record);
        if (record instanceof JournalRecord.TransactionRecord)
        {
            TimeUUID transaction = ((JournalRecord.TransactionRecord) record).transaction();
            if (open.containsKey(transaction))
                throw new IllegalStateException("The transaction " + transaction + " is already open");
        }
    }

    /**
     * @param before a copy of the state, needed for a switch only
     */
    private void apply(JournalEntry entry, @Nullable JournalState before)
    {
        JournalRecord record = entry.record();
        // the frame says which records were durable when it was written
        durable(entry.durableSequence());
        Waiting switched = isSwitch(record) ? new Waiting(entry.sequence(), record, before) : null;
        for (Waiting w : waiting)
            w.since.add(entry);
        sequence = entry.sequence();
        time = Math.max(time, entry.wallClock());
        if (switched != null)
            waiting.add(switched);
        if (record instanceof JournalRecord.TransactionRecord)
        {
            applyTransaction((JournalRecord.TransactionRecord) record);
            return;
        }
        if (record.type() == null)
            return; // a record of a later minor format: the reader counts it, the state skips it
        switch (record.type())
        {
            case GENERATION:
                applyGeneration((JournalRecord.GenerationChange) record);
                break;
            case SHARDS:
                JournalRecord.Shards change = (JournalRecord.Shards) record;
                changeShards(change.removed(), change.added(), change.entries());
                if (change.generationSwitched() != null)
                    generationServes(change.generationSwitched());
                if (change.moved() != null)
                    move(change.moved());
                break;
            case SHARD_FAILED:
                JournalRecord.ShardFailed failed = (JournalRecord.ShardFailed) record;
                Shard shard = shards.get(failed.shard());
                if (shard != null)
                    shards.put(shard.id(), withState(shard, Shard.State.FAILED, failed.reason(), failed.isCorrupt(),
                                                     failed.attempts()));
                break;
            case SHARD_REOPENED:
                Shard reopened = shards.get(((JournalRecord.ShardReopened) record).shard());
                if (reopened != null)
                    shards.put(reopened.id(), withState(reopened, isReopenedBuilding(reopened) ? Shard.State.BUILDING
                                                                                               : Shard.State.SERVING,
                                                        null, false, reopened.attempts()));
                break;
            case ABORT:
                // only the end of the transaction, or a startup by the live sstables, decides; a startup checks the
                // ids of a failed drop
                TimeUUID abort = ((JournalRecord.Abort) record).transaction();
                Open aborted = open.get(abort);
                if (aborted != null)
                    open.put(abort, new Open(aborted.sequence, aborted.record, true));
                break;
            case BUILT:
                applyBuilt((JournalRecord.Built) record);
                break;
            case PENDING:
                applyPending((JournalRecord.Pending) record);
                break;
            case CONFIRMED:
                long epoch = ((JournalRecord.Confirmed) record).epoch();
                epochEnded(epoch);
                List<Open> confirmed = new ArrayList<>();
                for (Open transaction : open.values())
                {
                    if (transaction.record instanceof JournalRecord.Flush
                        && ((JournalRecord.Flush) transaction.record).epoch() == epoch)
                        confirmed.add(transaction);
                }
                for (Open transaction : confirmed)
                    closed(transaction);
                break;
            case RETIRED:
                applyRetired((JournalRecord.Retired) record);
                break;
            case TRUNCATE:
                applyTruncate((JournalRecord.Truncate) record);
                break;
            case SETTINGS:
                settings = ((JournalRecord.SettingsChange) record).settings();
                break;
            default:
                throw new AssertionError(record.type());
        }
    }

    private static boolean isSwitch(JournalRecord record)
    {
        return record.type() == JournalRecord.Type.GENERATION || record.type() == JournalRecord.Type.SHARDS
               || record.type() == JournalRecord.Type.SETTINGS;
    }

    private void applyTransaction(JournalRecord.TransactionRecord record)
    {
        if (record instanceof JournalRecord.Flush)
        {
            JournalRecord.Flush flush = (JournalRecord.Flush) record;
            for (KnownSSTable sstable : flush.sstables())
                known.put(sstable.id(), sstable);
            for (Gap gap : flush.gaps())
            {
                if (!isTarget(gap.target()))
                    continue;
                TokenRanges ranges = TokenRanges.of(gap.ranges(), sequence);
                for (KnownSSTable sstable : flush.sstables())
                    addEntry(new Key(gap.target(), sstable.id(), null, CodedValue.of(PendingEntry.Cause.GAP),
                                     CodedValue.of(PendingEntry.Report.NOT_INDEXED)), ranges, time);
            }
        }
        else if (record instanceof JournalRecord.Add)
        {
            JournalRecord.Add add = (JournalRecord.Add) record;
            List<Target> targets = targets();
            for (AddedSSTable added : add.sstables())
            {
                known.put(added.sstable().id(), added.sstable());
                TokenRanges ranges = TokenRanges.of(added.ranges(), sequence);
                for (Target target : targets)
                    addEntry(new Key(target, added.sstable().id(), null, add.cause(), added.report()),
                             met(target, ranges), time);
            }
            notIndexed(add);
        }
        else if (record instanceof JournalRecord.Replace)
        {
            JournalRecord.Replace replace = (JournalRecord.Replace) record;
            for (KnownSSTable sstable : replace.outputs())
                known.put(sstable.id(), sstable);
            provedLive(replace.inputs());
            // the tracker held the inputs: an add that named one has ended
            endAddsNaming(replace.inputs());
        }
        else if (record instanceof JournalRecord.Drop)
        {
            JournalRecord.Drop drop = (JournalRecord.Drop) record;
            provedLive(drop.ids());
            for (PendingEntry entry : drop.entries())
                addPendingEntry(entry);
        }
        opened(sequence, record);
    }

    /**
     * All that is pending for the cause of the record, in the ranges that it says, becomes reported as not indexed. The
     * ranges keep their sequences, as a build that has begun may have read them.
     */
    private void notIndexed(JournalRecord.Add add)
    {
        if (add.notIndexed().isEmpty())
            return;
        TokenRanges ranges = TokenRanges.of(add.notIndexed(), 1);
        CodedValue<PendingEntry.Report> notIndexed = CodedValue.of(PendingEntry.Report.NOT_INDEXED);
        List<Key> changed = new ArrayList<>();
        for (Key key : pending.keySet())
        {
            if (key.cause.equals(add.cause()) && !key.report.equals(notIndexed))
                changed.add(key);
        }
        for (Key key : changed)
        {
            Entry entry = pending.get(key);
            put(key, entry.ranges.minus(ranges), entry.since);
            addEntry(new Key(key.target, key.source, key.mode, key.cause, notIndexed),
                     entry.ranges.intersection(ranges), entry.since);
        }
    }

    private void applyGeneration(JournalRecord.GenerationChange record)
    {
        nextGenerationId = Math.max(nextGenerationId, record.id() + 1);
        if (record.generation() != null)
        {
            generations.put(record.id(), record.generation());
            return;
        }
        removeGeneration(record.id());
    }

    /**
     * A generation removed takes its shards, their entries and marks, and its own with it: none of them is a target
     * any more, and no later record can name them as one.
     */
    private void removeGeneration(long id)
    {
        if (generations.remove(id) == null)
            return;
        Set<Target> gone = new HashSet<>();
        gone.add(Target.generation(id));
        for (Iterator<Shard> i = shards.values().iterator(); i.hasNext(); )
        {
            Shard shard = i.next();
            if (shard.generation() == id)
            {
                gone.add(Target.shard(shard.id()));
                i.remove();
            }
        }
        pending.keySet().removeIf(key -> gone.contains(key.target));
        forgetMarks(gone);
    }

    /**
     * The record being applied removes these targets: their marks go, those kept for the switches that wait too, since
     * an undo applies the record again. A record that is itself a switch keeps them in the view before it.
     */
    private void forgetMarks(Set<Target> gone)
    {
        for (Map<Target, TokenRanges> epoch : marks.values())
            epoch.keySet().removeAll(gone);
        for (Waiting w : waiting)
        {
            if (w.sequence == sequence)
                continue;
            for (Map<Target, TokenRanges> epoch : w.marks.values())
                epoch.keySet().removeAll(gone);
        }
    }

    private void generationServes(long id)
    {
        Generation generation = generations.get(id);
        if (generation == null || generation.state() == Generation.State.SERVING)
            return;
        generations.put(id, new Generation(id, Generation.State.SERVING, generation.documentIndex(),
                                           generation.pathIndexes(), generation.analyzerVersions(),
                                           generation.format()));
    }

    private void applyBuilt(JournalRecord.Built built)
    {
        JournalRecord.BuiltKind kind = built.kind().known();
        if (kind == null)
            return; // a kind of a later minor format: its ranges stay pending
        provedLive(built.read());
        Target target = built.target();
        if (!isTarget(target))
            return;
        TokenRanges ranges = TokenRanges.of(built.ranges(), 1);
        boolean isRangeBuild = kind == JournalRecord.BuiltKind.RANGE_BUILD;
        Set<SSTableId> read = new HashSet<>(built.read());
        // the checked range entries of an open drop stay: the sstables may still be in the tracker
        TokenRanges cleared = ranges.minus(openDropRanges(target));
        List<Key> changed = new ArrayList<>();
        for (Key key : pending.keySet())
        {
            if (key.target.equals(target) && (key.source == null ? isRangeBuild : read.contains(key.source)))
                changed.add(key);
        }
        for (Key key : changed)
        {
            Entry entry = pending.get(key);
            boolean isChecked = key.source == null && isChecked(key.mode);
            TokenRanges left = entry.ranges.minusBelow(isChecked ? cleared : ranges, built.startSequence());
            put(key, left, entry.since);
        }
    }

    private TokenRanges openDropRanges(Target target)
    {
        TokenRanges ranges = TokenRanges.EMPTY;
        for (Open transaction : open.values())
        {
            if (!(transaction.record instanceof JournalRecord.Drop))
                continue;
            for (PendingEntry entry : ((JournalRecord.Drop) transaction.record).entries())
            {
                if (entry.target().equals(target))
                    ranges = ranges.union(TokenRanges.of(entry.ranges(), 1));
            }
        }
        return ranges;
    }

    private void applyPending(JournalRecord.Pending record)
    {
        for (ReplacingEntry replacing : record.entries())
        {
            PendingEntry entry = replacing.entry();
            if (!isTarget(entry.target()))
                continue;
            if (!replacing.replaces().isEmpty())
            {
                Set<SSTableId> replaced = new HashSet<>(replacing.replaces());
                pending.keySet().removeIf(key -> key.target.equals(entry.target()) && key.source != null
                                                 && replaced.contains(key.source));
            }
            addPendingEntry(entry);
        }
        if (record.kept() != null)
        {
            // a cleanup: what the node no longer owns is no longer pending
            TokenRanges kept = TokenRanges.of(record.kept(), 1);
            for (Key key : new ArrayList<>(pending.keySet()))
            {
                Entry entry = pending.get(key);
                put(key, entry.ranges.intersection(kept), entry.since);
            }
        }
    }

    private void applyRetired(JournalRecord.Retired record)
    {
        JournalRecord.RetiredKind kind = record.kind().known();
        if (kind == JournalRecord.RetiredKind.EPOCH)
        {
            epochEnded(record.value());
        }
        else if (kind == JournalRecord.RetiredKind.BOOTS)
        {
            // an epoch is its boot counter in the high 32 bits and a sequence in the low ones
            long last = record.value() >= 1L << 31 ? Long.MAX_VALUE : record.value() << 32 | 0xFFFF_FFFFL;
            marks.headMap(last, true).clear();
            for (Waiting w : waiting)
                w.marks.headMap(last, true).clear();
            if (last > lowWaterMark)
            {
                lowWaterMark = last;
                endedEpochs.headSet(last, true).clear();
                advanceLowWaterMark();
            }
        }
        // a kind of a later minor format is ignored
    }

    private void applyTruncate(JournalRecord.Truncate record)
    {
        switch (record.step())
        {
            case STARTED:
                // supersedes a marker left by an earlier truncate
                truncate = new TruncateMarker(TruncateMarker.Step.STARTED, record.truncatedAt(), record.sstables());
                for (TruncatedSSTables directory : record.sstables())
                    provedLive(directory.ids());
                break;
            case APPLIED:
                TruncateMarker marker = truncate != null
                                        ? truncate
                                        : new TruncateMarker(TruncateMarker.Step.STARTED, record.truncatedAt(),
                                                             record.sstables());
                Set<SSTableId> dropped = new HashSet<>();
                for (TruncatedSSTables directory : marker.sstables())
                    dropped.addAll(directory.ids());
                known.keySet().removeAll(dropped);
                pending.keySet().removeIf(key -> key.source != null && dropped.contains(key.source));
                truncate = new TruncateMarker(TruncateMarker.Step.APPLIED, marker.truncatedAt(), marker.sstables());
                break;
            case CLEARED:
                truncate = null;
                break;
            default:
                throw new AssertionError(record.step());
        }
        changeShards(record.removed(), record.added(), record.entries());
        for (long epoch : record.retired())
            epochEnded(epoch);
    }

    private void changeShards(List<Long> removed, List<Shard> added, List<PendingEntry> entries)
    {
        for (long id : removed)
        {
            Shard shard = shards.remove(id);
            if (shard != null && isBuilding(shard))
            {
                // the entries and the marks of a shard being built go with it when it is given up
                Target target = Target.shard(id);
                pending.keySet().removeIf(key -> key.target.equals(target));
                forgetMarks(Set.of(target));
            }
        }
        for (Shard shard : added)
        {
            shards.put(shard.id(), shard);
            nextShardId = Math.max(nextShardId, shard.id() + 1);
        }
        for (PendingEntry entry : entries)
            addPendingEntry(entry);
    }

    /**
     * The end of a rebuild: the shard serves, and its entries and gaps replace those of its generation in its slice.
     * The ranges moved take the sequence of the record.
     */
    private void move(Target moved)
    {
        Shard shard = moved.kind() == Target.Kind.SHARD ? shards.get(moved.id()) : null;
        if (shard == null)
            return;
        Target generation = Target.generation(shard.generation());
        TokenRanges slice = TokenRanges.of(List.of(shard.slice()), 1);
        // those of a drop still open included: a window that took its view before the switch applies nothing to the
        // shard, and a startup checks the ids of a drop that failed
        for (Key key : new ArrayList<>(pending.keySet()))
        {
            if (key.target.equals(generation))
            {
                Entry entry = pending.get(key);
                put(key, entry.ranges.minus(slice), entry.since);
            }
        }
        List<Map.Entry<Key, Entry>> movedEntries = new ArrayList<>();
        for (Iterator<Map.Entry<Key, Entry>> i = pending.entrySet().iterator(); i.hasNext(); )
        {
            Map.Entry<Key, Entry> entry = i.next();
            if (entry.getKey().target.equals(moved))
            {
                movedEntries.add(entry);
                i.remove();
            }
        }
        for (Map.Entry<Key, Entry> entry : movedEntries)
        {
            Key key = entry.getKey();
            addEntry(new Key(generation, key.source, key.mode, key.cause, key.report),
                     entry.getValue().ranges.withSequence(sequence), entry.getValue().since);
        }
        for (Map<Target, TokenRanges> epoch : marks.values())
        {
            TokenRanges ofGeneration = epoch.get(generation);
            if (ofGeneration != null)
                putMark(epoch, generation, ofGeneration.minus(slice));
            TokenRanges ofShard = epoch.remove(moved);
            if (ofShard != null)
                addMark(epoch, generation, ofShard);
        }
    }

    /**
     * The tracker has committed or aborted an open transaction. No record says so, except an {@code abort}.
     *
     * @param live the sstables live when it ended: those of a {@code drop} that are gone leave the known ones
     * @return false when the transaction is not open: the journal never saw it, or it has already ended
     */
    public boolean endTransaction(TimeUUID transaction, boolean isCommitted, Set<SSTableId> live)
    {
        Open ended = open.get(transaction);
        if (ended == null)
            return false;
        for (Waiting w : waiting)
            w.since.add(new Ended(transaction, isCommitted, live));
        finish(ended, isCommitted, live);
        return true;
    }

    /**
     * The tracker has received sstables: the open {@code add} transactions that name one of them have ended.
     */
    public void sstablesAdded(Collection<SSTableId> ids)
    {
        if (ids.isEmpty())
            return;
        for (Waiting w : waiting)
            w.since.add(new Added(List.copyOf(ids)));
        endAddsNaming(ids);
    }

    private void endAddsNaming(Collection<SSTableId> ids)
    {
        boolean isNamed = false;
        for (SSTableId id : ids)
            isNamed |= openOutputs.containsKey(id);
        if (!isNamed)
            return;
        Set<SSTableId> named = new HashSet<>(ids);
        List<Open> ended = new ArrayList<>();
        for (Open transaction : open.values())
        {
            if (!(transaction.record instanceof JournalRecord.Add))
                continue;
            for (SSTableId output : outputs(transaction.record))
            {
                if (named.contains(output))
                {
                    ended.add(transaction);
                    break;
                }
            }
        }
        for (Open transaction : ended)
            finish(transaction, true, Set.of());
    }

    /**
     * Resolves every open transaction by the sstables that are live, as a startup does: an {@code abort} record never
     * wins over them. Each sstable of an {@code add} dropped gets a checked range entry from its first to its last
     * token, with the cause of the add and its reports, in place of its entries; the ids of a {@code drop} with an
     * {@code abort} record that are gone get a checked range entry, incomplete, as a known sstable gone without a
     * record. These entries take the newest time of the state.
     */
    public void resolve(Set<SSTableId> live)
    {
        if (!waiting.isEmpty())
            throw new IllegalStateException("A startup resolves no transaction while a switch waits");
        for (Open transaction : new ArrayList<>(open.values()))
        {
            boolean isCommitted = isCommittedAtStartup(transaction.record, live);
            // a drop that failed may have removed some of its ids, and an offline tool others after it
            List<KnownSSTable> gone = new ArrayList<>();
            if (transaction.record instanceof JournalRecord.Drop && transaction.isAborted)
            {
                for (SSTableId id : ((JournalRecord.Drop) transaction.record).ids())
                {
                    KnownSSTable sstable = known.get(id);
                    if (sstable != null && !live.contains(id))
                        gone.add(sstable);
                }
            }
            finish(transaction, isCommitted, live);
            if (isCommitted && transaction.record instanceof JournalRecord.Flush)
                epochEnded(((JournalRecord.Flush) transaction.record).epoch());
            for (KnownSSTable sstable : gone)
                checkGone(sstable, CodedValue.of(PendingEntry.Cause.RECONCILE),
                          CodedValue.of(PendingEntry.Report.INCOMPLETE));
            // a window of a target that had no entry for them, or a startup, may have read them before they left
            if (transaction.record instanceof JournalRecord.Add && !isCommitted)
            {
                JournalRecord.Add add = (JournalRecord.Add) transaction.record;
                for (AddedSSTable added : add.sstables())
                    checkGone(added.sstable(), add.cause(), added.report());
                notIndexed(add);
            }
        }
    }

    /**
     * After {@link #resolve}, for a startup: takes out what the table lost while nothing recorded it, as an offline
     * tool does. The shards may hold the rows of a known sstable that is gone: a checked range entry, incomplete. The
     * entries of a source that is gone become checked range entries over the ranges left.
     *
     * @param live as for {@link #resolve}
     */
    public void removeGone(Set<SSTableId> live)
    {
        for (KnownSSTable sstable : new ArrayList<>(known.values()))
        {
            if (live.contains(sstable.id()))
                continue;
            known.remove(sstable.id());
            checkGone(sstable, CodedValue.of(PendingEntry.Cause.RECONCILE),
                      CodedValue.of(PendingEntry.Report.INCOMPLETE));
        }
        for (Key key : new ArrayList<>(pending.keySet()))
        {
            if (key.source == null || live.contains(key.source))
                continue;
            Entry gone = pending.remove(key);
            addEntry(new Key(key.target, null, CodedValue.of(PendingEntry.Mode.CHECKED), key.cause, key.report),
                     gone.ranges, gone.since);
        }
    }

    /**
     * An sstable is gone and nothing says what read it: a checked range entry from its first to its last token for
     * every target.
     */
    private void checkGone(KnownSSTable sstable, CodedValue<PendingEntry.Cause> cause,
                           CodedValue<PendingEntry.Report> report)
    {
        TokenRanges ranges = TokenRanges.of(List.of(new Range<>(sstable.first().prevValidToken(), sstable.last())),
                                            sequence);
        for (Target target : targets())
            addEntry(new Key(target, null, CodedValue.of(PendingEntry.Mode.CHECKED), cause, report),
                     met(target, ranges), time);
    }

    /**
     * Committed when the outputs are or were live; a {@code flush} without sstables; a {@code replace} without outputs,
     * or a {@code drop}, when none of its sstables is live.
     */
    private boolean isCommittedAtStartup(JournalRecord.TransactionRecord record, Set<SSTableId> live)
    {
        if (record instanceof JournalRecord.Flush && ((JournalRecord.Flush) record).sstables().isEmpty())
            return true;
        if (record instanceof JournalRecord.Drop)
            return !isAnyLive(((JournalRecord.Drop) record).ids(), live);
        if (record instanceof JournalRecord.Replace && ((JournalRecord.Replace) record).outputs().isEmpty())
            return !isAnyLive(((JournalRecord.Replace) record).inputs(), live);
        for (SSTableId id : outputs(record))
        {
            if (live.contains(id) || wereLive.contains(id))
                return true;
        }
        return false;
    }

    private static boolean isAnyLive(List<SSTableId> ids, Set<SSTableId> live)
    {
        for (SSTableId id : ids)
        {
            if (live.contains(id))
                return true;
        }
        return false;
    }

    /**
     * @param live the sstables that are live: those of a drop that are gone leave the known ones, those still live
     * stay, whether the drop has committed or failed part way; its entries stay in both cases
     */
    private void finish(Open transaction, boolean isCommitted, Set<SSTableId> live)
    {
        closed(transaction);
        JournalRecord.TransactionRecord record = transaction.record;
        if (record instanceof JournalRecord.Drop)
        {
            for (SSTableId id : ((JournalRecord.Drop) record).ids())
            {
                if (!live.contains(id))
                    known.remove(id);
            }
            return;
        }
        if (isCommitted)
        {
            // a flush that has committed ends its epoch by its confirmed record, or at a startup
            if (record instanceof JournalRecord.Replace)
                known.keySet().removeAll(((JournalRecord.Replace) record).inputs());
            return;
        }
        Set<SSTableId> outputs = new HashSet<>(outputs(record));
        known.keySet().removeAll(outputs);
        pending.keySet().removeIf(key -> key.source != null && outputs.contains(key.source));
    }

    private void opened(long transactionSequence, JournalRecord.TransactionRecord record)
    {
        open.put(record.transaction(), new Open(transactionSequence, record, false));
        for (SSTableId id : outputs(record))
            openOutputs.merge(id, 1, Integer::sum);
    }

    private void closed(Open transaction)
    {
        open.remove(transaction.record.transaction());
        for (SSTableId id : outputs(transaction.record))
        {
            Integer count = openOutputs.get(id);
            if (count == null)
                continue;
            if (count > 1)
            {
                openOutputs.put(id, count - 1);
            }
            else
            {
                openOutputs.remove(id);
                wereLive.remove(id);
            }
        }
    }

    /**
     * A record says that these sstables were live; only the new sstables of open transactions need it.
     */
    private void provedLive(Collection<SSTableId> ids)
    {
        for (SSTableId id : ids)
        {
            if (openOutputs.containsKey(id))
                wereLive.add(id);
        }
    }

    private static List<SSTableId> outputs(JournalRecord.TransactionRecord record)
    {
        List<SSTableId> ids = new ArrayList<>();
        if (record instanceof JournalRecord.Flush)
        {
            for (KnownSSTable sstable : ((JournalRecord.Flush) record).sstables())
                ids.add(sstable.id());
        }
        else if (record instanceof JournalRecord.Add)
        {
            for (AddedSSTable added : ((JournalRecord.Add) record).sstables())
                ids.add(added.sstable().id());
        }
        else if (record instanceof JournalRecord.Replace)
        {
            for (KnownSSTable sstable : ((JournalRecord.Replace) record).outputs())
                ids.add(sstable.id());
        }
        return ids;
    }

    /**
     * A shard has dropped a write of an open epoch, or a flush left it out: marks a gap over the ranges for the target
     * of the shard, and for its target before each switch that waits. A shard that is not in the state, and an epoch
     * that has ended, mark nothing.
     */
    public void markGap(long epoch, long shard, List<Range<Token>> ranges)
    {
        if (isEnded(epoch))
            return;
        TokenRanges points = TokenRanges.of(ranges, 1);
        if (points.isEmpty())
            return;
        Target after = targetOf(shards, generations, shard);
        if (after != null)
            addMark(marks.computeIfAbsent(epoch, e -> new HashMap<>()), after, points);
        for (Waiting w : waiting)
        {
            Target before = targetOf(w.before.shards, w.before.generations, shard);
            if (before != null)
                addMark(w.marks.computeIfAbsent(epoch, e -> new HashMap<>()), before, points);
            w.since.add(new Marked(epoch, shard, ranges));
        }
    }

    /**
     * Every record up to the sequence is durable: the switches up to it no longer wait.
     */
    public void durable(long durableSequence)
    {
        waiting.removeIf(w -> w.sequence <= durableSequence);
    }

    /**
     * @return the sequences of the switches that wait to be durable, oldest first
     */
    public List<Long> waitingSwitches()
    {
        List<Long> sequences = new ArrayList<>(waiting.size());
        for (Waiting w : waiting)
            sequences.add(w.sequence);
        return sequences;
    }

    /**
     * The switch at this sequence cannot be made durable: the state becomes what the other records alone give, the
     * later ones applied again without it, and the gaps marked since are marked again for the targets without it. A
     * disable, of the index or of its reads, a {@code pause} and its {@code resume} stay.
     */
    public void undo(long switchSequence)
    {
        int index = -1;
        for (int i = 0; i < waiting.size(); i++)
        {
            if (waiting.get(i).sequence == switchSequence)
                index = i;
        }
        if (index < 0)
            throw new IllegalStateException("No switch waits at " + switchSequence);
        Waiting undone = waiting.get(index);
        long last = sequence;
        // the older switches still wait: what they saw since this one comes again below
        for (int i = 0; i < index; i++)
        {
            List<Object> since = waiting.get(i).since;
            int at = indexOf(since, undone.record);
            since.subList(at, since.size()).clear();
        }
        waiting.subList(index, waiting.size()).clear();
        replaceBy(undone.before);
        if (undone.record instanceof JournalRecord.SettingsChange)
            keepSettings(((JournalRecord.SettingsChange) undone.record).settings());
        for (Object event : undone.since)
        {
            if (event instanceof JournalEntry)
            {
                apply((JournalEntry) event);
            }
            else if (event instanceof Ended)
            {
                Ended ended = (Ended) event;
                endTransaction(ended.transaction, ended.isCommitted, ended.live);
            }
            else if (event instanceof Added)
            {
                sstablesAdded(((Added) event).ids);
            }
            else if (event instanceof Kept)
            {
                keepSettings(((Kept) event).settings);
            }
            else
            {
                Marked marked = (Marked) event;
                markGap(marked.epoch, marked.shard, marked.ranges);
            }
        }
        // the records took their sequences, the undone one too
        sequence = last;
    }

    /**
     * What the undo of a {@code settings} switch keeps: a disable, of the index or of its reads, a {@code pause} and
     * its {@code resume}, not an enable. The switches that still wait see it as an event, which their own undo applies
     * again.
     */
    private void keepSettings(Settings undone)
    {
        settings = new Settings(undone.isDisabled() || settings.isDisabled(),
                                undone.areReadsDisabled() || settings.areReadsDisabled(), undone.areBuildsPaused(),
                                settings.overrides(), settings.formatWritten());
        for (Waiting w : waiting)
            w.since.add(new Kept(undone));
    }

    private static int indexOf(List<Object> events, JournalRecord record)
    {
        for (int i = 0; i < events.size(); i++)
        {
            if (events.get(i) instanceof JournalEntry && ((JournalEntry) events.get(i)).record() == record)
                return i;
        }
        throw new IllegalStateException("A switch that waits did not see " + record);
    }

    /**
     * The checkpoint of a new file takes a sequence of its own, above that of the last record: at a startup, and after
     * an undone switch. No checkpoint is written while a switch waits.
     */
    public void checkpointSequence(long checkpointSequence)
    {
        if (checkpointSequence <= sequence)
            throw new IllegalStateException("A checkpoint at " + checkpointSequence + " comes after " + sequence);
        if (!waiting.isEmpty())
            throw new IllegalStateException("A checkpoint while the switch at " + waiting.get(0).sequence + " waits");
        sequence = checkpointSequence;
    }

    /**
     * @return the gaps of the epoch as its {@code flush} record carries them: one per target, the union of its marks,
     * for the targets as they are and as they were before each switch that waits
     */
    public List<Gap> gaps(long epoch)
    {
        TreeMap<Target, TokenRanges> union = new TreeMap<>(JournalState::compareTargets);
        addMarks(union, marks.get(epoch));
        for (Waiting w : waiting)
            addMarks(union, w.marks.get(epoch));
        List<Gap> gaps = new ArrayList<>(union.size());
        for (Map.Entry<Target, TokenRanges> gap : union.entrySet())
            gaps.add(new Gap(gap.getKey(), gap.getValue().ranges()));
        return gaps;
    }

    private static void addMarks(Map<Target, TokenRanges> union, @Nullable Map<Target, TokenRanges> epoch)
    {
        if (epoch == null)
            return;
        for (Map.Entry<Target, TokenRanges> mark : epoch.entrySet())
            addMark(union, mark.getKey(), mark.getValue());
    }

    private static int compareTargets(Target a, Target b)
    {
        int c = Integer.compare(a.kind().code(), b.kind().code());
        return c != 0 ? c : Long.compare(a.id(), b.id());
    }

    /**
     * @return the state as a checkpoint holds it. It includes the switches that wait and nothing to undo them, so the
     * checkpoint of a file is taken only when {@link #waitingSwitches()} is empty
     */
    public Checkpoint checkpoint()
    {
        List<CheckpointEntry> entries = new ArrayList<>();
        for (Map.Entry<Key, Entry> entry : pending.entrySet())
        {
            Key key = entry.getKey();
            TokenRanges ranges = entry.getValue().ranges;
            for (int from = 0; from < ranges.size(); from += MAX_ENTRY_RANGES)
            {
                int to = Math.min(ranges.size(), from + MAX_ENTRY_RANGES);
                List<Range<Token>> cut = new ArrayList<>(to - from);
                List<Long> sequences = new ArrayList<>(to - from);
                for (int i = from; i < to; i++)
                {
                    cut.add(ranges.range(i));
                    sequences.add(ranges.sequence(i));
                }
                entries.add(new CheckpointEntry(new PendingEntry(key.target, cut, key.source, key.mode, key.cause,
                                                                 key.report, entry.getValue().since),
                                                sequences));
            }
        }
        List<OpenTransaction> transactions = new ArrayList<>(open.size() + unknownOpen.size());
        for (Open transaction : open.values())
            transactions.add(new OpenTransaction(transaction.sequence, transaction.record));
        transactions.addAll(unknownOpen);
        transactions.sort((a, b) -> Long.compare(a.sequence(), b.sequence()));
        return new Checkpoint(time, nextGenerationId, nextShardId, new ArrayList<>(generations.values()),
                              new ArrayList<>(shards.values()), lowWaterMark, new ArrayList<>(endedEpochs),
                              new ArrayList<>(known.values()), entries, truncate, settings, transactions,
                              unknownItems);
    }

    /**
     * @return the open transaction with this id, {@code null} when the state has none
     */
    @Nullable
    public JournalRecord.TransactionRecord openTransaction(TimeUUID transaction)
    {
        Open found = open.get(transaction);
        return found == null ? null : found.record;
    }

    /**
     * @return whether the sstable is known, also as a new one of an open transaction
     */
    public boolean isKnown(SSTableId sstable)
    {
        return known.containsKey(sstable);
    }

    /**
     * @return whether the sstable is known, an open transaction adds it, or an entry has it as its source
     */
    public boolean names(SSTableId sstable)
    {
        return known.containsKey(sstable) || openOutputs.containsKey(sstable) || isPendingSource(sstable);
    }

    private boolean isPendingSource(SSTableId sstable)
    {
        for (Key key : pending.keySet())
        {
            if (sstable.equals(key.source))
                return true;
        }
        return false;
    }

    /**
     * Whether another sstable has the id of this one in the journal, as files restored over those of the same id leave
     * when the ids are sequences: the length or the check value is not the one that was recorded, or the one recorded
     * left the table before its rows were built.
     */
    public boolean isReplaced(KnownSSTable found)
    {
        KnownSSTable recorded = known.get(found.id());
        if (recorded != null)
            return !isSame(recorded, found);
        for (Open transaction : open.values())
        {
            for (KnownSSTable output : writtenBy(transaction.record))
            {
                if (output.id().equals(found.id()))
                    return !isSame(output, found);
            }
        }
        return isPendingSource(found.id());
    }

    private static boolean isSame(KnownSSTable recorded, KnownSSTable found)
    {
        return SafeReadings.isSame(recorded, found.id(), found.dataLength(), found.checkKind().known(), found.check());
    }

    private static List<KnownSSTable> writtenBy(JournalRecord.TransactionRecord record)
    {
        if (record instanceof JournalRecord.Flush)
            return ((JournalRecord.Flush) record).sstables();
        if (record instanceof JournalRecord.Replace)
            return ((JournalRecord.Replace) record).outputs();
        List<KnownSSTable> outputs = new ArrayList<>();
        if (record instanceof JournalRecord.Add)
        {
            for (AddedSSTable added : ((JournalRecord.Add) record).sstables())
                outputs.add(added.sstable());
        }
        return outputs;
    }

    /**
     * @return the sstables that an entry has as its source
     */
    public Set<SSTableId> pendingSources()
    {
        Set<SSTableId> sources = new HashSet<>();
        for (Key key : pending.keySet())
        {
            if (key.source != null)
                sources.add(key.source);
        }
        return sources;
    }

    /**
     * @return what the target lacks: the entries of sstables and those of ranges, each with its ranges and its report
     */
    public List<PendingEntry> pendingOf(Target target)
    {
        List<PendingEntry> entries = new ArrayList<>();
        for (Map.Entry<Key, Entry> entry : pending.entrySet())
        {
            if (entry.getKey().target.equals(target))
                entries.add(entryOf(entry.getKey(), entry.getValue()));
        }
        return entries;
    }

    /**
     * @return the ranges without those that have to be checked for the target, which a build that only adds rows leaves
     * pending
     */
    public List<Range<Token>> withoutThoseToCheck(Target target, List<Range<Token>> ranges)
    {
        TokenRanges left = TokenRanges.of(ranges, 1);
        for (Map.Entry<Key, Entry> entry : pending.entrySet())
        {
            Key key = entry.getKey();
            if (key.target.equals(target) && key.source == null && isChecked(key.mode))
                left = left.minus(entry.getValue().ranges);
        }
        return left.ranges();
    }

    /**
     * @return whether the target has ranges to check, but for those of sstables, that a record of this sequence or
     * later gave it
     */
    public boolean hasRangesToCheck(Target target, long sequence)
    {
        for (Map.Entry<Key, Entry> entry : pending.entrySet())
        {
            Key key = entry.getKey();
            if (key.target.equals(target) && key.source == null && isChecked(key.mode)
                && entry.getValue().ranges.anyFrom(sequence))
                return true;
        }
        return false;
    }

    private static PendingEntry entryOf(Key key, Entry entry)
    {
        return new PendingEntry(key.target, entry.ranges.ranges(), key.source, key.mode, key.cause, key.report,
                                entry.since);
    }

    /**
     * @return a checked range entry over the ranges for each target, as the targets are and as they were before each
     * switch that waits; for a shard being built, over the part in its slice
     */
    public List<PendingEntry> checkedEntries(List<Range<Token>> ranges, CodedValue<PendingEntry.Cause> cause,
                                             CodedValue<PendingEntry.Report> report, long since)
    {
        Map<Target, TokenRanges> met = new LinkedHashMap<>();
        TokenRanges all = TokenRanges.of(ranges, 1);
        addMet(met, this, all);
        for (Waiting w : waiting)
            addMet(met, w.before, all);
        List<PendingEntry> entries = new ArrayList<>(met.size());
        for (Map.Entry<Target, TokenRanges> target : met.entrySet())
            entries.add(new PendingEntry(target.getKey(), target.getValue().ranges(), null,
                                         CodedValue.of(PendingEntry.Mode.CHECKED), cause, report, since));
        return entries;
    }

    private static void addMet(Map<Target, TokenRanges> met, JournalState view, TokenRanges ranges)
    {
        for (Target target : view.targets())
        {
            TokenRanges ofTarget = view.met(target, ranges);
            if (!ofTarget.isEmpty())
                met.merge(target, ofTarget, TokenRanges::union);
        }
    }

    /**
     * The entries whose source is no longer known, as a rewrite or a drop removed it, each as a checked range entry
     * that replaces it. None while a switch waits, whose undo would bring back the entries before it.
     *
     * @param referenced the sources that can still be read
     */
    public List<ReplacingEntry> goneSources(Set<SSTableId> referenced)
    {
        List<ReplacingEntry> entries = new ArrayList<>();
        if (!waiting.isEmpty())
            return entries;
        for (Map.Entry<Key, Entry> entry : pending.entrySet())
        {
            Key key = entry.getKey();
            if (key.source == null || known.containsKey(key.source) || referenced.contains(key.source))
                continue;
            Key range = new Key(key.target, null, CodedValue.of(PendingEntry.Mode.CHECKED), key.cause, key.report);
            entries.add(new ReplacingEntry(entryOf(range, entry.getValue()), List.of(key.source)));
        }
        return entries;
    }

    public long lastSequence()
    {
        return sequence;
    }

    public Settings settings()
    {
        return settings;
    }

    /**
     * @return the open transactions that had an {@code abort} record, oldest first: a checkpoint does not hold it, so
     * an {@code abort} record follows the checkpoint in its file for each
     */
    public List<TimeUUID> abortedTransactions()
    {
        List<Open> aborted = new ArrayList<>();
        for (Open transaction : open.values())
        {
            if (transaction.isAborted)
                aborted.add(transaction);
        }
        aborted.sort((a, b) -> Long.compare(a.sequence, b.sequence));
        List<TimeUUID> ids = new ArrayList<>(aborted.size());
        for (Open transaction : aborted)
            ids.add(transaction.record.transaction());
        return ids;
    }

    /**
     * The epoch has ended: its marks are forgotten.
     */
    private void epochEnded(long epoch)
    {
        marks.remove(epoch);
        for (Waiting w : waiting)
            w.marks.remove(epoch);
        if (epoch <= lowWaterMark)
            return;
        endedEpochs.add(epoch);
        advanceLowWaterMark();
    }

    private void advanceLowWaterMark()
    {
        while (lowWaterMark < Long.MAX_VALUE && endedEpochs.remove(lowWaterMark + 1))
            lowWaterMark++;
    }

    private boolean isEnded(long epoch)
    {
        return epoch <= lowWaterMark || endedEpochs.contains(epoch);
    }

    /**
     * Adds the entry of a record, with the record's sequence; one for a target that is not in the state is ignored.
     */
    private void addPendingEntry(PendingEntry entry)
    {
        if (isTarget(entry.target()))
            addEntry(Key.of(entry), TokenRanges.of(entry.ranges(), sequence), entry.since());
    }

    /**
     * Joins the ranges to those of the same key, the higher sequence where they overlap, the oldest {@code since}: also
     * the entries of a source that records of different times name.
     */
    private void addEntry(Key key, TokenRanges ranges, long since)
    {
        if (ranges.isEmpty())
            return;
        Entry entry = pending.get(key);
        pending.put(key, entry == null ? new Entry(ranges, since)
                                       : new Entry(entry.ranges.union(ranges), Math.min(entry.since, since)));
    }

    private void put(Key key, TokenRanges ranges, long since)
    {
        if (ranges.isEmpty())
            pending.remove(key);
        else
            pending.put(key, new Entry(ranges, since));
    }

    private static void addMark(Map<Target, TokenRanges> epoch, Target target, TokenRanges ranges)
    {
        epoch.merge(target, ranges, TokenRanges::union);
    }

    private static void putMark(Map<Target, TokenRanges> epoch, Target target, TokenRanges ranges)
    {
        if (ranges.isEmpty())
            epoch.remove(target);
        else
            epoch.put(target, ranges);
    }

    /**
     * @return the generations, and the shards being built beside the one they will replace
     */
    private List<Target> targets()
    {
        List<Target> targets = new ArrayList<>();
        for (Generation generation : generations.values())
            targets.add(Target.generation(generation.id()));
        for (Shard shard : shards.values())
        {
            if (isBuilding(shard))
                targets.add(Target.shard(shard.id()));
        }
        return targets;
    }

    private boolean isTarget(Target target)
    {
        if (target.kind() == Target.Kind.GENERATION)
            return generations.containsKey(target.id());
        Shard shard = shards.get(target.id());
        return shard != null && isBuilding(shard);
    }

    /** @return the part of the ranges that the target holds */
    private TokenRanges met(Target target, TokenRanges ranges)
    {
        return target.kind() == Target.Kind.GENERATION ? ranges : ranges.intersection(slice(target));
    }

    private TokenRanges slice(Target shard)
    {
        return TokenRanges.of(List.of(shards.get(shard.id()).slice()), 1);
    }

    /**
     * @return the target of the shard's entries and gaps: the shard itself while it is being built, else its
     * generation; {@code null} for a shard that is not in the state
     */
    @Nullable
    private static Target targetOf(Map<Long, Shard> shards, Map<Long, Generation> generations, long id)
    {
        Shard shard = shards.get(id);
        if (shard == null)
            return null;
        if (isBuilding(shard))
            return Target.shard(id);
        return generations.containsKey(shard.generation()) ? Target.generation(shard.generation()) : null;
    }

    static boolean isBuilding(Shard shard)
    {
        return !shard.replaces().isEmpty() || shard.state().is(Shard.State.BUILDING);
    }

    /**
     * A failed shard that serves again from its last commit is building when it replaces another or its generation
     * is being built.
     */
    private boolean isReopenedBuilding(Shard shard)
    {
        if (!shard.replaces().isEmpty())
            return true;
        Generation generation = generations.get(shard.generation());
        return generation != null && generation.state() == Generation.State.BUILDING;
    }

    private static boolean isChecked(@Nullable CodedValue<PendingEntry.Mode> mode)
    {
        // an unknown mode reads as checked
        return mode != null && !mode.is(PendingEntry.Mode.PLAIN);
    }

    private static Shard withState(Shard shard, Shard.State state, @Nullable String failure, boolean isCorrupt,
                                   int attempts)
    {
        return new Shard(shard.id(), shard.generation(), shard.slice(), shard.dataDirectory(), shard.splitFactor(),
                         shard.luceneVersion(), CodedValue.of(state), shard.replaces(), failure, isCorrupt, attempts);
    }

    private static TreeMap<Long, Map<Target, TokenRanges>> copy(TreeMap<Long, Map<Target, TokenRanges>> marks)
    {
        TreeMap<Long, Map<Target, TokenRanges>> copy = new TreeMap<>();
        for (Map.Entry<Long, Map<Target, TokenRanges>> epoch : marks.entrySet())
            copy.put(epoch.getKey(), new HashMap<>(epoch.getValue()));
        return copy;
    }

    /**
     * What identifies a pending entry: entries of the same key are one.
     */
    private static final class Key
    {
        final Target target;
        @Nullable
        final SSTableId source;
        @Nullable
        final CodedValue<PendingEntry.Mode> mode;
        final CodedValue<PendingEntry.Cause> cause;
        final CodedValue<PendingEntry.Report> report;

        Key(Target target, @Nullable SSTableId source, @Nullable CodedValue<PendingEntry.Mode> mode,
            CodedValue<PendingEntry.Cause> cause, CodedValue<PendingEntry.Report> report)
        {
            this.target = target;
            this.source = source;
            this.mode = mode;
            this.cause = cause;
            this.report = report;
        }

        static Key of(PendingEntry entry)
        {
            return new Key(entry.target(), entry.source(), entry.mode(), entry.cause(), entry.report());
        }

        @Override
        public boolean equals(Object other)
        {
            if (!(other instanceof Key))
                return false;
            Key that = (Key) other;
            return target.equals(that.target) && Objects.equals(source, that.source) && Objects.equals(mode, that.mode)
                   && cause.equals(that.cause) && report.equals(that.report);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(target, source, mode, cause, report);
        }
    }

    private static final class Entry
    {
        final TokenRanges ranges;
        final long since;

        Entry(TokenRanges ranges, long since)
        {
            this.ranges = ranges;
            this.since = since;
        }
    }

    private static final class Open
    {
        final long sequence;
        final JournalRecord.TransactionRecord record;
        /** An {@code abort} names it: a startup checks the ids of a failed drop. */
        final boolean isAborted;

        Open(long sequence, JournalRecord.TransactionRecord record, boolean isAborted)
        {
            this.sequence = sequence;
            this.record = record;
            this.isAborted = isAborted;
        }
    }

    /**
     * A switch that waits: the state before it, the gap marks for the targets before it, and what came after it.
     */
    private static final class Waiting
    {
        final long sequence;
        final JournalRecord record;
        final JournalState before;
        final TreeMap<Long, Map<Target, TokenRanges>> marks;
        /**
         * The records ({@link JournalEntry}), the ends of transactions, the sstables added, the marks and what undone
         * switches kept, since it.
         */
        final List<Object> since = new ArrayList<>();

        Waiting(long sequence, JournalRecord record, JournalState before)
        {
            this.sequence = sequence;
            this.record = record;
            this.before = before;
            this.marks = copy(before.marks);
        }
    }

    private static final class Ended
    {
        final TimeUUID transaction;
        final boolean isCommitted;
        final Set<SSTableId> live;

        Ended(TimeUUID transaction, boolean isCommitted, Set<SSTableId> live)
        {
            this.transaction = transaction;
            this.isCommitted = isCommitted;
            this.live = live;
        }
    }

    /** What the undo of a {@code settings} switch kept, for the switches that still wait. */
    private static final class Kept
    {
        final Settings settings;

        Kept(Settings settings)
        {
            this.settings = settings;
        }
    }

    private static final class Added
    {
        final List<SSTableId> ids;

        Added(List<SSTableId> ids)
        {
            this.ids = ids;
        }
    }

    private static final class Marked
    {
        final long epoch;
        final long shard;
        final List<Range<Token>> ranges;

        Marked(long epoch, long shard, List<Range<Token>> ranges)
        {
            this.epoch = epoch;
            this.shard = shard;
            this.ranges = ranges;
        }
    }
}
