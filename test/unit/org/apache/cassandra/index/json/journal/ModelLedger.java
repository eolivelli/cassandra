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
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import javax.annotation.Nullable;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.index.json.journal.ModelTokens.POINTS;

/**
 * What the node of {@link JournalModel} expects of the journal state, kept by the node itself from the records it
 * writes and from what it knows of its sstables, never taken from the state under test: the shards as it wrote them,
 * the gaps it marked, the known sstables, the open transactions, the truncate marker, and for each target what it
 * lacks, by source or by the mode of a range entry, cause and report, with the sequence of each point and the oldest
 * time. While a {@code shards} record waits to be durable the node keeps one ledger for the view before it and one for
 * the view after it; a startup resolves the open transactions of the records read as the design says.
 */
final class ModelLedger
{
    /**
     * What a target lacks is kept under the source or the mode of its entries, their cause and their report.
     */
    static final class Key
    {
        /** An {@link SSTableId} for a source, a {@link PendingEntry.Mode} for a range entry. */
        final Object id;
        final PendingEntry.Cause cause;
        final PendingEntry.Report report;

        Key(Object id, PendingEntry.Cause cause, PendingEntry.Report report)
        {
            this.id = id;
            this.cause = cause;
            this.report = report;
        }

        @Nullable
        SSTableId source()
        {
            return id instanceof SSTableId ? (SSTableId) id : null;
        }

        @Nullable
        PendingEntry.Mode mode()
        {
            return id instanceof PendingEntry.Mode ? (PendingEntry.Mode) id : null;
        }

        Key withReport(PendingEntry.Report newReport)
        {
            return new Key(id, cause, newReport);
        }

        @Override
        public boolean equals(Object o)
        {
            if (!(o instanceof Key))
                return false;
            Key other = (Key) o;
            return id.equals(other.id) && cause == other.cause && report == other.report;
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(id, cause, report);
        }

        @Override
        public String toString()
        {
            return id + "/" + cause + "/" + report;
        }
    }

    /**
     * An entry: the sequence of each point, 0 where it lacks nothing, and its time.
     */
    static final class Lack
    {
        final long[] sequences;
        long since;

        Lack(long[] sequences, long since)
        {
            this.sequences = sequences;
            this.since = since;
        }

        Lack copy()
        {
            return new Lack(sequences.clone(), since);
        }

        boolean isEmpty()
        {
            for (long s : sequences)
            {
                if (s != 0)
                    return false;
            }
            return true;
        }

        BitSet points()
        {
            BitSet points = new BitSet(POINTS);
            for (int p = 0; p < POINTS; p++)
            {
                if (sequences[p] != 0)
                    points.set(p);
            }
            return points;
        }
    }

    private final long generation;
    /** The generations beside the one that serves, which have no shard: targets of the entries for every target. */
    final TreeMap<Long, Generation> otherGenerations = new TreeMap<>();
    final TreeMap<Long, Shard> shards = new TreeMap<>();
    long nextShardId;
    /** The marks by epoch and target. */
    final TreeMap<Long, Map<Target, BitSet>> marks = new TreeMap<>();
    /**
     * By target, then by key: the entries of what the target lacks, those of a key merged into one.
     */
    final Map<Target, Map<Key, List<Lack>>> pending = new LinkedHashMap<>();
    private final Map<TimeUUID, JournalRecord.TransactionRecord> open = new LinkedHashMap<>();
    /** The known sstables, by id. */
    final Map<SSTableId, KnownSSTable> known = new LinkedHashMap<>();
    /** The sstables that a record proves were live: inputs of a replace, ids of a drop or a truncate, sstables read. */
    private final Set<SSTableId> wereLive = new HashSet<>();
    @Nullable
    private TruncateMarker truncate;
    /** The open transactions whose {@code abort} was applied. */
    private final Set<TimeUUID> aborted = new HashSet<>();
    /** The newest wall clock of the records applied, and of the first checkpoint. */
    private long time;

    ModelLedger(long generation)
    {
        this.generation = generation;
    }

    /**
     * @return the ledger of the first state of a run, which the node writes itself
     */
    static ModelLedger of(long generation, Checkpoint checkpoint)
    {
        ModelLedger ledger = new ModelLedger(generation);
        for (Shard shard : checkpoint.shards())
            ledger.shards.put(shard.id(), shard);
        for (Generation other : checkpoint.generations())
        {
            if (other.id() != generation)
                ledger.otherGenerations.put(other.id(), other);
        }
        ledger.nextShardId = checkpoint.nextShardId();
        ledger.pending.putAll(normalize(checkpoint));
        for (OpenTransaction transaction : checkpoint.openTransactions())
        {
            JournalRecord.TransactionRecord record = (JournalRecord.TransactionRecord) transaction.record();
            ledger.open.put(record.transaction(), record);
        }
        for (KnownSSTable sstable : checkpoint.known())
            ledger.known.put(sstable.id(), sstable);
        ledger.truncate = checkpoint.truncate();
        ledger.time = checkpoint.time();
        return ledger;
    }

    ModelLedger copy()
    {
        ModelLedger copy = new ModelLedger(generation);
        copy.otherGenerations.putAll(otherGenerations);
        copy.shards.putAll(shards);
        copy.nextShardId = nextShardId;
        for (Map.Entry<Long, Map<Target, BitSet>> epoch : marks.entrySet())
        {
            Map<Target, BitSet> targets = new LinkedHashMap<>();
            for (Map.Entry<Target, BitSet> mark : epoch.getValue().entrySet())
                targets.put(mark.getKey(), (BitSet) mark.getValue().clone());
            copy.marks.put(epoch.getKey(), targets);
        }
        for (Map.Entry<Target, Map<Key, List<Lack>>> target : pending.entrySet())
        {
            Map<Key, List<Lack>> keys = new LinkedHashMap<>();
            for (Map.Entry<Key, List<Lack>> key : target.getValue().entrySet())
            {
                List<Lack> lacks = new ArrayList<>();
                for (Lack lack : key.getValue())
                    lacks.add(lack.copy());
                keys.put(key.getKey(), lacks);
            }
            copy.pending.put(target.getKey(), keys);
        }
        copy.open.putAll(open);
        copy.known.putAll(known);
        copy.wereLive.addAll(wereLive);
        copy.truncate = truncate;
        copy.aborted.addAll(aborted);
        copy.time = time;
        return copy;
    }

    /**
     * The newest wall clock of the records that hold: an undone switch does not count.
     */
    void setTime(long time)
    {
        this.time = time;
    }

    @Nullable
    TruncateMarker truncate()
    {
        return truncate;
    }

    Set<TimeUUID> openTransactions()
    {
        return open.keySet();
    }

    /**
     * @return the open transactions whose {@code abort} was applied, in the order they opened
     */
    List<TimeUUID> abortedOpen()
    {
        List<TimeUUID> transactions = new ArrayList<>();
        for (TimeUUID transaction : open.keySet())
        {
            if (aborted.contains(transaction))
                transactions.add(transaction);
        }
        return transactions;
    }

    /**
     * @return what each target lacks in a checkpoint, in the form of the ledger
     */
    static Map<Target, Map<Key, List<Lack>>> normalize(Checkpoint checkpoint)
    {
        Map<Target, Map<Key, List<Lack>>> normalized = new LinkedHashMap<>();
        for (CheckpointEntry entry : checkpoint.pending())
        {
            PendingEntry pendingEntry = entry.entry();
            long[] sequences = new long[POINTS];
            for (int i = 0; i < pendingEntry.ranges().size(); i++)
            {
                BitSet points = ModelTokens.points(pendingEntry.ranges().get(i));
                for (int p = points.nextSetBit(0); p >= 0; p = points.nextSetBit(p + 1))
                    sequences[p] = Math.max(sequences[p], entry.sequences().get(i));
            }
            add(normalized.computeIfAbsent(pendingEntry.target(), t -> new LinkedHashMap<>()), key(pendingEntry),
                new Lack(sequences, pendingEntry.since()));
        }
        return normalized;
    }

    static Key key(PendingEntry entry)
    {
        Object id = entry.source() != null ? entry.source() : entry.mode().known();
        return new Key(id, entry.cause().known(), entry.report().known());
    }

    // ---------------------------------------------------------------------------------------------------------------
    // targets and shards

    static boolean isBuilding(Shard shard)
    {
        return !shard.replaces().isEmpty() || shard.state().known() == Shard.State.BUILDING;
    }

    boolean isTarget(Target target)
    {
        if (target.kind() == Target.Kind.GENERATION)
            return target.id() == generation || otherGenerations.containsKey(target.id());
        Shard shard = shards.get(target.id());
        return shard != null && isBuilding(shard);
    }

    /**
     * @return the target of the shard in this view, or {@code null} when the view does not hold it
     */
    @Nullable
    Target targetOf(long id)
    {
        Shard shard = shards.get(id);
        if (shard == null)
            return null;
        return isBuilding(shard) ? Target.shard(id) : Target.generation(generation);
    }

    /**
     * @return the generation and the shards being built
     */
    List<Target> targets()
    {
        List<Target> targets = new ArrayList<>();
        targets.add(Target.generation(generation));
        for (long other : otherGenerations.keySet())
            targets.add(Target.generation(other));
        for (Shard shard : shards.values())
        {
            if (isBuilding(shard))
                targets.add(Target.shard(shard.id()));
        }
        return targets;
    }

    BitSet slice(Target target)
    {
        if (target.kind() == Target.Kind.GENERATION)
            return ModelTokens.slice(0, POINTS - 1);
        return ModelTokens.points(shards.get(target.id()).slice());
    }

    // ---------------------------------------------------------------------------------------------------------------
    // marks

    void mark(long epoch, long shard, BitSet points)
    {
        Target target = targetOf(shard);
        if (target != null)
            marks.computeIfAbsent(epoch, e -> new LinkedHashMap<>())
                 .computeIfAbsent(target, t -> new BitSet(POINTS)).or(points);
    }

    Map<Target, BitSet> gaps(long epoch)
    {
        return marks.getOrDefault(epoch, Map.of());
    }

    // ---------------------------------------------------------------------------------------------------------------
    // records

    /**
     * Applies a record as the design says the state does, to what this ledger holds.
     *
     * @param wallClock the time of the record, which the entries it adds without one of their own take
     */
    void apply(JournalRecord record, long sequence, long wallClock)
    {
        time = Math.max(time, wallClock);
        if (record instanceof JournalRecord.TransactionRecord)
        {
            JournalRecord.TransactionRecord transaction = (JournalRecord.TransactionRecord) record;
            open.put(transaction.transaction(), transaction);
            applyTransaction(transaction, sequence, wallClock);
            return;
        }
        switch (record.type())
        {
            case ABORT:
                // only the end of the transaction, or a startup, decides; a startup checks the ids of a failed drop
                TimeUUID abort = ((JournalRecord.Abort) record).transaction();
                if (open.containsKey(abort))
                    aborted.add(abort);
                break;
            case BUILT:
                applyBuilt((JournalRecord.Built) record);
                break;
            case PENDING:
                List<Range<Token>> kept = ((JournalRecord.Pending) record).kept();
                if (kept != null)
                {
                    // a cleanup: what the node no longer owns is no longer pending
                    BitSet owned = ModelTokens.points(kept);
                    for (Target target : new ArrayList<>(pending.keySet()))
                    {
                        for (List<Lack> lacks : pending.get(target).values())
                        {
                            for (Lack lack : lacks)
                            {
                                for (int p = 0; p < POINTS; p++)
                                {
                                    if (!owned.get(p))
                                        lack.sequences[p] = 0;
                                }
                            }
                        }
                        removeEmpty(target);
                    }
                }
                for (ReplacingEntry replacing : ((JournalRecord.Pending) record).entries())
                {
                    PendingEntry entry = replacing.entry();
                    if (!isTarget(entry.target()))
                        continue;
                    Map<Key, List<Lack>> keys = pending.get(entry.target());
                    if (keys != null)
                        keys.keySet().removeIf(key -> key.source() != null
                                                      && replacing.replaces().contains(key.source()));
                    add(entry, sequence);
                }
                break;
            case CONFIRMED:
                long epoch = ((JournalRecord.Confirmed) record).epoch();
                marks.remove(epoch);
                for (Iterator<JournalRecord.TransactionRecord> i = open.values().iterator(); i.hasNext(); )
                {
                    JournalRecord.TransactionRecord transaction = i.next();
                    if (transaction instanceof JournalRecord.Flush
                        && ((JournalRecord.Flush) transaction).epoch() == epoch)
                        i.remove();
                }
                break;
            case GENERATION:
                JournalRecord.GenerationChange generationChange = (JournalRecord.GenerationChange) record;
                if (generationChange.generation() != null)
                {
                    otherGenerations.put(generationChange.id(), generationChange.generation());
                }
                else if (otherGenerations.remove(generationChange.id()) != null)
                {
                    // the model gives the other generations no shard
                    Target gone = Target.generation(generationChange.id());
                    pending.remove(gone);
                    for (Map<Target, BitSet> marked : marks.values())
                        marked.remove(gone);
                }
                break;
            case SETTINGS:
                break;
            case RETIRED:
                JournalRecord.Retired retired = (JournalRecord.Retired) record;
                if (retired.kind().known() != JournalRecord.RetiredKind.EPOCH)
                    throw new IllegalStateException("The model retires no boots");
                marks.remove(retired.value());
                break;
            case SHARDS:
                JournalRecord.Shards change = (JournalRecord.Shards) record;
                Long switched = change.generationSwitched();
                Generation serving = switched == null ? null : otherGenerations.get(switched);
                if (serving != null)
                    otherGenerations.put(switched, new Generation(switched, Generation.State.SERVING,
                                                                  serving.documentIndex(), serving.pathIndexes(),
                                                                  serving.analyzerVersions(), serving.format()));
                changeShards(change.removed(), change.added(), change.entries(), sequence);
                if (change.moved() != null)
                    move(change.moved(), sequence);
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
                    shards.put(reopened.id(), withState(reopened, isBuilding(reopened) ? Shard.State.BUILDING
                                                                                       : Shard.State.SERVING,
                                                        null, false, reopened.attempts()));
                break;
            case TRUNCATE:
                applyTruncate((JournalRecord.Truncate) record, sequence);
                break;
            default:
                throw new IllegalStateException("The model writes no " + record.type());
        }
    }

    private void applyTruncate(JournalRecord.Truncate truncation, long sequence)
    {
        if (truncation.step() == TruncateMarker.Step.STARTED)
        {
            truncate = new TruncateMarker(TruncateMarker.Step.STARTED, truncation.truncatedAt(), truncation.sstables());
            for (TruncatedSSTables directory : truncation.sstables())
                wereLive.addAll(directory.ids());
        }
        else if (truncation.step() == TruncateMarker.Step.APPLIED)
        {
            Set<SSTableId> dropped = new HashSet<>();
            for (TruncatedSSTables directory : truncate.sstables())
                dropped.addAll(directory.ids());
            known.keySet().removeAll(dropped);
            removeSources(dropped);
            changeShards(truncation.removed(), truncation.added(), truncation.entries(), sequence);
            for (long retired : truncation.retired())
                marks.remove(retired);
            truncate = new TruncateMarker(TruncateMarker.Step.APPLIED, truncate.truncatedAt(), truncate.sstables());
        }
        else
        {
            truncate = null;
        }
    }

    private void applyTransaction(JournalRecord.TransactionRecord record, long sequence, long wallClock)
    {
        if (record instanceof JournalRecord.Flush)
        {
            JournalRecord.Flush flush = (JournalRecord.Flush) record;
            for (KnownSSTable sstable : flush.sstables())
                known.put(sstable.id(), sstable);
            for (Gap gap : flush.gaps())
            {
                for (KnownSSTable sstable : flush.sstables())
                    add(gap.target(), new Key(sstable.id(), PendingEntry.Cause.GAP, PendingEntry.Report.NOT_INDEXED),
                        ModelTokens.points(gap.ranges()), sequence, wallClock);
            }
        }
        else if (record instanceof JournalRecord.Add)
        {
            JournalRecord.Add add = (JournalRecord.Add) record;
            for (AddedSSTable added : add.sstables())
            {
                known.put(added.sstable().id(), added.sstable());
                Key key = new Key(added.sstable().id(), add.cause().known(), added.report().known());
                for (Target target : targets())
                    add(target, key, ModelTokens.and(ModelTokens.points(added.ranges()), slice(target)), sequence,
                        wallClock);
            }
            notIndexed(add);
        }
        else if (record instanceof JournalRecord.Replace)
        {
            JournalRecord.Replace replace = (JournalRecord.Replace) record;
            for (KnownSSTable sstable : replace.outputs())
                known.put(sstable.id(), sstable);
            wereLive.addAll(replace.inputs());
            // the tracker held the inputs: an add that named one has ended
            for (Map.Entry<TimeUUID, JournalRecord.TransactionRecord> transaction : new ArrayList<>(open.entrySet()))
            {
                if (transaction.getValue() instanceof JournalRecord.Add
                    && !Collections.disjoint(outputs(transaction.getValue()), replace.inputs()))
                    ended(transaction.getKey(), true, Set.of());
            }
        }
        else
        {
            JournalRecord.Drop drop = (JournalRecord.Drop) record;
            wereLive.addAll(drop.ids());
            for (PendingEntry entry : drop.entries())
                add(entry, sequence);
        }
    }

    private void applyBuilt(JournalRecord.Built built)
    {
        wereLive.addAll(built.read());
        if (!isTarget(built.target()))
            return;
        Map<Key, List<Lack>> keys = pending.get(built.target());
        if (keys == null)
            return;
        BitSet points = ModelTokens.points(built.ranges());
        boolean isRangeBuild = built.kind().known() == JournalRecord.BuiltKind.RANGE_BUILD;
        BitSet kept = openDropPoints(built.target());
        for (Map.Entry<Key, List<Lack>> entry : keys.entrySet())
        {
            Key key = entry.getKey();
            boolean isRange = key.source() == null;
            if (isRange ? !isRangeBuild : !built.read().contains(key.source()))
                continue;
            for (Lack lack : entry.getValue())
            {
                for (int p = points.nextSetBit(0); p >= 0; p = points.nextSetBit(p + 1))
                {
                    if (key.mode() == PendingEntry.Mode.CHECKED && kept.get(p))
                        continue;
                    if (lack.sequences[p] < built.startSequence())
                        lack.sequences[p] = 0;
                }
            }
        }
        removeEmpty(built.target());
    }

    /**
     * @return the points of the range entries that the drops still open add for the target
     */
    BitSet openDropPoints(Target target)
    {
        BitSet points = new BitSet(POINTS);
        for (JournalRecord.TransactionRecord transaction : open.values())
        {
            if (!(transaction instanceof JournalRecord.Drop))
                continue;
            for (PendingEntry entry : ((JournalRecord.Drop) transaction).entries())
            {
                if (entry.target().equals(target))
                    points.or(ModelTokens.points(entry.ranges()));
            }
        }
        return points;
    }

    /**
     * The tracker has ended a transaction: a drop takes from the known sstables those no longer live, keeping its
     * entries; a committed replace takes its inputs; a failed transaction takes its new sstables and their entries.
     *
     * @param live the sstables live at that moment
     */
    void ended(TimeUUID transaction, boolean isCommitted, Collection<SSTableId> live)
    {
        JournalRecord.TransactionRecord record = open.remove(transaction);
        aborted.remove(transaction);
        if (record == null)
            return;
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
            if (record instanceof JournalRecord.Flush)
                marks.remove(((JournalRecord.Flush) record).epoch());
            else if (record instanceof JournalRecord.Replace)
                known.keySet().removeAll(((JournalRecord.Replace) record).inputs());
            return;
        }
        Set<SSTableId> outputs = outputs(record);
        known.keySet().removeAll(outputs);
        removeSources(outputs);
    }

    /**
     * A startup resolves the open transactions by the sstables that are live: committed when their outputs are or were
     * live, a replace without output when its inputs are gone, a flush without sstables always; a drop per id. The
     * sstables of an add dropped, and the ids of a failed drop that are gone, get a checked range entry from their
     * first to their last token.
     *
     * @param sequence that of the last record read: the ranges that the startup adds take it
     */
    void resolve(Set<SSTableId> live, long sequence)
    {
        for (JournalRecord.TransactionRecord record : new ArrayList<>(open.values()))
        {
            boolean isCommitted = isCommitted(record, live);
            List<KnownSSTable> gone = new ArrayList<>();
            if (record instanceof JournalRecord.Drop && aborted.contains(record.transaction()))
            {
                for (SSTableId id : ((JournalRecord.Drop) record).ids())
                {
                    if (!live.contains(id) && known.containsKey(id))
                        gone.add(known.get(id));
                }
            }
            ended(record.transaction(), isCommitted, live);
            for (KnownSSTable sstable : gone)
                checkSpan(sstable, PendingEntry.Cause.RECONCILE, PendingEntry.Report.INCOMPLETE, sequence);
            if (record instanceof JournalRecord.Add && !isCommitted)
            {
                JournalRecord.Add add = (JournalRecord.Add) record;
                for (AddedSSTable added : add.sstables())
                    checkSpan(added.sstable(), add.cause().known(), added.report().known(), sequence);
                notIndexed(add);
            }
        }
    }

    private void checkSpan(KnownSSTable sstable, PendingEntry.Cause cause, PendingEntry.Report report, long sequence)
    {
        BitSet range = ModelTokens.slice(ModelTokens.point(sstable.first()), ModelTokens.point(sstable.last()));
        for (Target target : targets())
            add(target, new Key(PendingEntry.Mode.CHECKED, cause, report), ModelTokens.and(range, slice(target)),
                sequence, time);
    }

    private boolean isCommitted(JournalRecord.TransactionRecord record, Set<SSTableId> live)
    {
        if (record instanceof JournalRecord.Drop)
            return true;
        if (record instanceof JournalRecord.Flush && ((JournalRecord.Flush) record).sstables().isEmpty())
            return true;
        if (record instanceof JournalRecord.Replace && ((JournalRecord.Replace) record).outputs().isEmpty())
        {
            for (SSTableId id : ((JournalRecord.Replace) record).inputs())
            {
                if (live.contains(id))
                    return false;
            }
            return true;
        }
        for (SSTableId id : outputs(record))
        {
            if (live.contains(id) || wereLive.contains(id))
                return true;
        }
        return false;
    }

    private static Set<SSTableId> outputs(JournalRecord.TransactionRecord record)
    {
        Set<SSTableId> outputs = new HashSet<>();
        if (record instanceof JournalRecord.Flush)
        {
            for (KnownSSTable sstable : ((JournalRecord.Flush) record).sstables())
                outputs.add(sstable.id());
        }
        else if (record instanceof JournalRecord.Add)
        {
            for (AddedSSTable added : ((JournalRecord.Add) record).sstables())
                outputs.add(added.sstable().id());
        }
        else if (record instanceof JournalRecord.Replace)
        {
            for (KnownSSTable sstable : ((JournalRecord.Replace) record).outputs())
                outputs.add(sstable.id());
        }
        return outputs;
    }

    /**
     * @return a copy of what a journal file holds at its start: no mark, and no record read yet that proves an sstable
     * was live
     */
    ModelLedger atFileStart()
    {
        ModelLedger copy = copy();
        copy.marks.clear();
        copy.wereLive.clear();
        copy.aborted.clear();
        return copy;
    }

    private void changeShards(List<Long> removed, List<Shard> added, List<PendingEntry> entries, long sequence)
    {
        for (long id : removed)
        {
            Shard shard = shards.remove(id);
            if (shard != null && isBuilding(shard))
            {
                pending.remove(Target.shard(id));
                for (Map<Target, BitSet> epoch : marks.values())
                    epoch.remove(Target.shard(id));
            }
        }
        for (Shard shard : added)
        {
            shards.put(shard.id(), shard);
            nextShardId = Math.max(nextShardId, shard.id() + 1);
        }
        for (PendingEntry entry : entries)
            add(entry, sequence);
    }

    /**
     * The switch of a rebuilt shard: in its slice, its entries and marks take the place of those of the generation,
     * with the sequence of the record, their cause, report and time.
     */
    private void move(Target moved, long sequence)
    {
        Target target = Target.generation(generation);
        BitSet slice = ModelTokens.points(shards.get(moved.id()).slice());
        Map<Key, List<Lack>> keys = pending.get(target);
        if (keys != null)
        {
            for (List<Lack> lacks : keys.values())
            {
                for (Lack lack : lacks)
                {
                    for (int p = slice.nextSetBit(0); p >= 0; p = slice.nextSetBit(p + 1))
                        lack.sequences[p] = 0;
                }
            }
            removeEmpty(target);
        }
        Map<Key, List<Lack>> movedKeys = pending.remove(moved);
        if (movedKeys != null)
        {
            for (Map.Entry<Key, List<Lack>> key : movedKeys.entrySet())
            {
                for (Lack lack : key.getValue())
                    put(target, key.getKey(), lack.points(), sequence, lack.since);
            }
        }
        for (Map<Target, BitSet> epoch : marks.values())
        {
            BitSet generationMarks = epoch.get(target);
            if (generationMarks != null)
            {
                generationMarks.andNot(slice);
                if (generationMarks.isEmpty())
                    epoch.remove(target);
            }
            BitSet movedMarks = epoch.remove(moved);
            if (movedMarks != null)
                epoch.computeIfAbsent(target, t -> new BitSet(POINTS)).or(movedMarks);
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // entries

    private void add(PendingEntry entry, long sequence)
    {
        add(entry.target(), key(entry), ModelTokens.points(entry.ranges()), sequence, entry.since());
    }

    private void add(Target target, Key key, BitSet points, long sequence, long since)
    {
        if (isTarget(target) && !points.isEmpty())
            put(target, key, points, sequence, since);
    }

    private void put(Target target, Key key, BitSet points, long sequence, long since)
    {
        long[] sequences = new long[POINTS];
        for (int p = points.nextSetBit(0); p >= 0; p = points.nextSetBit(p + 1))
            sequences[p] = sequence;
        add(pending.computeIfAbsent(target, t -> new LinkedHashMap<>()), key, new Lack(sequences, since));
    }

    /**
     * Adds an entry: it joins the one of its key, with the oldest time, also an entry of a source that another record
     * named.
     */
    private static void add(Map<Key, List<Lack>> keys, Key key, Lack added)
    {
        List<Lack> lacks = keys.computeIfAbsent(key, k -> new ArrayList<>());
        if (lacks.isEmpty())
        {
            lacks.add(added);
            return;
        }
        Lack lack = lacks.get(0);
        for (int p = 0; p < POINTS; p++)
            lack.sequences[p] = Math.max(lack.sequences[p], added.sequences[p]);
        lack.since = Math.min(lack.since, added.since);
    }

    /**
     * What is pending for the cause of the record becomes not indexed at the points that it says, in every target.
     */
    private void notIndexed(JournalRecord.Add add)
    {
        BitSet points = ModelTokens.points(add.notIndexed());
        for (Target target : new ArrayList<>(pending.keySet()))
        {
            Map<Key, List<Lack>> keys = pending.get(target);
            for (Key key : new ArrayList<>(keys.keySet()))
            {
                if (key.cause != add.cause().known() || key.report == PendingEntry.Report.NOT_INDEXED)
                    continue;
                for (Lack lack : keys.get(key))
                {
                    Lack moved = new Lack(new long[POINTS], lack.since);
                    for (int p = points.nextSetBit(0); p >= 0; p = points.nextSetBit(p + 1))
                    {
                        moved.sequences[p] = lack.sequences[p];
                        lack.sequences[p] = 0;
                    }
                    if (!moved.isEmpty())
                        add(keys, key.withReport(PendingEntry.Report.NOT_INDEXED), moved);
                }
            }
            removeEmpty(target);
        }
    }

    private void removeEmpty(Target target)
    {
        Map<Key, List<Lack>> keys = pending.get(target);
        for (Iterator<List<Lack>> i = keys.values().iterator(); i.hasNext(); )
        {
            List<Lack> lacks = i.next();
            lacks.removeIf(Lack::isEmpty);
            if (lacks.isEmpty())
                i.remove();
        }
        if (keys.isEmpty())
            pending.remove(target);
    }

    void removeSources(Collection<SSTableId> sources)
    {
        for (Iterator<Map<Key, List<Lack>>> i = pending.values().iterator(); i.hasNext(); )
        {
            Map<Key, List<Lack>> keys = i.next();
            keys.keySet().removeIf(key -> key.source() != null && sources.contains(key.source()));
            if (keys.isEmpty())
                i.remove();
        }
    }

    /**
     * @return the sources and modes under which the target lacks something, each once
     */
    List<Object> ids(Target target)
    {
        Set<Object> ids = new LinkedHashSet<>();
        for (Key key : pending.getOrDefault(target, Map.of()).keySet())
            ids.add(key.id);
        return new ArrayList<>(ids);
    }

    /**
     * @return the keys of the target with the source or mode
     */
    List<Key> keys(Target target, Object id)
    {
        List<Key> keys = new ArrayList<>();
        for (Key key : pending.getOrDefault(target, Map.of()).keySet())
        {
            if (key.id.equals(id))
                keys.add(key);
        }
        return keys;
    }

    /**
     * @return the points the target lacks under the source or mode, empty when none
     */
    BitSet points(Target target, Object id)
    {
        BitSet points = new BitSet(POINTS);
        for (Map.Entry<Key, List<Lack>> key : pending.getOrDefault(target, Map.of()).entrySet())
        {
            if (key.getKey().id.equals(id))
            {
                for (Lack lack : key.getValue())
                    points.or(lack.points());
            }
        }
        return points;
    }

    /**
     * @return every point the target lacks, under any key
     */
    BitSet points(Target target)
    {
        BitSet points = new BitSet(POINTS);
        for (List<Lack> lacks : pending.getOrDefault(target, Map.of()).values())
        {
            for (Lack lack : lacks)
                points.or(lack.points());
        }
        return points;
    }

    boolean isEmpty()
    {
        return pending.isEmpty();
    }

    static Shard withState(Shard shard, Shard.State state, @Nullable String failure, boolean isCorrupt, int attempts)
    {
        return new Shard(shard.id(), shard.generation(), shard.slice(), shard.dataDirectory(), shard.splitFactor(),
                         shard.luceneVersion(), CodedValue.of(state), shard.replaces(), failure, isCorrupt, attempts);
    }

    /**
     * @return a description of how two forms of what the targets lack differ, empty when they do not
     */
    static String difference(Map<Target, Map<Key, List<Lack>>> expected, Map<Target, Map<Key, List<Lack>>> actual)
    {
        StringBuilder text = new StringBuilder();
        Set<Target> targets = new LinkedHashSet<>(expected.keySet());
        targets.addAll(actual.keySet());
        for (Target target : targets)
        {
            Map<Key, List<Lack>> a = expected.getOrDefault(target, Map.of());
            Map<Key, List<Lack>> b = actual.getOrDefault(target, Map.of());
            Set<Key> keys = new LinkedHashSet<>(a.keySet());
            keys.addAll(b.keySet());
            for (Key key : keys)
            {
                List<String> x = describe(a.getOrDefault(key, List.of()));
                List<String> y = describe(b.getOrDefault(key, List.of()));
                if (!x.equals(y))
                    text.append(target).append(' ').append(key).append(": expected ").append(x).append(", state ")
                        .append(y).append('\n');
            }
        }
        return text.toString();
    }

    /**
     * @return the entries in a form that compares equal whatever their order
     */
    private static List<String> describe(List<Lack> lacks)
    {
        List<String> described = new ArrayList<>();
        for (Lack lack : lacks)
            described.add(Arrays.toString(lack.sequences) + " since " + lack.since);
        described.sort(null);
        return described;
    }
}
