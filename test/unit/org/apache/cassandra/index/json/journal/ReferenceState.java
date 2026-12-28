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
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import javax.annotation.Nullable;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.index.json.journal.ModelTokens.POINTS;

/**
 * A small journal state that applies the records of the journal, seeing only their fields. It is the reference of
 * {@link JournalModel}, and knows nothing of the node: the token ranges it holds are points of {@link ModelTokens}.
 * <p>
 * Some {@link JournalModel.Defect}s change it, to show that the model finds the defect.
 */
final class ReferenceState implements ModelState
{
    static final Settings SETTINGS = new Settings(false, false, false, Map.of(), FormatVersion.V1_0);

    private final Set<JournalModel.Defect> defects;
    private long sequence;
    private long time;
    private long nextGenerationId;
    private long nextShardId;
    private final List<Generation> generations = new ArrayList<>();
    private final TreeMap<Long, Shard> shards = new TreeMap<>();
    private long lowWaterMark;
    private final TreeSet<Long> endedEpochs = new TreeSet<>();
    private final List<KnownSSTable> known = new ArrayList<>();
    private final List<Entry> pending = new ArrayList<>();
    @Nullable
    private TruncateMarker truncate;
    private final List<Open> open = new ArrayList<>();
    /** The sstables that a record proves were live: inputs of a replace, ids of a drop or a truncate, sstables read. */
    private final Set<SSTableId> wereLive = new HashSet<>();
    private TreeMap<Long, List<Mark>> marks = new TreeMap<>();
    /** The {@code shards} record that waits to be durable, with the shards and the marks as they were before it. */
    @Nullable
    /** The switches that wait to be durable, oldest first. */
    private final List<Waiting> waiting = new ArrayList<>();
    private Settings settings;
    /** The shards removed by a record, for a defect. */
    private final Map<Long, Shard> removedShards = new HashMap<>();
    /** The adds that a replace ended: the node still ends their transactions. */
    private final Set<TimeUUID> endedByReplace = new HashSet<>();
    /** Whether a startup resolves the open transactions, for a defect. */
    private boolean isResolving;

    ReferenceState(Checkpoint checkpoint, long sequence, Set<JournalModel.Defect> defects)
    {
        this.defects = defects;
        this.sequence = sequence;
        time = checkpoint.time();
        nextGenerationId = checkpoint.nextGenerationId();
        nextShardId = checkpoint.nextShardId();
        generations.addAll(checkpoint.generations());
        for (Shard shard : checkpoint.shards())
            shards.put(shard.id(), shard);
        lowWaterMark = checkpoint.lowWaterMark();
        endedEpochs.addAll(checkpoint.endedEpochs());
        known.addAll(checkpoint.known());
        for (CheckpointEntry entry : checkpoint.pending())
        {
            long[] sequences = new long[POINTS];
            for (int i = 0; i < entry.entry().ranges().size(); i++)
            {
                BitSet points = ModelTokens.points(entry.entry().ranges().get(i));
                for (int p = points.nextSetBit(0); p >= 0; p = points.nextSetBit(p + 1))
                    sequences[p] = Math.max(sequences[p], entry.sequences().get(i));
            }
            addEntry(new Entry(entry.entry(), sequences));
        }
        truncate = checkpoint.truncate();
        settings = checkpoint.settings();
        for (OpenTransaction transaction : checkpoint.openTransactions())
            open.add(new Open(transaction.sequence(), (JournalRecord.TransactionRecord) transaction.record()));
    }

    /**
     * A copy, without a switch that waits.
     */
    private ReferenceState(ReferenceState from)
    {
        defects = from.defects;
        copyFrom(from);
    }

    private void copyFrom(ReferenceState from)
    {
        sequence = from.sequence;
        time = from.time;
        nextGenerationId = from.nextGenerationId;
        nextShardId = from.nextShardId;
        generations.clear();
        generations.addAll(from.generations);
        shards.clear();
        shards.putAll(from.shards);
        lowWaterMark = from.lowWaterMark;
        endedEpochs.clear();
        endedEpochs.addAll(from.endedEpochs);
        known.clear();
        known.addAll(from.known);
        pending.clear();
        for (Entry entry : from.pending)
            pending.add(new Entry(entry.target, entry.sequences.clone(), entry.source, entry.mode, entry.cause,
                                  entry.report, entry.since));
        truncate = from.truncate;
        open.clear();
        for (Open transaction : from.open)
        {
            Open copy = new Open(transaction.sequence, transaction.record);
            copy.isAborted = transaction.isAborted;
            open.add(copy);
        }
        wereLive.clear();
        wereLive.addAll(from.wereLive);
        marks = copy(from.marks);
        removedShards.clear();
        removedShards.putAll(from.removedShards);
        endedByReplace.clear();
        endedByReplace.addAll(from.endedByReplace);
        settings = from.settings;
    }

    private boolean has(JournalModel.Defect defect)
    {
        return defects.contains(defect);
    }

    @Override
    public void apply(JournalEntry entry)
    {
        if (entry.sequence() <= sequence)
            throw new IllegalStateException("Sequence " + entry.sequence() + " after " + sequence);
        long timeBefore = time;
        long sequenceBefore = sequence;
        sequence = entry.sequence();
        time = Math.max(time, entry.wallClock());
        // the frame says which records were durable when it was written
        durable(entry.durableSequence());
        JournalRecord record = entry.record();
        for (Waiting w : waiting)
            w.since.add(entry);
        if (record.type() == JournalRecord.Type.SHARDS || record.type() == JournalRecord.Type.GENERATION
            || record.type() == JournalRecord.Type.SETTINGS)
        {
            ReferenceState before = new ReferenceState(this);
            before.time = timeBefore;
            before.sequence = sequenceBefore;
            waiting.add(new Waiting(sequence, record, new TreeMap<>(shards), copy(marks), before));
        }
        if (record instanceof JournalRecord.TransactionRecord)
        {
            applyTransaction((JournalRecord.TransactionRecord) record);
            return;
        }
        switch (record.type())
        {
            case ABORT:
                Open aborted = find(((JournalRecord.Abort) record).transaction());
                if (aborted != null)
                    aborted.isAborted = true;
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
                for (Iterator<Open> i = open.iterator(); i.hasNext(); )
                {
                    JournalRecord.TransactionRecord transaction = i.next().record;
                    if (transaction instanceof JournalRecord.Flush
                        && ((JournalRecord.Flush) transaction).epoch() == epoch)
                        i.remove();
                }
                break;
            case SHARDS:
                JournalRecord.Shards change = (JournalRecord.Shards) record;
                changeShards(change.removed(), change.added(), change.entries());
                if (change.generationSwitched() != null)
                    serves(change.generationSwitched());
                if (change.moved() != null)
                    move(change.moved());
                break;
            case GENERATION:
                applyGeneration((JournalRecord.GenerationChange) record);
                break;
            case SETTINGS:
                settings = ((JournalRecord.SettingsChange) record).settings();
                break;
            case RETIRED:
                applyRetired((JournalRecord.Retired) record);
                break;
            case SHARD_FAILED:
                // a shard that is not in the state is ignored, as an unknown target is
                JournalRecord.ShardFailed failed = (JournalRecord.ShardFailed) record;
                Shard shard = shards.get(failed.shard());
                if (shard != null)
                {
                    int attempts = has(JournalModel.Defect.ATTEMPTS_NOT_COUNTED) ? shard.attempts() : failed.attempts();
                    shards.put(shard.id(), withState(shard, Shard.State.FAILED, failed.reason(), failed.isCorrupt(),
                                                     attempts));
                }
                break;
            case SHARD_REOPENED:
                Shard reopened = shards.get(((JournalRecord.ShardReopened) record).shard());
                if (reopened == null && has(JournalModel.Defect.REOPEN_REMOVED_SHARD))
                    reopened = removedShards.get(((JournalRecord.ShardReopened) record).shard());
                if (reopened != null)
                    shards.put(reopened.id(), withState(reopened, isBuilding(reopened) ? Shard.State.BUILDING
                                                                                       : Shard.State.SERVING,
                                                        null, false, reopened.attempts()));
                break;
            case TRUNCATE:
                applyTruncate((JournalRecord.Truncate) record);
                break;
            default:
                throw new IllegalStateException("The model writes no " + record.type());
        }
    }

    private void applyTransaction(JournalRecord.TransactionRecord record)
    {
        open.add(new Open(sequence, record));
        if (record instanceof JournalRecord.Flush)
        {
            JournalRecord.Flush flush = (JournalRecord.Flush) record;
            known.addAll(flush.sstables());
            for (Gap gap : flush.gaps())
            {
                if (!isTarget(gap.target()))
                    continue;
                for (KnownSSTable sstable : flush.sstables())
                    add(gap.target(), ModelTokens.points(gap.ranges()), sstable.id(), null,
                        PendingEntry.Cause.GAP, PendingEntry.Report.NOT_INDEXED);
            }
        }
        else if (record instanceof JournalRecord.Add)
        {
            JournalRecord.Add add = (JournalRecord.Add) record;
            for (AddedSSTable added : add.sstables())
            {
                known.add(added.sstable());
                BitSet points = has(JournalModel.Defect.ADD_WIDENED) ? ModelTokens.slice(0, POINTS - 1)
                                                                     : ModelTokens.points(added.ranges());
                for (Target target : targets())
                {
                    BitSet met = ModelTokens.and(points, slice(target));
                    if (!met.isEmpty())
                        add(target, met, added.sstable().id(), null, add.cause().known(),
                            has(JournalModel.Defect.ADD_REPORT_INCOMPLETE) ? PendingEntry.Report.INCOMPLETE
                                                                           : added.report().known());
                }
            }
            notIndexed(add);
        }
        else if (record instanceof JournalRecord.Replace)
        {
            JournalRecord.Replace replace = (JournalRecord.Replace) record;
            known.addAll(replace.outputs());
            wereLive.addAll(replace.inputs());
            // the tracker held the inputs: an add that named one has ended
            for (Open transaction : new ArrayList<>(open))
            {
                if (transaction.record instanceof JournalRecord.Add
                    && !Collections.disjoint(outputs(transaction.record), replace.inputs()))
                {
                    endedByReplace.add(transaction.record.transaction());
                    finish(transaction, true, Set.of());
                }
            }
        }
        else
        {
            JournalRecord.Drop drop = (JournalRecord.Drop) record;
            wereLive.addAll(drop.ids());
            for (PendingEntry entry : drop.entries())
            {
                if (isTarget(entry.target()))
                    addEntry(new Entry(entry, sequences(ModelTokens.points(entry.ranges()))));
            }
        }
    }

    private void applyBuilt(JournalRecord.Built built)
    {
        if (!has(JournalModel.Defect.NO_WERELIVE_FROM_BUILT))
            wereLive.addAll(built.read());
        Target target = built.target();
        if (!isTarget(target))
        {
            if (!has(JournalModel.Defect.BUILT_UNKNOWN_TO_GENERATION))
                return;
            target = Target.generation(generations.get(0).id());
        }
        if (has(JournalModel.Defect.BUILT_NOOP))
            return;
        BitSet points = ModelTokens.points(built.ranges());
        boolean isRangeBuild = built.kind().known() == JournalRecord.BuiltKind.RANGE_BUILD;
        // the range entries of a drop still open stay
        BitSet kept = new BitSet(POINTS);
        if (!has(JournalModel.Defect.DROP_ENTRIES_CLEARED))
        {
            for (Open transaction : open)
            {
                if (!(transaction.record instanceof JournalRecord.Drop))
                    continue;
                for (PendingEntry entry : ((JournalRecord.Drop) transaction.record).entries())
                {
                    if (entry.target().equals(target))
                        kept.or(ModelTokens.points(entry.ranges()));
                }
            }
        }
        for (Entry entry : pending)
        {
            if (!entry.target.equals(target))
                continue;
            if (entry.source == null ? !isRangeBuild : !built.read().contains(entry.source))
                continue;
            boolean isKept = entry.source == null && entry.mode.known() == PendingEntry.Mode.CHECKED;
            for (int p = points.nextSetBit(0); p >= 0; p = points.nextSetBit(p + 1))
            {
                if (isKept && kept.get(p))
                    continue;
                if (isCleared(entry.sequences[p], built.startSequence()))
                    entry.sequences[p] = 0;
            }
        }
        pending.removeIf(Entry::isEmpty);
    }

    private boolean isCleared(long rangeSequence, long startSequence)
    {
        if (has(JournalModel.Defect.NO_START_SEQUENCE))
            return true;
        if (has(JournalModel.Defect.START_OFF_BY_ONE))
            return rangeSequence <= startSequence;
        return rangeSequence < startSequence;
    }

    private void applyPending(JournalRecord.Pending record)
    {
        for (ReplacingEntry replacing : record.entries())
        {
            PendingEntry entry = replacing.entry();
            if (!isTarget(entry.target()))
                continue;
            if (!has(JournalModel.Defect.PENDING_KEEPS_REPLACED))
                pending.removeIf(e -> e.target.equals(entry.target()) && e.source != null
                                      && replacing.replaces().contains(e.source));
            addEntry(new Entry(entry, sequences(ModelTokens.points(entry.ranges()))));
        }
        if (record.kept() != null && !has(JournalModel.Defect.CLEANUP_KEEPS_ALL))
        {
            // a cleanup: what the node no longer owns is no longer pending
            BitSet owned = ModelTokens.points(record.kept());
            for (Entry entry : pending)
            {
                for (int p = 0; p < POINTS; p++)
                {
                    if (!owned.get(p))
                        entry.sequences[p] = 0;
                }
            }
            pending.removeIf(Entry::isEmpty);
        }
    }

    private void applyGeneration(JournalRecord.GenerationChange change)
    {
        nextGenerationId = Math.max(nextGenerationId, change.id() + 1);
        int index = -1;
        for (int i = 0; i < generations.size(); i++)
        {
            if (generations.get(i).id() == change.id())
                index = i;
        }
        if (change.generation() != null)
        {
            if (index < 0)
                generations.add(change.generation());
            else
                generations.set(index, change.generation());
            return;
        }
        if (index < 0)
            return;
        // its shards go with it, and the entries and marks of all of them
        generations.remove(index);
        Set<Target> gone = new HashSet<>();
        gone.add(Target.generation(change.id()));
        for (Iterator<Shard> i = shards.values().iterator(); i.hasNext(); )
        {
            Shard shard = i.next();
            if (shard.generation() == change.id())
            {
                gone.add(Target.shard(shard.id()));
                removedShards.put(shard.id(), shard);
                i.remove();
            }
        }
        if (!has(JournalModel.Defect.REMOVED_GENERATION_KEEPS_ENTRIES))
            pending.removeIf(entry -> gone.contains(entry.target));
        removeMarks(gone);
    }

    /**
     * No view has these targets any more, but the one that the switch being applied keeps of what was before it.
     */
    private void removeMarks(Set<Target> gone)
    {
        List<TreeMap<Long, List<Mark>>> views = new ArrayList<>();
        views.add(marks);
        for (Waiting w : waiting)
        {
            if (w.sequence < sequence)
                views.add(w.marks);
        }
        for (TreeMap<Long, List<Mark>> view : views)
        {
            for (List<Mark> epoch : view.values())
                epoch.removeIf(mark -> gone.contains(mark.target));
        }
    }

    private void serves(long id)
    {
        for (int i = 0; i < generations.size(); i++)
        {
            Generation generation = generations.get(i);
            if (generation.id() == id && generation.state() != Generation.State.SERVING)
                generations.set(i, new Generation(id, Generation.State.SERVING, generation.documentIndex(),
                                                  generation.pathIndexes(), generation.analyzerVersions(),
                                                  generation.format()));
        }
    }

    private void applyRetired(JournalRecord.Retired record)
    {
        if (record.kind().known() == JournalRecord.RetiredKind.EPOCH)
        {
            epochEnded(record.value());
            return;
        }
        // every boot up to the value: an epoch has its boot counter in its high 32 bits
        long last = record.value() >= 1L << 31 ? Long.MAX_VALUE : record.value() << 32 | 0xFFFF_FFFFL;
        marks.headMap(last, true).clear();
        for (Waiting w : waiting)
            w.marks.headMap(last, true).clear();
        if (last > lowWaterMark)
        {
            lowWaterMark = last;
            endedEpochs.headSet(last, true).clear();
            while (endedEpochs.contains(lowWaterMark + 1))
                endedEpochs.remove(++lowWaterMark);
        }
    }

    private void applyTruncate(JournalRecord.Truncate record)
    {
        switch (record.step())
        {
            case STARTED:
                truncate = new TruncateMarker(TruncateMarker.Step.STARTED, record.truncatedAt(), record.sstables());
                for (TruncatedSSTables directory : record.sstables())
                    wereLive.addAll(directory.ids());
                break;
            case APPLIED:
                Set<SSTableId> dropped = new HashSet<>();
                for (TruncatedSSTables directory : truncate.sstables())
                    dropped.addAll(directory.ids());
                known.removeIf(sstable -> dropped.contains(sstable.id()));
                if (!has(JournalModel.Defect.TRUNCATE_KEEPS_DROPPED_PENDING))
                    pending.removeIf(entry -> entry.source != null && dropped.contains(entry.source));
                changeShards(record.removed(), record.added(),
                             has(JournalModel.Defect.TRUNCATE_DROPS_PENDING) ? List.of() : record.entries());
                for (long epoch : record.retired())
                    epochEnded(epoch);
                truncate = new TruncateMarker(TruncateMarker.Step.APPLIED, truncate.truncatedAt(),
                                              truncate.sstables());
                break;
            case CLEARED:
                truncate = null;
                break;
            default:
                throw new IllegalStateException(record.step().toString());
        }
    }

    private void changeShards(List<Long> removed, List<Shard> added, List<PendingEntry> entries)
    {
        for (long id : removed)
        {
            Shard shard = shards.remove(id);
            if (shard != null)
                removedShards.put(id, shard);
            if (shard != null && isBuilding(shard))
            {
                Target target = Target.shard(id);
                pending.removeIf(entry -> entry.target.equals(target));
                removeMarks(Set.of(target));
            }
        }
        int count = added.size();
        if (has(JournalModel.Defect.SPLIT_LOSES_RANGE) && removed.size() == 1 && count > 1)
            count--;
        for (int i = 0; i < count; i++)
        {
            Shard shard = added.get(i);
            shards.put(shard.id(), shard);
            nextShardId = Math.max(nextShardId, shard.id() + 1);
        }
        for (PendingEntry entry : entries)
        {
            if (isTarget(entry.target()))
                addEntry(new Entry(entry, sequences(ModelTokens.points(entry.ranges()))));
        }
    }

    /**
     * The end of a rebuild: the shard serves, and its entries and gaps replace those of its generation in its slice.
     */
    private void move(Target moved)
    {
        Shard shard = shards.get(moved.id());
        Target generation = Target.generation(shard.generation());
        BitSet slice = ModelTokens.points(shard.slice());
        for (Entry entry : pending)
        {
            if (entry.target.equals(generation))
            {
                for (int p = slice.nextSetBit(0); p >= 0; p = slice.nextSetBit(p + 1))
                    entry.sequences[p] = 0;
            }
        }
        pending.removeIf(Entry::isEmpty);
        List<Entry> movedEntries = new ArrayList<>();
        for (Iterator<Entry> i = pending.iterator(); i.hasNext(); )
        {
            Entry entry = i.next();
            if (!entry.target.equals(moved))
                continue;
            i.remove();
            long[] sequences = new long[POINTS];
            for (int p = 0; p < POINTS; p++)
            {
                if (entry.sequences[p] != 0)
                    sequences[p] = has(JournalModel.Defect.MOVE_KEEPS_SEQUENCE) ? entry.sequences[p] : sequence;
            }
            CodedValue<PendingEntry.Cause> cause = has(JournalModel.Defect.MOVE_CAUSE_GAP)
                                                   ? CodedValue.of(PendingEntry.Cause.GAP) : entry.cause;
            movedEntries.add(new Entry(generation, sequences, entry.source, entry.mode, cause, entry.report,
                                       entry.since));
        }
        for (Entry entry : movedEntries)
            addEntry(entry);
        for (List<Mark> epoch : marks.values())
        {
            List<Mark> kept = new ArrayList<>();
            for (Mark mark : epoch)
            {
                if (mark.target.equals(generation))
                {
                    BitSet left = ModelTokens.andNot(mark.points, slice);
                    if (!left.isEmpty())
                        kept.add(new Mark(generation, left));
                }
                else if (mark.target.equals(moved))
                {
                    kept.add(new Mark(generation, mark.points));
                }
                else
                {
                    kept.add(mark);
                }
            }
            epoch.clear();
            epoch.addAll(kept);
        }
    }

    @Override
    public void endTransaction(TimeUUID transaction, boolean isCommitted, Set<SSTableId> live)
    {
        Open ended = find(transaction);
        if (ended == null)
        {
            if (endedByReplace.remove(transaction))
                return;
            throw new IllegalStateException("The transaction " + transaction + " is not open");
        }
        for (Waiting w : waiting)
            w.since.add(new Ended(transaction, isCommitted, live));
        finish(ended, isCommitted, live);
    }

    @Override
    public void resolve(Set<SSTableId> live)
    {
        isResolving = true;
        for (Open transaction : new ArrayList<>(open))
        {
            boolean isCommitted = isCommitted(transaction.record, live);
            if (transaction.isAborted && has(JournalModel.Defect.ABORT_WINS))
                isCommitted = false;
            if (transaction.record instanceof JournalRecord.Flush && has(JournalModel.Defect.RESOLVE_FLUSH_ALWAYS))
                isCommitted = true;
            // a failed drop may have removed an id, or an offline tool after it: the startup cannot tell
            List<KnownSSTable> gone = new ArrayList<>();
            if (transaction.record instanceof JournalRecord.Drop && transaction.isAborted)
            {
                for (KnownSSTable sstable : known)
                {
                    if (((JournalRecord.Drop) transaction.record).ids().contains(sstable.id())
                        && !live.contains(sstable.id()))
                        gone.add(sstable);
                }
            }
            finish(transaction, isCommitted, live);
            for (KnownSSTable sstable : gone)
                checkSpan(sstable, PendingEntry.Cause.RECONCILE, PendingEntry.Report.INCOMPLETE);
            // a window of a target without an entry for them, or the startup, may have read the sstables of an add
            if (transaction.record instanceof JournalRecord.Add && !isCommitted)
            {
                JournalRecord.Add add = (JournalRecord.Add) transaction.record;
                for (AddedSSTable added : add.sstables())
                    checkSpan(added.sstable(), add.cause().known(), added.report().known());
                notIndexed(add);
            }
        }
        isResolving = false;
    }

    /**
     * A checked range entry from the first to the last token of the sstable, for every target.
     */
    private void checkSpan(KnownSSTable sstable, PendingEntry.Cause cause, PendingEntry.Report report)
    {
        BitSet range = ModelTokens.slice(ModelTokens.point(sstable.first()), ModelTokens.point(sstable.last()));
        for (Target target : targets())
        {
            BitSet met = ModelTokens.and(range, slice(target));
            if (!met.isEmpty())
                add(target, met, null, PendingEntry.Mode.CHECKED, cause, report);
        }
    }

    /**
     * As a startup decides: committed when the outputs are or were live, a flush without sstables, a drop when none
     * of its sstables is live.
     */
    private boolean isCommitted(JournalRecord.TransactionRecord record, Set<SSTableId> live)
    {
        if (record instanceof JournalRecord.Flush && ((JournalRecord.Flush) record).sstables().isEmpty())
            return true;
        if (record instanceof JournalRecord.Drop)
        {
            for (SSTableId id : ((JournalRecord.Drop) record).ids())
            {
                if (live.contains(id))
                    return false;
            }
            return true;
        }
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

    /**
     * @param live the sstables that are live: those of a drop that are gone leave the known ones, those still live
     * stay, whether the drop has committed or failed part way
     */
    private void finish(Open transaction, boolean isCommitted, Set<SSTableId> live)
    {
        open.remove(transaction);
        JournalRecord.TransactionRecord record = transaction.record;
        if (record instanceof JournalRecord.Drop)
        {
            JournalRecord.Drop drop = (JournalRecord.Drop) record;
            if (has(JournalModel.Defect.DROP_PER_TRANSACTION))
            {
                boolean isAnyLive = false;
                for (SSTableId id : drop.ids())
                    isAnyLive |= live.contains(id);
                if (!isAnyLive)
                    known.removeIf(sstable -> drop.ids().contains(sstable.id()));
            }
            else
            {
                known.removeIf(sstable -> drop.ids().contains(sstable.id()) && !live.contains(sstable.id()));
            }
            if (!isCommitted && has(JournalModel.Defect.ABORTED_DROP_LOSES_ENTRIES))
            {
                for (PendingEntry added : drop.entries())
                    pending.removeIf(entry -> entry.target.equals(added.target()) && entry.source == null
                                              && entry.cause.code() == added.cause().code());
            }
            return;
        }
        if (isCommitted)
        {
            if (record instanceof JournalRecord.Flush)
                epochEnded(((JournalRecord.Flush) record).epoch());
            else if (record instanceof JournalRecord.Replace)
                known.removeIf(sstable -> ((JournalRecord.Replace) record).inputs().contains(sstable.id()));
            return;
        }
        Set<SSTableId> outputs = new HashSet<>(outputs(record));
        known.removeIf(sstable -> outputs.contains(sstable.id()));
        if (!isResolving || !has(JournalModel.Defect.RESOLVE_KEEPS_ABORTED_ENTRIES))
            pending.removeIf(entry -> entry.source != null && outputs.contains(entry.source));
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

    @Override
    public void markGap(long epoch, long shard, List<Range<Token>> ranges)
    {
        BitSet points = ModelTokens.points(ranges);
        Target after = targetOf(shards, shard);
        if (after != null)
            marks.computeIfAbsent(epoch, e -> new ArrayList<>()).add(new Mark(after, points));
        for (Waiting w : waiting)
        {
            if (!has(JournalModel.Defect.ONE_VIEW_OF_MARKS))
            {
                Target before = targetOf(w.shards, shard);
                if (before != null)
                    w.marks.computeIfAbsent(epoch, e -> new ArrayList<>()).add(new Mark(before, points));
            }
            w.since.add(new Marked(epoch, shard, ranges));
        }
    }

    @Nullable
    private static Target targetOf(Map<Long, Shard> shards, long id)
    {
        Shard shard = shards.get(id);
        if (shard == null)
            return null;
        return isBuilding(shard) ? Target.shard(id) : Target.generation(shard.generation());
    }

    @Override
    public void durable(long durableSequence)
    {
        waiting.removeIf(w -> w.sequence <= durableSequence);
    }

    @Override
    public List<TimeUUID> abortedTransactions()
    {
        List<TimeUUID> aborted = new ArrayList<>();
        for (Open transaction : open)
        {
            if (transaction.isAborted && !has(JournalModel.Defect.ABORTED_NOT_LISTED))
                aborted.add(transaction.record.transaction());
        }
        return aborted;
    }

    @Override
    public List<Long> waitingSwitches()
    {
        List<Long> sequences = new ArrayList<>();
        for (Waiting w : waiting)
            sequences.add(w.sequence);
        return sequences;
    }

    /**
     * Takes back the state before the switch, and gives it again what came after it: the records, the later switches
     * included, which wait again, the ends of transactions and the marks, which now take the targets as they were
     * before it. Of a {@code settings} switch a disable, a {@code pause} and its {@code resume} stay; what an undone
     * switch keeps counts as an event for the older switches that still wait.
     */
    @Override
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
        List<Waiting> older = new ArrayList<>(waiting.subList(0, index));
        for (Waiting w : older)
        {
            // what they saw from the undone record on comes again below
            for (int i = 0; i < w.since.size(); i++)
            {
                Object event = w.since.get(i);
                if (event instanceof JournalEntry && ((JournalEntry) event).sequence() == switchSequence)
                {
                    w.since.subList(i, w.since.size()).clear();
                    break;
                }
            }
        }
        copyFrom(undone.before);
        waiting.clear();
        waiting.addAll(older);
        if (undone.record instanceof JournalRecord.SettingsChange && !has(JournalModel.Defect.UNDO_SETTINGS_ALL))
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
     * What an undo keeps of a {@code settings} switch: a disable, a {@code pause} and its {@code resume}.
     */
    private void keepSettings(Settings undone)
    {
        boolean isDisabled = has(JournalModel.Defect.UNDO_KEEPS_ENABLE) ? undone.isDisabled()
                                                                        : undone.isDisabled() || settings.isDisabled();
        settings = new Settings(isDisabled, undone.areReadsDisabled() || settings.areReadsDisabled(),
                                undone.areBuildsPaused(), settings.overrides(), settings.formatWritten());
        for (Waiting w : waiting)
            w.since.add(new Kept(undone));
    }

    @Override
    public void checkpointSequence(long checkpointSequence)
    {
        if (checkpointSequence <= sequence)
            throw new IllegalStateException("Sequence " + checkpointSequence + " of a checkpoint after " + sequence);
        if (!waiting.isEmpty())
            throw new IllegalStateException("A checkpoint while the switch at " + waiting.get(0).sequence + " waits");
        sequence = checkpointSequence;
    }

    @Override
    public List<Gap> gaps(long epoch)
    {
        List<Mark> all = new ArrayList<>(marks.getOrDefault(epoch, List.of()));
        for (Waiting w : waiting)
            all.addAll(w.marks.getOrDefault(epoch, List.of()));
        Map<Target, BitSet> union = new LinkedHashMap<>();
        for (Mark mark : all)
        {
            BitSet points = union.get(mark.target);
            if (points == null)
                union.put(mark.target, (BitSet) mark.points.clone());
            else if (!has(JournalModel.Defect.GAP_JOINED_WRONGLY))
                points.or(mark.points);
        }
        List<Gap> gaps = new ArrayList<>();
        for (Map.Entry<Target, BitSet> gap : union.entrySet())
            gaps.add(new Gap(gap.getKey(), ModelTokens.ranges(gap.getValue())));
        return gaps;
    }

    @Override
    public Checkpoint checkpoint()
    {
        List<KnownSSTable> sortedKnown = new ArrayList<>(known);
        sortedKnown.sort(Comparator.comparing(sstable -> sstable.id().toString()));
        List<Entry> sortedPending = new ArrayList<>(pending);
        sortedPending.sort(ENTRY_ORDER);
        List<CheckpointEntry> entries = new ArrayList<>();
        for (Entry entry : sortedPending)
            entries.add(entry.toCheckpoint(has(JournalModel.Defect.CHECKPOINT_WITHOUT_SINCE)));
        List<OpenTransaction> transactions = new ArrayList<>();
        for (Open transaction : open)
            transactions.add(new OpenTransaction(transaction.sequence, transaction.record));
        transactions.sort(Comparator.comparingLong(OpenTransaction::sequence));
        return new Checkpoint(time, nextGenerationId, nextShardId, generations, new ArrayList<>(shards.values()),
                              lowWaterMark, new ArrayList<>(endedEpochs), sortedKnown, entries,
                              has(JournalModel.Defect.CHECKPOINT_WITHOUT_TRUNCATE) ? null : truncate, settings,
                              transactions, List.of(), false);
    }

    @Override
    public long lastSequence()
    {
        return sequence;
    }

    /**
     * The epoch has ended: its marks are forgotten.
     */
    private void epochEnded(long epoch)
    {
        if (!has(JournalModel.Defect.MARKS_LEAK))
        {
            marks.remove(epoch);
            for (Waiting w : waiting)
                w.marks.remove(epoch);
        }
        if (epoch <= lowWaterMark)
            return;
        if (has(JournalModel.Defect.LWM_EARLY))
        {
            lowWaterMark = epoch;
            endedEpochs.headSet(epoch, true).clear();
        }
        else
        {
            endedEpochs.add(epoch);
        }
        while (endedEpochs.contains(lowWaterMark + 1))
            endedEpochs.remove(++lowWaterMark);
    }

    private void add(Target target, BitSet points, @Nullable SSTableId source, @Nullable PendingEntry.Mode mode,
                     PendingEntry.Cause cause, PendingEntry.Report report)
    {
        addEntry(new Entry(target, sequences(points), source, mode == null ? null : CodedValue.of(mode),
                           CodedValue.of(cause), CodedValue.of(report), time));
    }

    /**
     * What is pending for the cause of the record becomes not indexed at the points that it says.
     */
    private void notIndexed(JournalRecord.Add add)
    {
        if (has(JournalModel.Defect.NOT_INDEXED_IGNORED))
            return;
        BitSet points = ModelTokens.points(add.notIndexed());
        for (Entry entry : new ArrayList<>(pending))
        {
            if (entry.cause.code() != add.cause().code() || entry.report.is(PendingEntry.Report.NOT_INDEXED))
                continue;
            long[] moved = new long[POINTS];
            for (int p = points.nextSetBit(0); p >= 0; p = points.nextSetBit(p + 1))
            {
                moved[p] = entry.sequences[p];
                entry.sequences[p] = 0;
            }
            Entry notIndexed = new Entry(entry.target, moved, entry.source, entry.mode, entry.cause,
                                         CodedValue.of(PendingEntry.Report.NOT_INDEXED), entry.since);
            if (!notIndexed.isEmpty())
                addEntry(notIndexed);
        }
        pending.removeIf(Entry::isEmpty);
    }

    /**
     * Adds an entry; it joins one of the same target, source or mode, cause and report.
     */
    private void addEntry(Entry added)
    {
        for (Entry entry : pending)
        {
            boolean isSameSourceOrMode = added.source == null
                                         ? entry.source == null && entry.mode.code() == added.mode.code()
                                         : added.source.equals(entry.source);
            if (isSameSourceOrMode && entry.target.equals(added.target) && entry.cause.code() == added.cause.code()
                && entry.report.code() == added.report.code())
            {
                for (int p = 0; p < POINTS; p++)
                    entry.sequences[p] = Math.max(entry.sequences[p], added.sequences[p]);
                entry.since = has(JournalModel.Defect.SINCE_NEWEST) ? Math.max(entry.since, added.since)
                                                                     : Math.min(entry.since, added.since);
                return;
            }
        }
        pending.add(added);
    }

    private long[] sequences(BitSet points)
    {
        long[] sequences = new long[POINTS];
        for (int p = points.nextSetBit(0); p >= 0; p = points.nextSetBit(p + 1))
            sequences[p] = sequence;
        return sequences;
    }

    /**
     * @return the generations, and the shards being built
     */
    private List<Target> targets()
    {
        List<Target> targets = new ArrayList<>();
        for (Generation generation : generations)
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
        {
            for (Generation generation : generations)
            {
                if (generation.id() == target.id())
                    return true;
            }
            return false;
        }
        Shard shard = shards.get(target.id());
        return shard != null && isBuilding(shard);
    }

    private BitSet slice(Target target)
    {
        if (target.kind() == Target.Kind.GENERATION)
            return ModelTokens.slice(0, POINTS - 1);
        return ModelTokens.points(shards.get(target.id()).slice());
    }

    static boolean isBuilding(Shard shard)
    {
        return !shard.replaces().isEmpty() || shard.state().known() == Shard.State.BUILDING;
    }

    static Shard withState(Shard shard, Shard.State state, @Nullable String failure, boolean isCorrupt, int attempts)
    {
        return new Shard(shard.id(), shard.generation(), shard.slice(), shard.dataDirectory(), shard.splitFactor(),
                         shard.luceneVersion(), CodedValue.of(state), shard.replaces(), failure, isCorrupt, attempts);
    }

    @Nullable
    private Open find(TimeUUID transaction)
    {
        for (Open o : open)
        {
            if (o.record.transaction().equals(transaction))
                return o;
        }
        return null;
    }

    private static TreeMap<Long, List<Mark>> copy(TreeMap<Long, List<Mark>> marks)
    {
        TreeMap<Long, List<Mark>> copy = new TreeMap<>();
        for (Map.Entry<Long, List<Mark>> epoch : marks.entrySet())
            copy.put(epoch.getKey(), new ArrayList<>(epoch.getValue()));
        return copy;
    }

    private static final class Open
    {
        final long sequence;
        final JournalRecord.TransactionRecord record;
        /** An {@code abort} was applied: only the end of the transaction, or a startup, decides. */
        boolean isAborted;

        Open(long sequence, JournalRecord.TransactionRecord record)
        {
            this.sequence = sequence;
            this.record = record;
        }
    }

    private static final class Mark
    {
        final Target target;
        final BitSet points;

        Mark(Target target, BitSet points)
        {
            this.target = target;
            this.points = points;
        }
    }

    /**
     * A {@code shards} record that waits: the shards and the marks as they were before it, the state before it, and
     * what came after it, for an undo.
     */
    private static final class Waiting
    {
        final long sequence;
        final JournalRecord record;
        final TreeMap<Long, Shard> shards;
        final TreeMap<Long, List<Mark>> marks;
        final ReferenceState before;
        /**
         * The records ({@link JournalEntry}), the ends of transactions, the marks and what undone switches kept, since
         * the record.
         */
        final List<Object> since = new ArrayList<>();

        Waiting(long sequence, JournalRecord record, TreeMap<Long, Shard> shards, TreeMap<Long, List<Mark>> marks,
                ReferenceState before)
        {
            this.sequence = sequence;
            this.record = record;
            this.shards = shards;
            this.marks = marks;
            this.before = before;
        }
    }

    /** What the undo of a {@code settings} switch kept. */
    private static final class Kept
    {
        final Settings settings;

        Kept(Settings settings)
        {
            this.settings = settings;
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

    /** A total order on what an entry holds: entries equal in it give the same checkpoint entry. */
    private static final Comparator<Entry> ENTRY_ORDER = (a, b) -> {
        int c = Integer.compare(a.target.kind().ordinal(), b.target.kind().ordinal());
        if (c == 0)
            c = Long.compare(a.target.id(), b.target.id());
        if (c == 0)
            c = Long.compare(a.since, b.since);
        if (c == 0)
            c = Integer.compare(a.cause.code(), b.cause.code());
        if (c == 0)
            c = Integer.compare(a.mode == null ? -1 : a.mode.code(), b.mode == null ? -1 : b.mode.code());
        if (c == 0)
            c = Integer.compare(a.report.code(), b.report.code());
        if (c == 0)
            c = Arrays.compare(a.sequences, b.sequences);
        if (c == 0)
            c = String.valueOf(a.source).compareTo(String.valueOf(b.source));
        return c;
    };

    /**
     * A pending entry, with the sequence of each point; 0 for a point it does not hold.
     */
    private static final class Entry
    {
        final Target target;
        final long[] sequences;
        @Nullable
        final SSTableId source;
        @Nullable
        final CodedValue<PendingEntry.Mode> mode;
        final CodedValue<PendingEntry.Cause> cause;
        final CodedValue<PendingEntry.Report> report;
        long since;

        Entry(PendingEntry entry, long[] sequences)
        {
            this(entry.target(), sequences, entry.source(), entry.mode(), entry.cause(), entry.report(),
                 entry.since());
        }

        Entry(Target target, long[] sequences, @Nullable SSTableId source,
              @Nullable CodedValue<PendingEntry.Mode> mode, CodedValue<PendingEntry.Cause> cause,
              CodedValue<PendingEntry.Report> report, long since)
        {
            this.target = target;
            this.sequences = sequences;
            this.source = source;
            this.mode = mode;
            this.cause = cause;
            this.report = report;
            this.since = since;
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

        /**
         * @return the entry with a range for each run of points of one sequence
         */
        CheckpointEntry toCheckpoint(boolean isWithoutSince)
        {
            List<Range<Token>> ranges = new ArrayList<>();
            List<Long> rangeSequences = new ArrayList<>();
            int p = 0;
            while (p < POINTS)
            {
                if (sequences[p] == 0)
                {
                    p++;
                    continue;
                }
                int to = p;
                while (to + 1 < POINTS && sequences[to + 1] == sequences[p])
                    to++;
                ranges.add(ModelTokens.range(p, to));
                rangeSequences.add(sequences[p]);
                p = to + 1;
            }
            return new CheckpointEntry(new PendingEntry(target, ranges, source, mode, cause, report,
                                                        isWithoutSince ? 0 : since),
                                       rangeSequences);
        }

        @Override
        public String toString()
        {
            return target + " " + Arrays.toString(sequences) + " " + source;
        }
    }
}
