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
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.utils.TimeUUID;

/**
 * {@link JournalState} as the {@link ModelState} of {@link JournalModel}.
 * <p>
 * Some {@link JournalModel.Defect}s of {@link ReferenceState} can be given to the journal state from outside, by
 * changing what it receives or what it returns: those of {@link #MUTATIONS}. The others need a change inside it.
 */
final class JournalStateAdapter implements ModelState
{
    /** The defects that this adapter gives the journal state. */
    static final Set<JournalModel.Defect> MUTATIONS = EnumSet.of(JournalModel.Defect.SPLIT_LOSES_RANGE,
                                                                 JournalModel.Defect.ABORT_WINS,
                                                                 JournalModel.Defect.GAP_JOINED_WRONGLY,
                                                                 JournalModel.Defect.TRUNCATE_DROPS_PENDING,
                                                                 JournalModel.Defect.START_OFF_BY_ONE,
                                                                 JournalModel.Defect.BUILT_NOOP,
                                                                 JournalModel.Defect.ADD_WIDENED,
                                                                 JournalModel.Defect.PENDING_KEEPS_REPLACED,
                                                                 JournalModel.Defect.BUILT_UNKNOWN_TO_GENERATION,
                                                                 JournalModel.Defect.RESOLVE_FLUSH_ALWAYS,
                                                                 JournalModel.Defect.ATTEMPTS_NOT_COUNTED,
                                                                 JournalModel.Defect.CHECKPOINT_WITHOUT_TRUNCATE,
                                                                 JournalModel.Defect.CHECKPOINT_WITHOUT_SINCE,
                                                                 JournalModel.Defect.ADD_REPORT_INCOMPLETE,
                                                                 JournalModel.Defect.NOT_INDEXED_IGNORED,
                                                                 JournalModel.Defect.DROP_PER_TRANSACTION,
                                                                 JournalModel.Defect.NO_START_SEQUENCE,
                                                                 JournalModel.Defect.CLEANUP_KEEPS_ALL,
                                                                 JournalModel.Defect.ABORTED_NOT_LISTED);

    private final JournalState state;
    private final Set<JournalModel.Defect> mutations;
    /** The transactions whose {@code abort} the state has received, for a mutation. */
    private final Set<TimeUUID> aborted = new HashSet<>();

    JournalStateAdapter(Checkpoint checkpoint, long sequence, Set<JournalModel.Defect> mutations)
    {
        if (!MUTATIONS.containsAll(mutations))
            throw new IllegalArgumentException("Not given from outside: " + mutations);
        this.state = new JournalState(checkpoint, sequence);
        this.mutations = mutations;
    }

    static ModelState.Factory factory(Set<JournalModel.Defect> mutations)
    {
        return (checkpoint, sequence) -> new JournalStateAdapter(checkpoint, sequence, mutations);
    }

    private boolean has(JournalModel.Defect defect)
    {
        return mutations.contains(defect);
    }

    @Override
    public void apply(JournalEntry entry)
    {
        JournalRecord record = mutated(entry);
        if (record instanceof JournalRecord.Abort)
            aborted.add(((JournalRecord.Abort) record).transaction());
        state.apply(record == entry.record() ? entry : new JournalEntry(entry.sequence(), entry.durableSequence(),
                                                                         entry.wallClock(), record));
    }

    private JournalRecord mutated(JournalEntry entry)
    {
        JournalRecord record = entry.record();
        if (record instanceof JournalRecord.Add)
            return mutated((JournalRecord.Add) record);
        if (record instanceof JournalRecord.Built)
            return mutated((JournalRecord.Built) record, entry.sequence());
        if (record instanceof JournalRecord.Pending && has(JournalModel.Defect.PENDING_KEEPS_REPLACED))
        {
            List<ReplacingEntry> entries = new ArrayList<>();
            for (ReplacingEntry replacing : ((JournalRecord.Pending) record).entries())
                entries.add(new ReplacingEntry(replacing.entry(), List.of()));
            return new JournalRecord.Pending(entries, ((JournalRecord.Pending) record).kept());
        }
        if (record instanceof JournalRecord.Pending && has(JournalModel.Defect.CLEANUP_KEEPS_ALL))
            return new JournalRecord.Pending(((JournalRecord.Pending) record).entries(), null);
        if (record instanceof JournalRecord.Shards && has(JournalModel.Defect.SPLIT_LOSES_RANGE))
        {
            JournalRecord.Shards shards = (JournalRecord.Shards) record;
            if (shards.removed().size() == 1 && shards.added().size() > 1)
                return new JournalRecord.Shards(shards.removed(),
                                                shards.added().subList(0, shards.added().size() - 1),
                                                shards.generationSwitched(), shards.entries(), shards.moved());
        }
        if (record instanceof JournalRecord.Truncate && has(JournalModel.Defect.TRUNCATE_DROPS_PENDING))
        {
            JournalRecord.Truncate truncate = (JournalRecord.Truncate) record;
            return new JournalRecord.Truncate(truncate.step(), truncate.truncatedAt(), truncate.sstables(), List.of(),
                                              truncate.removed(), truncate.added(), truncate.retired());
        }
        if (record instanceof JournalRecord.ShardFailed && has(JournalModel.Defect.ATTEMPTS_NOT_COUNTED))
        {
            JournalRecord.ShardFailed failed = (JournalRecord.ShardFailed) record;
            for (Shard shard : state.checkpoint().shards())
            {
                if (shard.id() == failed.shard())
                    return new JournalRecord.ShardFailed(failed.shard(), failed.reason(), failed.isCorrupt(),
                                                         shard.attempts());
            }
        }
        return record;
    }

    private JournalRecord mutated(JournalRecord.Add add)
    {
        if (!has(JournalModel.Defect.ADD_WIDENED) && !has(JournalModel.Defect.ADD_REPORT_INCOMPLETE)
            && !has(JournalModel.Defect.NOT_INDEXED_IGNORED))
            return add;
        List<AddedSSTable> sstables = new ArrayList<>();
        for (AddedSSTable added : add.sstables())
        {
            List<Range<Token>> ranges = added.ranges();
            if (has(JournalModel.Defect.ADD_WIDENED))
                ranges = List.of(new Range<>(ModelTokens.token(0).minValue(), ModelTokens.token(0).minValue()));
            CodedValue<PendingEntry.Report> report = has(JournalModel.Defect.ADD_REPORT_INCOMPLETE)
                                                     ? CodedValue.of(PendingEntry.Report.INCOMPLETE)
                                                     : added.report();
            sstables.add(new AddedSSTable(added.sstable(), ranges, report));
        }
        List<Range<Token>> notIndexed = has(JournalModel.Defect.NOT_INDEXED_IGNORED) ? List.of() : add.notIndexed();
        return new JournalRecord.Add(add.transaction(), add.cause(), sstables, notIndexed);
    }

    private JournalRecord mutated(JournalRecord.Built built, long sequence)
    {
        Target target = built.target();
        if (has(JournalModel.Defect.BUILT_UNKNOWN_TO_GENERATION) && !isTarget(target))
            target = Target.generation(state.checkpoint().generations().get(0).id());
        List<Range<Token>> ranges = has(JournalModel.Defect.BUILT_NOOP) ? List.of() : built.ranges();
        long start = built.startSequence();
        if (has(JournalModel.Defect.START_OFF_BY_ONE))
            start++;
        if (has(JournalModel.Defect.NO_START_SEQUENCE))
            start = sequence; // above that of every range
        if (target == built.target() && ranges == built.ranges() && start == built.startSequence())
            return built;
        return new JournalRecord.Built(built.kind(), target, ranges, built.read(), start);
    }

    private boolean isTarget(Target target)
    {
        Checkpoint checkpoint = state.checkpoint();
        if (target.kind() == Target.Kind.GENERATION)
        {
            for (Generation generation : checkpoint.generations())
            {
                if (generation.id() == target.id())
                    return true;
            }
            return false;
        }
        for (Shard shard : checkpoint.shards())
        {
            if (shard.id() == target.id())
                return JournalState.isBuilding(shard);
        }
        return false;
    }

    @Override
    public void endTransaction(TimeUUID transaction, boolean isCommitted, Set<SSTableId> live)
    {
        JournalRecord.TransactionRecord record = openTransaction(transaction);
        if (record == null)
            throw new IllegalStateException("No open transaction " + transaction);
        state.endTransaction(transaction, isCommitted, liveForDrop(record, live));
    }

    /**
     * For a mutation: the sstables of a drop stay known while any of them is live.
     */
    private Set<SSTableId> liveForDrop(JournalRecord.TransactionRecord record, Set<SSTableId> live)
    {
        if (!has(JournalModel.Defect.DROP_PER_TRANSACTION) || !(record instanceof JournalRecord.Drop))
            return live;
        List<SSTableId> ids = ((JournalRecord.Drop) record).ids();
        for (SSTableId id : ids)
        {
            if (live.contains(id))
            {
                Set<SSTableId> all = new HashSet<>(live);
                all.addAll(ids);
                return all;
            }
        }
        return live;
    }

    @Override
    public void resolve(Set<SSTableId> live)
    {
        Set<SSTableId> resolvedLive = live;
        for (OpenTransaction transaction : state.checkpoint().openTransactions())
        {
            JournalRecord.TransactionRecord record = (JournalRecord.TransactionRecord) transaction.record();
            if (has(JournalModel.Defect.ABORT_WINS) && aborted.contains(record.transaction()))
            {
                state.endTransaction(record.transaction(), false, liveForDrop(record, live));
            }
            else if (has(JournalModel.Defect.DROP_PER_TRANSACTION) && record instanceof JournalRecord.Drop)
            {
                state.endTransaction(record.transaction(), true, liveForDrop(record, live));
            }
            else if (has(JournalModel.Defect.RESOLVE_FLUSH_ALWAYS) && record instanceof JournalRecord.Flush)
            {
                // its sstables taken for live: the startup commits it
                if (resolvedLive == live)
                    resolvedLive = new HashSet<>(live);
                for (KnownSSTable sstable : ((JournalRecord.Flush) record).sstables())
                    resolvedLive.add(sstable.id());
            }
        }
        state.resolve(resolvedLive);
    }

    private JournalRecord.TransactionRecord openTransaction(TimeUUID transaction)
    {
        for (OpenTransaction open : state.checkpoint().openTransactions())
        {
            JournalRecord.TransactionRecord record = (JournalRecord.TransactionRecord) open.record();
            if (record.transaction().equals(transaction))
                return record;
        }
        return null;
    }

    @Override
    public void markGap(long epoch, long shard, List<Range<Token>> ranges)
    {
        if (has(JournalModel.Defect.GAP_JOINED_WRONGLY) && isMarked(epoch, shard))
            return; // only the first mark of a target counts
        state.markGap(epoch, shard, ranges);
    }

    private boolean isMarked(long epoch, long shard)
    {
        Target target = null;
        for (Shard record : state.checkpoint().shards())
        {
            if (record.id() == shard)
                target = JournalState.isBuilding(record) ? Target.shard(shard) : Target.generation(record.generation());
        }
        for (Gap gap : state.gaps(epoch))
        {
            if (gap.target().equals(target))
                return true;
        }
        return false;
    }

    @Override
    public void durable(long sequence)
    {
        state.durable(sequence);
    }

    @Override
    public List<Long> waitingSwitches()
    {
        return state.waitingSwitches();
    }

    @Override
    public List<TimeUUID> abortedTransactions()
    {
        return has(JournalModel.Defect.ABORTED_NOT_LISTED) ? List.of() : state.abortedTransactions();
    }

    @Override
    public void undo(long switchSequence)
    {
        state.undo(switchSequence);
    }

    @Override
    public void checkpointSequence(long sequence)
    {
        state.checkpointSequence(sequence);
    }

    @Override
    public List<Gap> gaps(long epoch)
    {
        return state.gaps(epoch);
    }

    @Override
    public Checkpoint checkpoint()
    {
        Checkpoint checkpoint = state.checkpoint();
        if (!has(JournalModel.Defect.CHECKPOINT_WITHOUT_TRUNCATE) && !has(JournalModel.Defect.CHECKPOINT_WITHOUT_SINCE))
            return checkpoint;
        List<CheckpointEntry> pending = checkpoint.pending();
        if (has(JournalModel.Defect.CHECKPOINT_WITHOUT_SINCE))
        {
            pending = new ArrayList<>();
            for (CheckpointEntry entry : checkpoint.pending())
            {
                PendingEntry e = entry.entry();
                pending.add(new CheckpointEntry(new PendingEntry(e.target(), e.ranges(), e.source(), e.mode(),
                                                                 e.cause(), e.report(), 0),
                                                entry.sequences()));
            }
        }
        return new Checkpoint(checkpoint.time(), checkpoint.nextGenerationId(), checkpoint.nextShardId(),
                              checkpoint.generations(), checkpoint.shards(), checkpoint.lowWaterMark(),
                              checkpoint.endedEpochs(), checkpoint.known(), pending,
                              has(JournalModel.Defect.CHECKPOINT_WITHOUT_TRUNCATE) ? null : checkpoint.truncate(),
                              checkpoint.settings(), checkpoint.openTransactions(), checkpoint.unknownItems());
    }

    @Override
    public long lastSequence()
    {
        return state.lastSequence();
    }
}
