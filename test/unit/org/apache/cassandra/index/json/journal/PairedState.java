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
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.utils.TimeUUID;

/**
 * {@link ReferenceState} and {@link JournalState} side by side: every call goes to both, and after each one their
 * checkpoints must hold the same, in the form of {@link ModelView}, and their last sequences be equal. The answers are
 * those of the journal state.
 */
final class PairedState implements ModelState
{
    private final ReferenceState reference;
    private final JournalStateAdapter state;

    private PairedState(Checkpoint checkpoint, long sequence)
    {
        reference = new ReferenceState(checkpoint, sequence, EnumSet.noneOf(JournalModel.Defect.class));
        state = new JournalStateAdapter(checkpoint, sequence, EnumSet.noneOf(JournalModel.Defect.class));
        compare(() -> "create");
    }

    static ModelState.Factory factory()
    {
        return PairedState::new;
    }

    private void compare(Supplier<String> call)
    {
        Checkpoint expected = reference.checkpoint();
        Checkpoint actual = state.checkpoint();
        if (!isSame(expected, actual))
            throw new IllegalStateException("After " + call.get() + " the reference and the journal state differ in\n"
                                            + new ModelView(expected).difference(new ModelView(actual))
                                            + "settings: " + expected.settings() + " / " + actual.settings());
        if (reference.lastSequence() != state.lastSequence())
            throw new IllegalStateException("After " + call + " the last sequences are " + reference.lastSequence()
                                            + " and " + state.lastSequence());
    }

    /**
     * @return whether the checkpoints hold the same, as {@link ModelView} compares them, and the same settings
     */
    private static boolean isSame(Checkpoint a, Checkpoint b)
    {
        return a.time() == b.time() && a.nextGenerationId() == b.nextGenerationId()
               && a.nextShardId() == b.nextShardId() && a.lowWaterMark() == b.lowWaterMark()
               && new HashSet<>(a.endedEpochs()).equals(new HashSet<>(b.endedEpochs()))
               && isSame(a.generations(), b.generations(), Generation::id)
               && isSame(a.shards(), b.shards(), Shard::id)
               && isSame(a.known(), b.known(), KnownSSTable::id)
               && Objects.equals(a.truncate(), b.truncate()) && a.settings().equals(b.settings())
               && isSame(a.openTransactions(), b.openTransactions(),
                         t -> ((JournalRecord.TransactionRecord) t.record()).transaction())
               && pending(a).equals(pending(b));
    }

    /** The same values, in any order: most often in the same one. */
    private static <T> boolean isSame(List<T> a, List<T> b, Function<T, Object> id)
    {
        return a.size() == b.size() && (a.equals(b) || byId(a, id).equals(byId(b, id)));
    }

    /** Values by their ids, so that their order does not count and they are compared by their fields alone. */
    private static <T> Object byId(List<T> values, Function<T, Object> id)
    {
        if (values.size() <= 1)
            return values;
        Map<Object, T> byId = new HashMap<>();
        for (T value : values)
            byId.put(id.apply(value), value);
        return byId;
    }

    /**
     * @return by target, source, mode, cause and report, the sequence of each point and the oldest time last
     */
    private static Map<List<Object>, List<Long>> pending(Checkpoint checkpoint)
    {
        Map<List<Object>, long[]> pending = new HashMap<>();
        for (CheckpointEntry entry : checkpoint.pending())
        {
            PendingEntry item = entry.entry();
            long[] values = pending.computeIfAbsent(Arrays.asList(item.target().kind(), item.target().id(),
                                                                  item.source(),
                                                                  item.mode() == null ? -1 : item.mode().code(),
                                                                  item.cause().code(), item.report().code()), k -> {
                long[] initial = new long[ModelTokens.POINTS + 1];
                initial[ModelTokens.POINTS] = Long.MAX_VALUE;
                return initial;
            });
            for (int i = 0; i < item.ranges().size(); i++)
            {
                BitSet points = ModelTokens.points(item.ranges().get(i));
                for (int p = points.nextSetBit(0); p >= 0; p = points.nextSetBit(p + 1))
                    values[p] = Math.max(values[p], entry.sequences().get(i));
            }
            values[ModelTokens.POINTS] = Math.min(values[ModelTokens.POINTS], item.since());
        }
        Map<List<Object>, List<Long>> lists = new HashMap<>();
        for (Map.Entry<List<Object>, long[]> entry : pending.entrySet())
        {
            List<Long> values = new ArrayList<>();
            for (long value : entry.getValue())
                values.add(value);
            lists.put(entry.getKey(), values);
        }
        return lists;
    }

    @Override
    public void apply(JournalEntry entry)
    {
        reference.apply(entry);
        state.apply(entry);
        compare(() -> "the record at " + entry.sequence() + ", " + entry.record());
    }

    @Override
    public void endTransaction(TimeUUID transaction, boolean isCommitted, Set<SSTableId> live)
    {
        reference.endTransaction(transaction, isCommitted, live);
        state.endTransaction(transaction, isCommitted, live);
        compare(() -> "the end of " + transaction);
    }

    @Override
    public void resolve(Set<SSTableId> live)
    {
        reference.resolve(live);
        state.resolve(live);
        compare(() -> "resolve");
    }

    @Override
    public void markGap(long epoch, long shard, List<Range<Token>> ranges)
    {
        reference.markGap(epoch, shard, ranges);
        state.markGap(epoch, shard, ranges);
    }

    @Override
    public void durable(long sequence)
    {
        reference.durable(sequence);
        state.durable(sequence);
    }

    @Override
    public List<Long> waitingSwitches()
    {
        List<Long> mine = state.waitingSwitches();
        if (!mine.equals(reference.waitingSwitches()))
            throw new JournalModel.Violation("The switches that wait: " + reference.waitingSwitches()
                                             + " in the reference, " + mine + " in the journal state");
        return mine;
    }

    @Override
    public List<TimeUUID> abortedTransactions()
    {
        List<TimeUUID> mine = state.abortedTransactions();
        if (!mine.equals(reference.abortedTransactions()))
            throw new JournalModel.Violation("The aborted open transactions: " + reference.abortedTransactions()
                                             + " in the reference, " + mine + " in the journal state");
        return mine;
    }

    @Override
    public void undo(long switchSequence)
    {
        reference.undo(switchSequence);
        state.undo(switchSequence);
        compare(() -> "undo of " + switchSequence);
    }

    @Override
    public void checkpointSequence(long sequence)
    {
        reference.checkpointSequence(sequence);
        state.checkpointSequence(sequence);
    }

    @Override
    public List<Gap> gaps(long epoch)
    {
        List<Gap> gaps = state.gaps(epoch);
        Map<Target, BitSet> mine = points(gaps);
        Map<Target, BitSet> theirs = points(reference.gaps(epoch));
        if (!mine.equals(theirs))
            throw new IllegalStateException("The gaps of epoch " + epoch + " are " + theirs + " in the reference and "
                                            + mine + " in the journal state");
        return gaps;
    }

    private static Map<Target, BitSet> points(List<Gap> gaps)
    {
        Map<Target, BitSet> points = new HashMap<>();
        for (Gap gap : gaps)
        {
            points.merge(gap.target(), ModelTokens.points(gap.ranges()), (a, b) -> {
                BitSet or = (BitSet) a.clone();
                or.or(b);
                return or;
            });
        }
        return points;
    }

    @Override
    public Checkpoint checkpoint()
    {
        return state.checkpoint();
    }

    @Override
    public long lastSequence()
    {
        return state.lastSequence();
    }
}
