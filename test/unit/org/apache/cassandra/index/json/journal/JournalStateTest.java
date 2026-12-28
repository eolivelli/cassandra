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
import java.util.BitSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import org.junit.Test;

import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.RandomPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.utils.TimeUUID;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Cases of {@link JournalState} written out; {@link JournalStateModelTest} runs it under the randomized model.
 */
public class JournalStateTest
{
    private static final long GENERATION = 5;
    private static final Target GENERATION_TARGET = Target.generation(GENERATION);
    private static final long WALL_CLOCK = 1_700_000_000_000L;

    private static int nextTransaction;

    private static TimeUUID transaction()
    {
        return TimeUUID.atUnixMicrosWithLsb(1_700_000_000_000_000L + nextTransaction++, 0x8123456789abcdefL);
    }

    private static Shard shard(long id, int from, int to, Shard.State state, List<Long> replaces)
    {
        return shard(id, GENERATION, from, to, state, replaces);
    }

    private static Shard shard(long id, long generation, int from, int to, Shard.State state, List<Long> replaces)
    {
        return new Shard(id, generation, ModelTokens.range(from, to), "/d", 1, "9.12.0", CodedValue.of(state),
                         replaces, null, false, 0);
    }

    private static Generation generation(long id, Generation.State state)
    {
        return new Generation(id, state, new IndexDefinition("doc_idx", JournalSamples.NONCE, Map.of()), List.of(),
                              Map.of(), FormatVersion.V1_0);
    }

    private static Checkpoint checkpoint()
    {
        return checkpoint(ReferenceState.SETTINGS);
    }

    private static Checkpoint checkpoint(Settings settings)
    {
        return new Checkpoint(WALL_CLOCK, GENERATION + 1, 3, List.of(generation(GENERATION, Generation.State.SERVING)),
                              List.of(shard(1, 0, 7, Shard.State.SERVING, List.of()),
                                      shard(2, 8, 15, Shard.State.SERVING, List.of())),
                              0, List.of(), List.of(), List.of(), null, settings, List.of(), List.of());
    }

    private static Settings settings(boolean isDisabled, boolean areBuildsPaused, Map<String, String> overrides)
    {
        return new Settings(isDisabled, false, areBuildsPaused, overrides, FormatVersion.V1_0);
    }

    private static PendingEntry checkedEntry(Target target, int from, int to, PendingEntry.Cause cause)
    {
        return new PendingEntry(target, List.of(ModelTokens.range(from, to)), null,
                                CodedValue.of(PendingEntry.Mode.CHECKED), CodedValue.of(cause),
                                CodedValue.of(PendingEntry.Report.INCOMPLETE), WALL_CLOCK);
    }

    private static Map<Target, BitSet> gaps(JournalState state, long epoch)
    {
        Map<Target, BitSet> gaps = new TreeMap<>((a, b) -> a.kind() != b.kind() ? a.kind().compareTo(b.kind())
                                                                                : Long.compare(a.id(), b.id()));
        for (Gap gap : state.gaps(epoch))
            gaps.put(gap.target(), ModelTokens.points(gap.ranges()));
        return gaps;
    }

    private static KnownSSTable sstable(int id, int from, int to)
    {
        return new KnownSSTable(new SequenceBasedSSTableId(id), 100, CodedValue.of(KnownSSTable.CheckKind.STATISTICS),
                                "", ModelTokens.token(from), ModelTokens.token(to));
    }

    private static PendingEntry checked(Target target, int from, int to)
    {
        return new PendingEntry(target, List.of(ModelTokens.range(from, to)), null,
                                CodedValue.of(PendingEntry.Mode.CHECKED), CodedValue.of(PendingEntry.Cause.RECONCILE),
                                CodedValue.of(PendingEntry.Report.INCOMPLETE), WALL_CLOCK);
    }

    /** Appends a record, every earlier one durable. */
    private static long append(JournalState state, JournalRecord record)
    {
        return append(state, record, state.lastSequence());
    }

    private static long append(JournalState state, JournalRecord record, long durable)
    {
        return state.append(record, 1, durable, WALL_CLOCK + state.lastSequence()).sequence();
    }

    /** The pending set as points, by target, source, mode, cause and report. */
    private static Map<String, BitSet> pending(JournalState state)
    {
        Map<String, BitSet> pending = new TreeMap<>();
        for (CheckpointEntry item : state.checkpoint().pending())
        {
            PendingEntry entry = item.entry();
            String key = entry.target() + " " + entry.source() + " " + entry.mode() + " " + entry.cause() + " "
                         + entry.report();
            pending.computeIfAbsent(key, k -> new BitSet()).or(ModelTokens.points(entry.ranges()));
        }
        return pending;
    }

    private static String key(Target target, SSTableId source, PendingEntry.Mode mode, PendingEntry.Cause cause,
                              PendingEntry.Report report)
    {
        return target + " " + source + " " + (mode == null ? null : CodedValue.of(mode)) + " " + CodedValue.of(cause)
               + " " + CodedValue.of(report);
    }

    /**
     * A {@code built} clears a range only where its sequence is below the start sequence of the build.
     */
    @Test
    public void testBuiltClearsOnlyBelowItsStartSequence()
    {
        for (int startOffset = 0; startOffset < 2; startOffset++)
        {
            JournalState state = new JournalState(checkpoint(), 1);
            KnownSSTable flushed = sstable(10, 0, 15);
            TimeUUID flush = transaction();
            long flushSequence = append(state, new JournalRecord.Flush(flush, 1, List.of(flushed),
                                                                       List.of(new Gap(GENERATION_TARGET,
                                                                                       List.of(ModelTokens.range(0, 3)))
                                                                       )));
            assertTrue(state.endTransaction(flush, true, Set.of(flushed.id())));
            String key = key(GENERATION_TARGET, flushed.id(), null, PendingEntry.Cause.GAP,
                             PendingEntry.Report.NOT_INDEXED);
            assertEquals(Map.of(key, ModelTokens.slice(0, 3)), pending(state));
            append(state, new JournalRecord.Built(CodedValue.of(JournalRecord.BuiltKind.SOURCE_SCAN), GENERATION_TARGET,
                                                  List.of(ModelTokens.range(0, 15)), List.of(flushed.id()),
                                                  flushSequence + startOffset));
            assertEquals(startOffset == 0 ? Map.of(key, ModelTokens.slice(0, 3)) : Map.of(), pending(state));
        }
    }

    /**
     * The checked range entries of a {@code drop} stay while it is open, also across a {@code built}, and when it
     * fails; after its end a range build clears them.
     */
    @Test
    public void testDropEntriesStayWhileItIsOpen()
    {
        JournalState state = new JournalState(checkpoint(), 1);
        KnownSSTable flushed = sstable(10, 2, 5);
        TimeUUID flush = transaction();
        append(state, new JournalRecord.Flush(flush, 1, List.of(flushed), List.of()));
        assertTrue(state.endTransaction(flush, true, Set.of(flushed.id())));
        TimeUUID drop = transaction();
        append(state, new JournalRecord.Drop(drop, List.of(flushed.id()), List.of(checked(GENERATION_TARGET, 2, 5))));
        String key = key(GENERATION_TARGET, null, PendingEntry.Mode.CHECKED, PendingEntry.Cause.RECONCILE,
                         PendingEntry.Report.INCOMPLETE);
        long start = state.lastSequence() + 1;
        append(state, new JournalRecord.Built(CodedValue.of(JournalRecord.BuiltKind.RANGE_BUILD), GENERATION_TARGET,
                                              List.of(ModelTokens.range(0, 15)), List.of(), start));
        assertEquals(Map.of(key, ModelTokens.slice(2, 5)), pending(state));
        append(state, new JournalRecord.Abort(drop));
        assertTrue(state.endTransaction(drop, false, Set.of(flushed.id())));
        assertFalse(state.endTransaction(drop, false, Set.of(flushed.id())));
        assertEquals(Map.of(key, ModelTokens.slice(2, 5)), pending(state));
        assertEquals(1, state.checkpoint().known().size());
        append(state, new JournalRecord.Built(CodedValue.of(JournalRecord.BuiltKind.RANGE_BUILD), GENERATION_TARGET,
                                              List.of(ModelTokens.range(0, 15)), List.of(), state.lastSequence() + 1));
        assertEquals(Map.of(), pending(state));
    }

    /**
     * At a startup, the ids of a {@code drop} with an {@code abort} record that are gone leave the known sstables
     * with a checked range entry from their first to their last token, incomplete, for every target; without the
     * {@code abort} only the drop's own entries stay.
     */
    @Test
    public void testStartupChecksTheGoneIdsOfAFailedDrop()
    {
        for (boolean isAborted : new boolean[]{ false, true })
        {
            JournalState state = new JournalState(checkpoint(), 1);
            append(state, new JournalRecord.Shards(List.of(), List.of(shard(3, 0, 7, Shard.State.BUILDING,
                                                                            List.of(1L))),
                                                   null, List.of(), null));
            KnownSSTable flushed = sstable(10, 6, 9);
            TimeUUID flush = transaction();
            append(state, new JournalRecord.Flush(flush, 1, List.of(flushed), List.of()));
            assertTrue(state.endTransaction(flush, true, Set.of(flushed.id())));
            TimeUUID drop = transaction();
            append(state, new JournalRecord.Drop(drop, List.of(flushed.id()), List.of()));
            if (isAborted)
                append(state, new JournalRecord.Abort(drop));
            state.resolve(Set.of());
            assertTrue(state.checkpoint().known().isEmpty());
            assertTrue(state.checkpoint().openTransactions().isEmpty());
            Map<String, BitSet> expected = new TreeMap<>();
            if (isAborted)
            {
                expected.put(key(GENERATION_TARGET, null, PendingEntry.Mode.CHECKED, PendingEntry.Cause.RECONCILE,
                                 PendingEntry.Report.INCOMPLETE), ModelTokens.slice(6, 9));
                expected.put(key(Target.shard(3), null, PendingEntry.Mode.CHECKED, PendingEntry.Cause.RECONCILE,
                                 PendingEntry.Report.INCOMPLETE), ModelTokens.slice(6, 7));
            }
            assertEquals(expected, pending(state));
        }
    }

    /**
     * An {@code add} that a startup drops leaves its entries as checked range entries of the same cause and report;
     * one whose sstables are live is committed and keeps them under its sources.
     */
    @Test
    public void testStartupTurnsTheEntriesOfADroppedAddIntoRanges()
    {
        for (boolean isLive : new boolean[]{ false, true })
        {
            JournalState state = new JournalState(checkpoint(), 1);
            KnownSSTable streamed = sstable(10, 1, 4);
            TimeUUID add = transaction();
            AddedSSTable added = new AddedSSTable(streamed, List.of(ModelTokens.range(1, 4)),
                                                  CodedValue.of(PendingEntry.Report.INCOMPLETE));
            append(state, new JournalRecord.Add(add, CodedValue.of(PendingEntry.Cause.REPAIR), List.of(added),
                                                List.of()));
            state.resolve(isLive ? Set.of(streamed.id()) : Set.of());
            assertTrue(state.checkpoint().openTransactions().isEmpty());
            String key = isLive ? key(GENERATION_TARGET, streamed.id(), null, PendingEntry.Cause.REPAIR,
                                      PendingEntry.Report.INCOMPLETE)
                                : key(GENERATION_TARGET, null, PendingEntry.Mode.CHECKED, PendingEntry.Cause.REPAIR,
                                      PendingEntry.Report.INCOMPLETE);
            assertEquals(Map.of(key, ModelTokens.slice(1, 4)), pending(state));
            assertEquals(isLive ? 1 : 0, state.checkpoint().known().size());
        }
    }

    /**
     * An {@code add} makes what is pending for its cause not indexed in the ranges that it says, its own sstables
     * included, and nothing else. A build that began before it still ends what it read.
     */
    @Test
    public void testAddWithRangesNotIndexed()
    {
        JournalState state = new JournalState(checkpoint(), 1);
        CodedValue<PendingEntry.Report> incomplete = CodedValue.of(PendingEntry.Report.INCOMPLETE);
        PendingEntry.Cause imported = PendingEntry.Cause.IMPORT;
        KnownSSTable[] sstables = { sstable(10, 0, 7), sstable(11, 0, 7), sstable(12, 4, 12), sstable(13, 0, 7) };
        TimeUUID[] adds = { transaction(), transaction(), transaction() };
        append(state, new JournalRecord.Add(adds[0], CodedValue.of(imported),
                                            List.of(new AddedSSTable(sstables[0], List.of(ModelTokens.range(0, 7)),
                                                                     incomplete),
                                                    new AddedSSTable(sstables[3], List.of(ModelTokens.range(0, 7)),
                                                                     incomplete)), List.of()));
        append(state, new JournalRecord.Add(adds[1], CodedValue.of(PendingEntry.Cause.REPAIR),
                                            List.of(new AddedSSTable(sstables[1], List.of(ModelTokens.range(0, 7)),
                                                                     incomplete)), List.of()));
        state.sstablesAdded(List.of(sstables[0].id(), sstables[3].id()));
        state.sstablesAdded(List.of(sstables[1].id()));
        // one is compacted, and its entry becomes a range to check
        TimeUUID replace = transaction();
        append(state, new JournalRecord.Replace(replace, List.of(sstables[3].id()), List.of(sstable(14, 0, 7))));
        state.endTransaction(replace, true, Set.of());
        append(state, new JournalRecord.Pending(state.goneSources(Set.of()), null));
        long begun = state.lastSequence() + 1;
        append(state, new JournalRecord.Add(adds[2], CodedValue.of(imported),
                                            List.of(new AddedSSTable(sstables[2], List.of(ModelTokens.range(4, 12)),
                                                                     incomplete)),
                                            List.of(ModelTokens.range(6, 9))));

        PendingEntry.Report few = PendingEntry.Report.INCOMPLETE;
        PendingEntry.Report many = PendingEntry.Report.NOT_INDEXED;
        PendingEntry.Mode checked = PendingEntry.Mode.CHECKED;
        BitSet around = ModelTokens.slice(4, 5);
        around.or(ModelTokens.slice(10, 12));
        Map<String, BitSet> expected = new TreeMap<>();
        expected.put(key(GENERATION_TARGET, sstables[0].id(), null, imported, few), ModelTokens.slice(0, 5));
        expected.put(key(GENERATION_TARGET, sstables[0].id(), null, imported, many), ModelTokens.slice(6, 7));
        expected.put(key(GENERATION_TARGET, null, checked, imported, few), ModelTokens.slice(0, 5));
        expected.put(key(GENERATION_TARGET, null, checked, imported, many), ModelTokens.slice(6, 7));
        expected.put(key(GENERATION_TARGET, sstables[1].id(), null, PendingEntry.Cause.REPAIR, few),
                     ModelTokens.slice(0, 7));
        expected.put(key(GENERATION_TARGET, sstables[2].id(), null, imported, few), around);
        expected.put(key(GENERATION_TARGET, sstables[2].id(), null, imported, many), ModelTokens.slice(6, 9));
        assertEquals(expected, pending(state));

        append(state, new JournalRecord.Built(CodedValue.of(JournalRecord.BuiltKind.SOURCE_SCAN), GENERATION_TARGET,
                                              List.of(ModelTokens.range(0, 15)), List.of(sstables[0].id()), begun));
        expected.keySet().removeIf(key -> key.contains(' ' + sstables[0].id().toString() + ' '));
        assertEquals(expected, pending(state));

        // a start that does not find the sstable keeps the report of each range
        state.resolve(Set.of());
        assertEquals(ModelTokens.slice(6, 9),
                     pending(state).get(key(GENERATION_TARGET, null, checked, imported, many)));
        BitSet left = ModelTokens.slice(0, 5);
        left.or(ModelTokens.slice(10, 12));
        assertEquals(left, pending(state).get(key(GENERATION_TARGET, null, checked, imported, few)));
    }

    /**
     * An {@code add} whose sstable gets no tracker notification stays open, and a range build over its ranges leaves
     * its entries; a {@code replace} that names its sstable ends it, and its entries stay under their source.
     */
    @Test
    public void testAddWithoutNotificationEndsAtAReplace()
    {
        JournalState state = new JournalState(checkpoint(), 1);
        KnownSSTable imported = sstable(10, 1, 4);
        TimeUUID add = transaction();
        AddedSSTable added = new AddedSSTable(imported, List.of(ModelTokens.range(1, 4)),
                                              CodedValue.of(PendingEntry.Report.NOT_INDEXED));
        append(state, new JournalRecord.Add(add, CodedValue.of(PendingEntry.Cause.IMPORT), List.of(added), List.of()));
        append(state, new JournalRecord.Built(CodedValue.of(JournalRecord.BuiltKind.RANGE_BUILD), GENERATION_TARGET,
                                              List.of(ModelTokens.range(0, 15)), List.of(), state.lastSequence() + 1));
        String key = key(GENERATION_TARGET, imported.id(), null, PendingEntry.Cause.IMPORT,
                         PendingEntry.Report.NOT_INDEXED);
        assertEquals(Map.of(key, ModelTokens.slice(1, 4)), pending(state));
        assertEquals(1, state.checkpoint().openTransactions().size());
        KnownSSTable compacted = sstable(11, 1, 4);
        TimeUUID replace = transaction();
        append(state, new JournalRecord.Replace(replace, List.of(imported.id()), List.of(compacted)));
        assertEquals(1, state.checkpoint().openTransactions().size());
        assertFalse(state.endTransaction(add, true, Set.of(imported.id())));
        assertEquals(Map.of(key, ModelTokens.slice(1, 4)), pending(state));
    }

    /**
     * The entries of an aborted {@code drop} stay where they overlap an older entry of the same key, with the higher
     * sequence, so that a build started between the two clears neither.
     */
    @Test
    public void testAbortedDropOverlapsAnOlderEntry()
    {
        JournalState state = new JournalState(checkpoint(), 1);
        TimeUUID first = transaction();
        long older = append(state, new JournalRecord.Drop(first, List.of(), List.of(checked(GENERATION_TARGET, 0, 5))));
        assertTrue(state.endTransaction(first, true, Set.of()));
        TimeUUID drop = transaction();
        append(state, new JournalRecord.Drop(drop, List.of(), List.of(checked(GENERATION_TARGET, 3, 8))));
        append(state, new JournalRecord.Abort(drop));
        assertTrue(state.endTransaction(drop, false, Set.of()));
        String key = key(GENERATION_TARGET, null, PendingEntry.Mode.CHECKED, PendingEntry.Cause.RECONCILE,
                         PendingEntry.Report.INCOMPLETE);
        assertEquals(Map.of(key, ModelTokens.slice(0, 8)), pending(state));
        append(state, new JournalRecord.Built(CodedValue.of(JournalRecord.BuiltKind.RANGE_BUILD), GENERATION_TARGET,
                                              List.of(ModelTokens.range(0, 15)), List.of(), older + 1));
        assertEquals(Map.of(key, ModelTokens.slice(3, 8)), pending(state));
    }

    /**
     * A {@code flush} without sstables is committed at a startup, and its epoch ends; one whose outputs were never
     * live leaves its epoch open.
     */
    @Test
    public void testStartupEndsTheEpochOfAnEmptyFlush()
    {
        JournalState state = new JournalState(checkpoint(), 1);
        append(state, new JournalRecord.Flush(transaction(), 1, List.of(), List.of()));
        append(state, new JournalRecord.Flush(transaction(), 2, List.of(sstable(10, 0, 3)), List.of()));
        state.resolve(Set.of());
        Checkpoint checkpoint = state.checkpoint();
        assertEquals(1, checkpoint.lowWaterMark());
        assertEquals(List.of(), checkpoint.endedEpochs());
        assertTrue(checkpoint.known().isEmpty());
    }

    /**
     * Gap marks for a target that is not one, or for an epoch that has ended, are ignored.
     */
    @Test
    public void testMarksOfUnknownTargetsAreIgnored()
    {
        JournalState state = new JournalState(checkpoint(), 1);
        append(state, new JournalRecord.Flush(transaction(), 1, List.of(), List.of()));
        state.markGap(1, 99, List.of(ModelTokens.range(0, 3)));
        assertTrue(state.gaps(1).isEmpty());
        state.markGap(1, 1, List.of(ModelTokens.range(0, 3)));
        assertEquals(1, state.gaps(1).size());
        assertEquals(GENERATION_TARGET, state.gaps(1).get(0).target());
        append(state, new JournalRecord.Confirmed(1));
        state.markGap(1, 1, List.of(ModelTokens.range(4, 5)));
        assertTrue(state.gaps(1).isEmpty());
    }

    /**
     * The undo of a switch after later records gives what a replay without the switch gives.
     */
    @Test
    public void testUndoOfASwitchAfterLaterRecords()
    {
        JournalState state = new JournalState(checkpoint(), 1);
        JournalState without = new JournalState(checkpoint(), 1);
        List<JournalEntry> later = new ArrayList<>();
        long switched = append(state, new JournalRecord.Shards(List.of(), List.of(shard(3, 0, 7, Shard.State.BUILDING,
                                                                                    List.of(1L))),
                                                               null, List.of(checked(Target.shard(3), 0, 7)), null),
                               1);
        assertEquals(List.of(switched), state.waitingSwitches());
        KnownSSTable flushed = sstable(10, 0, 15);
        TimeUUID flush = transaction();
        later.add(state.append(new JournalRecord.Flush(flush, 1, List.of(flushed),
                                                       List.of(new Gap(GENERATION_TARGET,
                                                                       List.of(ModelTokens.range(0, 1))),
                                                               new Gap(Target.shard(3),
                                                                       List.of(ModelTokens.range(0, 1))))),
                               1, 1, WALL_CLOCK + 10));
        assertTrue(state.endTransaction(flush, true, Set.of(flushed.id())));
        assertThrows(IllegalStateException.class, () -> state.resolve(Set.of()));
        state.undo(switched);
        assertTrue(state.waitingSwitches().isEmpty());
        // the record keeps its sequence: the replay without the switch skips it
        JournalEntry flushed2 = later.get(0);
        without.apply(new JournalEntry(flushed2.sequence(), 1, flushed2.wallClock(), flushed2.record()));
        without.endTransaction(flush, true, Set.of(flushed.id()));
        assertEquals("", new ModelView(without.checkpoint()).difference(new ModelView(state.checkpoint())));
    }

    /**
     * A replay of the records from a checkpoint gives the state in memory.
     */
    @Test
    public void testReplayGivesTheStateInMemory()
    {
        JournalState state = new JournalState(checkpoint(), 1);
        List<JournalEntry> entries = new ArrayList<>();
        KnownSSTable first = sstable(10, 0, 7);
        KnownSSTable second = sstable(11, 4, 12);
        TimeUUID flush = transaction();
        entries.add(state.append(new JournalRecord.Flush(flush, 1, List.of(first),
                                                         List.of(new Gap(GENERATION_TARGET,
                                                                         List.of(ModelTokens.range(0, 7))))),
                                 1, 1, WALL_CLOCK + 1));
        entries.add(state.append(new JournalRecord.Confirmed(1), 1, state.lastSequence(), WALL_CLOCK + 2));
        TimeUUID replace = transaction();
        entries.add(state.append(new JournalRecord.Replace(replace, List.of(first.id()), List.of(second)), 1,
                                 state.lastSequence(), WALL_CLOCK + 3));
        TimeUUID drop = transaction();
        entries.add(state.append(new JournalRecord.Drop(drop, List.of(second.id()),
                                                        List.of(checked(GENERATION_TARGET, 4, 12))),
                                 1, state.lastSequence(), WALL_CLOCK + 4));
        JournalState replayed = new JournalState(checkpoint(), 1);
        for (JournalEntry entry : entries)
            replayed.apply(entry);
        assertEquals("", new ModelView(replayed.checkpoint()).difference(new ModelView(state.checkpoint())));
        // and from a checkpoint in the middle
        JournalState middle = new JournalState(checkpoint(), 1);
        middle.apply(entries.get(0));
        middle.apply(entries.get(1));
        JournalState fromMiddle = new JournalState(middle.checkpoint(), middle.lastSequence());
        fromMiddle.apply(entries.get(2));
        fromMiddle.apply(entries.get(3));
        assertEquals("", new ModelView(fromMiddle.checkpoint()).difference(new ModelView(state.checkpoint())));
    }

    /**
     * The undo of a {@code settings} switch keeps a disable, a {@code pause} and a {@code resume}; an enable and the
     * overrides are undone.
     */
    @Test
    public void testUndoOfASettingsSwitchKeepsOnlyADisableAndAPauseOrResume()
    {
        Map<String, String> overrides = Map.of("refresh_period", "2s");
        // enabled and running; the switch disables, pauses and overrides
        JournalState state = new JournalState(checkpoint(settings(false, false, Map.of())), 1);
        long switched = append(state, new JournalRecord.SettingsChange(settings(true, true, overrides)));
        assertEquals(List.of(switched), state.waitingSwitches());
        state.undo(switched);
        assertEquals(settings(true, true, Map.of()), state.checkpoint().settings());
        // disabled and paused, with overrides; the switch enables, resumes and drops the overrides
        state = new JournalState(checkpoint(settings(true, true, overrides)), 1);
        switched = append(state, new JournalRecord.SettingsChange(settings(false, false, Map.of())));
        state.undo(switched);
        assertEquals(settings(true, false, overrides), state.checkpoint().settings());
        // made durable, a switch stays whole
        state = new JournalState(checkpoint(settings(true, false, Map.of())), 1);
        switched = append(state, new JournalRecord.SettingsChange(settings(false, false, overrides)));
        state.durable(switched);
        assertTrue(state.waitingSwitches().isEmpty());
        assertEquals(settings(false, false, overrides), state.checkpoint().settings());
    }

    /**
     * Of two {@code settings} switches that wait, the undo of the newer and then of the older keeps the disable of the
     * newer; the undo of the older first applies the newer again, which still waits.
     */
    @Test
    public void testUndoOfTwoWaitingSettingsSwitches()
    {
        Map<String, String> overrides = Map.of("refresh_period", "2s");
        for (boolean isNewerFirst : new boolean[]{ true, false })
        {
            JournalState state = new JournalState(checkpoint(), 1);
            long older = append(state, new JournalRecord.SettingsChange(settings(false, false, overrides)), 1);
            long newer = append(state, new JournalRecord.SettingsChange(settings(true, false, overrides)), 1);
            assertEquals(List.of(older, newer), state.waitingSwitches());
            if (isNewerFirst)
            {
                state.undo(newer);
                assertEquals(settings(true, false, overrides), state.checkpoint().settings());
                assertEquals(List.of(older), state.waitingSwitches());
                state.undo(older);
            }
            else
            {
                state.undo(older);
                assertEquals(settings(true, false, overrides), state.checkpoint().settings());
                assertEquals(List.of(newer), state.waitingSwitches());
                state.undo(newer);
            }
            assertTrue(state.waitingSwitches().isEmpty());
            assertEquals(settings(true, false, Map.of()), state.checkpoint().settings());
        }
    }

    /**
     * The reads disabled by a switch that is undone stay disabled, and reads enabled by one do not.
     */
    @Test
    public void testUndoOfASettingsSwitchKeepsTheReadsDisabled()
    {
        for (boolean areDisabled : new boolean[]{ true, false })
        {
            Settings base = new Settings(false, !areDisabled, false, Map.of(), FormatVersion.V1_0);
            Settings changed = new Settings(false, areDisabled, false, Map.of(), FormatVersion.V1_0);
            JournalState state = new JournalState(checkpoint(base), 1);
            state.undo(append(state, new JournalRecord.SettingsChange(changed)));
            assertTrue(state.checkpoint().settings().areReadsDisabled());
        }
    }

    /**
     * A pause and then a resume wait: the undo of the pause leaves the resume as it is, and the undo of both, in either
     * order, leaves the builds running.
     */
    @Test
    public void testUndoOfAPauseAndItsResume()
    {
        for (boolean isPauseFirst : new boolean[]{ true, false })
        {
            JournalState state = new JournalState(checkpoint(), 1);
            long pause = append(state, new JournalRecord.SettingsChange(settings(false, true, Map.of())), 1);
            long resume = append(state, new JournalRecord.SettingsChange(settings(false, false, Map.of())), 1);
            state.undo(isPauseFirst ? pause : resume);
            assertFalse(state.checkpoint().settings().areBuildsPaused());
            assertEquals(List.of(isPauseFirst ? resume : pause), state.waitingSwitches());
            state.undo(isPauseFirst ? resume : pause);
            assertEquals(settings(false, false, Map.of()), state.checkpoint().settings());
        }
    }

    /**
     * Three {@code settings} switches wait and the middle one disables: undone from the newest, the disable stays.
     */
    @Test
    public void testUndoOfThreeWaitingSettingsSwitches()
    {
        JournalState state = new JournalState(checkpoint(), 1);
        long first = append(state, new JournalRecord.SettingsChange(settings(false, true, Map.of())), 1);
        long middle = append(state, new JournalRecord.SettingsChange(settings(true, true, Map.of())), 1);
        long last = append(state, new JournalRecord.SettingsChange(settings(false, false, Map.of())), 1);
        state.undo(last);
        state.undo(middle);
        state.undo(first);
        assertEquals(settings(true, false, Map.of()), state.checkpoint().settings());
    }

    /**
     * A shard being built, or a generation, removed while a {@code settings} switch waits leaves no gap in the view
     * before the switch, since the undo removes it again; one removed by a switch keeps its gaps until that switch is
     * durable.
     */
    @Test
    public void testGapsOfTargetsRemovedWhileASwitchWaits()
    {
        long next = GENERATION + 1;
        for (boolean isGeneration : new boolean[]{ false, true })
        {
            JournalState state = new JournalState(checkpoint(), 1);
            append(state, new JournalRecord.GenerationChange(next, generation(next, Generation.State.BUILDING)));
            append(state, new JournalRecord.Shards(List.of(), List.of(shard(10, next, 0, 15, Shard.State.BUILDING,
                                                                             List.of())),
                                                   null, List.of(), null));
            state.durable(state.lastSequence());
            state.markGap(1, 10, List.of(ModelTokens.range(6, 7)));
            long durable = state.lastSequence();
            long disable = append(state, new JournalRecord.SettingsChange(settings(true, false, Map.of())), durable);
            assertEquals(Map.of(Target.shard(10), ModelTokens.slice(6, 7)), gaps(state, 1));
            if (isGeneration)
            {
                long removal = append(state, new JournalRecord.GenerationChange(next, null), durable);
                assertEquals(Map.of(Target.shard(10), ModelTokens.slice(6, 7)), gaps(state, 1));
                state.undo(removal);
                assertEquals(Map.of(Target.shard(10), ModelTokens.slice(6, 7)), gaps(state, 1));
                removal = append(state, new JournalRecord.GenerationChange(next, null), durable);
                state.undo(disable);
                assertEquals(List.of(removal), state.waitingSwitches());
                state.durable(removal);
            }
            else
            {
                append(state, new JournalRecord.Truncate(TruncateMarker.Step.APPLIED, 1, List.of(), List.of(),
                                                         List.of(10L), List.of(), List.of()), durable);
                assertEquals(Map.of(), gaps(state, 1));
                state.undo(disable);
            }
            assertEquals(Map.of(), gaps(state, 1));
            assertTrue(state.checkpoint().settings().isDisabled());
        }
    }

    /**
     * The undo of a {@code shards} switch older than a {@code settings} switch that waits gives what a replay without
     * the first gives, the second waiting again; the undo of the newer of two keeps the older and its gaps.
     */
    @Test
    public void testUndoOfOneOfTwoWaitingSwitches()
    {
        for (boolean isOlderUndone : new boolean[]{ true, false })
        {
            JournalState state = new JournalState(checkpoint(), 1);
            // the disable stays when it is undone
            JournalState expected = new JournalState(isOlderUndone ? checkpoint()
                                                                   : checkpoint(settings(true, false, Map.of())), 1);
            JournalRecord build = new JournalRecord.Shards(List.of(), List.of(shard(3, 0, 7, Shard.State.BUILDING,
                                                                                    List.of(1L))),
                                                           null, List.of(checked(Target.shard(3), 0, 7)), null);
            JournalRecord disable = new JournalRecord.SettingsChange(settings(true, false, Map.of()));
            JournalEntry olderEntry = state.append(build, 1, 1, WALL_CLOCK);
            JournalEntry newerEntry = state.append(disable, 1, 1, WALL_CLOCK);
            long older = olderEntry.sequence();
            long newer = newerEntry.sequence();
            state.markGap(1, 3, List.of(ModelTokens.range(0, 1)));
            state.markGap(1, 1, List.of(ModelTokens.range(4, 5)));
            assertEquals(List.of(older, newer), state.waitingSwitches());
            if (isOlderUndone)
            {
                state.undo(older);
                assertEquals(List.of(newer), state.waitingSwitches());
                expected.apply(newerEntry);
                expected.markGap(1, 3, List.of(ModelTokens.range(0, 1)));
                expected.markGap(1, 1, List.of(ModelTokens.range(4, 5)));
                assertEquals(Map.of(GENERATION_TARGET, ModelTokens.slice(4, 5)), gaps(state, 1));
            }
            else
            {
                state.undo(newer);
                assertEquals(List.of(older), state.waitingSwitches());
                expected.apply(olderEntry);
                expected.markGap(1, 3, List.of(ModelTokens.range(0, 1)));
                expected.markGap(1, 1, List.of(ModelTokens.range(4, 5)));
                // the shard being built and, in the view before its switch, the generation
                assertEquals(Map.of(GENERATION_TARGET, ModelTokens.slice(4, 5),
                                    Target.shard(3), ModelTokens.slice(0, 1)),
                             gaps(state, 1));
            }
            assertEquals(expected.waitingSwitches(), state.waitingSwitches());
            assertEquals(gaps(expected, 1), gaps(state, 1));
            assertEquals("", new ModelView(expected.checkpoint()).difference(new ModelView(state.checkpoint())));
            // the settings of the disable stay in either case
            assertTrue(state.checkpoint().settings().isDisabled());
        }
    }

    /** Files restored over the id of an sstable that left the table before its rows were built are another sstable. */
    @Test
    public void testIdOfASourceThatIsGone()
    {
        JournalState state = new JournalState(checkpoint(), 1);
        KnownSSTable added = sstable(1, 0, 7);
        TimeUUID add = transaction();
        append(state, new JournalRecord.Add(add, CodedValue.of(PendingEntry.Cause.REPAIR),
                                            List.of(new AddedSSTable(added, List.of(ModelTokens.range(0, 7)),
                                                                     CodedValue.of(PendingEntry.Report.INCOMPLETE))),
                                            List.of()));
        state.sstablesAdded(List.of(added.id()));
        assertTrue(state.names(added.id()));
        assertFalse(state.isReplaced(added));

        TimeUUID replace = transaction();
        append(state, new JournalRecord.Replace(replace, List.of(added.id()), List.of(sstable(2, 0, 7))));
        state.endTransaction(replace, true, Set.of());
        assertFalse(state.isKnown(added.id()));
        assertTrue(state.names(added.id()));
        assertTrue(state.isReplaced(added));
        assertFalse(state.names(sstable(3, 0, 7).id()));
    }

    /**
     * The entries of an sstable become ranges to check once a rewrite or a drop has removed it, not while its
     * transaction is open, nor when the sstable can still be read, nor while a switch waits.
     */
    @Test
    public void testSourcesThatAreGone()
    {
        JournalState state = new JournalState(checkpoint(), 1);
        KnownSSTable added = sstable(1, 0, 7);
        TimeUUID add = transaction();
        append(state, new JournalRecord.Add(add, CodedValue.of(PendingEntry.Cause.REPAIR),
                                            List.of(new AddedSSTable(added, List.of(ModelTokens.range(0, 1),
                                                                                    ModelTokens.range(6, 7)),
                                                                     CodedValue.of(PendingEntry.Report.INCOMPLETE))),
                                            List.of()));
        assertTrue(state.openTransaction(add) instanceof JournalRecord.Add);
        assertTrue(state.isKnown(added.id()));
        state.sstablesAdded(List.of(added.id()));
        assertEquals(null, state.openTransaction(add));
        assertEquals(Set.of(added.id()), state.pendingSources());

        TimeUUID replace = transaction();
        append(state, new JournalRecord.Replace(replace, List.of(added.id()), List.of(sstable(2, 0, 7))));
        assertTrue(state.goneSources(Set.of()).isEmpty());
        state.endTransaction(replace, true, Set.of());
        assertFalse(state.isKnown(added.id()));
        assertTrue(state.goneSources(Set.of(added.id())).isEmpty());

        append(state, new JournalRecord.SettingsChange(settings(true, false, Map.of())), 1);
        assertTrue(state.goneSources(Set.of()).isEmpty());
        state.durable(state.lastSequence());
        append(state, new JournalRecord.Pending(state.goneSources(Set.of()), null));
        BitSet points = ModelTokens.slice(0, 1);
        points.or(ModelTokens.slice(6, 7));
        assertEquals(Map.of(key(GENERATION_TARGET, null, PendingEntry.Mode.CHECKED, PendingEntry.Cause.REPAIR,
                                PendingEntry.Report.INCOMPLETE), points),
                     pending(state));
        assertTrue(state.goneSources(Set.of()).isEmpty());
        assertEquals(1, state.pendingOf(GENERATION_TARGET).size());
        assertEquals(points, ModelTokens.points(state.pendingOf(GENERATION_TARGET).get(0).ranges()));
        assertTrue(state.pendingOf(Target.shard(1)).isEmpty());
    }

    /**
     * The ranges of a drop are to be checked for every target, those before a switch that waits included: a shard being
     * built takes those in its slice.
     */
    @Test
    public void testCheckedEntriesOfEveryTarget()
    {
        JournalState state = new JournalState(checkpoint(), 1);
        append(state, new JournalRecord.Shards(List.of(), List.of(shard(3, 0, 7, Shard.State.BUILDING, List.of(1L))),
                                               null, List.of(), null));
        append(state, new JournalRecord.Shards(List.of(3L), List.of(shard(4, 8, 15, Shard.State.BUILDING,
                                                                         List.of(2L))),
                                               null, List.of(), null));
        Map<String, BitSet> entries = new TreeMap<>();
        for (PendingEntry entry : state.checkedEntries(List.of(ModelTokens.range(6, 9)),
                                                       CodedValue.of(PendingEntry.Cause.RECONCILE),
                                                       CodedValue.of(PendingEntry.Report.INCOMPLETE), WALL_CLOCK))
            entries.put(entry.target().toString(), ModelTokens.points(entry.ranges()));
        assertEquals(Map.of(GENERATION_TARGET.toString(), ModelTokens.slice(6, 9),
                            Target.shard(3).toString(), ModelTokens.slice(6, 7),
                            Target.shard(4).toString(), ModelTokens.slice(8, 9)),
                     entries);
    }

    /**
     * A generation is created building, takes entries and marks for its own target and its shards, and its removal
     * takes them with it; switched to serving, the old one is removed with its own.
     */
    @Test
    public void testGenerationCreatedSwitchedAndRemoved()
    {
        long next = GENERATION + 1;
        Target nextTarget = Target.generation(next);
        for (boolean isSwitched : new boolean[]{ false, true })
        {
            JournalState state = new JournalState(checkpoint(), 1);
            append(state, new JournalRecord.GenerationChange(next, generation(next, Generation.State.BUILDING)));
            append(state, new JournalRecord.Shards(List.of(), List.of(shard(10, next, 0, 15, Shard.State.BUILDING,
                                                                             List.of())),
                                                   null, List.of(), null));
            append(state, new JournalRecord.Pending(List.of(new ReplacingEntry(checked(nextTarget, 0, 3), List.of()),
                                                            new ReplacingEntry(checked(GENERATION_TARGET, 4, 5),
                                                                               List.of())),
                                                    null));
            state.markGap(1, 10, List.of(ModelTokens.range(6, 7)));
            state.markGap(1, 1, List.of(ModelTokens.range(0, 1)));
            assertEquals(Map.of(GENERATION_TARGET, ModelTokens.slice(0, 1), Target.shard(10), ModelTokens.slice(6, 7)),
                         gaps(state, 1));
            assertEquals(2, pending(state).size());
            long removed = isSwitched ? GENERATION : next;
            if (isSwitched)
            {
                append(state, new JournalRecord.Shards(List.of(1L, 2L), List.of(), next, List.of(), null));
                assertEquals(Generation.State.SERVING, generationOf(state, next).state());
            }
            append(state, new JournalRecord.GenerationChange(removed, null));
            state.durable(state.lastSequence());
            assertEquals(1, state.checkpoint().generations().size());
            for (Shard shard : state.checkpoint().shards())
                assertTrue(shard.generation() != removed);
            Target kept = isSwitched ? nextTarget : GENERATION_TARGET;
            Map<String, BitSet> pending = pending(state);
            assertEquals(1, pending.size());
            assertTrue(pending.keySet().iterator().next().startsWith(kept.toString()));
            assertEquals(isSwitched ? Map.of(Target.shard(10), ModelTokens.slice(6, 7))
                                    : Map.of(GENERATION_TARGET, ModelTokens.slice(0, 1)),
                         gaps(state, 1));
            // a later record naming the removed targets changes nothing
            append(state, new JournalRecord.Pending(List.of(new ReplacingEntry(checked(Target.generation(removed),
                                                                                       8, 9),
                                                                               List.of())),
                                                    null));
            assertEquals(pending, pending(state));
        }
    }

    private static Generation generationOf(JournalState state, long id)
    {
        for (Generation generation : state.checkpoint().generations())
        {
            if (generation.id() == id)
                return generation;
        }
        throw new AssertionError("No generation " + id);
    }

    /**
     * A retired epoch ends, its marks with it; retired boots end every epoch of those boots, which is their counter in
     * the high 32 bits.
     */
    @Test
    public void testRetiredEpochsAndBoots()
    {
        JournalState state = new JournalState(checkpoint(), 1);
        state.markGap(1, 1, List.of(ModelTokens.range(0, 1)));
        append(state, new JournalRecord.Retired(CodedValue.of(JournalRecord.RetiredKind.EPOCH), 1));
        assertTrue(state.gaps(1).isEmpty());
        state.markGap(1, 1, List.of(ModelTokens.range(0, 1)));
        assertTrue(state.gaps(1).isEmpty());
        long firstOfTwo = 2L << 32;
        long lastOfTwo = 2L << 32 | 0xFFFF_FFFFL;
        long firstOfThree = 3L << 32;
        state.markGap(firstOfTwo, 1, List.of(ModelTokens.range(4, 5)));
        state.markGap(lastOfTwo, 1, List.of(ModelTokens.range(0, 1)));
        state.markGap(firstOfThree, 1, List.of(ModelTokens.range(2, 3)));
        append(state, new JournalRecord.Retired(CodedValue.of(JournalRecord.RetiredKind.BOOTS), 2));
        assertTrue(state.gaps(firstOfTwo).isEmpty());
        assertTrue(state.gaps(lastOfTwo).isEmpty());
        assertEquals(Map.of(GENERATION_TARGET, ModelTokens.slice(2, 3)), gaps(state, firstOfThree));
        assertEquals(lastOfTwo, state.checkpoint().lowWaterMark());
        assertEquals(List.of(), state.checkpoint().endedEpochs());
    }

    /**
     * A cleanup keeps only the parts of the entries in the ranges the node still owns, and removes the others.
     */
    @Test
    public void testCleanupKeepsOnlyTheOwnedRanges()
    {
        JournalState state = new JournalState(checkpoint(), 1);
        append(state, new JournalRecord.Drop(transaction(), List.of(),
                                             List.of(checked(GENERATION_TARGET, 0, 7),
                                                     checkedEntry(GENERATION_TARGET, 12, 13,
                                                                  PendingEntry.Cause.REPAIR))));
        append(state, new JournalRecord.Pending(List.of(), List.of(ModelTokens.range(4, 9))));
        assertEquals(Map.of(key(GENERATION_TARGET, null, PendingEntry.Mode.CHECKED, PendingEntry.Cause.RECONCILE,
                                PendingEntry.Report.INCOMPLETE), ModelTokens.slice(4, 7)),
                     pending(state));
    }

    /**
     * An {@code abort} record after a checkpoint that holds the failed drop gives back what the checkpoint cannot
     * hold: the startup checks the gone ids.
     */
    @Test
    public void testAbortAfterACheckpointKeepsTheGoneIdsChecked()
    {
        JournalState state = new JournalState(checkpoint(), 1);
        KnownSSTable flushed = sstable(10, 6, 9);
        TimeUUID flush = transaction();
        append(state, new JournalRecord.Flush(flush, 1, List.of(flushed), List.of()));
        assertTrue(state.endTransaction(flush, true, Set.of(flushed.id())));
        TimeUUID drop = transaction();
        append(state, new JournalRecord.Drop(drop, List.of(flushed.id()), List.of()));
        assertEquals(List.of(), state.abortedTransactions());
        append(state, new JournalRecord.Abort(drop));
        assertEquals(List.of(drop), state.abortedTransactions());
        // a new file: its checkpoint, then the abort records
        state.checkpointSequence(state.lastSequence() + 1);
        JournalState reopened = new JournalState(state.checkpoint(), state.lastSequence());
        assertEquals(List.of(), reopened.abortedTransactions());
        for (TimeUUID aborted : state.abortedTransactions())
            append(reopened, new JournalRecord.Abort(aborted));
        state.resolve(Set.of());
        reopened.resolve(Set.of());
        String key = key(GENERATION_TARGET, null, PendingEntry.Mode.CHECKED, PendingEntry.Cause.RECONCILE,
                         PendingEntry.Report.INCOMPLETE);
        assertEquals(Map.of(key, ModelTokens.slice(6, 9)), pending(state));
        assertEquals(pending(state), pending(reopened));
    }

    /**
     * Two shards of one serving generation that drop writes of one epoch give one gap of the generation, the union of
     * their ranges.
     */
    @Test
    public void testTwoShardsOfTheServingGenerationGiveOneGap()
    {
        JournalState state = new JournalState(checkpoint(), 1);
        state.markGap(1, 1, List.of(ModelTokens.range(0, 3)));
        state.markGap(1, 2, List.of(ModelTokens.range(9, 12)));
        List<Gap> gaps = state.gaps(1);
        assertEquals(1, gaps.size());
        assertEquals(GENERATION_TARGET, gaps.get(0).target());
        BitSet expected = ModelTokens.slice(0, 3);
        expected.or(ModelTokens.slice(9, 12));
        assertEquals(expected, ModelTokens.points(gaps.get(0).ranges()));
        KnownSSTable flushed = sstable(10, 0, 15);
        append(state, new JournalRecord.Flush(transaction(), 1, List.of(flushed), gaps));
        assertEquals(Map.of(key(GENERATION_TARGET, flushed.id(), null, PendingEntry.Cause.GAP,
                                PendingEntry.Report.NOT_INDEXED), expected),
                     pending(state));
    }

    /**
     * While a split waits, a write dropped by the shard it removes marks the generation in the view before the switch,
     * one dropped by a new shard marks it in the view after: the gaps hold both; durable, the first marks go.
     */
    @Test
    public void testSplitSwitchedWhileAWriteIsDropped()
    {
        JournalState state = new JournalState(checkpoint(), 1);
        long split = append(state, new JournalRecord.Shards(List.of(1L),
                                                            List.of(shard(3, 0, 3, Shard.State.SERVING, List.of()),
                                                                    shard(4, 4, 7, Shard.State.SERVING, List.of())),
                                                            null, List.of(), null), 1);
        state.markGap(1, 1, List.of(ModelTokens.range(0, 1)));
        state.markGap(1, 4, List.of(ModelTokens.range(6, 7)));
        BitSet both = ModelTokens.slice(0, 1);
        both.or(ModelTokens.slice(6, 7));
        assertEquals(Map.of(GENERATION_TARGET, both), gaps(state, 1));
        state.durable(split);
        assertEquals(Map.of(GENERATION_TARGET, ModelTokens.slice(6, 7)), gaps(state, 1));
    }

    /**
     * A {@code drop} between a switch and its undo is applied again without the switch: its entry for the shard that
     * the switch added goes, the others and the open transaction stay.
     */
    @Test
    public void testDropBetweenASwitchAndItsUndo()
    {
        JournalState state = new JournalState(checkpoint(), 1);
        KnownSSTable flushed = sstable(10, 6, 9);
        TimeUUID flush = transaction();
        append(state, new JournalRecord.Flush(flush, 1, List.of(flushed), List.of()));
        assertTrue(state.endTransaction(flush, true, Set.of(flushed.id())));
        long switched = append(state, new JournalRecord.Shards(List.of(), List.of(shard(3, 0, 7, Shard.State.BUILDING,
                                                                                    List.of(1L))),
                                                               null, List.of(), null));
        TimeUUID drop = transaction();
        append(state, new JournalRecord.Drop(drop, List.of(flushed.id()),
                                             List.of(checked(GENERATION_TARGET, 6, 9), checked(Target.shard(3), 6, 7))),
               switched - 1);
        assertEquals(2, pending(state).size());
        state.undo(switched);
        assertEquals(Map.of(key(GENERATION_TARGET, null, PendingEntry.Mode.CHECKED, PendingEntry.Cause.RECONCILE,
                                PendingEntry.Report.INCOMPLETE), ModelTokens.slice(6, 9)),
                     pending(state));
        assertEquals(1, state.checkpoint().openTransactions().size());
        assertTrue(state.endTransaction(drop, true, Set.of()));
        assertTrue(state.checkpoint().known().isEmpty());
    }

    /**
     * A {@code flush} whose record is not durable yet, its sstable compacted, then a new file: the checkpoint read
     * back after a crash gives the state in memory, and both resolve alike.
     */
    @Test
    public void testFlushNotDurableCompactedThenANewFileAndACrash()
    {
        JournalState state = new JournalState(checkpoint(), 1);
        state.markGap(1, 1, List.of(ModelTokens.range(0, 3)));
        KnownSSTable flushed = sstable(10, 0, 7);
        TimeUUID flush = transaction();
        append(state, new JournalRecord.Flush(flush, 1, List.of(flushed), state.gaps(1)), 1);
        assertTrue(state.endTransaction(flush, true, Set.of(flushed.id())));
        KnownSSTable compacted = sstable(11, 0, 7);
        TimeUUID replace = transaction();
        append(state, new JournalRecord.Replace(replace, List.of(flushed.id()), List.of(compacted)), 1);
        assertTrue(state.endTransaction(replace, true, Set.of(compacted.id())));
        state.checkpointSequence(state.lastSequence() + 1);
        JournalState reopened = new JournalState(state.checkpoint(), state.lastSequence());
        assertEquals("", new ModelView(state.checkpoint()).difference(new ModelView(reopened.checkpoint())));
        state.resolve(Set.of(compacted.id()));
        reopened.resolve(Set.of(compacted.id()));
        assertEquals("", new ModelView(state.checkpoint()).difference(new ModelView(reopened.checkpoint())));
        // the entry keeps its source, which no record replaced
        assertEquals(Map.of(key(GENERATION_TARGET, flushed.id(), null, PendingEntry.Cause.GAP,
                                PendingEntry.Report.NOT_INDEXED), ModelTokens.slice(0, 3)),
                     pending(reopened));
    }

    /**
     * A gap marked after the {@code flush} record of its epoch, while the epoch is open, stays marked until the epoch
     * ends; a {@code pending} record that names the flushed sstable carries it.
     */
    @Test
    public void testGapMarkedAfterTheFlushRecordOfItsEpoch()
    {
        JournalState state = new JournalState(checkpoint(), 1);
        KnownSSTable flushed = sstable(10, 0, 15);
        TimeUUID flush = transaction();
        append(state, new JournalRecord.Flush(flush, 1, List.of(flushed), state.gaps(1)), 1);
        state.markGap(1, 2, List.of(ModelTokens.range(8, 9)));
        assertEquals(Map.of(GENERATION_TARGET, ModelTokens.slice(8, 9)), gaps(state, 1));
        PendingEntry entry = new PendingEntry(GENERATION_TARGET, List.of(ModelTokens.range(8, 9)), flushed.id(), null,
                                              CodedValue.of(PendingEntry.Cause.GAP),
                                              CodedValue.of(PendingEntry.Report.INCOMPLETE), WALL_CLOCK);
        append(state, new JournalRecord.Pending(List.of(new ReplacingEntry(entry, List.of())), null), 1);
        assertTrue(state.endTransaction(flush, true, Set.of(flushed.id())));
        assertEquals(Map.of(key(GENERATION_TARGET, flushed.id(), null, PendingEntry.Cause.GAP,
                                PendingEntry.Report.INCOMPLETE), ModelTokens.slice(8, 9)),
                     pending(state));
        append(state, new JournalRecord.Confirmed(1));
        assertTrue(state.gaps(1).isEmpty());
    }

    /**
     * A pending entry of more ranges than a checkpoint item holds is written in several, which read back as one.
     */
    @Test
    public void testCheckpointCutsLongEntries()
    {
        List<Range<Token>> ranges = new ArrayList<>();
        for (int i = 0; i <= JournalState.MAX_ENTRY_RANGES; i++)
            ranges.add(new Range<>(new Murmur3Partitioner.LongToken(3L * i),
                                   new Murmur3Partitioner.LongToken(3L * i + 1)));
        PendingEntry entry = new PendingEntry(GENERATION_TARGET, ranges, null, CodedValue.of(PendingEntry.Mode.CHECKED),
                                              CodedValue.of(PendingEntry.Cause.RECONCILE),
                                              CodedValue.of(PendingEntry.Report.INCOMPLETE), WALL_CLOCK);
        JournalState state = new JournalState(checkpoint(), 1);
        state.apply(new JournalEntry(2, 1, WALL_CLOCK, new JournalRecord.Drop(transaction(), List.of(),
                                                                                List.of(entry))));
        List<CheckpointEntry> pending = state.checkpoint().pending();
        assertEquals(2, pending.size());
        assertEquals(JournalState.MAX_ENTRY_RANGES, pending.get(0).entry().ranges().size());
        assertEquals(1, pending.get(1).entry().ranges().size());
        JournalState read = new JournalState(state.checkpoint(), state.lastSequence());
        assertEquals(state.checkpoint().pending(), read.checkpoint().pending());
    }

    /**
     * A record that fails half way leaves the state, and the undo of a switch that waits, as they were.
     */
    @Test
    public void testFailedAppendChangesNothing()
    {
        JournalState state = new JournalState(checkpoint(), 1);
        Settings settings = state.settings();
        Checkpoint first = state.checkpoint();
        long waiting = append(state, new JournalRecord.SettingsChange(settings(false, false, Map.of("a", "b"))), 1);
        Checkpoint before = state.checkpoint();
        long last = state.lastSequence();
        Range<Token> broken = new Range<>(new RandomPartitioner.BigIntegerToken("5"),
                                          new RandomPartitioner.BigIntegerToken("9"));
        JournalRecord.Flush flush =
            new JournalRecord.Flush(transaction(), 1, List.of(sstable(1, 0, 15)),
                                    List.of(new Gap(GENERATION_TARGET, List.of(ModelTokens.range(8, 9), broken))));
        assertThatThrownBy(() -> state.append(flush, 1, 1, WALL_CLOCK)).isInstanceOf(RuntimeException.class);
        assertEquals(before, state.checkpoint());
        assertEquals(last, state.lastSequence());
        assertEquals(List.of(waiting), state.waitingSwitches());
        state.undo(waiting);
        assertEquals(settings, state.settings());
        assertEquals(first.known(), state.checkpoint().known());
    }
}
