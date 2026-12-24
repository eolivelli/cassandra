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
import java.util.BitSet;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.Test;

import org.apache.cassandra.io.sstable.SSTableId;

import static org.apache.cassandra.index.json.journal.JournalModel.Defect;
import static org.apache.cassandra.index.json.journal.JournalModel.GENERATION_TARGET;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Runs {@link JournalModel} against {@link ReferenceState}: the first default runs, the defects found by them and
 * every one by a fixed case. A failure gives the seed; {@link #main} replays it. The long runs, with all the default
 * seeds, are in {@code JournalModelLongTest}, the share of the default seeds that each defect fails in
 * {@code JournalModelDefectsLongTest}.
 */
public class JournalModelTest
{
    static final long FIRST_SEED = 1;
    /** The default seeds, all of them in the long tests. */
    static final int RUNS = 100;
    static final int STEPS = 1_000;
    /** The default seeds that this test runs, and those that it runs with each defect. */
    private static final int UNIT_RUNS = 30;
    private static final int UNIT_RUNS_WITH_DEFECT = 20;

    /**
     * The defects that fail too few of the default seeds for the runs of this test: their fixed cases find them here,
     * and {@code JournalModelDefectsLongTest} asserts that the default seeds do.
     */
    private static final Set<Defect> RARE_DEFECTS = EnumSet.of(Defect.BUILT_UNKNOWN_TO_GENERATION,
                                                               Defect.WINDOW_DURING_SWITCH);

    /** A fixed case: it passes without the defect and breaks a rule with it. */
    private interface Scenario
    {
        void run(JournalModel model) throws IOException;
    }

    private static final Map<Defect, Scenario> SCENARIOS = new EnumMap<>(Defect.class);

    /**
     * @return the state under test, with the defects of the state that it can take
     */
    protected ModelState.Factory factory(Set<Defect> defects)
    {
        return (checkpoint, sequence) -> new ReferenceState(checkpoint, sequence, defects);
    }

    /**
     * @return the defects that the runs of this state must find
     */
    protected Set<Defect> controls()
    {
        return EnumSet.allOf(Defect.class);
    }

    private JournalModel model(long seed, Set<Defect> defects)
    {
        return new JournalModel(seed, defects, factory(defects));
    }

    static
    {
        SCENARIOS.put(Defect.SPLIT_LOSES_RANGE, model -> assertTrue(model.split(1, 3)));
        SCENARIOS.put(Defect.ABORT_WINS, model -> {
            // a flush committed on disk whose abort is read with its record
            model.writeNow(1);
            assertTrue(model.flushBegin());
            assertTrue(model.flushEnd(0, 9));
            assertTrue(model.sync());
            model.crash(true, null);
        });
        SCENARIOS.put(Defect.GAP_JOINED_WRONGLY, model -> {
            // two marks of the generation in one epoch
            assertTrue(model.shardFail(1, false));
            assertTrue(model.shardFail(2, false));
            model.writeNow(0);
            model.writeNow(8);
        });
        SCENARIOS.put(Defect.PARTS_APPLIED_TWICE, model -> {
            model.setPartChance(10);
            assertTrue(model.streamBegin(0, 5, 2));
        });
        SCENARIOS.put(Defect.TRUNCATE_DROPS_PENDING, model -> {
            // a stream that runs during the truncate survives it
            model.writeNow(1);
            flush(model);
            assertTrue(model.streamBegin(4, 6, 1));
            truncate(model);
        });
        SCENARIOS.put(Defect.MOVE_KEEPS_SEQUENCE, model -> {
            long built = rebuild(model);
            assertTrue(model.rebuildSwitch(true));
            assertTrue(model.buildingShard() == built);
        });
        SCENARIOS.put(Defect.START_OFF_BY_ONE, JournalModelTest::entryWithTheStartSequence);
        SCENARIOS.put(Defect.NO_START_SEQUENCE, JournalModelTest::entryWithTheStartSequence);
        SCENARIOS.put(Defect.BUILT_NOOP, model -> {
            model.writeNow(0);
            flush(model);
            assertTrue(model.dropLast());
            assertTrue(model.dropEnd(true));
            build(model, GENERATION_TARGET, null, 0, 0);
        });
        SCENARIOS.put(Defect.ADD_WIDENED, model -> assertTrue(model.streamBegin(0, 2, 1)));
        SCENARIOS.put(Defect.MARKS_LEAK, model -> {
            assertTrue(model.shardFail(1, false));
            model.writeNow(0);
            flush(model);
        });
        SCENARIOS.put(Defect.PENDING_KEEPS_REPLACED, model -> {
            // a streamed source compacted away before it is built
            assertTrue(model.streamBegin(0, 2, 1));
            assertTrue(model.streamEnd(true));
            model.writeNow(5);
            flush(model);
            assertTrue(model.compactionBegin(true));
            assertTrue(model.compactionEnd(true));
            assertTrue(model.sourceGone());
        });
        SCENARIOS.put(Defect.TRUNCATE_KEEPS_DROPPED_PENDING, model -> {
            assertTrue(model.streamBegin(0, 2, 1));
            assertTrue(model.streamEnd(true));
            truncate(model);
        });
        SCENARIOS.put(Defect.BUILT_UNKNOWN_TO_GENERATION, model -> {
            // a window of a shard being built ends after the rebuild is given up
            model.setPartChance(0);
            model.writeNow(0);
            model.writeNow(1);
            flush(model);
            assertTrue(model.dropLast());
            assertTrue(model.dropEnd(true));
            long built = rebuild(model);
            assertTrue(model.windowStart(Target.shard(built), null, ModelTokens.slice(0, 7)));
            assertTrue(model.windowView(0));
            assertTrue(model.windowApply(0));
            assertTrue(model.rebuildAbandon(true));
            assertTrue(model.windowCommit(0));
        });
        SCENARIOS.put(Defect.LWM_EARLY, model -> {
            // the flush of the later epoch ends first
            model.writeNow(0);
            assertTrue(model.flushBegin());
            model.writeNow(1);
            assertTrue(model.flushBegin());
            assertTrue(model.flushEnd(1, 0));
        });
        SCENARIOS.put(Defect.RESOLVE_FLUSH_ALWAYS, model -> {
            // a crash while a flush runs: its sstable is not live
            model.writeNow(0);
            assertTrue(model.flushBegin());
            assertTrue(model.sync());
            model.crash(true, null);
        });
        SCENARIOS.put(Defect.ATTEMPTS_NOT_COUNTED, model -> assertTrue(model.shardFail(1, false)));
        SCENARIOS.put(Defect.NO_WERELIVE_FROM_BUILT, model -> {
            // a streamed sstable read by a build, then removed offline while its add is open in the journal read
            model.setPartChance(0);
            assertTrue(model.streamBegin(0, 2, 1));
            SSTableId streamed = model.lastTable();
            assertTrue(model.streamEnd(true));
            build(model, GENERATION_TARGET, streamed, 0, 2);
            assertTrue(model.sync());
            model.crash(true, streamed);
        });
        SCENARIOS.put(Defect.CHECKPOINT_WITHOUT_TRUNCATE, model -> assertTrue(model.truncateStart()));
        SCENARIOS.put(Defect.CHECKPOINT_WITHOUT_SINCE, model -> assertTrue(model.streamBegin(0, 2, 1)));
        SCENARIOS.put(Defect.RESOLVE_KEEPS_ABORTED_ENTRIES, model -> {
            // a stream that runs at a crash: its sstable is not live, and the startup aborts its add
            assertTrue(model.streamBegin(0, 2, 1));
            assertTrue(model.sync());
            model.crash(true, null);
        });
        SCENARIOS.put(Defect.MOVE_CAUSE_GAP, model -> {
            rebuild(model);
            assertTrue(model.rebuildSwitch(true));
        });
        SCENARIOS.put(Defect.SINCE_NEWEST, model -> {
            // the range entries of two drops join
            model.writeNow(0);
            flush(model);
            assertTrue(model.dropLast());
            assertTrue(model.dropEnd(true));
            model.writeNow(1);
            flush(model);
            assertTrue(model.dropLast());
        });
        SCENARIOS.put(Defect.ADD_REPORT_INCOMPLETE, model -> {
            // until a stream brings an sstable not indexed
            for (int i = 0; i < 20 && model.counts().getOrDefault("adds not indexed", 0) == 0; i++)
            {
                assertTrue(model.streamBegin(0, 2, 1));
                assertTrue(model.streamEnd(true));
            }
        });
        SCENARIOS.put(Defect.NOT_INDEXED_IGNORED, model -> {
            // until an add says that a pending source is not indexed
            for (int i = 0; i < 20 && model.counts().getOrDefault("adds with sources not indexed", 0) == 0; i++)
            {
                assertTrue(model.streamBegin(0, 2, 1));
                assertTrue(model.streamEnd(true));
            }
        });
        SCENARIOS.put(Defect.DROP_PER_TRANSACTION, model -> {
            // until a drop of two sstables fails after one has left
            for (int i = 0; i < 20 && model.counts().getOrDefault("drops failed part way", 0) == 0; i++)
            {
                model.writeNow(0);
                flush(model);
                model.writeNow(8);
                flush(model);
                assertTrue(model.dropIdle());
                assertTrue(model.dropEnd(false));
            }
        });
        SCENARIOS.put(Defect.UNDO_SETTINGS_ALL, model -> {
            // a disable and a pause that cannot be made durable stay
            assertTrue(model.settings(new Settings(true, false, true, Map.of(), FormatVersion.V1_0)));
            assertTrue(model.journalFail(false));
        });
        SCENARIOS.put(Defect.UNDO_KEEPS_ENABLE, model -> {
            // an enable that cannot be made durable is undone
            assertTrue(model.settings(new Settings(true, false, false, Map.of(), FormatVersion.V1_0)));
            assertTrue(model.sync());
            assertTrue(model.settings(new Settings(false, false, false, Map.of(), FormatVersion.V1_0)));
            assertTrue(model.journalFail(false));
        });
        SCENARIOS.put(Defect.REMOVED_GENERATION_KEEPS_ENTRIES, model -> {
            // a stream gives the generation beside the serving one its entries, which go with it
            assertTrue(model.generation(JournalModel.GenerationAction.CREATE));
            assertTrue(model.sync());
            assertTrue(model.streamBegin(0, 2, 1));
            assertTrue(model.streamEnd(true));
            assertTrue(model.generation(JournalModel.GenerationAction.REMOVE));
            assertTrue(model.sync());
        });
        SCENARIOS.put(Defect.ABORTED_NOT_LISTED, model -> {
            // a new file starts between the abort of a drop and its end
            model.writeNow(2);
            flush(model);
            assertTrue(model.dropIdle());
            assertTrue(model.dropAbort());
            assertTrue(model.sync());
            assertTrue(model.rotate());
            assertTrue(model.dropEnd(false));
        });
        SCENARIOS.put(Defect.CLEANUP_KEEPS_ALL, model -> {
            // a corrupt shard replaced by an empty one leaves a range entry of its slice, where only one key has a
            // row: a cleanup takes the rest of the entry
            model.writeNow(2);
            assertTrue(model.shardFail(1, true));
            assertTrue(model.replaceByEmpty(1));
            assertTrue(model.sync());
            assertTrue(model.cleanup());
        });
        SCENARIOS.put(Defect.REOPEN_REMOVED_SHARD, model -> {
            // the shard that a waiting switch removes fails and reopens
            rebuild(model);
            assertTrue(model.rebuildSwitch(true));
            assertTrue(model.shardFail(1, false));
            assertTrue(model.reopen(1));
        });
        SCENARIOS.put(Defect.NO_FAILED_SLICE, model -> {
            shardReopenedDuringAWindowThenSplit(model);
            model.checkRules();
            model.quiesce();
        });
        SCENARIOS.put(Defect.NO_OPENING, model -> {
            // a write that began before the shard existed lands in an epoch that the shard did not mark
            assertTrue(model.writeBegin(2));
            assertTrue(model.rebuildStart(1));
            assertTrue(model.sync());
            long built = model.buildingShard();
            assertTrue(model.flushBegin());
            assertTrue(model.writeMemtable());
            assertTrue(model.writeApply());
            model.openingEnd(built);
            build(model, Target.shard(built), null, 0, 7);
        });
        SCENARIOS.put(Defect.ONE_VIEW_OF_MARKS, model -> {
            // a write dropped by the shard whose switch waits, in an epoch that its opening did not mark
            long built = rebuild(model);
            model.writeNow(0);
            flush(model);
            assertTrue(model.rebuildSwitch(true));
            assertTrue(model.shardFail(built, false));
            for (int p = 0; p < ModelTokens.POINTS; p++)
                model.writeNow(p);
        });
        SCENARIOS.put(Defect.ABORTED_DROP_LOSES_ENTRIES, model -> {
            model.writeNow(0);
            flush(model);
            assertTrue(model.dropLast());
            assertTrue(model.dropEnd(false));
        });
        SCENARIOS.put(Defect.WINDOW_DURING_SWITCH, model -> {
            // the rebuilt shard lacks rows when its switch waits; a window of the generation clears what moved
            for (int p = 0; p < 4; p++)
                model.writeNow(p);
            flush(model);
            rebuild(model);
            assertTrue(model.rebuildSwitch(true));
            if (model.windowStart(GENERATION_TARGET, null, ModelTokens.slice(0, 7)))
            {
                assertTrue(model.windowView(0));
                assertTrue(model.windowApply(0));
                assertTrue(model.windowCommit(0));
            }
            assertTrue(model.sync());
        });
        SCENARIOS.put(Defect.COMPACTION_ACROSS_TRUNCATE, model -> {
            // two sstables flushed after the notification are compacted while the task waits for its marker, and the
            // log of the compaction fails to commit once the shards are emptied
            assertTrue(model.truncateStart());
            assertTrue(model.truncateBase());
            for (int p = 0; p < 2; p++)
            {
                model.writeNow(p);
                flush(model);
            }
            assertFalse(model.truncateTask());
            assertFalse(model.compactionBegin(true));
            assertTrue(model.sync());
            assertTrue(model.truncateTask());
            model.compactionEnd(false);
        });
        SCENARIOS.put(Defect.ONE_TRUNCATE_INCREASE, model -> {
            // a window started after the marker timed out, and still running at the late task
            assertTrue(model.shardFail(1, false));
            model.writeNow(1);
            assertTrue(model.reopen(1));
            assertTrue(model.openingEnd(1));
            flush(model);
            SSTableId flushed = model.lastTable();
            assertTrue(model.truncateStart());
            assertTrue(model.truncateTimeout(true));
            assertTrue(model.windowStart(GENERATION_TARGET, flushed, ModelTokens.slice(0, 7)));
            assertTrue(model.windowView(0));
            // the base drop has written the marker again and synced it: the task empties the shards at once
            assertTrue(model.truncateBase());
            assertTrue(model.truncateTask());
            assertFalse(model.truncateTask());
            model.windowApply(0);
            model.windowCommit(0);
        });
        SCENARIOS.put(Defect.NO_REPLACE_LIST, model -> {
            // the shard that a rebuild replaces is itself replaced by an empty one
            rebuild(model);
            assertTrue(model.shardFail(1, true));
            assertTrue(model.replaceByEmpty(1));
            assertTrue(model.sync());
        });
        SCENARIOS.put(Defect.DROP_ENTRIES_CLEARED, model -> {
            // a range window over the entries of a drop that has not ended
            for (int p = 0; p < 4; p++)
                model.writeNow(p);
            flush(model);
            assertTrue(model.dropLast());
            assertTrue(model.windowStart(GENERATION_TARGET, null, ModelTokens.slice(0, 3)));
            if (model.windowView(0))
            {
                assertTrue(model.windowApply(0));
                assertTrue(model.windowCommit(0));
            }
        });
    }

    @Test
    public void testRandomRuns()
    {
        for (long seed = FIRST_SEED; seed < FIRST_SEED + UNIT_RUNS; seed++)
            model(seed, EnumSet.noneOf(Defect.class)).run(STEPS);
    }

    /**
     * The first default runs find each defect but the rare ones: a seeded bug of the reference state or a rule of the
     * design taken out.
     */
    @Test
    public void testDefectsAreFound()
    {
        for (Defect defect : controls())
        {
            if (!RARE_DEFECTS.contains(defect))
                assertTrue(defect + " is not found", firstFailure(EnumSet.of(defect)) >= 0);
        }
    }

    /**
     * Each defect has a fixed case, which keeps the rules without it.
     */
    @Test
    public void testFixedCases() throws IOException
    {
        assertEquals(EnumSet.allOf(Defect.class), SCENARIOS.keySet());
        for (Map.Entry<Defect, Scenario> scenario : SCENARIOS.entrySet())
        {
            JournalModel model = model(0, EnumSet.noneOf(Defect.class));
            scenario.getValue().run(model);
            model.checkRules();
            assertEquals(scenario.getKey().toString(), Map.of(), model.exemptions());
            model.quiesce();
            if (!controls().contains(scenario.getKey()))
                continue;
            try
            {
                JournalModel broken = model(0, EnumSet.of(scenario.getKey()));
                scenario.getValue().run(broken);
                broken.checkRules();
                broken.quiesce();
            }
            catch (JournalModel.Violation e)
            {
                continue;
            }
            fail("The fixed case of " + scenario.getKey() + " keeps the rules with it");
        }
    }

    /**
     * A shard closed and reopened during a window, then split: the window fails for its slice, although the shards that
     * serve it at its end have other ids.
     */
    @Test
    public void testShardReopenedDuringAWindowThenSplit()
    {
        JournalModel model = model(0, EnumSet.noneOf(Defect.class));
        shardReopenedDuringAWindowThenSplit(model);
        model.checkRules();
        assertEquals(1, sourceEntries(model));
        assertEquals(Map.of(), model.exemptions());
        model.quiesce();
        assertEquals(List.of(), model.pending());
    }

    /**
     * A window of the generation that applies before a switch and ends after it is durable: the ranges moved to the
     * generation have the sequence of the switch, and stay.
     */
    @Test
    public void testWindowAcrossADurableSwitch()
    {
        for (Set<Defect> defects : List.of(EnumSet.noneOf(Defect.class), EnumSet.of(Defect.MOVE_KEEPS_SEQUENCE)))
        {
            if (!controls().containsAll(defects))
                continue;
            JournalModel model = model(0, defects);
            model.setPartChance(0);
            for (int p = 0; p < 4; p++)
                model.writeNow(p);
            flush(model);
            assertTrue(model.dropLast());
            assertTrue(model.dropEnd(true));
            long built = rebuild(model);
            assertTrue(model.windowStart(GENERATION_TARGET, null, ModelTokens.slice(0, 3)));
            assertTrue(model.windowView(0));
            assertTrue(model.windowApply(0));
            assertTrue(model.rebuildSwitch(true));
            assertTrue(model.sync());
            assertTrue(model.buildingShard() < 0);
            assertEquals(built, model.shardAt(0));
            try
            {
                assertTrue(model.windowCommit(0));
                model.checkRules();
                assertEquals(Map.of(), model.exemptions());
                model.quiesce();
                assertTrue(defects.isEmpty());
            }
            catch (JournalModel.Violation e)
            {
                assertEquals(EnumSet.of(Defect.MOVE_KEEPS_SEQUENCE), defects);
            }
        }
    }

    /**
     * A shard being built, corrupt, while a drop is open: its empty replacement, a new target, waits for the drop to
     * end, and its window then reads none of the dropped sstables.
     */
    @Test
    public void testReplaceOfABuildingShardWaitsForTheDrops()
    {
        JournalModel model = model(0, EnumSet.noneOf(Defect.class));
        model.setPartChance(0);
        for (int p = 0; p < 8; p++)
            model.writeNow(p);
        flush(model);
        long built = rebuild(model);
        assertTrue(model.shardFail(built, true));
        assertTrue(model.dropLast());
        assertFalse(model.replaceByEmpty(built));
        assertFalse(model.rebuildStart(2));
        model.checkRules();
        assertTrue(model.dropEnd(true));
        assertTrue(model.replaceByEmpty(built));
        assertTrue(model.sync());
        long fresh = model.buildingShard();
        assertTrue(fresh != built);
        assertTrue(model.openingEnd(fresh));
        build(model, Target.shard(fresh), null, 0, 7);
        model.checkRules();
        assertEquals(Map.of(), model.exemptions());
        model.quiesce();
        assertEquals(List.of(), model.pending());
    }

    /**
     * A flush runs at a truncate whose marker the journal cannot make durable: the task empties no shard, and after a
     * crash that loses the marker, the rows of the flush are still indexed.
     */
    @Test
    public void testTruncateEmptiesOnlyOnceItsMarkerIsDurable() throws IOException
    {
        JournalModel model = model(0, EnumSet.noneOf(Defect.class));
        model.setPartChance(0);
        for (int p = 0; p < 16; p++)
            model.writeNow(p);
        assertTrue(model.flushBegin());
        assertTrue(model.sync());
        assertTrue(model.journalFail(true));
        assertTrue(model.truncateStart());
        assertTrue(model.truncateBase());
        assertFalse(model.truncateTask());
        model.checkRules();
        assertTrue(model.flushEnd(0, 0));
        model.checkRules();
        model.crash(true, null);
        model.checkRules();
        assertEquals(Map.of(), model.exemptions());
        model.quiesce();
        assertEquals(List.of(), model.pending());
    }

    /**
     * A truncate whose marker is cleared at its timeout, its sstables dropped by the base table, then a crash before
     * its late task: the base drop has written the marker again, and the startup finishes the truncate.
     */
    @Test
    public void testTruncateDroppedAfterItsTimeoutEndsAtTheStartup() throws IOException
    {
        JournalModel model = model(0, EnumSet.noneOf(Defect.class));
        model.setPartChance(0);
        for (int p = 0; p < 4; p++)
            model.writeNow(p);
        flush(model);
        assertTrue(model.truncateStart());
        assertTrue(model.truncateTimeout(true));
        assertTrue(model.sync());
        assertTrue(model.truncateBase());
        assertEquals(Integer.valueOf(1), model.counts().get("truncate markers written again by the base drop"));
        model.crash(true, null);
        model.checkRules();
        assertEquals(Map.of(), model.exemptions());
        model.quiesce();
        assertEquals(List.of(), model.pending());
    }

    /**
     * The same with the journal unavailable at the base drop: the marker written again is lost at the crash, and the
     * shards keep the documents of the rows that the truncate removed.
     */
    @Test
    public void testTruncateMarkerLostAtACrashBeforeItsLateTask() throws IOException
    {
        JournalModel model = model(0, EnumSet.noneOf(Defect.class));
        model.setPartChance(0);
        for (int p = 0; p < 4; p++)
            model.writeNow(p);
        flush(model);
        assertTrue(model.truncateStart());
        assertTrue(model.truncateTimeout(true));
        assertTrue(model.sync());
        assertTrue(model.journalFail(true));
        assertTrue(model.truncateBase());
        model.crash(true, null);
        model.checkRules();
        assertEquals(Integer.valueOf(1), model.counts().get("truncates lost at a crash, their marker not durable"));
        assertEquals(Map.of(1L, Map.of(0, 1, 1, 2, 2, 3, 3, 4)), model.exemptions());
        model.quiesce();
    }

    /**
     * A drop fails, a rebuilt shard switches and cuts its checked entry, then its sstable is removed offline: the
     * startup gives the id of the failed drop that is gone a checked range entry.
     */
    @Test
    public void testSSTableRemovedOfflineAfterAFailedDropGetsACheckedEntry() throws IOException
    {
        JournalModel model = model(0, EnumSet.noneOf(Defect.class));
        model.setPartChance(0);
        for (int p = 0; p < 4; p++)
            model.writeNow(p);
        flush(model);
        SSTableId flushed = model.lastTable();
        assertTrue(model.dropLast());
        assertTrue(model.dropEnd(false));
        build(model, GENERATION_TARGET, null, 0, 15);
        long built = rebuild(model);
        build(model, Target.shard(built), null, 0, 7);
        assertTrue(model.rebuildSwitch(true));
        assertTrue(model.sync());
        model.crash(true, flushed);
        model.checkRules();
        assertEquals(Map.of(), model.exemptions());
        assertEquals(ModelTokens.slice(0, 3), checkedPoints(model, PendingEntry.Cause.RECONCILE,
                                                            PendingEntry.Report.INCOMPLETE));
        model.quiesce();
        assertEquals(List.of(), model.pending());
    }

    /**
     * A stream whose sstable is removed offline before any window read it: the startup drops its add, and its entries
     * become checked range entries of the same cause and report.
     */
    @Test
    public void testDroppedAddLeavesCheckedEntries() throws IOException
    {
        JournalModel model = model(0, EnumSet.noneOf(Defect.class));
        model.setPartChance(0);
        assertTrue(model.streamBegin(0, 2, 1));
        assertTrue(model.streamEnd(true));
        SSTableId streamed = model.lastTable();
        BitSet sources = new BitSet();
        for (CheckpointEntry entry : model.pending())
        {
            assertEquals(streamed, entry.entry().source());
            sources.or(ModelTokens.points(entry.entry().ranges()));
        }
        assertFalse(sources.isEmpty());
        assertTrue(model.sync());
        model.crash(true, streamed);
        model.checkRules();
        assertEquals(Map.of(), model.exemptions());
        BitSet checked = new BitSet();
        for (CheckpointEntry entry : model.pending())
        {
            assertEquals(null, entry.entry().source());
            assertEquals(PendingEntry.Mode.CHECKED, entry.entry().mode().known());
            checked.or(ModelTokens.points(entry.entry().ranges()));
        }
        assertEquals(sources, checked);
        model.quiesce();
        assertEquals(List.of(), model.pending());
    }

    /**
     * A stream, then a shard built beside another, whose window reads the streamed sstable under no entry for it,
     * and switches; the sstable is removed offline: the startup drops the add, and checked entries from the first to
     * the last token of the sstable cover the slice of the new shard, which a build corrects.
     */
    @Test
    public void testAddReadUnderNoEntryThenRemovedOfflineIsChecked() throws IOException
    {
        JournalModel model = model(0, EnumSet.noneOf(Defect.class));
        model.setPartChance(0);
        assertTrue(model.streamBegin(0, 2, 1));
        assertTrue(model.streamEnd(true));
        SSTableId streamed = model.lastTable();
        BitSet span = new BitSet();
        for (CheckpointEntry entry : model.pending())
            span.or(ModelTokens.points(entry.entry().ranges()));
        long built = rebuild(model);
        build(model, Target.shard(built), null, 0, 7);
        assertTrue(model.rebuildSwitch(true));
        assertTrue(model.sync());
        model.crash(true, streamed);
        model.checkRules();
        assertEquals(Integer.valueOf(1),
                     model.counts().get("sstables of an add removed offline, unread by a durable built"));
        assertEquals(Map.of(), model.exemptions());
        BitSet checked = new BitSet();
        for (CheckpointEntry entry : model.pending())
        {
            if (entry.entry().source() == null && entry.entry().mode().is(PendingEntry.Mode.CHECKED))
                checked.or(ModelTokens.points(entry.entry().ranges()));
        }
        assertFalse(span.isEmpty());
        assertEquals(span, ModelTokens.and(checked, span));
        model.quiesce();
        assertEquals(List.of(), model.pending());
    }

    /**
     * A flush and a drop while the journal is unavailable, then a crash: no record names the sstable, and the shard
     * keeps the document of its row.
     */
    @Test
    public void testSSTableUnknownToTheJournalLeavesItsDocument() throws IOException
    {
        JournalModel model = model(0, EnumSet.noneOf(Defect.class));
        model.setPartChance(0);
        assertTrue(model.journalFail(true));
        model.writeNow(1);
        flush(model);
        assertTrue(model.dropLast());
        assertTrue(model.dropEnd(true));
        model.crash(true, null);
        model.checkRules();
        assertEquals(Map.of(1L, Map.of(1, 1)), model.exemptions());
        model.quiesce();
    }

    /**
     * A range window of the generation takes its view, a drop removes an sstable it read, and a shard rebuilt after the
     * drop switches before the window applies: the window applies nothing to the new shard and fails for its slice.
     */
    @Test
    public void testWindowFailsOnAShardSwitchedInAfterItsView()
    {
        JournalModel model = model(0, EnumSet.noneOf(Defect.class));
        model.setPartChance(0);
        for (int p = 0; p < 4; p++)
            model.writeNow(p);
        flush(model);
        assertTrue(model.windowStart(GENERATION_TARGET, null, ModelTokens.slice(0, 7)));
        assertTrue(model.windowView(0));
        assertTrue(model.dropLast());
        assertTrue(model.dropEnd(true));
        rebuild(model);
        assertTrue(model.rebuildSwitch(true));
        assertTrue(model.sync());
        assertTrue(model.windowApply(0));
        assertTrue(model.windowCommit(0));
        model.checkRules();
        assertEquals(Integer.valueOf(8), model.counts().get("windows failed on a shard switched in after their view"));
        assertEquals(Map.of(), model.exemptions());
        model.quiesce();
        assertEquals(List.of(), model.pending());
    }

    /**
     * A truncate while a drop is open and a shard being built is closed: the truncate does not wait, removes the shard,
     * and its rebuild starts again once the drop has ended.
     */
    @Test
    public void testTruncateRemovesAClosedShardBeingBuiltDuringADrop()
    {
        JournalModel model = model(0, EnumSet.noneOf(Defect.class));
        model.setPartChance(0);
        for (int p = 0; p < 8; p++)
            model.writeNow(p);
        flush(model);
        long built = rebuild(model);
        assertTrue(model.shardFail(built, true));
        assertTrue(model.dropLast());
        assertTrue(model.truncateStart());
        assertTrue(model.truncateBase());
        finishTruncateTask(model);
        assertEquals(Integer.valueOf(1),
                     model.counts().get("closed shards being built removed by a truncate during a drop"));
        assertTrue(model.buildingShard() < 0);
        assertFalse(model.rebuildStart(1));
        model.checkRules();
        assertTrue(model.dropEnd(true));
        assertTrue(model.truncateClear());
        long again = rebuild(model);
        assertTrue(again != built);
        build(model, Target.shard(again), null, 0, 7);
        model.checkRules();
        assertEquals(Map.of(), model.exemptions());
        model.quiesce();
        assertEquals(List.of(), model.pending());
    }

    /**
     * The window notes its start, then takes its view, and the next record adds a range entry with exactly its start
     * sequence, which its {@code built} must keep.
     */
    private static void entryWithTheStartSequence(JournalModel model)
    {
        model.setPartChance(0);
        for (int p = 0; p < 4; p++)
            model.writeNow(p);
        flush(model);
        assertTrue(model.dropLast());
        assertTrue(model.dropEnd(true));
        for (int p = 0; p < 4; p++)
            model.writeNow(p);
        flush(model);
        assertTrue(model.windowStart(GENERATION_TARGET, null, ModelTokens.slice(0, 3)));
        assertTrue(model.dropLast());
        assertTrue(model.dropEnd(true));
        assertTrue(model.windowView(0));
        assertTrue(model.windowApply(0));
        assertTrue(model.windowCommit(0));
    }

    private static void shardReopenedDuringAWindowThenSplit(JournalModel model)
    {
        // a write that shard 1 drops leaves a gap, which the flush turns into a pending source
        assertTrue(model.shardFail(1, false));
        model.writeNow(2);
        assertTrue(model.reopen(1));
        assertTrue(model.openingEnd(1));
        flush(model);
        model.checkRules();
        assertEquals(1, sourceEntries(model));

        // the window of the source applies, the shard closes and reopens at its last commit, then splits
        assertTrue(model.windowStart(true));
        assertTrue(model.windowView(0));
        assertTrue(model.windowApply(0));
        assertTrue(model.shardFail(1, false));
        assertTrue(model.reopen(1));
        assertTrue(model.openingEnd(1));
        assertTrue(model.split(1, 3));
        assertTrue(model.shardAt(0) != model.shardAt(7));
        assertTrue(model.windowCommit(0));
    }

    private static void flush(JournalModel model)
    {
        assertTrue(model.flushBegin());
        assertTrue(model.flushEnd(0, 0));
    }

    /**
     * @return the shard built beside shard 1, open
     */
    private static long rebuild(JournalModel model)
    {
        assertTrue(model.rebuildStart(1));
        assertTrue(model.sync());
        long built = model.buildingShard();
        assertTrue(model.openingEnd(built));
        return built;
    }

    private static void build(JournalModel model, Target target, SSTableId source, int from, int to)
    {
        assertTrue(model.windowStart(target, source, ModelTokens.slice(from, to)));
        assertTrue(model.windowView(0));
        assertTrue(model.windowApply(0));
        assertTrue(model.windowCommit(0));
    }

    private static void truncate(JournalModel model)
    {
        assertTrue(model.truncateStart());
        assertTrue(model.truncateBase());
        finishTruncateTask(model);
    }

    /**
     * The task empties the shards once its marker is durable.
     */
    private static void finishTruncateTask(JournalModel model)
    {
        assertFalse(model.truncateTask());
        assertTrue(model.sync());
        assertTrue(model.truncateTask());
    }

    /**
     * @return the points of the checked range entries of this cause and report
     */
    private static BitSet checkedPoints(JournalModel model, PendingEntry.Cause cause, PendingEntry.Report report)
    {
        BitSet points = new BitSet();
        for (CheckpointEntry entry : model.pending())
        {
            PendingEntry pending = entry.entry();
            if (pending.source() == null && pending.mode().is(PendingEntry.Mode.CHECKED) && pending.cause().is(cause)
                && pending.report().is(report))
                points.or(ModelTokens.points(pending.ranges()));
        }
        return points;
    }

    private static int sourceEntries(JournalModel model)
    {
        int count = 0;
        for (CheckpointEntry entry : model.pending())
        {
            if (entry.entry().source() != null)
            {
                BitSet points = ModelTokens.points(entry.entry().ranges());
                assertEquals(ModelTokens.slice(0, 7), points);
                count++;
            }
        }
        return count;
    }

    /**
     * @return the first of the seeds whose run breaks a rule, or -1; a failure of the model itself is thrown
     */
    private long firstFailure(Set<Defect> defects)
    {
        for (long seed = FIRST_SEED; seed < FIRST_SEED + UNIT_RUNS_WITH_DEFECT; seed++)
        {
            try
            {
                model(seed, defects).run(STEPS);
            }
            catch (JournalModel.Failure e)
            {
                return seed;
            }
        }
        return -1;
    }

    /**
     * @param areBurstsOn whether the runs draw bursts of operations on one shard, as by default
     * @return how many of the runs break a rule; a failure of the model itself is thrown
     */
    int failures(Set<Defect> defects, long firstSeed, int runs, int steps, boolean areBurstsOn)
    {
        int failures = 0;
        for (long seed = firstSeed; seed < firstSeed + runs; seed++)
        {
            try
            {
                JournalModel model = model(seed, defects);
                model.setBursts(areBurstsOn);
                model.run(steps);
            }
            catch (JournalModel.Failure e)
            {
                failures++;
            }
        }
        return failures;
    }

    /**
     * Replays one run: {@code <seed> [steps] [defect...]}.
     */
    public static void main(String[] args)
    {
        long seed = Long.parseLong(args[0]);
        int steps = args.length > 1 ? Integer.parseInt(args[1]) : STEPS;
        Set<Defect> defects = EnumSet.noneOf(Defect.class);
        for (int i = 2; i < args.length; i++)
            defects.add(Defect.valueOf(args[i]));
        new JournalModel(seed, defects).run(steps);
        System.out.println("Seed " + seed + " passes " + steps + " steps");
    }
}
