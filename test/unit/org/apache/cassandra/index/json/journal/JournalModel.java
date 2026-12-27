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
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import javax.annotation.Nullable;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.index.json.journal.ModelTokens.POINTS;

/**
 * A randomized model of the journal: a simulated node whose operations run in steps interleaved at random, and write
 * the records of the journal to a {@link ModelState}. The node keeps its own {@link ModelLedger} of what it expects of
 * the state, from the records it writes and what it knows of its sstables, also across a restart. Each seed takes a
 * profile of weights, and now and then a burst interleaves the steps of a few operations, drawn at random, on the
 * same shard. After every step it checks that
 * <ul>
 * <li>the state is well formed: an sstable known once, a transaction open once, the shards of the generation cover the
 * ring once;</li>
 * <li>the state holds what the ledger holds: the shards, what each target lacks with the sequence of each point, its
 * cause, report and time, the gaps of every epoch, the epochs that are open, the known sstables, the open transactions,
 * the truncate marker and the last sequence;</li>
 * <li>a replay of the records from an earlier checkpoint gives the state in memory;</li>
 * <li>every row of the base table is in the document of its shard, or under a pending entry or a gap of that target,
 * for the serving generation and for each shard being built, in every view while a switch waits; a
 * document without a row only in the two cases that the design allows;</li>
 * <li>the undo of a switch gives what a replay without it gives;</li>
 * </ul>
 * after a crash that every live sstable that the journal read names, and every sstable it proves was live, is known,
 * and that the epochs left open are those that the records read leave open; and from time to time and at the end of a
 * run, once every operation has ended and everything is flushed and built, that nothing is left pending.
 * <p>
 * The ring has {@link ModelTokens#POINTS} keys. A row is a version, from a clock that only grows: the base row of a key
 * is the highest version of its memtables and live sstables, and a document holds the version it indexed.
 * <p>
 * A run is deterministic from its seed. {@link #run(int)} throws a {@link Failure} that gives the seed, the step and
 * the last operations when a rule is broken, also when the state throws, and an {@link IllegalStateException} when
 * the model itself fails.
 */
final class JournalModel
{
    /**
     * Defects that the runs must find: seeded bugs of the reference state, and rules of the design taken out of the
     * reference or of the node.
     */
    enum Defect
    {
        /** The reference loses the last shard that a split adds. */
        SPLIT_LOSES_RANGE,
        /** At a startup an {@code abort} decides an open transaction whose outputs are live. */
        ABORT_WINS,
        /** The gap of a target in a {@code flush} keeps only the ranges of its first mark. */
        GAP_JOINED_WRONGLY,
        /** The state is given the first part of a transaction written in parts, then the whole transaction. */
        PARTS_APPLIED_TWICE,
        /** {@code truncate applied} loses the pending entries it adds. */
        TRUNCATE_DROPS_PENDING,
        /** The ranges that a switch moves to the generation keep their sequences. */
        MOVE_KEEPS_SEQUENCE,
        /** A {@code built} clears the ranges whose sequence is its start sequence. */
        START_OFF_BY_ONE,
        /** A {@code built} clears nothing. */
        BUILT_NOOP,
        /** An {@code add} pends its sstables over the whole ring. */
        ADD_WIDENED,
        /** The marks of an epoch that has ended stay. */
        MARKS_LEAK,
        /** A {@code pending} record keeps the entries of the sources it replaces. */
        PENDING_KEEPS_REPLACED,
        /** {@code truncate applied} keeps the entries of the sstables it drops. */
        TRUNCATE_KEEPS_DROPPED_PENDING,
        /** A {@code built} of a target that is not in the state clears the generation. */
        BUILT_UNKNOWN_TO_GENERATION,
        /** The low-water mark of the epochs passes an epoch that has not ended. */
        LWM_EARLY,
        /** A startup takes every open {@code flush} for committed. */
        RESOLVE_FLUSH_ALWAYS,
        /** {@code shard-failed} keeps the attempts of the shard. */
        ATTEMPTS_NOT_COUNTED,
        /** The sstables read by a {@code built} are not taken for sstables that were live. */
        NO_WERELIVE_FROM_BUILT,
        /** The checkpoint leaves out the truncate marker. */
        CHECKPOINT_WITHOUT_TRUNCATE,
        /** The checkpoint gives every entry the time 0. */
        CHECKPOINT_WITHOUT_SINCE,
        /** A startup keeps the entries of the new sstables of the transactions it aborts. */
        RESOLVE_KEEPS_ABORTED_ENTRIES,
        /** The entries that a switch moves to the generation take the cause of a gap. */
        MOVE_CAUSE_GAP,
        /** A range entry joined to another keeps the newer time. */
        SINCE_NEWEST,
        /** The entries of an {@code add} are reported incomplete, whatever the record says. */
        ADD_REPORT_INCOMPLETE,
        /** The sources that an {@code add} says are not indexed keep their report. */
        NOT_INDEXED_IGNORED,
        /** A drop takes its sstables from the known ones only when none of them is live. */
        DROP_PER_TRANSACTION,
        /** An undone {@code settings} switch keeps nothing of its record, not a disable, a pause or its resume. */
        UNDO_SETTINGS_ALL,
        /** An undone {@code settings} switch keeps its enable as well as its disable. */
        UNDO_KEEPS_ENABLE,
        /** A {@code generation} record that removes a generation keeps its entries. */
        REMOVED_GENERATION_KEEPS_ENTRIES,
        /** A cleanup keeps the entries outside the ranges it keeps. */
        CLEANUP_KEEPS_ALL,
        /** The open transactions that had an {@code abort} record are not given for the new file. */
        ABORTED_NOT_LISTED,
        /** {@code shard-reopened} brings back a shard that a record removed. */
        REOPEN_REMOVED_SHARD,
        /** A {@code built} clears its ranges whatever their sequence. */
        NO_START_SEQUENCE,
        /** A window clears the slices of shards that were not open. */
        NO_FAILED_SLICE,
        /** A new or reopened shard takes entries at once, and marks its gap without waiting for the running writes. */
        NO_OPENING,
        /** While a {@code shards} record waits, the state keeps the marks only as the targets are after it. */
        ONE_VIEW_OF_MARKS,
        /** An aborted {@code drop} removes its entries. */
        ABORTED_DROP_LOSES_ENTRIES,
        /** Windows start while a {@code shards} record waits. */
        WINDOW_DURING_SWITCH,
        /**
         * The compactions run again when the task of a truncate returns to wait for its marker, and one has its output
         * in the tracker and has not committed when the task empties the shards.
         */
        COMPACTION_ACROSS_TRUNCATE,
        /** The truncate task does not increase the truncate counter. */
        ONE_TRUNCATE_INCREASE,
        /** A shard replaced by an empty one does not take its place in the list of a shard being built. */
        NO_REPLACE_LIST,
        /** A range window takes the entries of a {@code drop} still open, does not wait for it, and clears them. */
        DROP_ENTRIES_CLEARED;

        /** The seeded bugs; the others are rules of the design taken out. */
        static final Set<Defect> BUGS = EnumSet.range(SPLIT_LOSES_RANGE, REOPEN_REMOVED_SHARD);
    }

    /**
     * A rule that the journal must keep is broken.
     */
    static final class Violation extends AssertionError
    {
        Violation(String message)
        {
            super(message);
        }

        Violation(String message, Throwable cause)
        {
            super(message, cause);
        }
    }

    /**
     * A run has broken a rule: the message gives the seed, the defects, the step and the last operations.
     */
    static final class Failure extends AssertionError
    {
        Failure(String message, Throwable cause)
        {
            super(message, cause);
        }
    }

    static final int MAX_ATTEMPTS = 3;
    static final long GENERATION = 1;
    static final Target GENERATION_TARGET = Target.generation(GENERATION);
    private static final String DIRECTORY = "/data";
    private static final int MAX_WRITES = 4;
    private static final int MAX_WINDOWS = 3;
    private static final int MAX_FLUSHES = 2;
    private static final int TRACE = 80;
    private static final int BASES = 3;
    /** The payload size above which the writer cuts a transaction in parts, by the rule it applies above 1 MiB. */
    static final int PART_BYTES = 120;
    /** Every so many steps everything is ended, flushed and built, and nothing must be left. */
    static final int QUIESCE_EVERY = 250;

    /**
     * The operations, with their weights; while a {@code shards} record waits, failures and windows are more likely
     * and syncs less, so that the runs meet what happens before it is durable.
     */
    private enum Op
    {
        WRITE_BEGIN(10), WRITE_MEMTABLE(10), WRITE_APPLY(10),
        FLUSH_BEGIN(4), FLUSH_END(4),
        STREAM_BEGIN(2), STREAM_END(2), COMPACTION_BEGIN(2), COMPACTION_END(2), DROP_BEGIN(1), DROP_END(1),
        SOURCE_GONE(2),
        WINDOW_START(6, 10), WINDOW_VIEW(5, 10), WINDOW_APPLY(5, 10), WINDOW_COMMIT(5, 10),
        SHARD_FAIL(2, 8), REOPEN(2), OPENING_END(3), REPLACE_BY_EMPTY(2),
        REBUILD_START(2), REBUILD_SWITCH(3), REBUILD_ABANDON(1),
        SPLIT(1), MERGE(1), RELOCATE(1),
        TRUNCATE_START(1), TRUNCATE_BASE(2), TRUNCATE_TASK(2), TRUNCATE_TIMEOUT(1), TRUNCATE_CLEAR(2),
        ROTATE(2), SYNC(5, 1), JOURNAL_FAIL(1, 2), JOURNAL_RECOVER(2), CRASH(1, 2), BURST(15),
        SETTINGS(1, 2), GENERATION(1), RETIRE(1), CLEANUP(1);

        final int weight;
        final int weightWhileSwitchWaits;

        Op(int weight)
        {
            this(weight, weight);
        }

        Op(int weight, int weightWhileSwitchWaits)
        {
            this.weight = weight;
            this.weightWhileSwitchWaits = weightWhileSwitchWaits;
        }

        int weight(boolean isSwitchWaiting)
        {
            return isSwitchWaiting ? weightWhileSwitchWaits : weight;
        }
    }

    /**
     * Each seed takes one profile, which makes some operations more likely, so that the default runs meet the rare
     * interleavings: a window during a switch, a rebuild given up during a window, a window across a late truncate
     * task, a write in flight while a new shard opens.
     */
    private enum Profile
    {
        DEFAULT, REBUILDS, TRUNCATES, CHURN;

        int weight(Op op, boolean isSwitchWaiting)
        {
            int weight = op.weight(isSwitchWaiting);
            switch (this)
            {
                case REBUILDS:
                    if (op == Op.REBUILD_START || op == Op.REBUILD_SWITCH || op == Op.REBUILD_ABANDON
                        || op == Op.STREAM_BEGIN || op == Op.SHARD_FAIL)
                        return weight * 3;
                    if (op == Op.WINDOW_START)
                        return weight * 2;
                    // a switch that waits long meets windows
                    if (isSwitchWaiting && (op == Op.CRASH || op == Op.JOURNAL_FAIL))
                        return 1;
                    return op == Op.ROTATE ? 1 : weight;
                case TRUNCATES:
                    if (op == Op.TRUNCATE_START || op == Op.TRUNCATE_TIMEOUT || op == Op.WINDOW_START)
                        return weight * 5;
                    if (op == Op.STREAM_BEGIN || op == Op.DROP_BEGIN)
                        return weight * 3;
                    return op == Op.TRUNCATE_BASE || op == Op.SHARD_FAIL ? 1 : weight;
                case CHURN:
                    if (op == Op.SHARD_FAIL || op == Op.REOPEN || op == Op.REPLACE_BY_EMPTY || op == Op.DROP_BEGIN)
                        return weight * 3;
                    if (op == Op.FLUSH_BEGIN || op == Op.WINDOW_START || op == Op.REBUILD_START)
                        return weight * 2;
                    return op == Op.WRITE_MEMTABLE || op == Op.WRITE_APPLY ? 3 : weight;
                default:
                    return weight;
            }
        }
    }

    private enum ShardState
    {
        OPEN, CLOSED, OPENING
    }

    /** The {@code shards} records that wait to be durable before what they change is used. */
    enum SwitchKind
    {
        REPLACE, REBUILD_START, REBUILD_SWITCH,
        /** A {@code generation} record, or a {@code shards} record that only makes a generation serve. */
        GENERATION
    }

    final long seed;
    private final Profile profile;
    private final Random random;
    private final Set<Defect> defects;
    private final ModelState.Factory factory;
    private final ArrayDeque<String> trace = new ArrayDeque<>();
    private final TreeMap<String, Integer> counts = new TreeMap<>();
    private int step;
    /** In tenths: the chance that a transaction with more than one element is written in parts. */
    private int partChance = 3;
    private boolean areBurstsOn = true;

    // the base table
    private int clock;
    private long lastEpoch = 1;
    private long epoch = 1;
    /** The rows of the epochs that are open: the current one, those being flushed, those of failed flushes. */
    private final TreeMap<Long, int[]> memtables = new TreeMap<>();
    private final Set<Long> failedEpochs = new HashSet<>();
    /** The epochs that the state must hold open, and what the node did with each epoch of this boot. */
    private final TreeSet<Long> openEpochs = new TreeSet<>();
    private final TreeMap<Long, EpochInfo> epochs = new TreeMap<>();
    private final Map<SSTableId, Table> live = new LinkedHashMap<>();
    /** The sstables of flushes that committed on disk and failed in memory: live after a restart. */
    private final Map<SSTableId, Table> diskOnly = new LinkedHashMap<>();
    private int nextTable = 1;
    private int nextTransaction = 1;
    private final List<Removed> removed = new ArrayList<>();
    private final List<Write> writes = new ArrayList<>();
    @Nullable
    private Table lastTable;

    // the index
    private final TreeMap<Long, PhysicalShard> shards = new TreeMap<>();
    /** The shards that took the place of one in a split, a merge or a relocation. */
    private final Map<Long, List<Long>> successors = new HashMap<>();
    private final List<Window> windows = new ArrayList<>();
    private int counter;
    private int switches;
    /** The versions of documents without a row that the design allows, by shard and key. */
    private final Map<Long, int[]> exempt = new HashMap<>();

    // operations in progress
    private final List<FlushInProgress> flushes = new ArrayList<>();
    private final Map<TimeUUID, List<Table>> streams = new LinkedHashMap<>();
    private final Map<TimeUUID, Compaction> compactions = new LinkedHashMap<>();
    private final Map<TimeUUID, DropInProgress> drops = new LinkedHashMap<>();
    @Nullable
    private SwitchWait waiting;
    /**
     * The {@code settings} switches that wait, by sequence, with the view of the targets as they were at each: they
     * change nothing that the node tracks, but the state keeps the marks of that view while they wait.
     */
    private final TreeMap<Long, ModelLedger> settingsWaiting = new TreeMap<>();
    private long nextGeneration = GENERATION + 1;
    @Nullable
    private Truncation truncation;

    // the journal
    private ModelState state;
    private ModelLedger ledger;
    /** The epochs whose gaps are compared with those of the state, until they have ended with none. */
    private final TreeSet<Long> markedEpochs = new TreeSet<>();
    /** The sequence of the last record written, or of the checkpoint of the file when it has its own. */
    private long lastWritten = 1;
    private Checkpoint fileCheckpoint;
    /** What the node expects of the state at the checkpoint of the file. */
    private ModelLedger fileLedger;
    private long fileSequence;
    /** The position in the history where the file starts. */
    private long fileIndex;
    private final List<JournalEntry> fileEntries = new ArrayList<>();
    private long durable;
    private boolean isAvailable = true;
    /** The checkpoints that a replay starts from, and the records since the oldest. */
    private final List<Base> bases = new ArrayList<>();
    /** {@link JournalEntry}s, {@link Ended} transactions and {@link Durable} sequences, from {@link #historyStart}. */
    private final List<Object> history = new ArrayList<>();
    private long historyStart;

    JournalModel(long seed, Set<Defect> defects)
    {
        this(seed, defects, (checkpoint, sequence) -> new ReferenceState(checkpoint, sequence, defects));
    }

    JournalModel(long seed, Set<Defect> defects, ModelState.Factory factory)
    {
        this.seed = seed;
        this.profile = Profile.values()[(int) Math.floorMod(seed, (long) Profile.values().length)];
        this.random = new Random(seed);
        this.defects = defects;
        this.factory = CheckedState.of(factory);
        memtables.put(epoch, new int[POINTS]);
        openEpochs.add(epoch);
        epochs.put(epoch, new EpochInfo());
        Shard first = shardRecord(1, 0, POINTS / 2 - 1, Shard.State.SERVING, List.of(), 0);
        Shard second = shardRecord(2, POINTS / 2, POINTS - 1, Shard.State.SERVING, List.of(), 0);
        shards.put(1L, new PhysicalShard(first));
        shards.put(2L, new PhysicalShard(second));
        Generation generation = new Generation(GENERATION, Generation.State.SERVING,
                                               new IndexDefinition("doc_idx", JournalSamples.NONCE, Map.of()),
                                               List.of(), Map.of(), FormatVersion.V1_0);
        Checkpoint checkpoint = new Checkpoint(JournalFiles.WALL_CLOCK, GENERATION + 1, 3, List.of(generation),
                                               List.of(first, second), 0, List.of(), List.of(), List.of(), null,
                                               ReferenceState.SETTINGS, List.of(), List.of());
        state = this.factory.create(checkpoint, 1);
        ledger = ModelLedger.of(GENERATION, checkpoint);
        startFile(checkpoint, 1);
    }

    /**
     * Runs the steps, checking the rules after each, and ends with everything built.
     */
    void run(int steps)
    {
        for (step = 0; step < steps; step++)
        {
            try
            {
                for (int attempt = 0; attempt < 50; attempt++)
                {
                    if (perform(pick()))
                        break;
                }
                check();
                if ((step + 1) % QUIESCE_EVERY == 0 || step == steps - 1)
                    quiesce();
            }
            catch (Violation e)
            {
                throw new Failure(describe(e), e);
            }
            catch (AssertionError | RuntimeException | IOException e)
            {
                throw new IllegalStateException("Model error: " + describe(e), e);
            }
        }
    }

    private String describe(Throwable cause)
    {
        StringBuilder message = new StringBuilder();
        message.append("Seed ").append(seed).append(" (").append(profile).append("), defects ").append(defects)
               .append(", step ").append(step).append(": ").append(cause).append("\nLast operations:");
        for (String line : trace)
            message.append("\n  ").append(line);
        return message.toString();
    }

    private int weight(Op op, boolean isSwitchWaiting)
    {
        return op == Op.BURST && !areBurstsOn ? 0 : profile.weight(op, isSwitchWaiting);
    }

    private boolean isSwitchWaiting()
    {
        return waiting != null || !settingsWaiting.isEmpty();
    }

    private Op pick()
    {
        boolean isSwitchWaiting = isSwitchWaiting();
        int total = 0;
        for (Op op : Op.values())
            total += weight(op, isSwitchWaiting);
        int r = random.nextInt(total);
        for (Op op : Op.values())
        {
            r -= weight(op, isSwitchWaiting);
            if (r < 0)
                return op;
        }
        throw new AssertionError();
    }

    private boolean perform(Op op) throws IOException
    {
        switch (op)
        {
            case WRITE_BEGIN: return writeBegin(random.nextInt(POINTS));
            case WRITE_MEMTABLE: return writeMemtable();
            case WRITE_APPLY: return writeApply();
            case FLUSH_BEGIN: return flushBegin();
            case FLUSH_END: return flushEnd(-1, random.nextInt(10));
            case STREAM_BEGIN: return streamBegin();
            case STREAM_END: return streamEnd(random.nextInt(10) < 8);
            case COMPACTION_BEGIN: return compactionBegin(false);
            case COMPACTION_END: return compactionEnd(random.nextInt(10) < 8);
            case DROP_BEGIN: return dropBegin();
            case DROP_END: return dropStep();
            case SOURCE_GONE: return sourceGone();
            case WINDOW_START: return windowStart(random.nextBoolean() || isRebuildProfileWaiting());
            case WINDOW_VIEW: return windowView(-1);
            case WINDOW_APPLY: return windowApply(-1);
            case WINDOW_COMMIT: return windowCommit(-1);
            case SHARD_FAIL: return shardFail(-1, random.nextInt(10) < 3);
            case REOPEN: return reopen(-1);
            case OPENING_END: return openingEnd(-1);
            case REPLACE_BY_EMPTY: return replaceByEmpty(-1);
            case REBUILD_START: return rebuildStart(-1);
            case REBUILD_SWITCH: return rebuildSwitch(profile == Profile.REBUILDS && random.nextInt(3) == 0);
            case REBUILD_ABANDON: return rebuildAbandon(false);
            case SPLIT: return split(-1, -1);
            case MERGE: return merge();
            case RELOCATE: return relocate();
            case TRUNCATE_START: return truncateStart();
            case TRUNCATE_BASE: return truncateBase();
            case TRUNCATE_TASK: return truncateTask();
            case TRUNCATE_TIMEOUT: return truncateTimeout(profile == Profile.TRUNCATES || random.nextBoolean());
            case TRUNCATE_CLEAR: return truncateClear();
            case ROTATE: return rotate();
            case SYNC: return sync();
            case JOURNAL_FAIL: return journalFail(random.nextBoolean());
            case JOURNAL_RECOVER: return journalRecover();
            case CRASH: return crash(false, null);
            case BURST: return burst();
            case SETTINGS: return settings();
            case GENERATION: return generation();
            case RETIRE: return retire();
            case CLEANUP: return cleanup();
            default: throw new AssertionError(op);
        }
    }

    private boolean has(Defect defect)
    {
        return defects.contains(defect);
    }

    private void log(String line)
    {
        trace.addLast(step + ": " + line);
        if (trace.size() > TRACE)
            trace.removeFirst();
    }

    private void count(String what)
    {
        counts.merge(what, 1, Integer::sum);
    }

    /**
     * @return how often the runs of this model met each situation that the coverage counts
     */
    Map<String, Integer> counts()
    {
        return counts;
    }

    /**
     * @return the documents without a row that the design allows now: by shard, the version allowed at each key
     */
    Map<Long, Map<Integer, Integer>> exemptions()
    {
        Map<Long, Map<Integer, Integer>> all = new TreeMap<>();
        for (Map.Entry<Long, int[]> shard : exempt.entrySet())
        {
            Map<Integer, Integer> versions = new TreeMap<>();
            for (int p = 0; p < POINTS; p++)
            {
                if (shard.getValue()[p] != 0)
                    versions.put(p, shard.getValue()[p]);
            }
            if (!versions.isEmpty())
                all.put(shard.getKey(), versions);
        }
        return all;
    }

    /**
     * @return the ledgers of the views that the node keeps: after the switches that wait, before the {@code shards} or
     * {@code generation} record that waits, and at each {@code settings} switch that waits
     */
    private List<ModelLedger> views()
    {
        if (waiting == null && settingsWaiting.isEmpty())
            return List.of(ledger);
        List<ModelLedger> views = new ArrayList<>(2 + settingsWaiting.size());
        views.add(ledger);
        if (waiting != null)
            views.add(waiting.before);
        views.addAll(settingsWaiting.values());
        return views;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // writes

    /**
     * A write in one step, for the fixed cases.
     */
    void writeNow(int point)
    {
        if (!writeBegin(point))
        {
            completeWrites();
            writeBegin(point);
        }
        Write write = writes.get(writes.size() - 1);
        writes.remove(write);
        toMemtable(write);
        apply(write);
    }

    boolean writeBegin(int point)
    {
        if (writes.size() >= MAX_WRITES)
            return false;
        List<Long> taken = new ArrayList<>();
        for (PhysicalShard shard : shards.values())
        {
            if (shard.covers(point))
                taken.add(shard.id);
        }
        writes.add(new Write(point, taken));
        log("write begins at " + point + " for shards " + taken);
        return true;
    }

    boolean writeMemtable()
    {
        for (Write write : writes)
        {
            if (!write.isInMemtable)
            {
                toMemtable(write);
                return true;
            }
        }
        return false;
    }

    private void toMemtable(Write write)
    {
        write.version = ++clock;
        write.epoch = epoch;
        write.isInMemtable = true;
        memtables.get(epoch)[write.point] = write.version;
        log("write " + write.version + " at " + write.point + " in epoch " + epoch);
    }

    boolean writeApply()
    {
        for (Write write : writes)
        {
            if (write.isInMemtable)
            {
                writes.remove(write);
                apply(write);
                return true;
            }
        }
        return false;
    }

    private void apply(Write write)
    {
        for (long id : write.shards)
        {
            PhysicalShard shard = current(id, write.point);
            if (shard == null)
                continue;
            if (shard.state == ShardState.OPEN)
                shard.docs[write.point] = Math.max(shard.docs[write.point], write.version);
            else
                markDropped(shard, write.epoch, shard.slice());
        }
        log("write " + write.version + " applied");
    }

    /**
     * A barrier on the write order: every running write ends.
     */
    private void completeWrites()
    {
        for (Write write : new ArrayList<>(writes))
        {
            if (!write.isInMemtable)
                toMemtable(write);
            writes.remove(write);
            apply(write);
        }
    }

    @Nullable
    private PhysicalShard current(long id, int point)
    {
        PhysicalShard shard = shards.get(id);
        if (shard != null)
            return shard;
        for (long next : successors.getOrDefault(id, List.of()))
        {
            PhysicalShard successor = current(next, point);
            if (successor != null && successor.covers(point))
                return successor;
        }
        return null;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // gaps

    /**
     * A shard drops a write of the epoch: the state and every view mark the gap.
     */
    private void markDropped(PhysicalShard shard, long epoch, BitSet points)
    {
        state.markGap(epoch, shard.id, ModelTokens.ranges(points));
        markedEpochs.add(epoch);
        Set<Target> targets = new LinkedHashSet<>();
        for (ModelLedger view : views())
        {
            Target target = view.targetOf(shard.id);
            if (target != null)
            {
                view.mark(epoch, shard.id, points);
                targets.add(target);
            }
        }
        recordLateGap(epoch, targets, points);
    }

    /**
     * A gap marked for an epoch whose {@code flush} record is written is recorded by a {@code pending} record.
     */
    private void recordLateGap(long epoch, Set<Target> targets, BitSet points)
    {
        for (FlushInProgress flush : new ArrayList<>(flushes))
        {
            if (flush.epoch != epoch || flush.table == null || targets.isEmpty())
                continue;
            List<ReplacingEntry> entries = new ArrayList<>();
            for (Target target : targets)
                entries.add(new ReplacingEntry(new PendingEntry(target, ModelTokens.ranges(points), flush.table.id,
                                                                null, CodedValue.of(PendingEntry.Cause.GAP),
                                                                CodedValue.of(PendingEntry.Report.NOT_INDEXED),
                                                                nextTime()), List.of()));
            write(new JournalRecord.Pending(entries, null));
            count("late gaps");
        }
    }

    private void markEveryOpenEpoch(PhysicalShard shard)
    {
        for (long open : new ArrayList<>(memtables.keySet()))
            markDropped(shard, open, shard.slice());
    }

    // ---------------------------------------------------------------------------------------------------------------
    // flushes

    boolean flushBegin()
    {
        if (flushes.size() >= MAX_FLUSHES)
            return false;
        if (!flushes.isEmpty())
            count("flushes beside another");
        long flushed = switchMemtable();
        for (PhysicalShard shard : shards.values())
        {
            if (shard.state == ShardState.OPEN)
                shard.commit();
        }
        // the marks of both views, and the slices of the shards that are not open
        Map<Target, BitSet> gaps = new LinkedHashMap<>();
        for (ModelLedger view : views())
        {
            for (Map.Entry<Target, BitSet> gap : view.gaps(flushed).entrySet())
                union(gaps, gap.getKey(), gap.getValue());
            for (Shard shard : view.shards.values())
            {
                PhysicalShard physical = shards.get(shard.id());
                if (physical == null || physical.state != ShardState.OPEN)
                    union(gaps, view.targetOf(shard.id()), ModelTokens.points(shard.slice()));
            }
        }
        List<Gap> gapList = new ArrayList<>();
        for (Map.Entry<Target, BitSet> gap : gaps.entrySet())
            gapList.add(new Gap(gap.getKey(), ModelTokens.ranges(gap.getValue())));
        int[] rows = memtables.get(flushed);
        Table table = isEmpty(rows) ? null : newTable(rows.clone());
        TimeUUID transaction = transaction();
        long sequence = writeTransaction(new JournalRecord.Flush(transaction, flushed,
                                                                 table == null ? List.of() : List.of(table.known),
                                                                 gapList));
        if (table != null)
            table.createdSequence = sequence;
        EpochInfo info = epochs.get(flushed);
        info.flushSequence = sequence;
        info.table = table;
        flushes.add(new FlushInProgress(transaction, flushed, table));
        log("flush of epoch " + flushed + " begins: " + (table == null ? "no sstable" : table.id) + ", gaps "
            + gapList);
        return true;
    }

    /**
     * The shards apply the writes of the memtable, and the later ones go to a new one with an epoch of its own.
     *
     * @return the epoch of the memtable switched out
     */
    private long switchMemtable()
    {
        long switched = epoch;
        for (Write write : new ArrayList<>(writes))
        {
            if (write.isInMemtable && write.epoch == switched)
            {
                writes.remove(write);
                apply(write);
            }
        }
        epoch = ++lastEpoch;
        memtables.put(epoch, new int[POINTS]);
        openEpochs.add(epoch);
        epochs.put(epoch, new EpochInfo());
        return switched;
    }

    /**
     * @param index of the flush, or -1 for one at random
     * @param outcome below 7 commits, 7 and 8 fail, 9 commits on disk and fails in memory
     */
    boolean flushEnd(int index, int outcome)
    {
        if (flushes.isEmpty())
            return false;
        FlushInProgress ended = flushes.remove(index < 0 ? random.nextInt(flushes.size()) : index);
        EpochInfo info = epochs.get(ended.epoch);
        if (outcome < 7)
        {
            if (ended.table != null)
            {
                live.put(ended.table.id, ended.table);
                ended.table.endIndex = historyIndex();
            }
            memtables.remove(ended.epoch);
            info.confirmedSequence = write(new JournalRecord.Confirmed(ended.epoch));
            openEpochs.remove(ended.epoch);
            log("flush of epoch " + ended.epoch + " commits");
            return true;
        }
        write(new JournalRecord.Abort(ended.transaction));
        endTransaction(ended.transaction, false);
        info.abortIndex = historyIndex();
        failedEpochs.add(ended.epoch);
        boolean isCommittedOnDisk = outcome == 9 && ended.table != null;
        if (isCommittedOnDisk)
        {
            // once a later checkpoint no longer holds the flush, a startup finds its sstable live and unknown and
            // pends it by size; the epoch, never confirmed, is replayed
            diskOnly.put(ended.table.id, ended.table);
        }
        log("flush of epoch " + ended.epoch + " fails" + (isCommittedOnDisk ? " after its commit on disk" : ""));
        return true;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // streams, compactions, drops

    /**
     * The compactions of the table are stopped from the notification of a truncate to the end of its task.
     */
    private boolean areCompactionsStopped()
    {
        if (truncation != null && truncation.isBaseDone && has(Defect.COMPACTION_ACROSS_TRUNCATE))
            return false;
        return truncation != null && (isMarkerStarted() || !truncation.isTaskDone);
    }

    private boolean streamBegin()
    {
        int from = random.nextInt(POINTS);
        return streamBegin(from, Math.min(POINTS - 1, from + random.nextInt(6)), 1 + random.nextInt(2));
    }

    /**
     * A stream of sstables over the keys, each with a row at the first one.
     */
    boolean streamBegin(int from, int to, int count)
    {
        if (truncation != null)
            count("streams during a truncate");
        List<Table> tables = new ArrayList<>();
        List<AddedSSTable> added = new ArrayList<>();
        for (int i = 0; i < count; i++)
        {
            int[] rows = new int[POINTS];
            for (int p = from; p <= to; p++)
            {
                if (p == from || random.nextInt(10) < 7)
                    rows[p] = ++clock;
            }
            Table table = newTable(rows);
            table.isAdded = true;
            tables.add(table);
            PendingEntry.Report report = random.nextBoolean() ? PendingEntry.Report.NOT_INDEXED
                                                              : PendingEntry.Report.INCOMPLETE;
            if (report == PendingEntry.Report.NOT_INDEXED)
                count("adds not indexed");
            added.add(new AddedSSTable(table.known, List.of(ModelTokens.range(table.first, table.last)),
                                       CodedValue.of(report)));
        }
        // now and then a pending source of the generation becomes not indexed
        List<SSTableId> notIndexed = new ArrayList<>();
        if (random.nextInt(4) == 0)
        {
            for (Object key : ledger.ids(GENERATION_TARGET))
            {
                if (key instanceof SSTableId && notIndexed.isEmpty())
                    notIndexed.add((SSTableId) key);
            }
            if (!notIndexed.isEmpty())
                count("adds with sources not indexed");
        }
        PendingEntry.Cause[] causes = { PendingEntry.Cause.BOOTSTRAP, PendingEntry.Cause.REPAIR,
                                        PendingEntry.Cause.IMPORT };
        TimeUUID transaction = transaction();
        long sequence = writeTransaction(new JournalRecord.Add(transaction, CodedValue.of(causes[random.nextInt(3)]),
                                                               added, notIndexed));
        for (Table table : tables)
            table.createdSequence = sequence;
        streams.put(transaction, tables);
        log("stream of " + tables + " begins");
        return true;
    }

    boolean streamEnd(boolean isCommitted)
    {
        if (streams.isEmpty())
            return false;
        TimeUUID transaction = streams.keySet().iterator().next();
        List<Table> tables = streams.remove(transaction);
        if (isCommitted)
        {
            for (Table table : tables)
            {
                live.put(table.id, table);
                table.endIndex = historyIndex();
            }
            endTransaction(transaction, true);
            log("stream of " + tables + " commits");
        }
        else
        {
            write(new JournalRecord.Abort(transaction));
            endTransaction(transaction, false);
            log("stream of " + tables + " aborts");
        }
        return true;
    }

    private List<Table> idle()
    {
        Set<SSTableId> busy = new HashSet<>();
        for (Compaction compaction : compactions.values())
        {
            for (Table table : compaction.inputs)
                busy.add(table.id);
        }
        for (DropInProgress drop : drops.values())
        {
            for (Table table : drop.tables)
                busy.add(table.id);
        }
        List<Table> idle = new ArrayList<>();
        for (Table table : live.values())
        {
            if (!busy.contains(table.id))
                idle.add(table);
        }
        return idle;
    }

    /**
     * @param isOfAll whether every idle sstable is compacted, else two or three at random
     */
    boolean compactionBegin(boolean isOfAll)
    {
        if (areCompactionsStopped())
            return false;
        List<Table> idle = idle();
        // the rewrite of a single sstable, as a cleanup does, makes the defect likely
        if (idle.size() < (has(Defect.COMPACTION_ACROSS_TRUNCATE) ? 1 : 2))
            return false;
        int count = isOfAll ? idle.size() : Math.min(idle.size(), 2 + random.nextInt(2));
        List<Table> inputs = new ArrayList<>();
        int[] rows = new int[POINTS];
        List<SSTableId> ids = new ArrayList<>();
        for (int i = 0; i < count; i++)
        {
            Table input = idle.remove(isOfAll ? 0 : random.nextInt(idle.size()));
            inputs.add(input);
            ids.add(input.id);
            for (int p = 0; p < POINTS; p++)
                rows[p] = Math.max(rows[p], input.rows[p]);
        }
        Table output = newTable(rows);
        TimeUUID transaction = transaction();
        long sequence = writeTransaction(new JournalRecord.Replace(transaction, ids, List.of(output.known)));
        output.createdSequence = sequence;
        for (Table input : inputs)
            input.named(sequence);
        compactions.put(transaction, new Compaction(inputs, output));
        log("compaction of " + ids + " into " + output.id + " begins");
        return true;
    }

    boolean compactionEnd(boolean isCommitted)
    {
        if (compactions.isEmpty())
            return false;
        if (has(Defect.COMPACTION_ACROSS_TRUNCATE) && truncation != null)
        {
            if (!truncation.isTaskDone)
                return false;
            isCommitted = false;
        }
        TimeUUID transaction = compactions.keySet().iterator().next();
        Compaction compaction = compactions.remove(transaction);
        if (isCommitted)
        {
            for (Table input : compaction.inputs)
                live.remove(input.id);
            live.put(compaction.output.id, compaction.output);
            compaction.output.endIndex = historyIndex();
            endTransaction(transaction, true);
            log("compaction into " + compaction.output.id + " commits");
        }
        else
        {
            write(new JournalRecord.Abort(transaction));
            endTransaction(transaction, false);
            log("compaction into " + compaction.output.id + " aborts");
        }
        return true;
    }

    private boolean dropBegin()
    {
        List<Table> idle = idle();
        if (idle.isEmpty())
            return false;
        int count = Math.min(idle.size(), 1 + random.nextInt(2));
        List<Table> tables = new ArrayList<>();
        for (int i = 0; i < count; i++)
            tables.add(idle.remove(random.nextInt(idle.size())));
        return dropBegin(tables);
    }

    /**
     * Drops every sstable that no operation holds, in one transaction, for the fixed cases.
     */
    boolean dropIdle()
    {
        List<Table> idle = idle();
        return !idle.isEmpty() && dropBegin(idle);
    }

    /**
     * Drops the last sstable created, for the fixed cases.
     */
    boolean dropLast()
    {
        return lastTable != null && live.containsKey(lastTable.id) && dropBegin(List.of(lastTable));
    }

    private boolean dropBegin(List<Table> tables)
    {
        if (truncation != null)
            count("drops during a truncate");
        List<SSTableId> ids = new ArrayList<>();
        List<PendingEntry> entries = new ArrayList<>();
        Map<Target, BitSet> targets = entryTargets();
        for (Table table : tables)
        {
            ids.add(table.id);
            for (Map.Entry<Target, BitSet> target : targets.entrySet())
            {
                BitSet points = ModelTokens.and(ModelTokens.slice(table.first, table.last), target.getValue());
                if (!points.isEmpty())
                    entries.add(new PendingEntry(target.getKey(), ModelTokens.ranges(points), null,
                                                 CodedValue.of(PendingEntry.Mode.CHECKED),
                                                 CodedValue.of(PendingEntry.Cause.RECONCILE),
                                                 CodedValue.of(PendingEntry.Report.INCOMPLETE), nextTime()));
            }
        }
        TimeUUID transaction = transaction();
        long sequence = writeTransaction(new JournalRecord.Drop(transaction, ids, entries));
        for (Table table : tables)
            table.named(sequence);
        drops.put(transaction, new DropInProgress(tables, sequence, entries));
        log("drop of " + ids + " begins");
        return true;
    }

    boolean dropEnd(boolean isCommitted)
    {
        if (drops.isEmpty())
            return false;
        TimeUUID transaction = drops.keySet().iterator().next();
        DropInProgress drop = drops.get(transaction);
        if (!isCommitted && !drop.isAborted)
            dropAbort();
        drops.remove(transaction);
        if (drop.isAborted)
        {
            endTransaction(transaction, false);
            log("drop of " + drop.tables + " ends");
        }
        else
        {
            for (Table table : drop.tables)
                removeDropped(table, drop.sequence);
            endTransaction(transaction, true);
            log("drop of " + drop.tables + " commits");
        }
        return true;
    }

    private boolean dropStep()
    {
        int next = random.nextInt(10);
        return next == 9 ? dropAbort() : dropEnd(next < 7);
    }

    /**
     * The oldest drop fails and its {@code abort} is written; {@link #dropEnd} ends it. A new file can start between.
     */
    boolean dropAbort()
    {
        if (drops.isEmpty())
            return false;
        Map.Entry<TimeUUID, DropInProgress> oldest = drops.entrySet().iterator().next();
        DropInProgress drop = oldest.getValue();
        if (drop.isAborted)
            return false;
        // the drop fails part way: some of its sstables may have left, never all
        List<Table> gone = new ArrayList<>();
        for (int i = 0; i < drop.tables.size() - 1; i++)
        {
            if (random.nextBoolean())
                gone.add(drop.tables.get(i));
        }
        for (Table table : gone)
            removeDropped(table, drop.sequence);
        if (!gone.isEmpty())
            count("drops failed part way");
        write(new JournalRecord.Abort(oldest.getKey()));
        drop.isAborted = true;
        log("drop of " + drop.tables + " fails, gone: " + gone);
        return true;
    }

    private void removeDropped(Table table, long sequence)
    {
        if (live.containsKey(table.id))
            table.isDropped = true;
        removeLive(table, sequence);
    }

    private void removeLive(Table table, long sequence)
    {
        if (live.remove(table.id) != null)
            removed.add(new Removed(table, sequence));
    }

    /**
     * The tracker ends a transaction: the state learns it without a record, and so does every replay of the history.
     */
    private void endTransaction(TimeUUID transaction, boolean isCommitted)
    {
        Ended ended = new Ended(transaction, isCommitted, new HashSet<>(live.keySet()));
        state.endTransaction(transaction, isCommitted, ended.live);
        for (ModelLedger view : views())
            view.ended(transaction, isCommitted, ended.live);
        history.add(ended);
    }

    /**
     * A source without a reference has left the live set: its entries become a checked range entry.
     */
    boolean sourceGone()
    {
        Set<SSTableId> opened = openOutputs();
        for (ModelLedger view : views())
        {
            for (Map<ModelLedger.Key, List<ModelLedger.Lack>> keys : view.pending.values())
            {
                for (ModelLedger.Key key : keys.keySet())
                {
                    SSTableId source = key.source();
                    if (source != null && !live.containsKey(source) && !opened.contains(source))
                    {
                        replaceGoneSource(source);
                        return true;
                    }
                }
            }
        }
        return false;
    }

    /**
     * Writes, for each entry of the source in each view, a checked range entry of its target with its cause, report and
     * time.
     */
    private void replaceGoneSource(SSTableId source)
    {
        // each entry becomes a range entry, and those of a target, cause and report are one
        Map<Target, Map<ModelLedger.Key, ModelLedger.Lack>> lacks = new LinkedHashMap<>();
        for (ModelLedger view : views())
        {
            for (Map.Entry<Target, Map<ModelLedger.Key, List<ModelLedger.Lack>>> target : view.pending.entrySet())
            {
                for (Map.Entry<ModelLedger.Key, List<ModelLedger.Lack>> key : target.getValue().entrySet())
                {
                    if (!source.equals(key.getKey().source()))
                        continue;
                    Map<ModelLedger.Key, ModelLedger.Lack> keys = lacks.computeIfAbsent(target.getKey(),
                                                                                        t -> new LinkedHashMap<>());
                    for (ModelLedger.Lack entry : key.getValue())
                    {
                        ModelLedger.Lack lack = keys.get(key.getKey());
                        if (lack == null)
                        {
                            keys.put(key.getKey(), entry.copy());
                            continue;
                        }
                        for (int p = 0; p < POINTS; p++)
                            lack.sequences[p] = Math.max(lack.sequences[p], entry.sequences[p]);
                        lack.since = Math.min(lack.since, entry.since);
                    }
                }
            }
        }
        List<ReplacingEntry> entries = new ArrayList<>();
        for (Map.Entry<Target, Map<ModelLedger.Key, ModelLedger.Lack>> target : lacks.entrySet())
        {
            for (Map.Entry<ModelLedger.Key, ModelLedger.Lack> key : target.getValue().entrySet())
            {
                PendingEntry range = new PendingEntry(target.getKey(), ModelTokens.ranges(key.getValue().points()),
                                                      null, CodedValue.of(PendingEntry.Mode.CHECKED),
                                                      CodedValue.of(key.getKey().cause),
                                                      CodedValue.of(key.getKey().report), key.getValue().since);
                entries.add(new ReplacingEntry(range, List.of(source)));
            }
        }
        write(new JournalRecord.Pending(entries, null));
        log("source " + source + " of " + lacks.keySet() + " is gone");
    }

    private Set<SSTableId> openOutputs()
    {
        Set<SSTableId> ids = new HashSet<>();
        for (FlushInProgress flush : flushes)
        {
            if (flush.table != null)
                ids.add(flush.table.id);
        }
        for (List<Table> tables : streams.values())
        {
            for (Table table : tables)
                ids.add(table.id);
        }
        for (Compaction compaction : compactions.values())
            ids.add(compaction.output.id);
        return ids;
    }

    private boolean isRebuildProfileWaiting()
    {
        return waiting != null && profile == Profile.REBUILDS;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // bursts

    /**
     * The processes of a burst: each is the steps of one operation of the node, as they follow each other.
     */
    private enum Process
    {
        WRITE(2), FLUSH(1), WINDOW(6), REBUILD(2), REPLACE(1), REOPEN(1), RESHAPE(1), TRUNCATE(2), DROP(1), STREAM(1),
        ABANDON(1), JOURNAL_FAILURE(1), CRASH(1);

        /** Windows meet most of the others; writes, rebuilds and truncates the operations that make or empty shards. */
        final int weight;

        Process(int weight)
        {
            this.weight = weight;
        }
    }

    /**
     * A step of a process; it may do nothing in the state of the run, as an operation drawn alone.
     */
    private interface Step
    {
        /**
         * @return whether it did something
         */
        boolean run() throws IOException;
    }

    /** The processes drawn again in a burst, in place of those that could not begin. */
    private static final int REDRAWS = 6;

    /**
     * A step before which the process waits: for the journal, a write in flight, a scan, a shard commit, a base drop
     * that is late.
     */
    private static final class Wait implements Step
    {
        final Step step;

        Wait(Step step)
        {
            this.step = step;
        }

        @Override
        public boolean run() throws IOException
        {
            return step.run();
        }
    }

    /**
     * Runs two to four processes drawn at random, now and then with an operation drawn alone in between: the
     * interleavings that need several steps in a row are too rare when each step is drawn alone. A process runs its
     * steps in turn until one waits; then, as now and then also without a wait, half of the times a process not begun
     * yet begins, else any running one, the same one too, takes the next step. A process whose first step does nothing
     * is left, and another one drawn in its place. The processes act on one shard and one key of it, drawn first, as
     * operations on the same data meet: half of the times a shard that an operation in progress concerns. Half of the
     * bursts begin on a node that has built everything, where nothing else covers what a wrong step leaves unindexed.
     */
    private boolean burst() throws IOException
    {
        if (random.nextBoolean())
            quiesce();
        List<PhysicalShard> busy = busyShards();
        PhysicalShard focus = pick(busy.isEmpty() || random.nextBoolean() ? new ArrayList<>(shards.values()) : busy,
                                   -1);
        if (focus == null)
            return false;
        long shard = focus.id;
        int point = focus.from + random.nextInt(focus.to - focus.from + 1);
        List<Running> running = new ArrayList<>();
        int toBegin = 1 + random.nextInt(3);
        int redraws = 0;
        Running current = draw(shard, point);
        running.add(current);
        count("bursts");
        while (true)
        {
            if (random.nextInt(6) == 0)
            {
                Op op = pick();
                if (op != Op.BURST)
                    perform(op);
                check();
            }
            boolean isFirst = current.next == 0;
            boolean isDone = current.steps.get(current.next++).run();
            check();
            if (isFirst && !isDone)
            {
                current.next = current.steps.size();
                if (redraws++ < REDRAWS)
                    toBegin++;
            }
            boolean isEnded = current.next == current.steps.size();
            if (isEnded)
                running.remove(current);
            if (!isEnded && !(current.steps.get(current.next) instanceof Wait) && random.nextInt(4) != 0)
                continue;
            if (toBegin > 0 && (running.isEmpty() || random.nextBoolean()))
            {
                toBegin--;
                current = draw(shard, point);
                running.add(current);
            }
            else if (!running.isEmpty())
            {
                current = running.get(random.nextInt(running.size()));
            }
            else
            {
                break;
            }
        }
        return true;
    }

    private Running draw(long shard, int point)
    {
        Process process = drawProcess();
        count("burst processes: " + process);
        return new Running(steps(process, shard, point));
    }

    /**
     * A process of a burst, at its next step.
     */
    private static final class Running
    {
        final List<Step> steps;
        int next;

        Running(List<Step> steps)
        {
            this.steps = steps;
        }
    }

    /**
     * @return the shards that are opening, being built, replaced by one being built or in a switch that waits
     */
    private List<PhysicalShard> busyShards()
    {
        Set<Long> ids = new HashSet<>();
        for (PhysicalShard shard : shards.values())
        {
            if (shard.state == ShardState.OPENING)
                ids.add(shard.id);
            if (shard.isBuilding)
            {
                ids.add(shard.id);
                ids.addAll(record(shard.id).replaces());
            }
        }
        if (waiting != null)
        {
            ids.add(waiting.shard);
            ids.addAll(waiting.replaced);
        }
        List<PhysicalShard> busy = new ArrayList<>();
        for (PhysicalShard shard : shards.values())
        {
            if (ids.contains(shard.id))
                busy.add(shard);
        }
        return busy;
    }

    private Process drawProcess()
    {
        int total = 0;
        for (Process process : Process.values())
            total += process.weight;
        int r = random.nextInt(total);
        for (Process process : Process.values())
        {
            r -= process.weight;
            if (r < 0)
                return process;
        }
        throw new AssertionError();
    }

    /**
     * @return the steps of the process as the operation follows them, on the shard and the key now and then
     */
    private List<Step> steps(Process process, long shard, int point)
    {
        switch (process)
        {
            case WRITE:
            {
                int key = random.nextInt(4) == 0 ? random.nextInt(POINTS) : point;
                return List.of(() -> writeBegin(key), new Wait(this::writeMemtable), this::writeApply);
            }
            case FLUSH:
                return List.of(this::flushBegin, () -> flushEnd(-1, random.nextInt(10)));
            case WINDOW:
            {
                Window[] window = new Window[1];
                return List.of(() -> (window[0] = started(randomWindowStart(shard, point))) != null,
                               () -> view(window[0]), new Wait(() -> apply(window[0])),
                               new Wait(() -> runWindow(window[0])));
            }
            case REBUILD:
                // the barrier and the gap of the new shard, then its flush; its switch, then the sync
                // a rebuild from its start, or the one in progress from where it is
                return List.of(() -> rebuildStart(shard) || building() != null, new Wait(this::sync), this::flushBegin,
                               () -> openingEnd(-1), () -> flushEnd(-1, random.nextInt(10)),
                               () -> rebuildSwitch(random.nextBoolean()), new Wait(this::sync));
            case REPLACE:
            {
                long[] failed = { -1 };
                return List.of(() -> (failed[0] = failShard(shard, true)) >= 0, () -> replaceByEmpty(failed[0]),
                               new Wait(this::sync), () -> openingEnd(-1));
            }
            case REOPEN:
            {
                long[] failed = { -1 };
                return List.of(() -> (failed[0] = failShard(shard, false)) >= 0, () -> writeBegin(point),
                               () -> reopen(failed[0]), () -> openingEnd(failed[0]));
            }
            case RESHAPE:
                return List.of(() -> {
                    int shape = random.nextInt(3);
                    if (shape == 0)
                        return split(shard, -1);
                    return shape == 1 ? merge() : relocate();
                });
            case TRUNCATE:
                return List.of(this::truncateStart, () -> truncateTimeout(random.nextBoolean()),
                               new Wait(this::truncateBase), this::truncateTask, new Wait(this::sync),
                               this::truncateTask, this::truncateClear);
            case DROP:
                return List.of(this::dropBegin, this::dropStep);
            case STREAM:
            {
                int to = Math.min(POINTS - 1, point + random.nextInt(3));
                return List.of(() -> streamBegin(point, to, 1 + random.nextInt(2)),
                               () -> streamEnd(random.nextInt(10) < 8));
            }
            case ABANDON:
                return List.of(() -> rebuildAbandon(true));
            case JOURNAL_FAILURE:
                return List.of(() -> journalFail(random.nextBoolean()), this::journalRecover);
            case CRASH:
                return List.of(this::sync, () -> crash(random.nextBoolean(),
                                                       random.nextBoolean() ? lastTable() : null));
            default:
                throw new AssertionError(process);
        }
    }

    /**
     * @return the id of the shard, or of the one being built beside it now and then, if it fails, else -1
     */
    private long failShard(long shard, boolean isCorrupt)
    {
        PhysicalShard building = building();
        long id = building != null && random.nextBoolean() ? building.id : shard;
        return shardFail(id, isCorrupt) ? id : -1;
    }

    /**
     * @return whether a window starts: of the generation or of the shard being built once its gap is marked, over the
     * slice of the shard, what the target lacks there, a short range from the key, the last sstable created or a source
     * of the target
     */
    private boolean randomWindowStart(long shard, int point)
    {
        Target target = GENERATION_TARGET;
        PhysicalShard building = building();
        if (building != null && random.nextBoolean())
        {
            target = Target.shard(building.id);
            if (!building.isGapMarked || !ledger.isTarget(target))
                return false;
        }
        PhysicalShard focus = shards.get(shard);
        BitSet slice = ModelTokens.and(focus == null ? ModelTokens.slice(point, point) : focus.slice(),
                                       ledger.slice(target));
        BitSet points;
        switch (random.nextInt(5))
        {
            case 0:
                points = slice;
                break;
            case 1:
                points = ModelTokens.and(ledger.points(target), slice);
                break;
            case 2:
                points = ModelTokens.and(ModelTokens.slice(point, Math.min(POINTS - 1, point + random.nextInt(3))),
                                         ledger.slice(target));
                break;
            case 3:
            {
                // the last sstable created, a source of the target
                SSTableId last = lastTable();
                BitSet lacking = last == null || !live.containsKey(last) ? new BitSet() : ledger.points(target, last);
                return !lacking.isEmpty() && windowStart(target, last, lacking);
            }
            default:
                return windowStart(target == GENERATION_TARGET);
        }
        return !points.isEmpty() && windowStart(target, null, firstRun(points));
    }

    private static BitSet firstRun(BitSet points)
    {
        int from = points.nextSetBit(0);
        return ModelTokens.slice(from, points.nextClearBit(from) - 1);
    }

    @Nullable
    private Window started(boolean isStarted)
    {
        return isStarted ? windows.get(windows.size() - 1) : null;
    }

    private boolean view(@Nullable Window window)
    {
        return window != null && windows.contains(window) && !window.isViewTaken
               && windowView(windows.indexOf(window));
    }

    private boolean apply(@Nullable Window window)
    {
        return window != null && windows.contains(window) && window.isViewTaken && !window.isApplied
               && windowApply(windows.indexOf(window));
    }

    private boolean runWindow(@Nullable Window window)
    {
        boolean isDone = view(window);
        isDone |= apply(window);
        return (window != null && windows.contains(window) && window.isApplied
                && windowCommit(windows.indexOf(window))) || isDone;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // windows

    private boolean areWindowsBlocked()
    {
        if (isMarkerStarted() || (truncation != null && truncation.isBaseDone && !truncation.isTaskDone))
            return true;
        return isSwitchWaiting() && !has(Defect.WINDOW_DURING_SWITCH);
    }

    /**
     * @return the points of the range entries that the drops still open add for the target
     */
    private BitSet openDropPoints(Target target)
    {
        BitSet points = new BitSet(POINTS);
        for (DropInProgress drop : drops.values())
        {
            for (PendingEntry entry : drop.entries)
            {
                if (entry.target().equals(target))
                    points.or(ModelTokens.points(entry.ranges()));
            }
        }
        return points;
    }

    boolean windowStart(boolean isOfGeneration)
    {
        if (windows.size() >= MAX_WINDOWS || areWindowsBlocked())
            return false;
        Target target = GENERATION_TARGET;
        if (!isOfGeneration)
        {
            PhysicalShard building = building();
            if (building == null || !building.isGapMarked)
                return false;
            target = Target.shard(building.id);
        }
        List<Object> list = ledger.ids(target);
        if (list.isEmpty() || !ledger.isTarget(target))
            return false;
        Object key = list.get(random.nextInt(list.size()));
        if (key instanceof SSTableId)
        {
            if (!live.containsKey(key))
                return false;
            return openWindow(target, (SSTableId) key, ledger.points(target, key));
        }
        // a range window that meets the entries of a drop still open waits for it at its view
        BitSet available = ledger.points(target, key);
        if (available.isEmpty())
            return false;
        int from = available.nextSetBit(random.nextInt(POINTS));
        if (from < 0)
            from = available.nextSetBit(0);
        int to = Math.min(available.nextClearBit(from) - 1, from + random.nextInt(6));
        return openWindow(target, null, ModelTokens.slice(from, to));
    }

    /**
     * Starts a window of the target, of the source or, without one, of the keys, for the fixed cases.
     */
    boolean windowStart(Target target, @Nullable SSTableId source, BitSet points)
    {
        return windows.size() < MAX_WINDOWS && !areWindowsBlocked() && openWindow(target, source, points);
    }

    /**
     * Starts a window: it notes the next sequence, its start; the view is taken in a later step.
     */
    private boolean openWindow(Target target, @Nullable SSTableId source, BitSet points)
    {
        // range windows of one target never overlap
        for (Window running : windows)
        {
            if (source == null && running.source == null && running.target.equals(target)
                && running.points.intersects(points))
                return false;
        }
        Window window = new Window(target, lastWritten + 1, counter, switches, source, points);
        if (source == null)
            window.isChecked = ledger.points(target, PendingEntry.Mode.CHECKED).intersects(points);
        if (!has(Defect.NO_FAILED_SLICE))
        {
            for (int p = points.nextSetBit(0); p >= 0; p = points.nextSetBit(p + 1))
            {
                PhysicalShard shard = shardOf(target, p);
                if (shard == null || shard.state != ShardState.OPEN)
                    window.failed.set(p);
            }
        }
        if (waiting != null)
            count("windows started while a switch waits");
        windows.add(window);
        log("window of " + target + (source == null ? " range " : " source " + source + " ") + points
            + " starts at " + window.start + (window.isChecked ? ", checked" : "") + ", failed " + window.failed);
        return true;
    }

    @Nullable
    private Window window(int index, boolean isViewTaken, boolean isApplied)
    {
        for (int i = 0; i < windows.size(); i++)
        {
            Window window = windows.get(i);
            if (window.isViewTaken == isViewTaken && window.isApplied == isApplied && (index < 0 || index == i))
                return window;
        }
        return null;
    }

    /**
     * @param index of the window, or -1 for the first one without its view
     */
    boolean windowView(int index)
    {
        Window window = window(index, false, false);
        if (window == null)
            return false;
        if (window.counter != counter)
        {
            windows.remove(window);
            log("window of " + window.target + " " + window.points + " cancelled");
            return true;
        }
        if (window.source != null)
        {
            Table source = live.get(window.source);
            if (source == null)
            {
                windows.remove(window);
                log("window of " + window.target + " source " + window.source + " cancelled: the source is gone");
                return true;
            }
            window.view.put(source.id, source.rows);
            window.sources.put(source.id, source);
        }
        else
        {
            // a range window that meets the entries of a drop still open waits until the drop has ended
            if (!has(Defect.DROP_ENTRIES_CLEARED) && openDropPoints(window.target).intersects(window.points))
                return false;
            for (Table table : live.values())
                window.view.put(table.id, table.rows);
        }
        window.isViewTaken = true;
        window.viewSwitches = switches;
        if (waiting != null)
            count("window views while a switch waits");
        log("window of " + window.target + " " + window.points + " takes its view");
        return true;
    }

    /**
     * @param index of the window, or -1 for the first one that has its view and has not applied
     */
    boolean windowApply(int index)
    {
        Window window = window(index, true, false);
        if (window == null)
            return false;
        if (window.counter != counter)
        {
            windows.remove(window);
            log("window of " + window.target + " " + window.points + " cancelled");
            return true;
        }
        for (int p = window.points.nextSetBit(0); p >= 0; p = window.points.nextSetBit(p + 1))
        {
            if (window.failed.get(p))
                continue;
            PhysicalShard shard = shardOf(window.target, p);
            if (shard == null || shard.state != ShardState.OPEN)
            {
                if (!has(Defect.NO_FAILED_SLICE))
                    window.failed.set(p);
                continue;
            }
            // a shard that a switch made serve after the view: the view may hold sstables dropped since
            if (shard.servesSince > window.viewSwitches)
            {
                window.failed.set(p);
                count("windows failed on a shard switched in after their view");
                continue;
            }
            int scanned = 0;
            for (int[] rows : window.view.values())
                scanned = Math.max(scanned, rows[p]);
            if (scanned > shard.docs[p])
            {
                shard.docs[p] = scanned;
                // a source scan holding a reference to an sstable that a drop removes
                Table source = window.source == null ? null : window.sources.get(window.source);
                if (source != null && source.isDropped && !live.containsKey(source.id) && base(p) < scanned)
                    exempt.computeIfAbsent(shard.id, k -> new int[POINTS])[p] = scanned;
            }
            if (window.source == null && window.isChecked && (shard.docs[p] > scanned || scanned == 0))
                shard.docs[p] = base(p);
        }
        window.isApplied = true;
        if (waiting != null)
            count("windows applied while a switch waits");
        log("window of " + window.target + " " + window.points + " applied, failed " + window.failed);
        return true;
    }

    /**
     * @param index of the window, or -1 for the first one that has applied
     */
    boolean windowCommit(int index)
    {
        Window window = window(index, true, true);
        if (window == null)
            return false;
        windows.remove(window);
        if (window.counter != counter)
        {
            log("window of " + window.target + " " + window.points + " cancelled");
            return true;
        }
        for (PhysicalShard shard : new ArrayList<>(shards.values()))
        {
            if (!isShardOf(shard, window.target) || !shard.slice().intersects(window.points))
                continue;
            if (shard.state == ShardState.OPEN)
                shard.commit();
            else if (!has(Defect.NO_FAILED_SLICE))
                window.failed.or(ModelTokens.and(shard.slice(), window.points));
        }
        BitSet built = ModelTokens.andNot(window.points, window.failed);
        if (built.isEmpty())
        {
            log("window of " + window.target + " " + window.points + " ends with nothing built");
            return true;
        }
        List<SSTableId> read = new ArrayList<>();
        for (SSTableId id : window.view.keySet())
        {
            for (ModelLedger view : views())
            {
                if (!view.points(window.target, id).isEmpty() && !read.contains(id))
                    read.add(id);
            }
        }
        JournalRecord.BuiltKind kind = window.source == null ? JournalRecord.BuiltKind.RANGE_BUILD
                                                             : JournalRecord.BuiltKind.SOURCE_SCAN;
        long sequence = write(new JournalRecord.Built(CodedValue.of(kind), window.target, ModelTokens.ranges(built),
                                                      read, window.start));
        for (SSTableId id : read)
        {
            Table table = table(id);
            if (table != null && table.builtSequence == 0)
                table.builtSequence = sequence;
        }
        PhysicalShard target = window.target.kind() == Target.Kind.SHARD ? shards.get(window.target.id()) : null;
        if (target != null)
            target.builtWindows++;
        if (window.switches != switches)
            count("windows built across a switch");
        if (waiting != null)
            count("windows built while a switch waits");

        log("window of " + window.target + " built " + built + ", read " + read);
        return true;
    }

    private void failWindows(PhysicalShard shard)
    {
        if (has(Defect.NO_FAILED_SLICE))
            return;
        for (Window window : windows)
        {
            if (isShardOf(shard, window.target))
                window.failed.or(ModelTokens.and(shard.slice(), window.points));
        }
    }

    private boolean isShardOf(PhysicalShard shard, Target target)
    {
        return target.kind() == Target.Kind.GENERATION ? !shard.isBuilding : shard.id == target.id();
    }

    /**
     * @return the shard that receives the entries of a target at a key, as the node routes them
     */
    @Nullable
    private PhysicalShard shardOf(Target target, int point)
    {
        if (target.kind() == Target.Kind.SHARD)
            return shards.get(target.id());
        for (PhysicalShard shard : shards.values())
        {
            if (!shard.isBuilding && shard.covers(point))
                return shard;
        }
        return null;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // shards

    @Nullable
    private PhysicalShard building()
    {
        for (PhysicalShard shard : shards.values())
        {
            if (shard.isBuilding)
                return shard;
        }
        return null;
    }

    /**
     * @return the shard as the node wrote it, or as it is before the switch that waits and removes it
     */
    private Shard record(long id)
    {
        Shard shard = ledger.shards.get(id);
        if (shard == null && waiting != null)
            shard = waiting.before.shards.get(id);
        if (shard == null)
            throw new IllegalStateException("Shard " + id + " was never written");
        return shard;
    }

    @Nullable
    private PhysicalShard pick(List<PhysicalShard> candidates, long id)
    {
        if (candidates.isEmpty())
            return null;
        if (id >= 0)
        {
            for (PhysicalShard candidate : candidates)
            {
                if (candidate.id == id)
                    return candidate;
            }
            return null;
        }
        return candidates.get(random.nextInt(candidates.size()));
    }

    /**
     * @param id the shard, or -1 for one at random
     */
    boolean shardFail(long id, boolean isCorrupt)
    {
        List<PhysicalShard> candidates = new ArrayList<>();
        for (PhysicalShard shard : shards.values())
        {
            if (shard.state != ShardState.CLOSED)
                candidates.add(shard);
        }
        PhysicalShard shard = pick(candidates, id);
        if (shard == null)
            return false;
        shard.state = ShardState.CLOSED;
        shard.docs = shard.committed.clone();
        // written also for a shard that the switch which waits removes, so that an undo finds its state
        write(new JournalRecord.ShardFailed(shard.id, "model", isCorrupt, record(shard.id).attempts() + 1));
        failWindows(shard);
        log("shard " + shard.id + " fails" + (isCorrupt ? ", corrupt" : ""));
        return true;
    }

    boolean reopen(long id)
    {
        List<PhysicalShard> candidates = new ArrayList<>();
        for (PhysicalShard shard : shards.values())
        {
            if (shard.state != ShardState.CLOSED)
                continue;
            Shard record = record(shard.id);
            if (!record.isCorrupt() && record.attempts() < MAX_ATTEMPTS)
                candidates.add(shard);
        }
        PhysicalShard shard = pick(candidates, id);
        if (shard == null)
            return false;
        write(new JournalRecord.ShardReopened(shard.id));
        open(shard);
        log("shard " + shard.id + " reopens");
        return true;
    }

    /**
     * Opens a closed or new shard: it is opening until the end of a barrier, unless the rule is taken out.
     */
    private void open(PhysicalShard shard)
    {
        if (has(Defect.NO_OPENING))
        {
            shard.state = ShardState.OPEN;
            markEveryOpenEpoch(shard);
            shard.isGapMarked = true;
        }
        else
        {
            shard.state = ShardState.OPENING;
        }
    }

    boolean openingEnd(long id)
    {
        List<PhysicalShard> candidates = new ArrayList<>();
        for (PhysicalShard shard : shards.values())
        {
            if (shard.state == ShardState.OPENING)
                candidates.add(shard);
        }
        PhysicalShard shard = pick(candidates, id);
        if (shard == null)
            return false;
        completeWrites();
        markEveryOpenEpoch(shard);
        shard.state = ShardState.OPEN;
        shard.isGapMarked = true;
        log("shard " + shard.id + " is open");
        return true;
    }

    /**
     * The rule of the node, not of the state, for its own operations that change the shards or the generations: none
     * starts while a switch waits, nor from the notification of a truncate to the end of its task or until its marker
     * is cleared.
     */
    private boolean canChangeTargets()
    {
        return isAvailable && !isSwitchWaiting() && !isMarkerStarted();
    }

    boolean replaceByEmpty(long id)
    {
        if (!canChangeTargets())
            return false;
        List<PhysicalShard> candidates = new ArrayList<>();
        for (PhysicalShard shard : shards.values())
        {
            // an empty shard that replaces one being built is a new target, which waits for the open drops
            if (shard.state != ShardState.CLOSED || (shard.isBuilding && !drops.isEmpty()))
                continue;
            Shard record = record(shard.id);
            if (record.isCorrupt() || record.attempts() >= MAX_ATTEMPTS)
                candidates.add(shard);
        }
        PhysicalShard shard = pick(candidates, id);
        if (shard == null)
            return false;
        Shard record = record(shard.id);
        replace(shard, record.attempts() >= MAX_ATTEMPTS ? 0 : record.attempts(), false);
        return true;
    }

    /**
     * Replaces a shard by an empty one, in a {@code shards} record: at a startup made durable at once, on a running
     * node used once it is durable.
     */
    private void replace(PhysicalShard shard, int attempts, boolean isAtStartup)
    {
        Shard record = record(shard.id);
        long id = ledger.nextShardId;
        Shard replacement = shardRecord(id, shard.from, shard.to,
                                        shard.isBuilding ? Shard.State.BUILDING : Shard.State.SERVING,
                                        record.replaces(), attempts);
        List<Shard> added = new ArrayList<>();
        added.add(replacement);
        added.addAll(replaceInLists(Map.of(shard.id, id)));
        Target target = shard.isBuilding ? Target.shard(id) : GENERATION_TARGET;
        List<PendingEntry> entries = new ArrayList<>();
        entries.add(rangeEntry(target, shard.slice(), PendingEntry.Cause.LOST_SHARD));
        if (shard.isBuilding)
            entries.addAll(openAddEntries(target, shard.slice()));
        JournalRecord.Shards change = new JournalRecord.Shards(List.of(shard.id), added, null, entries, null);
        if (isAtStartup)
        {
            write(change);
            forceSync();
            shards.remove(shard.id);
            PhysicalShard empty = new PhysicalShard(replacement);
            empty.isGapMarked = true;
            shards.put(id, empty);
            log("shard " + shard.id + " is replaced at the startup by an empty one, " + id);
            return;
        }
        beginSwitch(SwitchKind.REPLACE, change, shard.id, replacement, Set.of());
        log("shard " + shard.id + " is replaced by an empty one, " + id + ", which waits");
    }

    /**
     * Writes a {@code shards} record that waits to be durable: the node keeps the view before it.
     */
    private void beginSwitch(SwitchKind kind, JournalRecord change, long shard, @Nullable Shard added,
                             Set<Long> replaced)
    {
        ModelLedger before = ledger.copy();
        long sequence = write(change);
        waiting = new SwitchWait(kind, sequence, before, shard, added, replaced);
        count("switches: " + kind);
    }

    /**
     * @param replacedBy the shards replaced by empty ones, and their replacements
     * @return the shards being built, not replaced, whose list of shards to replace names one replaced, with its
     * replacement in its place
     */
    private List<Shard> replaceInLists(Map<Long, Long> replacedBy)
    {
        List<Shard> updated = new ArrayList<>();
        for (Shard shard : ledger.shards.values())
        {
            if (replacedBy.containsKey(shard.id()))
                continue;
            Shard mapped = mapReplaces(shard, replacedBy);
            if (mapped != shard)
                updated.add(mapped);
        }
        return updated;
    }

    private Shard mapReplaces(Shard shard, Map<Long, Long> replacedBy)
    {
        if (has(Defect.NO_REPLACE_LIST))
            return shard;
        List<Long> replaces = new ArrayList<>();
        boolean isChanged = false;
        for (long id : shard.replaces())
        {
            Long replacement = replacedBy.get(id);
            isChanged |= replacement != null;
            replaces.add(replacement == null ? id : replacement);
        }
        if (!isChanged)
            return shard;
        return new Shard(shard.id(), shard.generation(), shard.slice(), shard.dataDirectory(), shard.splitFactor(),
                         shard.luceneVersion(), shard.state(), replaces, shard.failure(), shard.isCorrupt(),
                         shard.attempts());
    }

    private List<PendingEntry> openAddEntries(Target target, BitSet slice)
    {
        List<PendingEntry> entries = new ArrayList<>();
        for (List<Table> tables : streams.values())
        {
            for (Table table : tables)
            {
                BitSet points = ModelTokens.and(ModelTokens.slice(table.first, table.last), slice);
                if (!points.isEmpty())
                    entries.add(new PendingEntry(target, ModelTokens.ranges(points), table.id, null,
                                                 CodedValue.of(PendingEntry.Cause.IMPORT),
                                                 CodedValue.of(PendingEntry.Report.NOT_INDEXED), nextTime()));
            }
        }
        return entries;
    }

    private PendingEntry rangeEntry(Target target, BitSet points, PendingEntry.Cause cause)
    {
        return new PendingEntry(target, ModelTokens.ranges(points), null, CodedValue.of(PendingEntry.Mode.PLAIN),
                                CodedValue.of(cause), CodedValue.of(PendingEntry.Report.NOT_INDEXED), nextTime());
    }

    private boolean isReplacedByBuilding(long id)
    {
        for (Shard shard : ledger.shards.values())
        {
            if (shard.replaces().contains(id))
                return true;
        }
        return false;
    }

    /**
     * Starts building a shard beside one that serves, in a {@code shards} record used once it is durable.
     */
    boolean rebuildStart(long id)
    {
        // a new target waits for the open drops
        if (!canChangeTargets() || truncation != null || building() != null || !drops.isEmpty())
            return false;
        List<PhysicalShard> candidates = new ArrayList<>();
        for (PhysicalShard shard : shards.values())
        {
            if (!shard.isBuilding)
                candidates.add(shard);
        }
        PhysicalShard shard = pick(candidates, id);
        if (shard == null)
            return false;
        long newId = ledger.nextShardId;
        Shard record = shardRecord(newId, shard.from, shard.to, Shard.State.BUILDING, List.of(shard.id), 0);
        Target target = Target.shard(newId);
        List<PendingEntry> entries = new ArrayList<>();
        entries.add(rangeEntry(target, shard.slice(), PendingEntry.Cause.RECONCILE));
        entries.addAll(openAddEntries(target, shard.slice()));
        beginSwitch(SwitchKind.REBUILD_START, new JournalRecord.Shards(List.of(), List.of(record), null, entries,
                                                                       null),
                    newId, record, Set.of());
        log("shard " + newId + " is to be built beside " + shard.id + ", and waits");
        return true;
    }

    /**
     * @return the shard being built, or -1
     */
    long buildingShard()
    {
        PhysicalShard shard = building();
        return shard == null ? -1 : shard.id;
    }

    /**
     * @param isForced whether the switch is written even when the shard still lacks something
     */
    boolean rebuildSwitch(boolean isForced)
    {
        if (!canChangeTargets() || truncation != null)
            return false;
        PhysicalShard built = building();
        if (built == null || built.state != ShardState.OPEN || !built.isGapMarked)
            return false;
        Target target = Target.shard(built.id);
        boolean isPending = ledger.pending.containsKey(target);
        for (Map<Target, BitSet> marks : ledger.marks.values())
            isPending |= marks.containsKey(target);
        if (!isForced && isPending && built.builtWindows < (profile == Profile.REBUILDS ? 1 : 4))
            return false;
        Shard record = record(built.id);
        Shard serving = shardRecord(built.id, built.from, built.to, Shard.State.SERVING, List.of(), record.attempts());
        beginSwitch(SwitchKind.REBUILD_SWITCH, new JournalRecord.Shards(record.replaces(), List.of(serving), null,
                                                                        List.of(), target),
                    built.id, null, new HashSet<>(record.replaces()));
        if (!windows.isEmpty())
            count("switches with windows running");
        if (isPending)
            count("switches moving what the shard lacks");
        log("switch of shard " + built.id + " in place of " + record.replaces() + " waits");
        return true;
    }

    /**
     * @param isForced whether the rebuild is given up although it has attempts left
     */
    boolean rebuildAbandon(boolean isForced)
    {
        if (!canChangeTargets())
            return false;
        PhysicalShard built = building();
        if (built == null)
            return false;
        Shard record = record(built.id);
        if (!isForced && record.attempts() < MAX_ATTEMPTS && random.nextInt(profile == Profile.REBUILDS ? 4 : 20) != 0)
            return false;
        write(new JournalRecord.Shards(List.of(built.id), List.of(), null, List.of(), null));
        forceSync();
        shards.remove(built.id);
        log("rebuild of shard " + built.id + " is given up");
        return true;
    }

    /**
     * The {@code shards} record that waited is durable: what it changed is used.
     */
    private void finishSwitch()
    {
        SwitchWait done = waiting;
        waiting = null;
        count("switches durable: " + done.kind);
        if (done.kind == SwitchKind.GENERATION)
            return;
        switches++;
        switch (done.kind)
        {
            case REPLACE:
                shards.remove(done.shard);
                exempt.remove(done.shard);
                PhysicalShard empty = new PhysicalShard(done.added);
                empty.state = ShardState.CLOSED;
                empty.servesSince = switches;
                shards.put(empty.id, empty);
                open(empty);
                log("shard " + empty.id + " takes the place of " + done.shard);
                break;
            case REBUILD_START:
                PhysicalShard built = new PhysicalShard(done.added);
                built.state = ShardState.CLOSED;
                shards.put(built.id, built);
                open(built);
                log("shard " + built.id + " is built");
                break;
            default:
                shards.get(done.shard).isBuilding = false;
                shards.get(done.shard).servesSince = switches;
                for (long id : done.replaced)
                {
                    shards.remove(id);
                    exempt.remove(id);
                }
                log("switch of shard " + done.shard + " is durable");
        }
    }

    private List<PhysicalShard> movable()
    {
        List<PhysicalShard> candidates = new ArrayList<>();
        for (PhysicalShard shard : shards.values())
        {
            if (!shard.isBuilding && shard.state == ShardState.OPEN && !isReplacedByBuilding(shard.id))
                candidates.add(shard);
        }
        return candidates;
    }

    /**
     * @param middle the last key of the left part, or -1 for one at random
     */
    boolean split(long id, int middle)
    {
        if (!canChangeTargets())
            return false;
        List<PhysicalShard> candidates = new ArrayList<>();
        for (PhysicalShard shard : movable())
        {
            if (shard.to > shard.from)
                candidates.add(shard);
        }
        PhysicalShard shard = pick(candidates, id);
        if (shard == null)
            return false;
        int last = middle >= 0 ? middle : shard.from + random.nextInt(shard.to - shard.from);
        long first = ledger.nextShardId;
        Shard left = shardRecord(first, shard.from, last, Shard.State.SERVING, List.of(), 0);
        Shard right = shardRecord(first + 1, last + 1, shard.to, Shard.State.SERVING, List.of(), 0);
        moveShards(List.of(shard), List.of(left, right));
        log("shard " + shard.id + " splits into " + first + " and " + (first + 1));
        return true;
    }

    private boolean merge()
    {
        if (!canChangeTargets())
            return false;
        List<PhysicalShard> candidates = movable();
        for (PhysicalShard left : candidates)
        {
            for (PhysicalShard right : candidates)
            {
                if (left.to + 1 == right.from && random.nextBoolean())
                {
                    long id = ledger.nextShardId;
                    moveShards(List.of(left, right), List.of(shardRecord(id, left.from, right.to, Shard.State.SERVING,
                                                                         List.of(), 0)));
                    log("shards " + left.id + " and " + right.id + " merge into " + id);
                    return true;
                }
            }
        }
        return false;
    }

    private boolean relocate()
    {
        if (!canChangeTargets())
            return false;
        PhysicalShard shard = pick(movable(), -1);
        if (shard == null)
            return false;
        long id = ledger.nextShardId;
        moveShards(List.of(shard), List.of(shardRecord(id, shard.from, shard.to, Shard.State.SERVING, List.of(), 0)));
        log("shard " + shard.id + " moves to " + id);
        return true;
    }

    /**
     * A split, a merge or a relocation: the shards commit what they applied, the new ones take their documents, and a
     * {@code shards} record is made durable at once.
     */
    private void moveShards(List<PhysicalShard> from, List<Shard> to)
    {
        List<Long> removedIds = new ArrayList<>();
        int[] docs = new int[POINTS];
        int[] exempted = new int[POINTS];
        for (PhysicalShard shard : from)
        {
            shard.commit();
            removedIds.add(shard.id);
            int[] versions = exempt.remove(shard.id);
            for (int p = shard.from; p <= shard.to; p++)
            {
                docs[p] = shard.docs[p];
                if (versions != null)
                    exempted[p] = versions[p];
            }
        }
        write(new JournalRecord.Shards(removedIds, to, null, List.of(), null));
        forceSync();
        List<Long> next = new ArrayList<>();
        for (Shard record : to)
        {
            PhysicalShard shard = new PhysicalShard(record);
            for (int p = shard.from; p <= shard.to; p++)
                shard.docs[p] = docs[p];
            shard.committed = shard.docs.clone();
            shards.put(shard.id, shard);
            exempt.put(shard.id, exempted.clone());
            next.add(shard.id);
        }
        for (PhysicalShard shard : from)
        {
            shards.remove(shard.id);
            successors.put(shard.id, next);
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // truncate

    private boolean isMarkerStarted()
    {
        TruncateMarker marker = ledger.truncate();
        return marker != null && marker.step() == TruncateMarker.Step.STARTED;
    }

    /**
     * The notification of a truncate: the compactions of the table stop, the memtable is flushed, or is to be dropped
     * with the sstables, and the marker lists the live sstables. Streams, imports, drops and flushes go on.
     */
    boolean truncateStart()
    {
        // the notification of the base table cannot wait: a truncate starts whatever switch waits
        if (truncation != null || ledger.truncate() != null)
            return false;
        count("truncates");
        if (isSwitchWaiting())
            count("truncates started while a switch waits");
        if (!flushes.isEmpty())
            count("truncates with a flush running");
        if (!streams.isEmpty())
            count("truncates with a stream running");
        if (!drops.isEmpty())
            count("truncates with a drop running");
        if (!failedEpochs.isEmpty())
            count("truncates with a failed flush");
        for (TimeUUID transaction : new ArrayList<>(compactions.keySet()))
        {
            compactions.remove(transaction);
            write(new JournalRecord.Abort(transaction));
            endTransaction(transaction, false);
            log("compaction stopped by the truncate");
        }
        completeWrites();
        long dropped = 0;
        if (!isEmpty(memtables.get(epoch)))
        {
            if (random.nextInt(3) == 0)
            {
                dropped = switchMemtable();
            }
            else
            {
                forceFlush();
                flushEnd(flushes.size() - 1, 0);
            }
        }
        List<SSTableId> ids = new ArrayList<>(live.keySet());
        truncation = new Truncation(clock, ids);
        truncation.droppedEpoch = dropped;
        truncation.startedSequence = write(truncateRecord(TruncateMarker.Step.STARTED, clock, ids));
        for (SSTableId id : ids)
            live.get(id).named(truncation.startedSequence);
        counter++;
        log("truncate at " + clock + " starts, dropping " + ids);
        return true;
    }

    /**
     * A flush whatever the number running.
     */
    private void forceFlush()
    {
        List<FlushInProgress> running = new ArrayList<>(flushes);
        flushes.clear();
        flushBegin();
        FlushInProgress flush = flushes.remove(0);
        flushes.addAll(running);
        flushes.add(flush);
    }

    private static JournalRecord.Truncate truncateRecord(TruncateMarker.Step step, long truncatedAt,
                                                         List<SSTableId> ids)
    {
        return new JournalRecord.Truncate(step, truncatedAt,
                                          ids == null ? List.of() : List.of(new TruncatedSSTables(DIRECTORY, ids)),
                                          List.of(), List.of(), List.of(), List.of());
    }

    boolean truncateBase()
    {
        if (truncation == null || truncation.isBaseDone || !compactions.isEmpty())
            return false;
        if (ledger.truncate() == null)
        {
            // the marker was cleared at its timeout: the drop hook of the truncate writes it again, and waits for it
            truncation.startedSequence = write(truncateRecord(TruncateMarker.Step.STARTED, truncation.truncatedAt,
                                                              truncation.ids));
            sync();
            count("truncate markers written again by the base drop");
        }
        List<SSTableId> gone = new ArrayList<>();
        for (Table table : new ArrayList<>(live.values()))
        {
            if (truncation.ids.contains(table.id))
            {
                removeLive(table, truncation.startedSequence);
                gone.add(table.id);
            }
        }
        if (truncation.droppedEpoch != 0)
        {
            // as an sstable that no record names: a crash that loses the marker leaves its documents without a row
            truncation.dropped = newTable(memtables.remove(truncation.droppedEpoch));
            removed.add(new Removed(truncation.dropped, truncation.startedSequence));
            count("memtables dropped by a truncate");
        }
        truncation.isBaseDone = true;
        log("the base table drops " + gone);
        return true;
    }

    /**
     * The task of a truncate, which waits for the shards that are opening. It writes the marker again when it was
     * cleared, and changes nothing until the marker is durable; then, in one step, it cancels the windows, marks the
     * gaps and empties the shards.
     */
    boolean truncateTask()
    {
        if (truncation == null || !truncation.isBaseDone || truncation.isTaskDone)
            return false;
        for (PhysicalShard shard : shards.values())
        {
            if (shard.state == ShardState.OPENING)
                return false;
        }
        if (ledger.truncate() == null)
        {
            truncation.startedSequence = write(truncateRecord(TruncateMarker.Step.STARTED, truncation.truncatedAt,
                                                              truncation.ids));
            count("late truncate tasks");
            return true;
        }
        if (durable < truncation.startedSequence)
        {
            if (has(Defect.COMPACTION_ACROSS_TRUNCATE) && compactions.isEmpty())
            {
                // the table goes on: a write, and its flush, whose sstable is rewritten
                writeNow(0);
                forceFlush();
                flushEnd(flushes.size() - 1, 0);
                compactionBegin(true);
            }
            return false;
        }
        // the task replaces shards by id, which the undo of a switch would take from under it: one written before the
        // marker is durable with it, and none starts after
        if (waiting != null)
            throw new IllegalStateException("The " + waiting.kind + " at " + waiting.sequence
                                            + " waits while a truncate empties the shards");
        if (!has(Defect.ONE_TRUNCATE_INCREASE))
            counter++;
        for (PhysicalShard shard : new ArrayList<>(shards.values()))
            markEveryOpenEpoch(shard);
        if (!settingsWaiting.isEmpty())
            count("truncates applied while a settings switch waits");
        applyTruncate(truncation.truncatedAt);
        if (truncation.droppedEpoch != 0)
        {
            writeRetired(truncation.droppedEpoch);
            count("epochs of truncated memtables retired");
        }
        truncation.isTaskDone = true;
        return true;
    }

    /**
     * A truncate after its gap: the survivors become pending, every shard is emptied, and the closed ones are
     * replaced, except a shard being built while a drop is open, which is removed. The epochs it retires are left out.
     */
    private void applyTruncate(long truncatedAt)
    {
        if (truncation != null && durable < truncation.startedSequence)
            throw new IllegalStateException("The shards are emptied before the truncate marker at "
                                            + truncation.startedSequence + " is durable, at " + durable);
        List<Table> survivors = new ArrayList<>(live.values());
        for (FlushInProgress flush : flushes)
        {
            if (flush.table != null)
                survivors.add(flush.table);
        }
        for (List<Table> tables : streams.values())
            survivors.addAll(tables);
        for (Compaction compaction : compactions.values())
        {
            // only a defect lets one run: the tracker holds its output
            survivors.removeAll(compaction.inputs);
            survivors.add(compaction.output);
        }
        List<Long> removedIds = new ArrayList<>();
        List<Shard> replacementRecords = new ArrayList<>();
        Map<Long, Long> replacedBy = new HashMap<>();
        List<PhysicalShard> replacements = new ArrayList<>();
        long nextId = ledger.nextShardId;
        for (PhysicalShard shard : new ArrayList<>(shards.values()))
        {
            Arrays.fill(shard.docs, 0);
            shard.committed = new int[POINTS];
            exempt.remove(shard.id);
            if (shard.state != ShardState.CLOSED)
                continue;
            if (shard.isBuilding && !drops.isEmpty())
            {
                // no new target while a drop is open: the rebuild of its slice starts again once the drops have ended
                removedIds.add(shard.id);
                shards.remove(shard.id);
                count("closed shards being built removed by a truncate during a drop");
                continue;
            }
            Shard record = record(shard.id);
            Shard replacement = shardRecord(nextId++, shard.from, shard.to,
                                            shard.isBuilding ? Shard.State.BUILDING : Shard.State.SERVING,
                                            record.replaces(), 0);
            removedIds.add(shard.id);
            replacedBy.put(shard.id, replacement.id());
            replacementRecords.add(replacement);
            shards.remove(shard.id);
            PhysicalShard empty = new PhysicalShard(replacement);
            empty.state = ShardState.CLOSED;
            replacements.add(empty);
        }
        // the survivors are pending for every target, the shards replaced being built included
        List<PhysicalShard> targets = new ArrayList<>(shards.values());
        targets.addAll(replacements);
        List<PendingEntry> entries = new ArrayList<>();
        for (Table table : survivors)
        {
            BitSet range = ModelTokens.slice(table.first, table.last);
            entries.add(truncateEntry(GENERATION_TARGET, range, table));
            for (PhysicalShard shard : targets)
            {
                BitSet points = ModelTokens.and(range, shard.slice());
                if (shard.isBuilding && !points.isEmpty())
                    entries.add(truncateEntry(Target.shard(shard.id), points, table));
            }
        }
        List<Shard> added = new ArrayList<>();
        for (Shard replacement : replacementRecords)
            added.add(mapReplaces(replacement, replacedBy));
        for (Shard updated : replaceInLists(replacedBy))
        {
            if (!removedIds.contains(updated.id()))
                added.add(updated);
        }
        write(new JournalRecord.Truncate(TruncateMarker.Step.APPLIED, truncatedAt, List.of(), entries, removedIds,
                                         added, List.of()));
        for (PhysicalShard empty : replacements)
        {
            shards.put(empty.id, empty);
            open(empty);
        }
        log("truncate applied, survivors " + survivors + ", shards replaced " + removedIds);
    }

    private PendingEntry truncateEntry(Target target, BitSet points, Table table)
    {
        return new PendingEntry(target, ModelTokens.ranges(points), table.id, null,
                                CodedValue.of(PendingEntry.Cause.TRUNCATE),
                                CodedValue.of(PendingEntry.Report.INCOMPLETE), nextTime());
    }

    /**
     * @param isLate whether the task comes after the marker is cleared
     */
    boolean truncateTimeout(boolean isLate)
    {
        if (truncation == null || truncation.isBaseDone || !isMarkerStarted())
            return false;
        // a memtable without a flush is gone: only the base drop follows
        isLate |= truncation.droppedEpoch != 0;
        write(truncateRecord(TruncateMarker.Step.CLEARED, truncation.truncatedAt, null));
        if (!isLate)
            truncation = null;
        log("truncate marker cleared after its timeout" + (isLate ? ", the task will come late" : ""));
        return true;
    }

    boolean truncateClear()
    {
        TruncateMarker marker = ledger.truncate();
        if (marker == null || marker.step() != TruncateMarker.Step.APPLIED)
            return false;
        write(truncateRecord(TruncateMarker.Step.CLEARED, marker.truncatedAt(), null));
        truncation = null;
        log("truncate cleared");
        return true;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // the journal

    private long nextTime()
    {
        return JournalFiles.WALL_CLOCK + lastWritten + 1;
    }

    private TimeUUID transaction()
    {
        return TimeUUID.atUnixMicrosWithLsb(1_700_000_000_000_000L + nextTransaction++, 0x8123456789abcdefL);
    }

    private long historyIndex()
    {
        return historyStart + history.size();
    }

    private JournalEntry entry(long sequence, JournalRecord record)
    {
        return new JournalEntry(sequence, Math.min(durable, sequence - 1), JournalFiles.WALL_CLOCK + sequence,
                                record);
    }

    private long write(JournalRecord record)
    {
        long sequence = ++lastWritten;
        JournalEntry entry = entry(sequence, record);
        if (isAvailable)
            fileEntries.add(entry);
        applyEverywhere(entry);
        return sequence;
    }

    private void applyEverywhere(JournalEntry entry)
    {
        checkNoTargetDuringDrop(entry.record());
        state.apply(entry);
        history.add(entry);
        for (ModelLedger view : views())
            view.apply(entry.record(), entry.sequence(), entry.wallClock());
    }

    /**
     * The design creates a target only when no drop is open, also an empty shard that replaces one being built.
     */
    private void checkNoTargetDuringDrop(JournalRecord record)
    {
        List<Shard> added;
        if (record instanceof JournalRecord.Shards)
            added = ((JournalRecord.Shards) record).added();
        else if (record instanceof JournalRecord.Truncate)
            added = ((JournalRecord.Truncate) record).added();
        else
            return;
        for (Shard shard : added)
        {
            if (ModelLedger.isBuilding(shard) && !ledger.shards.containsKey(shard.id()) && !drops.isEmpty())
                throw new IllegalStateException("Target of shard " + shard.id() + " created while drops "
                                                + drops.keySet() + " are open");
        }
    }

    /**
     * Writes a transaction, in parts now and then, as the writer cuts it by size; the state receives it whole with
     * the sequence of its last part, as the reader gives it.
     *
     * @return the sequence of its last part
     */
    private long writeTransaction(JournalRecord.TransactionRecord whole)
    {
        List<JournalRecord.TransactionRecord> parts = random.nextInt(10) < partChance
                                                      ? RecordSerializer.split(whole, PART_BYTES)
                                                      : List.of(whole);
        if (parts.size() == 1)
            return write(whole);
        count("transactions written in parts");
        long first = lastWritten + 1;
        long last = first + parts.size() - 1;
        lastWritten = last;
        if (isAvailable)
        {
            for (int i = 0; i < parts.size(); i++)
                fileEntries.add(entry(first + i, parts.get(i)));
        }
        if (has(Defect.PARTS_APPLIED_TWICE))
        {
            JournalEntry part = entry(first, parts.get(0));
            state.apply(part);
            history.add(part);
        }
        applyEverywhere(entry(last, whole));
        return last;
    }

    /**
     * @param areOn whether the runs draw bursts, as by default
     */
    void setBursts(boolean areOn)
    {
        areBurstsOn = areOn;
    }

    /**
     * @param chance in tenths, the chance that a transaction with more than one element is written in parts
     */
    void setPartChance(int chance)
    {
        partChance = chance;
    }

    boolean sync()
    {
        if (!isAvailable)
            return false;
        forceSync();
        return true;
    }

    private void forceSync()
    {
        if (!isAvailable)
            throw new IllegalStateException("A switch is written only to an available journal");
        markDurable(lastWritten);
    }

    private void markDurable(long sequence)
    {
        durable = sequence;
        state.durable(sequence);
        history.add(new Durable(sequence));
        settingsWaiting.headMap(durable, true).clear();
        if (waiting != null && waiting.sequence <= durable)
            finishSwitch();
    }

    boolean rotate()
    {
        if (!isAvailable || isSwitchWaiting())
            return false;
        newFile();
        log("new file with a checkpoint at " + fileSequence);
        return true;
    }

    /**
     * @param isUnavailable whether the journal stays unavailable, else a new file starts at once
     */
    boolean journalFail(boolean isUnavailable)
    {
        if (!isAvailable)
            return false;
        if (state.writer() != null)
            state.writer().fail(isUnavailable);
        fileEntries.removeIf(entry -> entry.sequence() > durable);
        if (isSwitchWaiting())
            undo();
        if (isUnavailable)
        {
            isAvailable = false;
            log("the journal fails and is unavailable");
        }
        else
        {
            newFile();
            log("the journal fails, new file at " + fileSequence);
        }
        return true;
    }

    private boolean journalRecover()
    {
        if (isAvailable)
            return false;
        newFile();
        log("the journal is available again, new file at " + fileSequence);
        return true;
    }

    /**
     * The switches that wait cannot be made durable: the state undoes them, in an order drawn at random, so that some
     * are undone while older ones wait, and must become what the other records alone give, with what an undone
     * {@code settings} switch keeps; the view before a {@code shards} or {@code generation} record is the one the node
     * keeps.
     */
    private void undo()
    {
        Base base = bases.get(bases.size() - 1);
        Set<Long> skipped = waiting == null ? Set.of() : Set.of(waiting.sequence);
        Set<Long> kept = new HashSet<>(settingsWaiting.keySet());
        ModelState replayed = replay(base, skipped, kept);
        List<Long> undone = new ArrayList<>(settingsWaiting.keySet());
        if (waiting != null)
            undone.add(waiting.sequence);
        Collections.shuffle(undone, random);
        for (long sequence : undone)
            state.undo(sequence);
        if (!state.waitingSwitches().isEmpty())
            throw new Violation("Switches wait after they are all undone: " + state.waitingSwitches());
        String difference = new ModelView(replayed.checkpoint()).difference(new ModelView(state.checkpoint()));
        if (!difference.isEmpty())
            throw new Violation("The undo of the switches at " + undone + " differs from a replay without them "
                                + "(replay / state):\n" + difference);
        if (undone.size() > 1)
            count("switches undone together");
        if (!settingsWaiting.isEmpty())
            count("settings switches undone");
        settingsWaiting.clear();
        if (waiting != null)
        {
            ledger = waiting.before;
            count("switches undone: " + waiting.kind);
            log("the " + waiting.kind + " at " + waiting.sequence + " is undone");
            waiting = null;
        }
        // the wall clocks of the records undone no longer count
        long time = base.checkpoint.time();
        for (int i = (int) (base.index - historyStart); i < history.size(); i++)
        {
            Object event = history.get(i);
            if (event instanceof JournalEntry && !undone.contains(((JournalEntry) event).sequence()))
                time = Math.max(time, ((JournalEntry) event).wallClock());
        }
        ledger.setTime(time);
        log("the switches at " + undone + " are undone");
        // the file that follows has a sequence of its own, taken here
        state.checkpointSequence(++lastWritten);
        // no record describes the change: replays start from the state as it is now
        restartHistory();
        bases.add(new Base(state.checkpoint(), lastWritten, historyStart));
    }

    private void restartHistory()
    {
        bases.clear();
        historyStart += history.size();
        history.clear();
    }

    private void newFile()
    {
        if (isSwitchWaiting())
            throw new IllegalStateException("A checkpoint while a switch waits");
        startFile(state.checkpoint(), lastWritten);
    }

    private void startFile(Checkpoint checkpoint, long sequence)
    {
        fileCheckpoint = checkpoint;
        fileLedger = ledger.atFileStart();
        fileSequence = sequence;
        fileIndex = historyIndex();
        fileEntries.clear();
        isAvailable = true;
        bases.add(new Base(checkpoint, sequence, historyIndex()));
        markDurable(sequence);
        // a checkpoint does not say that an open transaction had an abort: the records after it do
        List<TimeUUID> aborted = state.abortedTransactions();
        if (!aborted.equals(ledger.abortedOpen()))
            throw new Violation("The open transactions that had an abort are " + aborted + ", the records say "
                                + ledger.abortedOpen());
        if (!aborted.isEmpty())
            count("files started while an aborted transaction is open");
        if (state.writer() == null)
        {
            for (TimeUUID transaction : aborted)
                write(new JournalRecord.Abort(transaction));
        }
        else
        {
            for (JournalEntry entry : state.writer().newFile())
            {
                lastWritten = entry.sequence();
                fileEntries.add(entry);
                history.add(entry);
                for (ModelLedger view : views())
                    view.apply(entry.record(), entry.sequence(), entry.wallClock());
            }
        }
        if (bases.size() > BASES)
        {
            bases.remove(0);
            long oldest = bases.get(0).index;
            history.subList(0, (int) (oldest - historyStart)).clear();
            historyStart = oldest;
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // settings, generations, retired epochs, cleanups

    /**
     * A {@code settings} switch: a disable or an enable, a pause or a resume, an override. Several may wait; they
     * change nothing that the node tracks.
     */
    boolean settings()
    {
        if (!isAvailable)
            return false;
        Map<String, String> overrides = random.nextBoolean() ? Map.of()
                                                             : Map.of("refresh_period", 1 + random.nextInt(3) + "s");
        return settings(new Settings(random.nextInt(3) == 0, random.nextInt(3) == 0, random.nextBoolean(), overrides,
                                     FormatVersion.V1_0));
    }

    boolean settings(Settings settings)
    {
        if (!isAvailable)
            return false;
        ModelLedger before = ledger.copy();
        long sequence = write(new JournalRecord.SettingsChange(settings));
        settingsWaiting.put(sequence, before);
        count("settings switches");
        if (settingsWaiting.size() > 1)
            count("settings switches beside another");
        log("settings " + settings + " at " + sequence + ", which waits");
        return true;
    }

    /**
     * A generation beside the one that serves, without shards: its creation, its switch to serving by a {@code shards}
     * record, its removal. Its entries are those that records give every target.
     */
    private boolean generation()
    {
        if (ledger.otherGenerations.isEmpty())
            return generation(GenerationAction.CREATE);
        return generation(random.nextBoolean() ? GenerationAction.SERVE : GenerationAction.REMOVE);
    }

    enum GenerationAction
    {
        CREATE, SERVE, REMOVE
    }

    boolean generation(GenerationAction action)
    {
        // the node starts no operation of its own that changes the targets while a switch waits: its rule, not the
        // state's
        if (isSwitchWaiting() || !isAvailable || truncation != null || ledger.truncate() != null)
            return false;
        Map.Entry<Long, Generation> other = ledger.otherGenerations.firstEntry();
        JournalRecord record;
        switch (action)
        {
            case CREATE:
                // the design creates a target only when no drop is open
                if (other != null || !drops.isEmpty())
                    return false;
                Generation created = new Generation(nextGeneration++, Generation.State.BUILDING,
                                                    new IndexDefinition("doc_idx", JournalSamples.NONCE, Map.of()),
                                                    List.of(), Map.of(), FormatVersion.V1_0);
                record = new JournalRecord.GenerationChange(created.id(), created);
                break;
            case SERVE:
                if (other == null || other.getValue().state() != Generation.State.BUILDING)
                    return false;
                record = new JournalRecord.Shards(List.of(), List.of(), other.getKey(), List.of(), null);
                break;
            default:
                if (other == null)
                    return false;
                record = new JournalRecord.GenerationChange(other.getKey(), null);
        }
        beginSwitch(SwitchKind.GENERATION, record, -1, null, Set.of());
        count("generations: " + action);
        log(action + " of a generation beside the one that serves, which waits");
        return true;
    }

    private void writeRetired(long retired)
    {
        epochs.get(retired).confirmedSequence = write(new JournalRecord.Retired(
            CodedValue.of(JournalRecord.RetiredKind.EPOCH), retired));
        openEpochs.remove(retired);
    }

    /**
     * The epoch of a clean memtable is retired without a flush: no row, no write and no mark in it.
     */
    boolean retire()
    {
        if (!isEmpty(memtables.get(epoch)))
            return false;
        for (Write write : writes)
        {
            if (write.epoch == epoch)
                return false;
        }
        for (ModelLedger view : views())
        {
            if (!view.gaps(epoch).isEmpty())
                return false;
        }
        long retired = epoch;
        writeRetired(retired);
        memtables.remove(retired);
        epoch = ++lastEpoch;
        memtables.put(epoch, new int[POINTS]);
        openEpochs.add(epoch);
        epochs.put(epoch, new EpochInfo());
        count("epochs retired");
        log("epoch " + retired + " retired");
        return true;
    }

    /**
     * A cleanup: the keys that hold no row, no write and no document anywhere are no longer owned, and their entries
     * go.
     */
    boolean cleanup()
    {
        BitSet owned = ModelTokens.slice(0, POINTS - 1);
        List<Table> tables = new ArrayList<>(live.values());
        tables.addAll(diskOnly.values());
        for (FlushInProgress flush : flushes)
        {
            if (flush.table != null)
                tables.add(flush.table);
        }
        for (List<Table> streamed : streams.values())
            tables.addAll(streamed);
        for (Compaction compaction : compactions.values())
            tables.add(compaction.output);
        for (DropInProgress drop : drops.values())
            tables.addAll(drop.tables);
        for (Removed gone : removed)
            tables.add(gone.table);
        for (int p = 0; p < POINTS; p++)
        {
            boolean isUsed = false;
            for (int[] rows : memtables.values())
                isUsed |= rows[p] != 0;
            for (Table table : tables)
                isUsed |= table.rows[p] != 0;
            for (Write write : writes)
                isUsed |= write.point == p;
            for (PhysicalShard shard : shards.values())
                isUsed |= shard.docs[p] != 0 || shard.committed[p] != 0;
            if (!isUsed)
                owned.clear(p);
        }
        if (owned.cardinality() == POINTS)
            return false;
        write(new JournalRecord.Pending(List.of(), ModelTokens.ranges(owned)));
        count("cleanups");
        log("cleanup keeps " + owned);
        return true;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // crash and restart

    private JournalFiles.Read readAfterCrash(boolean isEverythingKept) throws IOException
    {
        int durableCount = 0;
        while (durableCount < fileEntries.size() && fileEntries.get(durableCount).sequence() <= durable)
            durableCount++;
        int kept = isEverythingKept ? fileEntries.size()
                                    : durableCount + random.nextInt(fileEntries.size() - durableCount + 1);
        byte[] content;
        if (!isEverythingKept && kept < fileEntries.size() && random.nextBoolean())
        {
            JournalFiles.Written longer = JournalFiles.write(JournalSamples.header(1, 0, fileSequence), fileCheckpoint,
                                                             fileSequence - 1, fileEntries.subList(0, kept + 1));
            int start = longer.recordStart(kept);
            content = Arrays.copyOf(longer.content, start + 1 + random.nextInt(longer.content.length - start - 1));
        }
        else
        {
            content = JournalFiles.write(JournalSamples.header(1, 0, fileSequence), fileCheckpoint, fileSequence - 1,
                                         fileEntries.subList(0, kept)).content;
        }
        return JournalFiles.read(content);
    }

    /**
     * @param isEverythingKept whether every record written reaches the disk, else only a part of those not durable
     * @param vanishing an sstable that an offline tool removes, or {@code null} for one at random now and then when
     * not every record is kept
     */
    boolean crash(boolean isEverythingKept, @Nullable SSTableId vanishing) throws IOException
    {
        JournalFiles.Read read = state.writer() == null ? readAfterCrash(isEverythingKept)
                                                        : state.writer().crash(random, isEverythingKept);
        if (read.status() != JournalFileReader.Status.COMPLETE && read.status() != JournalFileReader.Status.TORN_TAIL)
            throw new IllegalStateException("The journal written is read as " + read);
        long checkpointSequence = read.result.header().checkpointSequence();
        ModelState replayed = factory.create(read.checkpoint(), checkpointSequence);
        long lastRead = checkpointSequence;
        for (JournalEntry entry : read.records())
        {
            replayed.apply(entry);
            lastRead = entry.sequence();
        }
        replayed.durable(lastRead);
        count("crashes");
        if (waiting != null)
            count("crashes while a " + waiting.kind + " waits, its record " + (waiting.sequence <= lastRead ? "read"
                                                                                                             : "lost"));
        log("crash: of " + fileEntries.size() + " records after the checkpoint at " + fileSequence
            + " the last read is " + lastRead);
        if (lastRead < durable)
            throw new Violation("The records up to " + durable + " were durable, the last read is " + lastRead);

        // the base table: the sstables of open transactions are not live, an offline tool may remove one
        Map<SSTableId, Table> disk = new LinkedHashMap<>(live);
        disk.putAll(diskOnly);
        // only an sstable whose record is durable is removed offline
        Table vanished = null;
        if (vanishing != null)
            vanished = isDurable(disk.get(vanishing), lastRead) ? disk.get(vanishing) : null;
        else if (!isEverythingKept)
            vanished = pickVanished(disk, checkpointSequence, lastRead);
        // its documents are then placeholders after the startup
        boolean isVanishedOfOpenEpoch = false;
        if (vanished != null)
        {
            disk.remove(vanished.id);
            for (EpochInfo info : epochs.values())
                isVanishedOfOpenEpoch |= info.table == vanished && !isEndedAtRestart(info, lastRead, disk);
            if (vanished.isAdded && (vanished.builtSequence == 0 || vanished.builtSequence > lastRead))
                count("sstables of an add removed offline, unread by a durable built");
            count("sstables removed offline");
            log("sstable " + vanished.id + " vanishes");
        }
        replayed.resolve(disk.keySet());
        Checkpoint resolved = replayed.checkpoint();
        // the node's own view of the startup: the file's checkpoint, the records read, the open transactions resolved
        ModelLedger restarted = fileLedger.copy();
        for (JournalEntry entry : read.records())
            restarted.apply(entry.record(), entry.sequence(), entry.wallClock());
        restarted.resolve(disk.keySet(), lastRead);
        Set<SSTableId> known = new HashSet<>();
        for (KnownSSTable sstable : resolved.known())
            known.add(sstable.id());
        checkKnownAfterCrash(known, disk, lastRead, vanished);

        TreeSet<Long> stillOpen = new TreeSet<>();
        for (long open : openEpochs)
        {
            if (!epochs.containsKey(open))
                stillOpen.add(open);
        }
        for (Map.Entry<Long, EpochInfo> info : epochs.entrySet())
        {
            if (!isEndedAtRestart(info.getValue(), lastRead, disk))
                stillOpen.add(info.getKey());
        }

        // documents without a row: the records that name an sstable, or its drop or truncate, were not durable, as the
        // marker that the base drop writes again when its truncate was cleared at its timeout
        boolean isTruncateLost = truncation != null && truncation.isBaseDone && !truncation.isTaskDone
                                 && restarted.truncate() == null;
        if (isTruncateLost)
        {
            if (truncation.startedSequence <= lastRead)
                throw new IllegalStateException("The truncate marker at " + truncation.startedSequence
                                                + " was read, and the startup does not have it");
            count("truncates lost at a crash, their marker not durable");
        }
        List<int[]> exemptions = new ArrayList<>();
        for (Removed gone : removed)
        {
            if ((gone.sequence > lastRead && !known.contains(gone.table.id))
                || (isTruncateLost && (truncation.ids.contains(gone.table.id) || truncation.dropped == gone.table)))
            {
                for (int p = 0; p < POINTS; p++)
                {
                    if (gone.table.rows[p] > 0)
                        exemptions.add(new int[]{ p, gone.table.rows[p] });
                }
            }
        }
        removed.clear();
        // the sequences of the records lost are used again
        for (Table table : disk.values())
            table.forget(lastRead);

        int[] replay = new int[POINTS];
        for (int[] rows : memtables.values())
        {
            for (int p = 0; p < POINTS; p++)
                replay[p] = Math.max(replay[p], rows[p]);
        }
        state = replayed;
        ledger = restarted;
        lastWritten = lastRead;
        markedEpochs.clear();
        live.clear();
        live.putAll(disk);
        diskOnly.clear();
        writes.clear();
        memtables.clear();
        failedEpochs.clear();
        flushes.clear();
        streams.clear();
        compactions.clear();
        drops.clear();
        windows.clear();
        waiting = null;
        settingsWaiting.clear();
        truncation = null;
        counter++;
        openEpochs.clear();
        openEpochs.addAll(stillOpen);
        epochs.clear();
        epoch = ++lastEpoch;
        memtables.put(epoch, new int[POINTS]);
        openEpochs.add(epoch);
        epochs.put(epoch, new EpochInfo());
        isAvailable = true;
        state.checkpointSequence(++lastWritten);
        restartHistory();
        newFile();
        restartShards();
        // the document of the key that the sstable held, of its version or of an older one that it replaced
        for (int[] exemption : exemptions)
        {
            for (PhysicalShard shard : shards.values())
            {
                int doc = shard.covers(exemption[0]) ? shard.docs[exemption[0]] : 0;
                if (doc != 0 && doc <= exemption[1])
                    exempt.computeIfAbsent(shard.id, k -> new int[POINTS])[exemption[0]] = doc;
            }
        }
        reconcileSSTables();
        TruncateMarker marker = ledger.truncate();
        if (marker != null && marker.step() == TruncateMarker.Step.STARTED)
        {
            boolean isAnyLive = false;
            for (TruncatedSSTables directory : marker.sstables())
            {
                for (SSTableId id : directory.ids())
                    isAnyLive |= live.containsKey(id);
            }
            if (isAnyLive)
            {
                write(truncateRecord(TruncateMarker.Step.CLEARED, marker.truncatedAt(), null));
            }
            else
            {
                applyTruncate(marker.truncatedAt());
                count("truncates finished at a startup");
            }
        }
        // the commit log replay
        for (int p = 0; p < POINTS; p++)
        {
            if (replay[p] == 0)
                continue;
            memtables.get(epoch)[p] = replay[p];
            for (PhysicalShard shard : new ArrayList<>(shards.values()))
            {
                if (!shard.covers(p))
                    continue;
                if (shard.state == ShardState.OPEN)
                    shard.docs[p] = Math.max(shard.docs[p], replay[p]);
                else
                    markDropped(shard, epoch, shard.slice());
            }
        }
        if (isVanishedOfOpenEpoch)
            refreshPlaceholders(vanished);
        return true;
    }

    /**
     * The documents that the replay has not written again, of a table lost with its epoch open, are made from the base
     * rows. A crash before they are committed leaves placeholders, which the next startup has refreshed: the same.
     */
    private void refreshPlaceholders(Table lost)
    {
        for (PhysicalShard shard : shards.values())
        {
            for (int p = shard.from; p <= shard.to; p++)
            {
                // of its version, or of an older one of its epoch
                if (shard.docs[p] > lost.rows[p] || shard.docs[p] <= base(p))
                    continue;
                shard.docs[p] = base(p);
                shard.committed[p] = base(p);
                count("placeholders refreshed");
            }
        }
    }

    /**
     * Picks now and then a durable sstable that an offline tool removes, preferring one that only a {@code built}
     * read proves was live.
     */
    @Nullable
    private static boolean isDurable(@Nullable Table table, long lastRead)
    {
        return table != null && table.createdSequence != 0 && table.createdSequence <= lastRead;
    }

    private Table pickVanished(Map<SSTableId, Table> disk, long checkpointSequence, long lastRead)
    {
        if (disk.isEmpty() || random.nextInt(5) != 0)
            return null;
        List<Table> durables = new ArrayList<>();
        List<Table> read = new ArrayList<>();
        for (Table table : disk.values())
        {
            if (!isDurable(table, lastRead))
                continue;
            durables.add(table);
            if (table.builtSequence > checkpointSequence && table.builtSequence <= lastRead
                && table.endIndex > fileIndex && table.namedSequence == 0)
                read.add(table);
        }
        if (!read.isEmpty() && random.nextBoolean())
            return read.get(random.nextInt(read.size()));
        return durables.isEmpty() ? null : durables.get(random.nextInt(durables.size()));
    }

    /**
     * After the startup resolves the open transactions: every live sstable that the journal read names is known, a
     * flush committed on disk whose record the replay holds open is known, and an sstable removed offline is known
     * when the journal read proves it was live and no record read removes it.
     */
    private void checkKnownAfterCrash(Set<SSTableId> known, Map<SSTableId, Table> disk, long lastRead,
                                      @Nullable Table vanished)
    {
        for (Table table : live.values())
        {
            if (disk.containsKey(table.id) && table.createdSequence != 0 && table.createdSequence <= lastRead
                && !known.contains(table.id))
                throw new Violation("Live sstable " + table.id + ", named by the record " + table.createdSequence
                                    + " that the replay read, is not known after it");
        }
        for (Map.Entry<Long, EpochInfo> info : epochs.entrySet())
        {
            Table table = info.getValue().table;
            if (table == null || !diskOnly.containsKey(table.id) || !disk.containsKey(table.id))
                continue;
            if (isEndedAtRestart(info.getValue(), lastRead, disk) && !known.contains(table.id))
                throw new Violation("Sstable " + table.id + " of the flush of epoch " + info.getKey()
                                    + ", committed on disk, is not known after the startup");
        }
        if (vanished != null && vanished.endIndex >= 0 && vanished.createdSequence != 0
            && vanished.createdSequence <= lastRead && !(vanished.namedSequence != 0
                                                         && vanished.namedSequence <= lastRead)
            && (vanished.endIndex <= fileIndex || (vanished.builtSequence != 0 && vanished.builtSequence <= lastRead))
            && !known.contains(vanished.id))
            throw new Violation("Sstable " + vanished.id + ", removed offline, which the journal read proves was live, "
                                + "is not known after the startup");
    }

    /**
     * @return whether a startup ends the epoch: its {@code confirmed} record was read, or its {@code flush} record was
     * read, is still open, and has no sstable or a live one
     */
    private boolean isEndedAtRestart(EpochInfo info, long lastRead, Map<SSTableId, Table> disk)
    {
        if (info.confirmedSequence != 0 && info.confirmedSequence <= lastRead)
            return true;
        if (info.flushSequence == 0 || info.flushSequence > lastRead)
            return false;
        if (info.abortIndex >= 0 && info.abortIndex <= fileIndex)
            return false;
        return info.table == null || disk.containsKey(info.table.id);
    }

    /**
     * A startup opens the shards the journal names at their last commit; a failed one with attempts left reopens, a
     * corrupt or missing one is replaced by an empty one.
     */
    private void restartShards()
    {
        Map<Long, PhysicalShard> before = new HashMap<>(shards);
        shards.clear();
        successors.clear();
        for (Shard record : new ArrayList<>(ledger.shards.values()))
        {
            PhysicalShard old = before.get(record.id());
            PhysicalShard shard = new PhysicalShard(record);
            shard.isGapMarked = true;
            if (old != null)
            {
                shard.docs = old.committed.clone();
                shard.committed = old.committed.clone();
                shard.builtWindows = old.builtWindows;
            }
            shards.put(shard.id, shard);
            boolean isFailed = record.state().known() == Shard.State.FAILED;
            if (isFailed && record.attempts() >= MAX_ATTEMPTS)
            {
                shard.state = ShardState.CLOSED;
            }
            else if (old == null || record.isCorrupt())
            {
                replace(shard, record.attempts(), true);
            }
            else if (isFailed)
            {
                write(new JournalRecord.ShardReopened(record.id()));
            }
        }
        exempt.keySet().retainAll(shards.keySet());
    }

    /**
     * A startup compares the live sstables with the known ones.
     */
    private void reconcileSSTables()
    {
        List<KnownSSTable> knownSSTables = new ArrayList<>(ledger.known.values());
        knownSSTables.sort(Comparator.comparing(sstable -> sstable.id().toString()));
        Set<SSTableId> known = new HashSet<>(ledger.known.keySet());
        List<AddedSSTable> unknown = new ArrayList<>();
        for (Table table : live.values())
        {
            if (!known.contains(table.id))
                unknown.add(new AddedSSTable(table.known, List.of(ModelTokens.range(table.first, table.last)),
                                             CodedValue.of(PendingEntry.Report.INCOMPLETE)));
        }
        if (!unknown.isEmpty())
        {
            TimeUUID transaction = transaction();
            JournalRecord.Add add = new JournalRecord.Add(transaction, CodedValue.of(PendingEntry.Cause.IMPORT),
                                                          unknown, List.of());
            long sequence = writeTransaction(add);
            for (AddedSSTable added : unknown)
            {
                Table table = live.get(added.sstable().id());
                table.isAdded = true;
                table.createdSequence = sequence;
                table.endIndex = historyIndex();
            }
            endTransaction(transaction, true);
        }
        List<SSTableId> gone = new ArrayList<>();
        List<PendingEntry> entries = new ArrayList<>();
        Map<Target, BitSet> targets = entryTargets();
        for (KnownSSTable sstable : knownSSTables)
        {
            if (live.containsKey(sstable.id()))
                continue;
            gone.add(sstable.id());
            BitSet range = ModelTokens.slice(ModelTokens.point(sstable.first()), ModelTokens.point(sstable.last()));
            for (Map.Entry<Target, BitSet> target : targets.entrySet())
            {
                BitSet points = ModelTokens.and(range, target.getValue());
                if (!points.isEmpty())
                    entries.add(new PendingEntry(target.getKey(), ModelTokens.ranges(points), null,
                                                 CodedValue.of(PendingEntry.Mode.CHECKED),
                                                 CodedValue.of(PendingEntry.Cause.RECONCILE),
                                                 CodedValue.of(PendingEntry.Report.INCOMPLETE), nextTime()));
            }
        }
        if (!gone.isEmpty())
        {
            TimeUUID transaction = transaction();
            writeTransaction(new JournalRecord.Drop(transaction, gone, entries));
            endTransaction(transaction, true);
        }
        while (sourceGone())
            count("sources gone at a startup");
    }

    // ---------------------------------------------------------------------------------------------------------------
    // the end of everything

    /**
     * Ends every operation, opens every shard, flushes and builds everything that is pending, then checks that the
     * state holds nothing pending, no gap but those of failed flushes, and the live sstables as the known ones.
     */
    void quiesce()
    {
        count("quiesces");
        log("quiesce");
        if (!isAvailable)
            newFile();
        forceSync();
        Map.Entry<Long, Generation> other = ledger.otherGenerations.firstEntry();
        if (other != null)
        {
            beginSwitch(SwitchKind.GENERATION, new JournalRecord.GenerationChange(other.getKey(), null), -1, null,
                        Set.of());
            forceSync();
        }
        completeWrites();
        windows.clear();
        while (streamEnd(true))
            check();
        while (compactionEnd(true))
            check();
        while (dropEnd(true))
            check();
        openEveryShard();
        if (truncation != null)
        {
            if (!truncation.isBaseDone)
                truncateBase();
            check();
            truncateTask();
            forceSync();
            truncateTask();
            check();
            openEveryShard();
        }
        truncateClear();
        truncation = null;
        while (flushEnd(0, 0))
            check();
        forceFlush();
        flushEnd(flushes.size() - 1, 0);
        check();
        for (int round = 0; round < 30 && !ledger.isEmpty(); round++)
        {
            while (sourceGone())
                check();
            for (Target target : ledger.targets())
            {
                for (Object key : ledger.ids(target))
                {
                    BitSet points = ledger.points(target, key);
                    if (points.isEmpty() || (key instanceof SSTableId && !live.containsKey(key)))
                        continue;
                    openWindow(target, key instanceof SSTableId ? (SSTableId) key : null, points);
                    windowView(windows.size() - 1);
                    windowApply(windows.size() - 1);
                    windowCommit(windows.size() - 1);
                    check();
                }
            }
        }
        Checkpoint memory = state.checkpoint();
        if (!memory.pending().isEmpty())
            throw new Violation("Pending after everything is built: " + memory.pending());
        for (long open : openEpochs)
        {
            if (!failedEpochs.contains(open) && !state.gaps(open).isEmpty())
                throw new Violation("Gaps of epoch " + open + " after everything is flushed: " + state.gaps(open));
        }
        Set<SSTableId> known = new HashSet<>();
        for (KnownSSTable sstable : memory.known())
            known.add(sstable.id());
        if (!known.equals(live.keySet()))
            throw new Violation("Known sstables " + known + " are not the live ones " + live.keySet());
    }

    private void openEveryShard()
    {
        for (PhysicalShard shard : new ArrayList<>(shards.values()))
        {
            if (shard.state != ShardState.CLOSED)
                continue;
            if (!reopen(shard.id))
            {
                replaceByEmpty(shard.id);
                forceSync();
            }
            check();
        }
        while (openingEnd(-1))
            check();
    }

    // ---------------------------------------------------------------------------------------------------------------
    // the rules

    private void check()
    {
        Checkpoint memory = state.checkpoint();
        checkWellFormed(memory);
        checkLedger(memory);
        checkReplay(memory);
        checkCoverage();
        for (Window a : windows)
        {
            for (Window b : windows)
            {
                if (a != b && a.source == null && b.source == null && a.target.equals(b.target)
                    && a.points.intersects(b.points))
                    throw new IllegalStateException("Range windows " + a.points + " and " + b.points + " overlap");
            }
        }
    }

    private void checkWellFormed(Checkpoint memory)
    {
        Set<SSTableId> known = new HashSet<>();
        for (KnownSSTable sstable : memory.known())
        {
            if (!known.add(sstable.id()))
                throw new Violation("Sstable " + sstable.id() + " is known twice");
        }
        Set<TimeUUID> open = new HashSet<>();
        for (OpenTransaction transaction : memory.openTransactions())
        {
            JournalRecord.TransactionRecord record = (JournalRecord.TransactionRecord) transaction.record();
            if (!open.add(record.transaction()) || !record.isWhole())
                throw new Violation("Transaction " + record.transaction() + " is open twice, or in part");
        }
        Set<Long> ids = new HashSet<>();
        for (Shard shard : memory.shards())
            ids.add(shard.id());
        int[] covering = new int[POINTS];
        for (Shard shard : memory.shards())
        {
            if (!ids.containsAll(shard.replaces()))
                throw new Violation("Shard " + shard.id() + " replaces " + shard.replaces() + ", not all in the state");
            if (ModelLedger.isBuilding(shard))
                continue;
            BitSet points = ModelTokens.points(shard.slice());
            for (int p = points.nextSetBit(0); p >= 0; p = points.nextSetBit(p + 1))
                covering[p]++;
        }
        for (int p = 0; p < POINTS; p++)
        {
            if (covering[p] != 1)
                throw new Violation("Key " + p + " is in " + covering[p] + " shards of the generation: "
                                    + memory.shards());
        }
    }

    /**
     * The state holds what the node expects: its shards, what each target lacks, the gaps and the open epochs.
     */
    private void checkLedger(Checkpoint memory)
    {
        List<Shard> expectedShards = new ArrayList<>(ledger.shards.values());
        if (!expectedShards.equals(memory.shards()))
            throw new Violation("The shards of the state " + memory.shards() + " are not those written "
                                + expectedShards);
        String difference = ModelLedger.difference(ledger.pending, ModelLedger.normalize(memory));
        if (!difference.isEmpty())
            throw new Violation("What the targets lack differs from what the records say:\n" + difference);
        Map<SSTableId, KnownSSTable> known = new LinkedHashMap<>();
        for (KnownSSTable sstable : memory.known())
            known.put(sstable.id(), sstable);
        if (!known.equals(ledger.known))
            throw new Violation("The known sstables of the state " + known.keySet() + " are not those of the records "
                                + ledger.known.keySet());
        Set<TimeUUID> open = new HashSet<>();
        for (OpenTransaction transaction : memory.openTransactions())
            open.add(((JournalRecord.TransactionRecord) transaction.record()).transaction());
        if (!open.equals(ledger.openTransactions()))
            throw new Violation("The open transactions of the state " + open + " are not those of the node "
                                + ledger.openTransactions());
        if (!Objects.equals(memory.truncate(), ledger.truncate()))
            throw new Violation("The truncate marker of the state " + memory.truncate() + " is not the one written "
                                + ledger.truncate());
        if (state.lastSequence() != lastWritten)
            throw new Violation("The last sequence of the state is " + state.lastSequence() + ", the node's "
                                + lastWritten);
        Set<Long> epochsMarked = new TreeSet<>(markedEpochs);
        for (ModelLedger view : views())
            epochsMarked.addAll(view.marks.keySet());
        for (long marked : epochsMarked)
        {
            Map<Target, BitSet> expected = new LinkedHashMap<>();
            for (ModelLedger view : views())
            {
                for (Map.Entry<Target, BitSet> gap : view.gaps(marked).entrySet())
                    union(expected, gap.getKey(), gap.getValue());
            }
            Map<Target, BitSet> actual = new LinkedHashMap<>();
            for (Gap gap : state.gaps(marked))
                union(actual, gap.target(), ModelTokens.points(gap.ranges()));
            if (!expected.equals(actual))
                throw new Violation("The gaps of epoch " + marked + " are " + actual + ", the marks " + expected);
            if (expected.isEmpty() && !openEpochs.contains(marked))
                markedEpochs.remove(marked);
        }
        long last = Math.max(lastEpoch, memory.endedEpochs().isEmpty()
                                        ? 0 : memory.endedEpochs().get(memory.endedEpochs().size() - 1));
        Set<Long> ended = new HashSet<>(memory.endedEpochs());
        for (long e = 1; e <= last; e++)
        {
            boolean isOpen = e > memory.lowWaterMark() && !ended.contains(e);
            if (isOpen != openEpochs.contains(e))
                throw new Violation("Epoch " + e + " is " + (isOpen ? "open" : "ended") + " in the state, the node "
                                    + "expects the open epochs " + openEpochs + " (low-water mark "
                                    + memory.lowWaterMark() + ", ended " + memory.endedEpochs() + ")");
        }
    }

    private void checkReplay(Checkpoint memory)
    {
        // the newest checkpoint at every step, and an older one in turn
        List<Base> replayed = new ArrayList<>();
        replayed.add(bases.get(bases.size() - 1));
        if (bases.size() > 1)
            replayed.add(bases.get(step % (bases.size() - 1)));
        ModelView expected = new ModelView(memory);
        for (Base base : replayed)
        {
            String difference = new ModelView(replay(base, -1).checkpoint()).difference(expected);
            if (!difference.isEmpty())
                throw new Violation("A replay from the checkpoint at " + base.sequence + " differs from the state in "
                                    + "memory (replay / memory):\n" + difference);
        }
    }

    /**
     * @param skipped the sequence of a record left out, or -1
     * @return the state that the checkpoint and the history after it give
     */
    private ModelState replay(Base base, long skipped)
    {
        return replay(base, skipped < 0 ? Set.of() : Set.of(skipped), Set.of());
    }

    /**
     * @param skipped the records left out
     * @param kept the {@code settings} switches of which only what an undo keeps is applied: a disable, a {@code pause}
     * and its {@code resume}, over the settings before them
     */
    private ModelState replay(Base base, Set<Long> skipped, Set<Long> kept)
    {
        ModelState replay = factory.create(base.checkpoint, base.sequence);
        Settings settings = base.checkpoint.settings();
        for (int i = (int) (base.index - historyStart); i < history.size(); i++)
        {
            Object event = history.get(i);
            if (event instanceof Ended)
            {
                Ended ended = (Ended) event;
                replay.endTransaction(ended.transaction, ended.isCommitted, ended.live);
                continue;
            }
            if (event instanceof Durable)
            {
                replay.durable(((Durable) event).sequence);
                continue;
            }
            JournalEntry entry = (JournalEntry) event;
            if (skipped.contains(entry.sequence()))
                continue;
            if (entry.record() instanceof JournalRecord.SettingsChange)
            {
                Settings written = ((JournalRecord.SettingsChange) entry.record()).settings();
                if (kept.contains(entry.sequence()))
                {
                    // what the undo keeps, at the time of the record before it
                    settings = new Settings(written.isDisabled() || settings.isDisabled(),
                                            written.areReadsDisabled() || settings.areReadsDisabled(),
                                            written.areBuildsPaused(), settings.overrides(), settings.formatWritten());
                    entry = new JournalEntry(entry.sequence(), entry.durableSequence(), 0,
                                             new JournalRecord.SettingsChange(settings));
                }
                else
                {
                    settings = written;
                }
            }
            replay.apply(entry);
        }
        return replay;
    }

    /**
     * Every row of the base table is in the document of the shard that serves the target at its key, or under what the
     * target lacks, in each view; from the base drop of a truncate to its task, documents of rows dropped are allowed.
     */
    private void checkCoverage()
    {
        boolean isTruncating = truncation != null && truncation.isBaseDone && !truncation.isTaskDone;
        int[] base = new int[POINTS];
        for (int p = 0; p < POINTS; p++)
            base[p] = base(p);
        BitSet inFlight = new BitSet(POINTS);
        for (Write write : writes)
        {
            if (write.isInMemtable)
                inFlight.set(write.point);
        }
        for (ModelLedger view : views())
        {
            for (Target target : view.targets())
            {
                BitSet covered = view.points(target);
                for (Map<Target, BitSet> marks : view.marks.values())
                {
                    BitSet marked = marks.get(target);
                    if (marked != null)
                        covered.or(marked);
                }
                for (int p = 0; p < POINTS; p++)
                {
                    PhysicalShard shard = servingShard(view, target, p);
                    if (shard == null || shard.state != ShardState.OPEN || !shard.covers(p))
                        continue;
                    int doc = shard.docs[p];
                    if (doc == base[p] || inFlight.get(p) || covered.get(p))
                        continue;
                    int[] exempted = exempt.get(shard.id);
                    if (doc > base[p] && (isTruncating || (exempted != null && exempted[p] == doc)))
                        continue;
                    throw new Violation("Key " + p + " of " + target + (view == ledger ? "" : " before the switch")
                                        + ": the base table has " + base[p] + ", the shard " + shard.id + " has "
                                        + doc + ", and no pending entry or gap covers it");
                }
            }
        }
    }

    /**
     * @return the shard of the node that holds the documents of the target at the key in the view, or {@code null}
     */
    @Nullable
    private PhysicalShard servingShard(ModelLedger view, Target target, int point)
    {
        if (target.kind() == Target.Kind.SHARD)
            return shards.get(target.id());
        for (Shard shard : view.shards.values())
        {
            if (!target.equals(view.targetOf(shard.id())) || !ModelTokens.points(shard.slice()).get(point))
                continue;
            return shards.get(shard.id());
        }
        return null;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // helpers

    private int base(int point)
    {
        int version = 0;
        for (int[] rows : memtables.values())
            version = Math.max(version, rows[point]);
        for (Table table : live.values())
            version = Math.max(version, table.rows[point]);
        return version;
    }

    /**
     * @return the targets that a record listing entries for every target names, with their slices: the generation and
     * the shards being built, in both views while a {@code shards} record waits
     */
    private Map<Target, BitSet> entryTargets()
    {
        Map<Target, BitSet> targets = new LinkedHashMap<>();
        for (ModelLedger view : views())
        {
            for (Target target : view.targets())
                targets.putIfAbsent(target, view.slice(target));
        }
        return targets;
    }

    @Nullable
    private Table table(SSTableId id)
    {
        Table table = live.get(id);
        return table != null ? table : diskOnly.get(id);
    }

    private static void union(Map<Target, BitSet> gaps, Target target, BitSet points)
    {
        gaps.computeIfAbsent(target, t -> new BitSet(POINTS)).or(points);
    }

    private static boolean isEmpty(int[] rows)
    {
        for (int row : rows)
        {
            if (row != 0)
                return false;
        }
        return true;
    }

    private Table newTable(int[] rows)
    {
        lastTable = new Table(new SequenceBasedSSTableId(nextTable++), rows);
        return lastTable;
    }

    private static Shard shardRecord(long id, int from, int to, Shard.State state, List<Long> replaces, int attempts)
    {
        return new Shard(id, GENERATION, ModelTokens.range(from, to), DIRECTORY, 1, "9.12.0", CodedValue.of(state),
                         replaces, null, false, attempts);
    }

    // ---------------------------------------------------------------------------------------------------------------
    // what the fixed cases look at

    long shardAt(int point)
    {
        PhysicalShard shard = shardOf(GENERATION_TARGET, point);
        return shard == null ? -1 : shard.id;
    }

    void checkRules()
    {
        check();
    }

    List<CheckpointEntry> pending()
    {
        return state.checkpoint().pending();
    }

    @Nullable
    SSTableId lastTable()
    {
        return lastTable == null ? null : lastTable.id;
    }

    private static final class Table
    {
        final SSTableId id;
        final int[] rows;
        final int first;
        final int last;
        final KnownSSTable known;
        /** The sequence of the record that names it as new, 0 for none. */
        long createdSequence;
        /** The position in the history where its transaction committed, -1 while it has not. */
        long endIndex = -1;
        /** The sequence of the first {@code built} that read it, 0 for none. */
        long builtSequence;
        /** The sequence of the first {@code replace}, {@code drop} or truncate marker that names it, 0 for none. */
        long namedSequence;
        /** Whether a drop removed it from the live set. */
        boolean isDropped;
        /** Whether an {@code add} names it: a stream, or a startup that found it live and unknown. */
        boolean isAdded;

        Table(SSTableId id, int[] rows)
        {
            this.id = id;
            this.rows = rows;
            int f = -1;
            int l = -1;
            int count = 0;
            for (int p = 0; p < POINTS; p++)
            {
                if (rows[p] == 0)
                    continue;
                if (f < 0)
                    f = p;
                l = p;
                count++;
            }
            first = f;
            last = l;
            known = new KnownSSTable(id, count, CodedValue.of(KnownSSTable.CheckKind.STATISTICS), "",
                                     ModelTokens.token(f), ModelTokens.token(l));
        }

        void forget(long lastRead)
        {
            if (createdSequence > lastRead)
                createdSequence = 0;
            if (builtSequence > lastRead)
                builtSequence = 0;
            if (namedSequence > lastRead)
                namedSequence = 0;
        }

        void named(long sequence)
        {
            if (namedSequence == 0)
                namedSequence = sequence;
        }

        @Override
        public String toString()
        {
            return id.toString();
        }
    }

    private static final class EpochInfo
    {
        long flushSequence;
        long confirmedSequence;
        /** The position in the history where its failed flush ended, -1 for none. */
        long abortIndex = -1;
        @Nullable
        Table table;
    }

    private static final class PhysicalShard
    {
        final long id;
        final int from;
        final int to;
        boolean isBuilding;
        int[] docs = new int[POINTS];
        int[] committed = new int[POINTS];
        ShardState state = ShardState.OPEN;
        /** For a shard being built: the gap after its barrier is marked, so its windows can start. */
        boolean isGapMarked;
        int builtWindows;
        /** The number of the switch that made it serve, 0 for none. */
        int servesSince;

        PhysicalShard(Shard record)
        {
            id = record.id();
            BitSet points = ModelTokens.points(record.slice());
            from = points.nextSetBit(0);
            to = points.length() - 1;
            isBuilding = ModelLedger.isBuilding(record);
            isGapMarked = !isBuilding;
        }

        boolean covers(int point)
        {
            return from <= point && point <= to;
        }

        BitSet slice()
        {
            return ModelTokens.slice(from, to);
        }

        void commit()
        {
            committed = docs.clone();
        }
    }

    private static final class Write
    {
        final int point;
        final List<Long> shards;
        int version;
        long epoch;
        boolean isInMemtable;

        Write(int point, List<Long> shards)
        {
            this.point = point;
            this.shards = shards;
        }
    }

    private static final class FlushInProgress
    {
        final TimeUUID transaction;
        final long epoch;
        @Nullable
        final Table table;

        FlushInProgress(TimeUUID transaction, long epoch, @Nullable Table table)
        {
            this.transaction = transaction;
            this.epoch = epoch;
            this.table = table;
        }
    }

    private static final class Compaction
    {
        final List<Table> inputs;
        final Table output;

        Compaction(List<Table> inputs, Table output)
        {
            this.inputs = inputs;
            this.output = output;
        }
    }

    private static final class DropInProgress
    {
        final List<Table> tables;
        final long sequence;
        final List<PendingEntry> entries;
        /** Its {@code abort} is written, and it has not ended yet. */
        boolean isAborted;

        DropInProgress(List<Table> tables, long sequence, List<PendingEntry> entries)
        {
            this.tables = tables;
            this.sequence = sequence;
            this.entries = entries;
        }
    }

    private static final class Removed
    {
        final Table table;
        /** The record that says it left. */
        final long sequence;

        Removed(Table table, long sequence)
        {
            this.table = table;
            this.sequence = sequence;
        }
    }

    private static final class Window
    {
        final Target target;
        final long start;
        final int counter;
        /** The switches made durable before it started, and before it took its view. */
        final int switches;
        int viewSwitches;
        @Nullable
        final SSTableId source;
        final BitSet points;
        final Map<SSTableId, int[]> view = new LinkedHashMap<>();
        final Map<SSTableId, Table> sources = new HashMap<>();
        final BitSet failed = new BitSet(POINTS);
        boolean isChecked;
        boolean isViewTaken;
        boolean isApplied;

        Window(Target target, long start, int counter, int switches, @Nullable SSTableId source, BitSet points)
        {
            this.target = target;
            this.start = start;
            this.counter = counter;
            this.switches = switches;
            this.source = source;
            this.points = points;
        }
    }

    private static final class SwitchWait
    {
        final SwitchKind kind;
        final long sequence;
        /** What the node expects of the state without the record. */
        final ModelLedger before;
        /** The shard replaced, or the shard built. */
        final long shard;
        /** The shard that the record adds, for a replacement or the start of a rebuild. */
        @Nullable
        final Shard added;
        /** The shards that a rebuilt shard replaces. */
        final Set<Long> replaced;

        SwitchWait(SwitchKind kind, long sequence, ModelLedger before, long shard, @Nullable Shard added,
                   Set<Long> replaced)
        {
            this.kind = kind;
            this.sequence = sequence;
            this.before = before;
            this.shard = shard;
            this.added = added;
            this.replaced = replaced;
        }
    }

    private static final class Truncation
    {
        final long truncatedAt;
        final List<SSTableId> ids;
        long startedSequence;
        /** The epoch of the memtable that the truncate drops without a flush, 0 for none. */
        long droppedEpoch;
        /** The rows of that memtable, once the base table has dropped them. */
        @Nullable
        Table dropped;
        boolean isBaseDone;
        boolean isTaskDone;

        Truncation(long truncatedAt, List<SSTableId> ids)
        {
            this.truncatedAt = truncatedAt;
            this.ids = ids;
        }
    }

    private static final class Base
    {
        final Checkpoint checkpoint;
        final long sequence;
        /** The index in the history of what follows the checkpoint. */
        final long index;

        Base(Checkpoint checkpoint, long sequence, long index)
        {
            this.checkpoint = checkpoint;
            this.sequence = sequence;
            this.index = index;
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

    private static final class Durable
    {
        final long sequence;

        Durable(long sequence)
        {
            this.sequence = sequence;
        }
    }

    /**
     * The state under test, whatever implements it: anything it throws, an assertion included, breaks a rule; it is not
     * an error of the model. Only a {@link VirtualMachineError} goes through.
     */
    private static final class CheckedState implements ModelState
    {
        private final ModelState state;

        private CheckedState(ModelState state)
        {
            this.state = state;
        }

        static ModelState.Factory of(ModelState.Factory factory)
        {
            return (checkpoint, sequence) -> call("create", () -> new CheckedState(factory.create(checkpoint,
                                                                                                    sequence)));
        }

        private interface Call<T>
        {
            T run();
        }

        private static <T> T call(String name, Call<T> call)
        {
            try
            {
                return call.run();
            }
            catch (VirtualMachineError e)
            {
                throw e;
            }
            catch (Throwable e)
            {
                throw new Violation("The state threw at " + name + ": " + e, e);
            }
        }

        private static void run(String name, Runnable call)
        {
            call(name, () -> {
                call.run();
                return null;
            });
        }

        @Override
        public void apply(JournalEntry entry)
        {
            run("apply of " + entry.sequence(), () -> state.apply(entry));
        }

        @Override
        public void endTransaction(TimeUUID transaction, boolean isCommitted, Set<SSTableId> live)
        {
            run("endTransaction", () -> state.endTransaction(transaction, isCommitted, live));
        }

        @Override
        public void resolve(Set<SSTableId> live)
        {
            run("resolve", () -> state.resolve(live));
        }

        @Override
        public void markGap(long epoch, long shard, List<Range<Token>> ranges)
        {
            run("markGap", () -> state.markGap(epoch, shard, ranges));
        }

        @Override
        public void durable(long sequence)
        {
            run("durable", () -> state.durable(sequence));
        }

        @Override
        public Writer writer()
        {
            return state.writer();
        }

        @Override
        public List<Long> waitingSwitches()
        {
            return call("waitingSwitches", state::waitingSwitches);
        }

        @Override
        public List<TimeUUID> abortedTransactions()
        {
            return call("abortedTransactions", state::abortedTransactions);
        }

        @Override
        public void undo(long switchSequence)
        {
            run("undo", () -> state.undo(switchSequence));
        }

        @Override
        public void checkpointSequence(long sequence)
        {
            run("checkpointSequence", () -> state.checkpointSequence(sequence));
        }

        @Override
        public List<Gap> gaps(long epoch)
        {
            return call("gaps", () -> state.gaps(epoch));
        }

        @Override
        public Checkpoint checkpoint()
        {
            return call("checkpoint", state::checkpoint);
        }

        @Override
        public long lastSequence()
        {
            return call("lastSequence", state::lastSequence);
        }
    }
}
