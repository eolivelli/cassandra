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
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.DiskImage;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.utils.TimeUUID;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Crashes the writer of the journal before each operation that it does on its files: the writes, the syncs, the
 * renames and the deletions of the records, of the checkpoints and of the rotations, of both copies. What a startup
 * reads must have every record that was durable, and give what {@link ReferenceState} has after the same records. The
 * runs are repeated with one operation that fails, with a sync that fails and loses what was written, with files that
 * fail in both copies, which undoes the switches that wait, with switches undone while their files are good, and with a
 * directory that fails for good, from points all along the run. Records also come while the files are written.
 */
public class JournalCrashTest
{
    private static final long FILE_SIZE = 600;
    private static final Target GENERATION = Target.generation(1);
    /** How many operations lie between the points at which the failures are tried. */
    private static final int FAILURE_STEP = 13;
    /** Records come while the files are written, every so many operations. */
    private static final int ARRIVAL_STEP = 8;
    private static final int MAX_ARRIVALS = 12;

    private enum Failure
    {
        /** One operation fails. */
        OPERATION,
        /** The next sync fails, and the file forgets what was written. */
        SYNC,
        /** The writes of the files that both copies have then fail, not those of the next ones. */
        FILES,
        /** Every operation fails in the first directory, from there on. */
        DIRECTORY,
        /** The switches that wait are undone while the files that hold them are good, and records follow. */
        UNDO
    }

    private static JournalDirectories.InMemory memory;

    @BeforeClass
    public static void setUpClass()
    {
        memory = new JournalDirectories.InMemory();
    }

    @AfterClass
    public static void restore()
    {
        if (memory != null)
            memory.close();
    }

    @Test
    public void testCrashAtEveryOperation() throws Exception
    {
        for (int directories = 1; directories <= 2; directories++)
        {
            Run run = new Run(directories, null, -1);
            run.run();
            assertTrue("Operations " + run.operations, run.operations > 100);
            // checkpoints of both copies, after the first ones
            assertTrue("Files " + run.newestFile, run.newestFile > 6);
        }
    }

    @Test
    public void testCrashAtEveryOperationAroundAFailedOne() throws Exception
    {
        crashAroundEach(Failure.OPERATION);
    }

    @Test
    public void testCrashAtEveryOperationAroundAFailedSync() throws Exception
    {
        crashAroundEach(Failure.SYNC);
    }

    @Test
    public void testCrashAtEveryOperationAroundFilesThatFail() throws Exception
    {
        crashAroundEach(Failure.FILES);
    }

    @Test
    public void testCrashAtEveryOperationOnceADirectoryFails() throws Exception
    {
        crashAroundEach(Failure.DIRECTORY);
    }

    @Test
    public void testCrashAtEveryOperationAroundAnUndo() throws Exception
    {
        crashAroundEach(Failure.UNDO);
    }

    private static void crashAroundEach(Failure failure) throws Exception
    {
        for (int directories = failure == Failure.DIRECTORY ? 2 : 1; directories <= 2; directories++)
        {
            int undone = 0;
            boolean isReached = true;
            for (int at = directories - 1; isReached; at += FAILURE_STEP)
            {
                Run run = new Run(directories, failure, at);
                run.run();
                isReached = run.isFailureReached;
                undone += run.undoneSwitches.size();
            }
            if (failure == Failure.FILES || failure == Failure.UNDO)
                assertTrue("No switch is undone", undone > 0);
        }
    }

    /** A record or the end of a transaction, in the order of the state. */
    private static final class Event
    {
        /** That of the record; for the end of a transaction that of the last record before. */
        final long sequence;
        final boolean isRecord;
        final Change change;

        Event(long sequence, boolean isRecord, Change change)
        {
            this.isRecord = isRecord;
            this.sequence = sequence;
            this.change = change;
        }

        interface Change
        {
            void applyTo(ReferenceState state);
        }
    }

    /**
     * One run of the same operations on a journal, with a crash before each operation on the files.
     */
    private static final class Run
    {
        private final JournalDirectories directories;
        private final Journal journal;
        private final Failure failure;
        private final int failureAt;
        private final Checkpoint first;
        private final List<Event> events = new ArrayList<>();
        private final List<Long> waiting = new ArrayList<>();
        private final Set<SSTableId> live = new TreeSet<>((a, b) -> Integer.compare(number(a), number(b)));
        private int nextTransaction = 1;
        private int operations;
        /** The disk whose batch runs. */
        private int running;
        private boolean isArriving;
        private int arrivals;
        private long newestFile;
        private boolean isFailureReached;
        private Fault armed;
        /** The first check that failed: the writer would take it for a failure of its own. */
        private Throwable problem;
        /** The undone switches: a checkpoint at or above their sequences was taken without them. */
        private final List<Long> undoneSwitches = new ArrayList<>();

        Run(int directories, Failure failure, int failureAt)
        {
            this.directories = new JournalDirectories(memory, directories, false);
            this.failure = failure;
            this.failureAt = failureAt;
            Generation generation = new Generation(1, Generation.State.SERVING,
                                                   new IndexDefinition("doc_idx", JournalSamples.NONCE, Map.of()),
                                                   List.of(), Map.of(), FormatVersion.V1_0);
            first = new Checkpoint(JournalFiles.WALL_CLOCK, 2, 3, List.of(generation), List.of(shard(1), shard(2)), 0,
                                   List.of(), List.of(), List.of(), null, ReferenceState.SETTINGS, List.of(),
                                   List.of());
            journal = this.directories.journal(new JournalState(first, 1), 1, FILE_SIZE);
        }

        private static int number(SSTableId id)
        {
            return Integer.parseInt(id.toString());
        }

        private static Shard shard(long id)
        {
            return new Shard(id, 1, ModelTokens.range(id == 2 ? 8 : 0, id == 2 ? 15 : 7), "/d", 1, "9.12.0",
                             CodedValue.of(Shard.State.SERVING), List.of(), null, false, 0);
        }

        private static KnownSSTable sstable(int number)
        {
            return new KnownSSTable(new SequenceBasedSSTableId(number), 100,
                                    CodedValue.of(KnownSSTable.CheckKind.STATISTICS), "", ModelTokens.token(1),
                                    ModelTokens.token(12));
        }

        private TimeUUID transaction()
        {
            return TimeUUID.atUnixMicrosWithLsb(1_700_000_000_000_000L + nextTransaction++, 0x8123456789abcdefL);
        }

        void run() throws Exception
        {
            try (Fault each = memory.faults.beforeEachOperation(file -> true, this::beforeOperation))
            {
                journal.start();
                runDisks();
                for (int i = 0; i < 3; i++)
                    records(10 * i);
            }
            finally
            {
                if (armed != null)
                    armed.close();
            }
            runDisks();
            if (problem != null)
                throw new AssertionError(problem.getMessage(), problem);
            assertTrue("Arrivals " + arrivals, isFailureReached || failure != null || arrivals == MAX_ARRIVALS);
            check(directories.crash(CrashKind.PROCESS), true, "at the end");
            for (JournalCopy copy : journal.copies())
                newestFile = Math.max(newestFile, copy.fileNumber());
            journal.close();
            runDisks();
            directories.close();
        }

        /**
         * Every kind of record that the writer treats in its own way, several between two batches of the disks.
         */
        private void records(int number)
        {
            TimeUUID flush = transaction();
            append(new JournalRecord.Flush(flush, 1 + number, List.of(sstable(number + 1)),
                                           List.of(new Gap(GENERATION, List.of(ModelTokens.range(2, 5))))));
            runDisks();
            end(flush, true, List.of(sstable(number + 1).id()), List.of());
            append(new JournalRecord.Confirmed(1 + number));

            // a drop that fails, open while the files rotate
            TimeUUID drop = transaction();
            append(new JournalRecord.Drop(drop, List.of(sstable(number + 1).id()), List.of(entry(3, 4))));
            append(new JournalRecord.Abort(drop));
            writeSwitch(new JournalRecord.Shards(List.of(1L + 2 * number), List.of(shard(3 + 2 * number)), null,
                                                 List.of(entry(0, 7)), null));
            append(new JournalRecord.Pending(List.of(new ReplacingEntry(entry(9, 11), List.of())), null));
            runDisks();

            // a transaction in parts, and a switch right after it
            TimeUUID add = transaction();
            List<AddedSSTable> added = new ArrayList<>();
            for (int i = 2; i < 6; i++)
                added.add(new AddedSSTable(sstable(number + i), List.of(ModelTokens.range(1, 12)),
                                           CodedValue.of(PendingEntry.Report.INCOMPLETE)));
            inParts(new JournalRecord.Add(add, CodedValue.of(PendingEntry.Cause.REPAIR), added, List.of()));
            writeSwitch(new JournalRecord.SettingsChange(new Settings(false, false, number % 20 == 0,
                                                                      Map.of("k", "v" + number), FormatVersion.V1_0)));
            runDisks();
            List<SSTableId> ids = new ArrayList<>();
            for (AddedSSTable sstable : added)
                ids.add(sstable.sstable().id());
            end(add, true, ids, List.of());
            append(new JournalRecord.Built(CodedValue.of(JournalRecord.BuiltKind.SOURCE_SCAN), GENERATION,
                                           List.of(ModelTokens.range(1, 6)), ids,
                                           journal.read(JournalState::lastSequence)));
            // one whose sstables are gone when it ends: a crash before must check them
            end(drop, false, List.of(), List.of(sstable(number + 1).id()));
            runDisks();
        }

        private static PendingEntry entry(int from, int to)
        {
            return new PendingEntry(GENERATION, List.of(ModelTokens.range(from, to)), null,
                                    CodedValue.of(PendingEntry.Mode.CHECKED),
                                    CodedValue.of(PendingEntry.Cause.RECONCILE),
                                    CodedValue.of(PendingEntry.Report.INCOMPLETE), JournalFiles.WALL_CLOCK);
        }

        private void append(JournalRecord record)
        {
            long sequence = journal.append(record);
            event(sequence, record);
        }

        private void inParts(JournalRecord.TransactionRecord record)
        {
            List<JournalRecord.TransactionRecord> parts = RecordSerializer.split(record, 200);
            assertTrue(parts.size() > 1);
            synchronized (journal)
            {
                event(journal.handOut(record, parts, Journal.RecordClass.NOTE, false).sequence(), record);
            }
        }

        private void event(long sequence, JournalRecord record)
        {
            events.add(new Event(sequence, true,
                                 state -> state.apply(new JournalEntry(sequence, 0, JournalFiles.WALL_CLOCK,
                                                                       record))));
        }

        /** Runs the batches of the disks until they have no work. */
        private void runDisks()
        {
            boolean isAny = true;
            while (isAny)
            {
                isAny = false;
                for (int i = 0; i < directories.locations.size(); i++)
                {
                    running = i;
                    isAny |= directories.disk(i).runBatch();
                }
            }
        }

        /**
         * Records that come while a disk writes, during a checkpoint too: a note, a lazy record and a switch, that the
         * other disk writes meanwhile.
         */
        private void arrive()
        {
            isArriving = true;
            arrivals++;
            append(new JournalRecord.Pending(List.of(new ReplacingEntry(entry(arrivals % 8, 8), List.of())), null));
            append(new JournalRecord.Confirmed(1_000 + arrivals));
            writeSwitch(new JournalRecord.SettingsChange(new Settings(false, false, arrivals % 2 == 0,
                                                                      Map.of("a", "v" + arrivals),
                                                                      FormatVersion.V1_0)));
            if (directories.locations.size() > 1)
                directories.disk(1 - running).runBatch();
            isArriving = false;
        }

        /** Hands a switch without the wait of its caller, which would need the threads of the disks. */
        private void writeSwitch(JournalRecord record)
        {
            synchronized (journal)
            {
                if (!journal.isAvailable() || !journal.canWriteSwitch())
                    return;
                long sequence = journal.handOut(record, null, Journal.RecordClass.SWITCH, false).sequence();
                event(sequence, record);
                waiting.add(sequence);
            }
        }

        private void end(TimeUUID transaction, boolean isCommitted, List<SSTableId> added, List<SSTableId> removed)
        {
            live.addAll(added);
            live.removeAll(removed);
            Set<SSTableId> now = Set.copyOf(live);
            synchronized (journal)
            {
                journal.endTransaction(transaction, isCommitted, now);
                events.add(new Event(journal.read(JournalState::lastSequence), false,
                                     state -> state.endTransaction(transaction, isCommitted, now)));
            }
        }

        private void beforeOperation() throws IOException
        {
            int operation = operations++;
            noteUndone();
            if (failure == Failure.SYNC && armed != null && armed.hits() > 0)
            {
                armed.close();
                armed = null;
            }
            if (problem == null && (failure == null || operation > failureAt))
            {
                String name = "before operation " + operation;
                try
                {
                    check(directories.crash(CrashKind.PROCESS), false, name);
                    check(directories.crash(CrashKind.MACHINE), false, name);
                    check(memory.fileSystem.tornCrash(directories.root, operation + 1), false, name + ", torn");
                }
                catch (IOException | RuntimeException | AssertionError e)
                {
                    problem = e;
                }
            }
            if (!isArriving && arrivals < MAX_ARRIVALS && operation % ARRIVAL_STEP == ARRIVAL_STEP - 1)
                arrive();
            if (failure == null || operation < failureAt)
                return;
            isFailureReached = true;
            switch (failure)
            {
                case OPERATION:
                    if (operation == failureAt)
                        throw new IOException("Input/output error");
                    break;
                case SYNC:
                    if (operation == failureAt)
                        armed = memory.faults.failSyncs(file -> file.startsWith(directories.root.toString()))
                                             .mayBeMissed();
                    break;
                case FILES:
                    if (operation == failureAt)
                    {
                        Set<String> files = new HashSet<>();
                        for (JournalCopy copy : journal.copies())
                            files.add(copy.file().toString());
                        armed = memory.faults.failWrites(files::contains).mayBeMissed();
                    }
                    break;
                case UNDO:
                    if (operation == failureAt)
                    {
                        journal.requireNewFiles();
                        journal.check();
                        noteUndone();
                        append(new JournalRecord.Pending(List.of(new ReplacingEntry(entry(1, 2), List.of())), null));
                    }
                    break;
                default:
                    if (operation == failureAt)
                    {
                        String directory = directories.locations.get(0).dataDirectory.toString();
                        armed = memory.faults.failWrites(file -> file.startsWith(directory)).mayBeMissed();
                    }
            }
        }

        /**
         * The switches that the writer has undone since the last call.
         */
        private void noteUndone()
        {
            waiting.removeIf(sequence -> {
                if (journal.isUndone(sequence))
                    undoneSwitches.add(sequence);
                return !journal.read(JournalState::waitingSwitches).contains(sequence);
            });
        }

        private void check(DiskImage image, boolean isEverythingDurable, String when) throws IOException
        {
            if (journal.durableSequence() <= 1)
                return;
            JournalFiles.Read read = JournalDirectories.newest(image.files());
            long last = JournalDirectories.lastSequence(read);
            String message = when + " of " + failure + " at " + failureAt + ": durable " + journal.durableSequence()
                             + ", read " + last;
            assertTrue(message, last >= journal.durableSequence());
            if (isEverythingDurable)
                assertEquals(message, (long) journal.read(JournalState::lastSequence), last);

            JournalState state = JournalDirectories.replay(read);
            StoredJournal stored = JournalDirectories.stored(image.files());
            assertEquals(message + ", " + stored.message(), StoredJournal.Status.FOUND, stored.status());
            assertEquals(message, last, stored.state().lastSequence());
            assertEquals(message, state.checkpoint(), stored.state().checkpoint());
            state.resolve(live);
            // an end at the sequence of the checkpoint may have come before it or after it
            ModelView actual = new ModelView(state.checkpoint());
            String difference = expected(read, last, true).difference(actual);
            if (!difference.isEmpty() && !expected(read, last, false).difference(actual).isEmpty())
                throw new AssertionError(message + "\n" + difference);
        }

        /**
         * What the reference has after the records of the file: a checkpoint has the ends of the transactions before
         * it, which no record says, and none of the switches undone before it.
         */
        private ModelView expected(JournalFiles.Read read, long last, boolean hasLastEnds)
        {
            long checkpoint = read.result.header().checkpointSequence();
            ReferenceState expected = new ReferenceState(first, 1, EnumSet.noneOf(JournalModel.Defect.class));
            for (Event event : events)
            {
                if (event.isRecord ? event.sequence <= last
                                   : event.sequence < checkpoint || hasLastEnds && event.sequence == checkpoint)
                    event.change.applyTo(expected);
            }
            for (int i = undoneSwitches.size() - 1; i >= 0; i--)
            {
                if (undoneSwitches.get(i) <= checkpoint)
                    expected.undo(undoneSwitches.get(i));
            }
            expected.durable(last);
            // the aborts that the writer repeats after a checkpoint change nothing but the last sequence
            if (last > expected.lastSequence())
                expected.checkpointSequence(last);
            expected.resolve(live);
            return new ModelView(expected.checkpoint());
        }
    }
}
