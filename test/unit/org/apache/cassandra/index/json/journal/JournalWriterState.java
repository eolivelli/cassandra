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
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.DiskImage;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FileFaults;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.utils.TimeUUID;

/**
 * A {@link Journal} as the {@link ModelState} of {@link JournalModel}: the records go through the writer to files in
 * memory, in two copies, and a crash of the model reads what they hold. Until the model starts its first file it is
 * a {@link JournalState} alone, as the model's replays are.
 * <p>
 * The disks work only when the model makes records durable or starts a file, so that both agree on what is durable; at
 * a crash they work up to an operation drawn at random.
 */
final class JournalWriterState implements ModelState, ModelState.Writer
{
    /** A rotation comes only when the model asks for it. */
    private static final long NO_ROTATION = 1 << 18;
    private static final int COPIES = 2;

    private final JournalDirectories.InMemory memory;
    private final boolean isSingleDirectory;
    private JournalState state;
    private JournalDirectories directories;
    private Journal journal;
    /** The sequence that the model gives the checkpoint of the next file, or -1 for that of the last record. */
    private long ownSequence = -1;
    /** The sequence of the last record before the writer started files by itself, after a failure, or -1. */
    private long lastBeforeFailure = -1;

    private JournalWriterState(JournalDirectories.InMemory memory, boolean isSingleDirectory, Checkpoint checkpoint,
                               long sequence)
    {
        this.memory = memory;
        this.isSingleDirectory = isSingleDirectory;
        this.state = new JournalState(checkpoint, sequence);
    }

    static ModelState.Factory factory(JournalDirectories.InMemory memory, boolean isSingleDirectory)
    {
        return (checkpoint, sequence) -> new JournalWriterState(memory, isSingleDirectory, checkpoint, sequence);
    }

    private <T> T locked(Supplier<T> call)
    {
        if (journal == null)
            return call.get();
        synchronized (journal)
        {
            return call.get();
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // the state

    @Override
    public void apply(JournalEntry entry)
    {
        if (journal == null)
        {
            state.apply(entry);
            return;
        }
        directories.clock.setMillis(entry.wallClock());
        JournalRecord record = entry.record();
        int count = Math.toIntExact(entry.sequence() - state.lastSequence());
        List<JournalRecord.TransactionRecord> parts = null;
        if (count > 1)
        {
            parts = RecordSerializer.split((JournalRecord.TransactionRecord) record, JournalModel.PART_BYTES);
            assertThat(parts.size() == count, "A transaction in " + count + " parts");
        }
        synchronized (journal)
        {
            JournalEntry applied = journal.handOut(record, parts, Journal.RecordClass.of(record), false);
            assertThat(applied.sequence() == entry.sequence(), "The record takes " + applied.sequence());
        }
        // an abort that the writer adds does not make the state newer, nor the state once a switch is undone
        directories.clock.setMillis(JournalFiles.WALL_CLOCK);
    }

    @Override
    public void endTransaction(TimeUUID transaction, boolean isCommitted, Set<SSTableId> live)
    {
        locked(() -> state.endTransaction(transaction, isCommitted, live));
    }

    @Override
    public void resolve(Set<SSTableId> live)
    {
        locked(() -> {
            state.resolve(live);
            return null;
        });
    }

    @Override
    public void markGap(long epoch, long shard, List<Range<Token>> ranges)
    {
        locked(() -> {
            state.markGap(epoch, shard, ranges);
            return null;
        });
    }

    @Override
    public void durable(long sequence)
    {
        if (journal == null)
        {
            state.durable(sequence);
            return;
        }
        // while no copy is left the model starts a new file, which comes with newFile()
        if (!journal.isAvailable())
            return;
        journal.requestSync();
        directories.runDisks();
        assertThat(journal.durableSequence() >= sequence, "Durable up to " + journal.durableSequence() + ", not "
                                                          + sequence);
    }

    @Override
    public List<Long> waitingSwitches()
    {
        return locked(state::waitingSwitches);
    }

    @Override
    public List<TimeUUID> abortedTransactions()
    {
        return locked(state::abortedTransactions);
    }

    @Override
    public void undo(long switchSequence)
    {
        if (journal == null)
            state.undo(switchSequence);
        else
            assertThat(!waitingSwitches().contains(switchSequence), switchSequence + " is not undone by the writer");
    }

    @Override
    public void checkpointSequence(long sequence)
    {
        if (journal != null && !journal.isAvailable())
            assertThat(state.lastSequence() == sequence, "The undo takes " + state.lastSequence());
        else
            ownSequence = sequence;
    }

    @Override
    public List<Gap> gaps(long epoch)
    {
        return locked(() -> state.gaps(epoch));
    }

    @Override
    public Checkpoint checkpoint()
    {
        return locked(state::checkpoint);
    }

    @Override
    public long lastSequence()
    {
        return locked(state::lastSequence);
    }

    // ---------------------------------------------------------------------------------------------------------------
    // the files

    @Override
    public Writer writer()
    {
        return this;
    }

    @Override
    public void fail(boolean isUnavailable)
    {
        lastBeforeFailure = lastSequence();
        if (isUnavailable)
        {
            for (JournalCopy copy : journal.copies())
                journal.copyFailed(copy, new IOException("The directory of " + copy + " fails"));
            assertThat(!journal.isAvailable(), "The journal is available without a disk");
            lastBeforeFailure = -1;
            return;
        }
        // the files that the copies write now fail, not the next ones
        Set<String> written = new HashSet<>();
        for (JournalCopy copy : journal.copies())
            written.add(copy.file().toString());
        try (Fault writes = memory.faults.failWrites(written::contains).mayBeMissed())
        {
            directories.runDisks();
            if (writes.hits() == 0)
                lastBeforeFailure = -1;
        }
        directories.runDisks();
    }

    @Override
    public List<JournalEntry> newFile()
    {
        long before = lastBeforeFailure >= 0 ? lastBeforeFailure : lastSequence();
        List<TimeUUID> aborted = abortedTransactions();
        if (journal == null)
        {
            // the first file of the model has the sequence of the state it starts from
            if (ownSequence < 0)
                state = new JournalState(state.checkpoint(), --before);
            directories = new JournalDirectories(memory, isSingleDirectory ? 1 : 2, false);
            directories.clock.setMillis(JournalFiles.WALL_CLOCK);
            journal = directories.journal(state, 1, NO_ROTATION);
            journal.start();
            ownSequence = before + 1;
        }
        else if (!journal.isAvailable())
        {
            directories.clock.advance(2, TimeUnit.MINUTES);
            journal.check();
        }
        else if (lastBeforeFailure < 0)
        {
            journal.requireNewFiles();
        }
        directories.runDisks();
        assertThat(journal.isAvailable() && journal.copies().size() == COPIES, "Copies " + journal.copies());

        // each copy starts a file, whose aborts the other writes too
        long checkpoint = ownSequence >= 0 ? ownSequence : before;
        ownSequence = -1;
        lastBeforeFailure = -1;
        long last = lastSequence();
        assertThat(last == checkpoint + (long) COPIES * aborted.size(), "The aborts of " + aborted + " after "
                                                                        + checkpoint + " end at " + last);
        assertThat(journal.durableSequence() >= checkpoint, "Durable up to " + journal.durableSequence() + " of "
                                                            + checkpoint);
        List<JournalEntry> entries = new ArrayList<>();
        for (int i = 0; i < COPIES * aborted.size(); i++)
        {
            long sequence = checkpoint + 1 + i;
            entries.add(new JournalEntry(sequence, sequence - 1, directories.clock.currentTimeMillis(),
                                         new JournalRecord.Abort(aborted.get(i % aborted.size()))));
        }
        return entries;
    }

    @Override
    public JournalFiles.Read crash(Random random, boolean isEverythingKept) throws IOException
    {
        long durable = journal.durableSequence();
        DiskImage[] image = new DiskImage[1];
        CrashKind kind = random.nextBoolean() ? CrashKind.PROCESS : CrashKind.MACHINE;
        long tornSeed = !isEverythingKept && random.nextBoolean() ? random.nextLong() : 0;
        int operations = isEverythingKept ? Integer.MAX_VALUE : random.nextInt(12);
        int[] operation = new int[1];
        FileFaults.Action crash = () -> image[0] = tornSeed != 0
                                                   ? memory.fileSystem.tornCrash(directories.root, tornSeed)
                                                   : directories.crash(kind);
        try (Fault each = memory.faults.beforeEachOperation(file -> image[0] == null, () -> {
            if (operation[0]++ == operations)
                crash.run();
        }).mayBeMissed())
        {
            if (journal.isAvailable())
                directories.runDisks();
        }
        if (image[0] == null)
            crash.run();
        journal.close();
        directories.runDisks();
        directories.delete();
        JournalFiles.Read read = JournalDirectories.newest(image[0].files());
        assertThat(JournalDirectories.lastSequence(read) >= durable, "The crash loses what is durable: " + durable
                                                                     + ", " + read);
        return read;
    }

    private static void assertThat(boolean isTrue, String message)
    {
        if (!isTrue)
            throw new AssertionError(message);
    }
}
