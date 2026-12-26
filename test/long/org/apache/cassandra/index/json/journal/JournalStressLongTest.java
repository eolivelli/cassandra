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
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.Rule;
import org.junit.Test;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultRule;

import static org.apache.cassandra.index.json.journal.Journal.SwitchResult;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Threads that write records and switches while the disks fail or hang ({@code ant long-testsome}). What the journal
 * says is durable, or undone for good, is compared with what a crash of the machine leaves at that moment.
 */
public class JournalStressLongTest
{
    private static final Target GENERATION = Target.generation(1);
    private static final long SEED = 1;
    private static final long RUN_NANOS = TimeUnit.SECONDS.toNanos(60);
    private static final long TIMEOUT_NANOS = TimeUnit.MILLISECONDS.toNanos(400);
    private static final int FILE_SIZE = 4000;
    private static final String OPTION = "i";

    @Rule
    public FaultRule faultRule = new FaultRule();

    private JournalDirectories.InMemory memory;
    private JournalDirectories directories;
    private Journal journal;

    private static Checkpoint checkpoint()
    {
        Generation generation = new Generation(1, Generation.State.SERVING,
                                               new IndexDefinition("doc_idx", JournalSamples.NONCE, Map.of()),
                                               List.of(), Map.of(), FormatVersion.V1_0);
        return new Checkpoint(JournalFiles.WALL_CLOCK, 2, 3, List.of(generation), List.of(shard(1), shard(2)), 0,
                              List.of(), List.of(), List.of(), null, ReferenceState.SETTINGS, List.of(), List.of());
    }

    private static Shard shard(long id)
    {
        return new Shard(id, 1, ModelTokens.range(id == 2 ? 8 : 0, id == 2 ? 15 : 7), "/d", 1, "9.12.0",
                         CodedValue.of(Shard.State.SERVING), List.of(), null, false, 0);
    }

    private static JournalRecord.Pending pending(int from, int to)
    {
        return new JournalRecord.Pending(List.of(new ReplacingEntry(entry(List.of(ModelTokens.range(from, to))),
                                                                    List.of())), null);
    }

    private static PendingEntry entry(List<Range<Token>> ranges)
    {
        return new PendingEntry(GENERATION, ranges, null, CodedValue.of(PendingEntry.Mode.CHECKED),
                                CodedValue.of(PendingEntry.Cause.RECONCILE),
                                CodedValue.of(PendingEntry.Report.INCOMPLETE), JournalFiles.WALL_CLOCK);
    }

    private JournalFiles.Read crash() throws IOException
    {
        return JournalDirectories.newest(directories.crash(CrashKind.MACHINE).files());
    }

    /** Each note said to be durable is in what a crash leaves. */
    private Void writeNotes(Random random, long end) throws Exception
    {
        while (System.nanoTime() < end)
        {
            int point = random.nextInt(16);
            long sequence = random.nextInt(5) == 0
                            ? journal.append(new JournalRecord.Confirmed(random.nextInt(1000) + 1))
                            : journal.append(pending(point, point));
            boolean isDurable = random.nextInt(3) == 0 ? journal.sync(TIMEOUT_NANOS)
                                                       : journal.awaitDurable(sequence, TIMEOUT_NANOS, false);
            if (isDurable && random.nextInt(4) == 0)
            {
                long last = JournalDirectories.lastSequence(crash());
                assertTrue("The record " + sequence + " is lost, the files end at " + last, last >= sequence);
            }
            TimeUnit.MILLISECONDS.sleep(random.nextInt(4));
        }
        return null;
    }

    /** The files hold the last durable switch, and no undone one once the journal is synced. */
    private Void writeSwitches(long end) throws Exception
    {
        String kept = null;
        for (int i = 1; System.nanoTime() < end; i++)
        {
            Settings settings = new Settings(false, false, false, Map.of(OPTION, Integer.toString(i)),
                                             FormatVersion.V1_0);
            SwitchResult result = journal.writeSwitch(new JournalRecord.SettingsChange(settings));
            if (result == SwitchResult.DURABLE)
                kept = Integer.toString(i);
            assertEquals(kept, journal.read(JournalState::settings).overrides().get(OPTION));
            boolean isKnown = result == SwitchResult.DURABLE;
            if (result == SwitchResult.UNDONE && journal.sync(TimeUnit.SECONDS.toNanos(3)))
            {
                journal.checkNoUndoneSwitchOnDisk();
                isKnown = true;
            }
            if (!isKnown)
                continue;
            String written = JournalDirectories.replay(crash()).settings().overrides().get(OPTION);
            assertTrue(result + " of " + i + ": " + written + " and not " + kept, Objects.equals(kept, written));
        }
        return null;
    }

    private Fault fault(Random random, int kind)
    {
        String directory = directories.locations.get(random.nextInt(2)).directory.toString();
        Set<String> files = new HashSet<>();
        for (JournalCopy copy : journal.copies())
        {
            if (kind != 1 || random.nextBoolean())
                files.add(copy.file().toString());
        }
        switch (kind)
        {
            case 0:
                return memory.faults.failSyncs(files::contains);
            case 1:
            case 2:
                return memory.faults.failWrites(files::contains);
            case 3:
                return memory.faults.failWrites(file -> file.startsWith(directory));
            case 4:
                return memory.faults.blockDisk(file -> file.startsWith(directory));
            default:
                return memory.faults.blockDisk(file -> file.startsWith(directories.root.toString()));
        }
    }

    /** @return whether a writer has ended, which it does before the time only when it fails */
    private static boolean isAnyDone(List<Future<Void>> writers)
    {
        for (Future<Void> writer : writers)
        {
            if (writer.isDone())
                return true;
        }
        return false;
    }

    @Test
    public void testWritersWithFaultsAndCrashes() throws Exception
    {
        memory = new JournalDirectories.InMemory();
        directories = new JournalDirectories(memory, 2, true);
        ExecutorService executor = Executors.newFixedThreadPool(3);
        try
        {
            journal = directories.journal(new JournalState(checkpoint(), 1), 1, FILE_SIZE, TIMEOUT_NANOS);
            assertEquals(2, journal.open());
            long end = System.nanoTime() + RUN_NANOS;
            List<Future<Void>> writers = new ArrayList<>();
            for (int i = 1; i <= 2; i++)
            {
                Random random = new Random(SEED + i);
                writers.add(executor.submit(() -> writeNotes(random, end)));
            }
            writers.add(executor.submit(() -> writeSwitches(end)));

            Random random = new Random(SEED);
            while (System.nanoTime() < end && !isAnyDone(writers))
            {
                int kind = random.nextInt(6);
                try (Fault fault = fault(random, kind).mayBeMissed())
                {
                    TimeUnit.MILLISECONDS.sleep(random.nextInt(kind >= 4 ? 900 : 40));
                }
                TimeUnit.MILLISECONDS.sleep(random.nextInt(kind >= 3 ? 1500 : 60));
            }
            for (Future<Void> writer : writers)
                writer.get(1, TimeUnit.MINUTES);

            // the copies come back after their back-off
            long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(5);
            while (!journal.sync(TimeUnit.SECONDS.toNanos(1)))
            {
                assertTrue("Never written again", System.nanoTime() < deadline);
                TimeUnit.MILLISECONDS.sleep(50);
            }
            JournalState read = JournalDirectories.replay(crash());
            assertEquals(journal.read(JournalState::checkpoint), read.checkpoint());
        }
        finally
        {
            executor.shutdownNow();
            if (journal != null)
                journal.close();
            directories.close();
            memory.close();
        }
    }
}
