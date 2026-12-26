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
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;

import org.apache.cassandra.dht.RandomPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.fault.CrashKind;
import org.apache.cassandra.index.json.fault.Fault;
import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.UUIDBasedSSTableId;
import org.apache.cassandra.io.filesystem.ListenableFileSystem.Unsubscribable;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.index.json.journal.Journal.SwitchResult;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The {@link Journal} on faulty disks. Most tests run the batches of the disks themselves; those of the waits, and of a
 * stuck disk, have the threads. {@link JournalCrashTest} crashes the writer at each of its operations.
 */
public class JournalTest
{
    private static final Target GENERATION = Target.generation(1);
    private static final int LARGE = 60_000;
    private static final long NO_ROTATION = 1 << 18;

    private static JournalDirectories.InMemory memory;
    private static int nextTransaction = 1;

    @Rule
    public FaultRule faultRule = new FaultRule();

    private JournalDirectories directories;
    private Journal journal;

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

    @After
    public void close() throws InterruptedException
    {
        if (journal != null)
            journal.close();
        if (directories != null)
            directories.close();
    }

    // ---------------------------------------------------------------------------------------------------------------
    // records

    private static TimeUUID transaction()
    {
        return TimeUUID.atUnixMicrosWithLsb(1_700_000_000_000_000L + nextTransaction++, 0x8123456789abcdefL);
    }

    private static SSTableId id(int number)
    {
        return new SequenceBasedSSTableId(number);
    }

    private static List<SSTableId> uuids(int count)
    {
        List<SSTableId> ids = new ArrayList<>(count);
        for (int i = 0; i < count; i++)
            ids.add(new UUIDBasedSSTableId(TimeUUID.fromUuid(new UUID(0x1111111111111111L, 0x8000000000000000L | i))));
        return ids;
    }

    private static KnownSSTable sstable(SSTableId id)
    {
        return new KnownSSTable(id, 100, CodedValue.of(KnownSSTable.CheckKind.STATISTICS), "", ModelTokens.token(1),
                                ModelTokens.token(12));
    }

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

    /** Replaces shard 1 by an empty one. */
    private static JournalRecord.Shards replaceShard(long by)
    {
        return new JournalRecord.Shards(List.of(1L), List.of(shard(by)), null, List.of(), null);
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

    private static JournalRecord.SettingsChange settings(boolean isDisabled, boolean isPaused,
                                                         Map<String, String> other)
    {
        return new JournalRecord.SettingsChange(new Settings(isDisabled, false, isPaused, other, FormatVersion.V1_0));
    }

    // ---------------------------------------------------------------------------------------------------------------
    // the journal under test

    private Journal start(int count, long fileSize)
    {
        directories = new JournalDirectories(memory, count, false);
        journal = directories.journal(new JournalState(checkpoint(), 1), 1, fileSize);
        journal.start();
        directories.runDisks();
        assertEquals(2, journal.copies().size());
        assertEquals(2, journal.durableSequence());
        return journal;
    }

    private Journal open(int count, long timeoutMillis) throws IOException
    {
        directories = new JournalDirectories(memory, count, true);
        journal = directories.journal(new JournalState(checkpoint(), 1), 1, NO_ROTATION,
                                      TimeUnit.MILLISECONDS.toNanos(timeoutMillis));
        assertEquals(2, journal.open());
        return journal;
    }

    /** Hands a switch without the wait of its caller. */
    private long hand(JournalRecord record)
    {
        synchronized (journal)
        {
            return journal.handOut(record, null, Journal.RecordClass.SWITCH, false).sequence();
        }
    }

    private Path file(int copy)
    {
        return journal.copies().get(copy).file();
    }

    /**
     * Every write of the files that the copies have now fails, not those of the next ones.
     */
    private Fault failFilesInUse()
    {
        await(this::haveCopiesTheirFiles);
        Set<String> files = new HashSet<>();
        for (JournalCopy copy : journal.copies())
            files.add(copy.file().toString());
        return memory.faults.failWrites(files::contains);
    }

    private boolean haveCopiesTheirFiles()
    {
        for (JournalCopy copy : journal.copies())
        {
            // a record still queued would go to the next file of the copy
            if (copy.isCheckpointNeeded() || !copy.isReady()
                || copy.synced() < journal.read(JournalState::lastSequence))
                return false;
        }
        return true;
    }

    private static void await(BooleanSupplier condition)
    {
        long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
        while (!condition.getAsBoolean())
        {
            assertTrue("Never reached", System.nanoTime() < deadline);
            Thread.yield();
        }
    }

    private static JournalFiles.Read read(Path file) throws IOException
    {
        return JournalFiles.read(Files.readAllBytes(file));
    }

    private Map<String, TreeMap<Long, JournalFiles.Read>> crash() throws IOException
    {
        return JournalDirectories.read(directories.crash(CrashKind.MACHINE).files());
    }

    /**
     * After a crash of the machine a startup reads the state that is in memory.
     */
    private JournalState assertCrashKeepsTheState() throws IOException
    {
        JournalFiles.Read newest = JournalDirectories.newest(directories.crash(CrashKind.MACHINE).files());
        JournalState read = JournalDirectories.replay(newest);
        assertEquals((long) journal.read(JournalState::lastSequence), read.lastSequence());
        assertEquals(journal.read(JournalState::checkpoint), read.checkpoint());
        return read;
    }

    private static List<Long> sequences(JournalFiles.Read read)
    {
        List<Long> sequences = new ArrayList<>();
        for (JournalEntry entry : read.records())
            sequences.add(entry.sequence());
        return sequences;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // files

    @Test
    public void testTwoCopiesWithTheirOwnSalts() throws IOException
    {
        for (int count = 1; count <= 3; count++)
        {
            start(count, NO_ROTATION);
            long sequence = journal.append(pending(0, 3));
            assertEquals(2, journal.durableSequence());
            directories.runDisks();
            assertEquals(sequence, journal.durableSequence());
            JournalFiles.Read a = read(file(0));
            JournalFiles.Read b = read(file(1));
            assertEquals(a.records(), b.records());
            assertEquals(2, a.result.header().checkpointSequence());
            assertNotEquals(a.result.header().salt(), b.result.header().salt());
            if (count == 1)
            {
                assertTrue(file(0).toString().endsWith(".a.log"));
                assertTrue(file(1).toString().endsWith(".b.log"));
            }
            else
            {
                assertTrue(file(0).startsWith(directories.locations.get(0).directory));
                assertTrue(file(1).startsWith(directories.locations.get(1).directory));
            }
            assertCrashKeepsTheState();
            journal.close();
        }
    }

    /**
     * A file is replaced above its size, the previous one is kept, the older ones, also of an earlier start of the
     * node, and the temporary files are deleted.
     */
    @Test
    public void testRotationKeepsThePreviousFile() throws IOException
    {
        directories = new JournalDirectories(memory, 1, false);
        Path directory = directories.locations.get(0).directory;
        Files.createDirectories(directory);
        for (String old : List.of("3.a.log", "5.a.log", "6.a.log.tmp", "4.b.log", "7.log"))
            Files.write(directory.resolve(old), new byte[]{ 1 });
        journal = directories.journal(new JournalState(checkpoint(), 1), 8, 1000);
        journal.start();
        directories.runDisks();
        assertFalse(Files.exists(directory.resolve("3.a.log")));
        assertTrue(Files.exists(directory.resolve("5.a.log")));
        assertFalse(Files.exists(directory.resolve("6.a.log.tmp")));
        assertTrue(Files.exists(directory.resolve("4.b.log")));
        assertTrue(Files.exists(directory.resolve("7.log")));

        long first = journal.copies().get(0).fileNumber();
        long current = first;
        int rotations = 0;
        while (rotations < 3)
        {
            for (int i = 0; i < 16; i++)
                journal.append(pending(i, i));
            directories.runDisks();
            long next = journal.copies().get(0).fileNumber();
            if (next == current)
                continue;
            rotations++;
            assertTrue(Files.exists(directory.resolve(current + ".a.log")));
            current = next;
            assertCrashKeepsTheState();
        }
        assertFalse(Files.exists(directory.resolve(first + ".a.log")));
        int kept = 0;
        try (DirectoryStream<Path> files = Files.newDirectoryStream(directory, "*.a.log"))
        {
            for (Path ignored : files)
                kept++;
        }
        assertEquals(2, kept);
    }

    /**
     * The records of two tables that arrive together are written, then each file is synced once.
     */
    @Test
    public void testRecordsThatArriveTogetherShareOneSync() throws IOException
    {
        start(2, NO_ROTATION);
        directories.locations.replaceAll(l -> new Journal.Location(l.dataDirectory, l.dataDirectory.resolve("other")));
        Journal other = directories.journal(new JournalState(checkpoint(), 1), 1, NO_ROTATION);
        other.start();
        directories.runDisks();
        int[] operations = new int[1];
        for (int i = 0; i < 5; i++)
        {
            journal.append(pending(i, i));
            other.append(pending(i, i));
        }
        try (Fault each = memory.faults.beforeEachOperation(file -> true, () -> operations[0]++))
        {
            assertTrue(directories.disk(0).runBatch());
            // 5 writes and a sync for each table
            assertEquals(2 * 6, operations[0]);
            assertFalse(directories.disk(0).runBatch());
        }
        assertEquals(2, journal.durableSequence());
        directories.runDisks();
        assertEquals(7, journal.durableSequence());
        assertEquals(7, other.durableSequence());
        other.close();
        directories.runDisks();
    }

    @Test
    public void testLazyRecordsAreDurableWithTheNextOne()
    {
        start(2, NO_ROTATION);
        long lazy = journal.append(new JournalRecord.Confirmed(1));
        directories.runDisks();
        assertEquals(lazy - 1, journal.durableSequence());
        long note = journal.append(pending(0, 0));
        directories.runDisks();
        assertEquals(note, journal.durableSequence());
        long last = journal.append(new JournalRecord.Confirmed(2));
        assertEquals(last, journal.requestSync());
        directories.runDisks();
        assertEquals(last, journal.durableSequence());
    }

    // ---------------------------------------------------------------------------------------------------------------
    // failures

    /**
     * A failed sync may have dropped the pages: the file is not written again, although the next sync would succeed.
     */
    @Test
    public void testFailedSyncStartsANewFile() throws IOException
    {
        start(2, NO_ROTATION);
        Path failed = file(0);
        long size = Files.size(failed);
        long sequence = journal.append(pending(0, 3));
        try (Fault syncs = memory.faults.failSyncs(failed.toString()::equals))
        {
            directories.runDisks();
            assertEquals(1, syncs.hits());
        }
        assertEquals(sequence, journal.durableSequence());
        assertNotEquals(failed, file(0));
        assertEquals(sequence, read(file(0)).result.header().checkpointSequence());
        assertCrashKeepsTheState();
        long next = journal.append(pending(4, 5));
        directories.runDisks();
        assertEquals(next, journal.durableSequence());
        // what the failed file holds after a crash is what was synced
        for (TreeMap<Long, JournalFiles.Read> copy : crash().values())
        {
            for (JournalFiles.Read read : copy.values())
                assertTrue(JournalDirectories.isGood(read));
        }
        assertTrue(Files.size(failed) > size);
        assertEquals(1, read(failed).records().size());
        assertCrashKeepsTheState();
    }

    /**
     * A write that fails between two parts: the new file holds the whole transaction, the old one ends torn.
     */
    @Test
    public void testFailedWriteBetweenTheParts() throws IOException
    {
        start(1, 1 << 22);
        List<KnownSSTable> outputs = new ArrayList<>();
        for (SSTableId id : uuids(LARGE))
            outputs.add(sstable(id));
        JournalRecord.Replace replace = new JournalRecord.Replace(transaction(), List.of(), outputs);
        int parts = TransactionParts.split(replace).size();
        assertEquals(3, parts);
        Path failed = file(0);
        long first = journal.read(JournalState::lastSequence) + 1;
        long sequence = journal.append(replace);
        assertEquals(first + parts - 1, sequence);
        // room for the first part and the start of the second one
        try (Fault full = memory.faults.fillDisk(failed.toString()::equals, JournalFormat.MAX_PAYLOAD_BYTES + 100))
        {
            directories.runDisks();
        }
        assertEquals(sequence, journal.durableSequence());
        JournalFiles.Read torn = read(failed);
        assertEquals(JournalFileReader.Status.TORN_TAIL, torn.status());
        assertEquals(List.of(), torn.records());
        assertEquals(1, torn.result.droppedRecords());
        JournalFiles.Read next = read(file(0));
        assertEquals(sequence, next.result.header().checkpointSequence());
        assertEquals(1, next.checkpoint().openTransactions().size());
        assertEquals(replace, next.checkpoint().openTransactions().get(0).record());
        // the other copy has it as its parts
        assertEquals(List.of(sequence), sequences(read(file(1))));
        assertCrashKeepsTheState();
    }

    /**
     * A record above the size of a frame becomes a new file, which holds the change in items.
     */
    @Test
    public void testBuiltAndTruncateOfManySSTables() throws IOException
    {
        start(2, NO_ROTATION);
        List<SSTableId> ids = uuids(LARGE);
        long number = journal.copies().get(0).fileNumber();
        long built = journal.append(new JournalRecord.Built(CodedValue.of(JournalRecord.BuiltKind.SOURCE_SCAN),
                                                            GENERATION, List.of(ModelTokens.range(0, 15)), ids, 1));
        directories.runDisks();
        assertEquals(built, journal.durableSequence());
        assertTrue(journal.copies().get(0).fileNumber() > number);
        assertCrashKeepsTheState();

        number = journal.copies().get(0).fileNumber();
        long started = journal.append(new JournalRecord.Truncate(TruncateMarker.Step.STARTED, 1,
                                                                 List.of(new TruncatedSSTables("/d", ids)),
                                                                 List.of(), List.of(), List.of(), List.of()));
        long next = journal.append(pending(0, 1));
        directories.runDisks();
        assertEquals(next, journal.durableSequence());
        assertTrue(started < next);
        // one file for each copy, which cannot loop
        assertEquals(number + 2, journal.copies().get(0).fileNumber());
        assertEquals(ids, assertCrashKeepsTheState().checkpoint().truncate().sstables().get(0).ids());
    }

    @Test
    public void testEntriesOfManyRangesAreCut() throws IOException
    {
        start(2, 1 << 22);
        List<Range<Token>> ranges = new ArrayList<>();
        for (int i = 0; i < 2 * JournalState.MAX_ENTRY_RANGES + 1; i++)
            ranges.add(new Range<>(JournalSamples.token(4L * i), JournalSamples.token(4L * i + 1)));
        journal.append(new JournalRecord.Drop(transaction(), List.of(), List.of(entry(ranges))));
        directories.runDisks();
        JournalFiles.Read read = read(file(0));
        assertEquals(1, read.records().size());
        assertEquals(3, ((JournalRecord.Drop) read.records().get(0).record()).entries().size());
        assertCrashKeepsTheState();
    }

    /**
     * The spare file makes room for a new file on a full disk.
     */
    @Test
    public void testFullDisk() throws IOException
    {
        start(2, NO_ROTATION);
        Path spare = directories.locations.get(0).directory.resolve(JournalCopy.SPARE);
        assertEquals(NO_ROTATION, Files.size(spare));
        String directory = directories.locations.get(0).directory.toString();
        Path failed = file(0);
        try (Fault full = memory.faults.fillDisk(file -> file.startsWith(directory), 10))
        {
            long sequence = journal.append(pending(0, 3));
            directories.runDisks();
            assertEquals(sequence, journal.durableSequence());
            assertEquals(2, journal.copies().size());
            assertNotEquals(failed, file(0));
            assertTrue(file(0).startsWith(directory));
            assertCrashKeepsTheState();
        }
    }

    /**
     * A copy whose directory fails is dropped and gets stale; the journal goes on with another directory, or with the
     * other copy alone until the directory can be written again.
     */
    @Test
    public void testStaleCopy() throws IOException
    {
        for (int count = 2; count <= 3; count++)
        {
            start(count, NO_ROTATION);
            String directory = directories.locations.get(0).directory.toString();
            Path stale = file(0);
            long before = journal.durableSequence();
            try (Fault writes = memory.faults.failWrites(file -> file.startsWith(directory)))
            {
                long sequence = journal.append(pending(0, 3));
                directories.runDisks();
                assertEquals(sequence, journal.durableSequence());
                assertEquals(count - 1, journal.copies().size());
                assertTrue(journal.isAvailable());
                assertCrashKeepsTheState();
                assertEquals(before, JournalDirectories.lastSequence(read(stale)));
                // no attempt before the back-off
                int hits = writes.hits();
                journal.check();
                directories.runDisks();
                assertEquals(hits, writes.hits());
            }
            directories.clock.advance(2, TimeUnit.SECONDS);
            journal.check();
            directories.runDisks();
            assertEquals(2, journal.copies().size());
            assertEquals(count == 2, journal.copies().get(1).directory.toString().equals(directory));
            long last = journal.append(pending(4, 5));
            directories.runDisks();
            assertEquals(last, journal.durableSequence());
            assertEquals(sequences(read(file(0))).get(sequences(read(file(0))).size() - 1), Long.valueOf(last));
            assertCrashKeepsTheState();
            journal.close();
        }
    }

    /**
     * The checkpoint that follows a failed write holds a record that no file has: when it is damaged, the hole in the
     * sequences shows it.
     */
    @Test
    public void testDamagedCheckpointAfterAFailedWriteLeavesAHole() throws IOException
    {
        start(1, NO_ROTATION);
        long lost;
        Path previous = file(0);
        try (Fault writes = failFilesInUse())
        {
            lost = journal.append(pending(0, 3));
            directories.runDisks();
        }
        assertEquals(lost, journal.durableSequence());
        long next = journal.append(pending(4, 5));
        directories.runDisks();

        byte[] content = Files.readAllBytes(file(0));
        content[JournalFormat.HEADER_BYTES + JournalFormat.FRAME_HEAD_BYTES] ^= 1;
        JournalFiles.Read damaged = JournalFiles.read(content);
        assertTrue(damaged.result.isCheckpointDamaged());
        assertEquals(List.of(next), sequences(damaged));
        assertEquals(lost - 1, JournalDirectories.lastSequence(read(previous)));
        assertTrue(next > lost);
    }

    // ---------------------------------------------------------------------------------------------------------------
    // switches

    /**
     * Files that are too large while a switch waits are replaced once it is durable, and hold no checkpoint of it
     * before.
     */
    @Test
    public void testRotationWaitsForTheSwitches() throws IOException
    {
        start(2, 1000);
        Path a = file(0);
        Path b = file(1);
        for (int i = 0; i < 8; i++)
            journal.append(pending(i, i));
        long first = hand(replaceShard(3));
        long second = hand(settings(true, false, Map.of()));
        for (int i = 0; i < 40; i++)
            journal.append(pending(i % 16, i % 16));
        long last = journal.read(JournalState::lastSequence);

        // the first copy has synced the switches, the second one has not
        assertTrue(directories.disk(0).runBatch());
        assertEquals(a, file(0));
        assertTrue(Files.size(a) > 2 * 1000);
        assertEquals(List.of(first, second), journal.read(JournalState::waitingSwitches));
        assertTrue(journal.isSwitchWaiting());

        // a new file that is required meanwhile waits too
        journal.requireNewFiles();
        directories.disk(0).runBatch();
        assertEquals(List.of(first, second), journal.read(JournalState::waitingSwitches));
        assertEquals(2, read(a).result.header().checkpointSequence());

        // both files are given up before the second copy has synced: no copy can make the switches durable
        journal.check();
        directories.runDisks();
        assertEquals(List.of(), journal.read(JournalState::waitingSwitches));
        assertTrue(journal.isUndone(first));
        assertNotEquals(a, file(0));
        assertNotEquals(b, file(1));
        assertEquals(last + 1, Math.min(read(file(0)).result.header().checkpointSequence(),
                                        read(file(1)).result.header().checkpointSequence()));
        assertCrashKeepsTheState();
    }

    @Test
    public void testRotationComesOnceTheSwitchIsDurable() throws IOException
    {
        start(2, 1000);
        Path a = file(0);
        for (int i = 0; i < 40; i++)
            journal.append(pending(i % 16, i % 16));
        long sequence = hand(replaceShard(3));
        assertTrue(directories.disk(0).runBatch());
        assertEquals(a, file(0));
        assertEquals(sequence, JournalDirectories.lastSequence(read(a)));
        directories.runDisks();
        assertNotEquals(a, file(0));
        assertFalse(journal.isSwitchWaiting());
        assertFalse(journal.isUndone(sequence));
        assertEquals(sequence, read(file(0)).result.header().checkpointSequence());
        assertCrashKeepsTheState();
    }

    /**
     * One copy fails while a switch waits: the other makes it durable, then the first one writes its new file.
     */
    @Test
    public void testSwitchDurableWithTheOtherCopy() throws IOException
    {
        start(2, NO_ROTATION);
        Path failed = file(0);
        long sequence;
        try (Fault writes = memory.faults.failWrites(failed.toString()::equals))
        {
            sequence = hand(replaceShard(3));
            assertTrue(directories.disk(0).runBatch());
        }
        assertTrue(journal.isSwitchWaiting());
        assertEquals(sequence - 1, journal.durableSequence());
        directories.runDisks();
        assertFalse(journal.isUndone(sequence));
        assertEquals(sequence, journal.durableSequence());
        assertEquals(sequence, read(file(0)).result.header().checkpointSequence());
        assertCrashKeepsTheState();
    }

    /**
     * Two switches wait when both files fail: both are undone, a disable stays, and the new files have a checkpoint
     * with a sequence of its own.
     */
    @Test
    public void testSwitchesAreUndoneWhenBothFilesFail() throws IOException
    {
        start(2, NO_ROTATION);
        long shards;
        long note;
        try (Fault writes = failFilesInUse())
        {
            shards = hand(replaceShard(3));
            note = journal.append(pending(0, 3));
            long settings = hand(settings(true, false, Map.of("k", "v")));
            directories.runDisks();
            assertTrue(journal.isUndone(shards));
            assertTrue(journal.isUndone(settings));
        }
        Checkpoint state = journal.read(JournalState::checkpoint);
        assertEquals(List.of(shard(1), shard(2)), state.shards());
        assertEquals(new Settings(true, false, false, Map.of(), FormatVersion.V1_0), state.settings());
        assertEquals(1, state.pending().size());
        assertEquals(note + 2, read(file(0)).result.header().checkpointSequence());
        assertCrashKeepsTheState();
    }

    /**
     * The callers of the switches learn what became of them, whatever the copies do before they run again.
     */
    @Test
    public void testCallersOfUndoneSwitches() throws Exception
    {
        open(2, 60_000);
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try (Fault writes = failFilesInUse())
        {
            List<Future<SwitchResult>> undone = new ArrayList<>();
            undone.add(executor.submit(() -> journal.writeSwitch(replaceShard(3))));
            assertEquals(SwitchResult.UNDONE, undone.get(0).get());
            assertEquals(List.of(shard(1), shard(2)), journal.read(JournalState::checkpoint).shards());
        }
        assertEquals(SwitchResult.DURABLE, journal.writeSwitch(replaceShard(4)));
        try (Fault writes = failFilesInUse())
        {
            // a disable, a pause and its resume stay
            assertEquals(SwitchResult.IN_MEMORY,
                         executor.submit(() -> journal.writeSwitch(settings(true, true, Map.of()))).get());
        }
        try (Fault writes = failFilesInUse())
        {
            assertEquals(SwitchResult.UNDONE,
                         executor.submit(() -> journal.writeSwitch(settings(false, false, Map.of()))).get());
        }
        assertTrue(journal.read(JournalState::settings).isDisabled());
        assertFalse(journal.read(JournalState::settings).areBuildsPaused());
        assertTrue(journal.sync(TimeUnit.MINUTES.toNanos(1)));
        assertCrashKeepsTheState();
        executor.shutdown();
    }

    /**
     * Without a copy a switch is refused, but for a disable, a pause and its resume, no caller waits, and the state
     * goes on; the next file holds it.
     */
    @Test
    public void testUnavailableJournal() throws IOException
    {
        start(2, NO_ROTATION);
        String root = directories.root.toString();
        try (Fault writes = memory.faults.failWrites(file -> file.startsWith(root)))
        {
            long sequence = journal.append(pending(0, 3));
            directories.runDisks();
            assertFalse(journal.isAvailable());
            assertFalse(journal.awaitDurable(sequence, Long.MAX_VALUE, true));
            assertFalse(journal.note(pending(4, 5), Long.MAX_VALUE));
            assertEquals(SwitchResult.REFUSED, journal.writeSwitch(replaceShard(3)));
            assertEquals(SwitchResult.REFUSED, journal.writeSwitch(settings(true, false, Map.of("k", "v"))));
            assertEquals(SwitchResult.IN_MEMORY, journal.writeSwitch(settings(true, true, Map.of())));
            assertEquals(SwitchResult.IN_MEMORY, journal.writeSwitch(settings(true, false, Map.of())));
            assertEquals(SwitchResult.REFUSED, journal.writeSwitch(settings(false, false, Map.of())));
            assertFalse(journal.isSwitchWaiting());

            // the attempts come with a back-off
            directories.clock.advance(2, TimeUnit.SECONDS);
            journal.check();
            assertFalse(journal.isAvailable());
            // a copy that is tried is not one that can be written
            assertEquals(SwitchResult.REFUSED, journal.writeSwitch(replaceShard(3)));
            directories.runDisks();
            assertFalse(journal.isAvailable());
        }
        directories.clock.advance(2, TimeUnit.MINUTES);
        journal.check();
        directories.runDisks();
        assertTrue(journal.isAvailable());
        assertEquals(2, journal.copies().size());
        assertEquals(2, journal.read(JournalState::checkpoint).shards().size());
        assertEquals(new Settings(true, false, false, Map.of(), FormatVersion.V1_0),
                     assertCrashKeepsTheState().settings());
    }

    /**
     * A switch that comes when both copies must first write a checkpoint waits for them, not they for it.
     */
    @Test
    public void testSwitchAfterARecordTooLargeForAFrame() throws Exception
    {
        open(2, 60_000);
        for (int i = 0; i < 5; i++)
        {
            journal.append(new JournalRecord.Built(CodedValue.of(JournalRecord.BuiltKind.SOURCE_SCAN), GENERATION,
                                                   List.of(ModelTokens.range(0, 15)), uuids(LARGE), 1));
            assertEquals(SwitchResult.DURABLE,
                         journal.writeSwitch(settings(false, i % 2 == 0, Map.of("i", "" + i))));
        }
        assertEquals(Map.of("i", "4"), journal.read(JournalState::settings).overrides());
        assertCrashKeepsTheState();
    }

    /**
     * A switch handed while a good copy must still write a checkpoint would hold it, and never be durable.
     */
    @Test
    public void testSwitchWaitsForTheCheckpointOfEachCopy()
    {
        start(2, NO_ROTATION);
        assertTrue(journal.canWriteSwitch());
        journal.append(new JournalRecord.Built(CodedValue.of(JournalRecord.BuiltKind.SOURCE_SCAN), GENERATION,
                                               List.of(ModelTokens.range(0, 15)), uuids(LARGE), 1));
        directories.disk(0).runBatch();
        assertFalse(journal.canWriteSwitch());
        directories.runDisks();
        assertTrue(journal.canWriteSwitch());
        long sequence = hand(replaceShard(3));
        directories.runDisks();
        assertEquals(sequence, journal.durableSequence());
    }

    @Test
    public void testInterruptedCallerOfASwitch() throws Exception
    {
        open(2, 60_000);
        String root = directories.root.toString();
        Thread[] caller = new Thread[1];
        ExecutorService executor = Executors.newSingleThreadExecutor();
        Future<Boolean> written;
        try (Fault blocked = memory.faults.blockDisk(file -> file.startsWith(root)))
        {
            written = executor.submit(() -> {
                caller[0] = Thread.currentThread();
                return journal.writeSwitch(replaceShard(3)) == SwitchResult.DURABLE && Thread.interrupted();
            });
            await(journal::isSwitchWaiting);
            blocked.awaitHit();
            caller[0].interrupt();
        }
        assertTrue(written.get());
        executor.shutdown();
    }

    // ---------------------------------------------------------------------------------------------------------------
    // what is durable

    /**
     * While a copy replaces its file by a rotation, the other alone makes nothing durable.
     */
    @Test
    public void testRotatingCopyCounts() throws IOException
    {
        start(2, 1000);
        for (int i = 0; i < 40; i++)
            journal.append(pending(i % 16, i % 16));
        directories.disk(1).runBatch();
        directories.disk(1).runBatch();
        Path previous = file(0);
        long last = journal.read(JournalState::lastSequence);
        String first = directories.locations.get(0).directory.toString();
        long[] sequence = new long[1];
        Predicate<String> temporary = file -> file.startsWith(first) && file.endsWith(".tmp");
        try (Fault each = memory.faults.beforeEachOperation(temporary, () -> {
            if (sequence[0] > 0)
                return;
            sequence[0] = hand(replaceShard(3));
            directories.disk(1).runBatch();
            assertEquals(last, journal.durableSequence());
            assertTrue(journal.isSwitchWaiting());
        }))
        {
            directories.disk(0).runBatch();
        }
        // the previous file is synced to its end: it stands for the new one when that is damaged
        JournalFiles.Read before = read(previous);
        assertEquals(last, JournalDirectories.lastSequence(before));
        TreeMap<Long, JournalFiles.Read> crashed = crash().get(directories.locations.get(0).directory + "/*.log");
        assertEquals(2, crashed.size());
        assertEquals(last, JournalDirectories.lastSequence(crashed.firstEntry().getValue()));
        directories.runDisks();
        assertEquals(sequence[0], journal.durableSequence());
        assertCrashKeepsTheState();
    }

    /**
     * A switch is undone while the files that hold it are good: nothing it names can be deleted before the new
     * files are durable.
     */
    @Test
    public void testSyncWaitsForTheUndo() throws IOException
    {
        start(2, NO_ROTATION);
        journal.checkNoUndoneSwitchOnDisk();
        hand(replaceShard(3));
        directories.disk(0).runBatch();
        try (Fault each = memory.faults.beforeEachOperation(file -> true, () -> {
            // undone once the second file holds it too, before its sync
            if (journal.isSwitchWaiting() && Files.size(file(1)) == Files.size(file(0)))
            {
                journal.requireNewFiles();
                journal.check();
            }
        }))
        {
            directories.disk(1).runBatch();
        }
        assertFalse(journal.isSwitchWaiting());
        assertFalse(journal.sync(0));
        assertThatThrownBy(() -> journal.checkNoUndoneSwitchOnDisk()).isInstanceOf(IllegalStateException.class);
        directories.runDisks();
        assertTrue(journal.sync(0));
        journal.checkNoUndoneSwitchOnDisk();
        assertEquals(1L, assertCrashKeepsTheState().checkpoint().shards().get(0).id());
    }

    /**
     * A sync asked for while the file is synced is done by the next batch.
     */
    @Test
    public void testSyncAskedForDuringASync()
    {
        start(1, NO_ROTATION);
        journal.append(pending(0, 3));
        long[] lazy = new long[1];
        try (Fault each = memory.faults.beforeEachOperation(file -> file.endsWith(".b.log"), () -> {
            if (lazy[0] == 0)
            {
                lazy[0] = journal.append(new JournalRecord.Confirmed(1));
                journal.requestSync();
            }
        }))
        {
            directories.runDisks();
        }
        assertEquals(lazy[0], journal.durableSequence());
    }

    /**
     * A record that is refused takes no sequence, also while a switch waits.
     */
    @Test
    public void testRefusedRecordLeavesNoHole() throws IOException
    {
        for (boolean isSwitchWaiting : new boolean[]{ false, true })
        {
            start(2, NO_ROTATION);
            JournalRecord drop = new JournalRecord.Drop(transaction(), List.of(id(7)), List.of());
            journal.append(drop);
            directories.runDisks();
            if (isSwitchWaiting)
                hand(replaceShard(3));
            assertThatThrownBy(() -> journal.append(drop)).isInstanceOf(IllegalStateException.class)
                                                          .hasMessageContaining("already open");
            long last = journal.append(pending(0, 3));
            if (isSwitchWaiting)
            {
                // its undo applies what came since
                journal.requireNewFiles();
                journal.check();
                assertFalse(journal.isSwitchWaiting());
            }
            directories.runDisks();
            assertTrue(journal.durableSequence() >= last);
            for (int i = 0; i < 2; i++)
                assertEquals(JournalFileReader.Status.COMPLETE, read(file(i)).status());
            assertCrashKeepsTheState();
            journal.close();
        }
    }

    /**
     * A record that fails once it has its sequence is in no file: new ones hold what follows.
     */
    @Test
    public void testRecordThatFailsOnceApplied() throws IOException
    {
        for (boolean isSwitchWaiting : new boolean[]{ false, true })
        {
            start(2, NO_ROTATION);
            Path file = file(0);
            if (isSwitchWaiting)
                hand(replaceShard(3));
            directories.clock.failNextRead();
            assertThatThrownBy(() -> journal.append(pending(0, 3))).hasMessage("No time");
            assertFalse(journal.isSwitchWaiting());
            long last = journal.append(pending(4, 5));
            directories.runDisks();
            assertEquals(last, journal.durableSequence());
            assertNotEquals(file, file(0));
            assertCrashKeepsTheState();
            journal.close();
        }
    }

    /**
     * The name of a new file is durable only once its directory is synced.
     */
    @Test
    public void testDirectoryThatCannotBeOpened()
    {
        start(2, NO_ROTATION);
        Path directory = directories.locations.get(0).directory;
        Unsubscribable opens = memory.fileSystem.onPreOpen(directory::equals, (path, options, attributes) -> {
            throw new IOException("Too many open files");
        });
        long last;
        try
        {
            journal.requireNewFiles();
            last = journal.append(pending(0, 3));
            directories.runDisks();
            assertEquals(1, journal.copies().size());
        }
        finally
        {
            opens.close();
        }
        assertEquals(last, journal.durableSequence());
        assertNotEquals(directory, journal.copies().get(0).directory);
    }

    /**
     * Each parent of the journal's directory is synced by its first file, although others may have created them.
     */
    @Test
    public void testParentsOfTheDirectoryAreSynced() throws IOException
    {
        directories = new JournalDirectories(memory, 1, false);
        Journal.Location location = directories.locations.get(0);
        Files.createDirectories(location.directory);
        journal = directories.journal(new JournalState(checkpoint(), 1), 1, NO_ROTATION);
        Set<String> synced = new HashSet<>();
        for (Path path = location.directory; !path.equals(location.dataDirectory); path = path.getParent())
            synced.add(path.getParent().toString());
        try (Fault syncs = memory.faults.failSyncs(synced::remove))
        {
            for (int i = 0; !synced.isEmpty() && i < 100; i++)
            {
                if (i == 0)
                    journal.start();
                directories.runDisks();
                directories.clock.advance(1, TimeUnit.HOURS);
                journal.check();
            }
        }
        assertEquals(Set.of(), synced);
        directories.runDisks();
        assertEquals(2, journal.copies().size());
        assertCrashKeepsTheState();
    }

    // ---------------------------------------------------------------------------------------------------------------
    // isolation

    @Test
    public void testFormatThatCannotBeWritten()
    {
        start(2, NO_ROTATION);
        long last = journal.read(JournalState::lastSequence);
        Settings settings = new Settings(false, false, false, Map.of(), new FormatVersion(2, 0));
        assertThatThrownBy(() -> journal.writeSwitch(new JournalRecord.SettingsChange(settings)))
            .isInstanceOf(IllegalArgumentException.class);
        assertEquals(last, (long) journal.read(JournalState::lastSequence));
    }

    /**
     * A record that cannot be framed fails the copies of its table only.
     */
    @Test
    public void testRecordOfOneTableFailsNoOther()
    {
        start(2, NO_ROTATION);
        directories.locations.replaceAll(l -> new Journal.Location(l.dataDirectory, l.dataDirectory.resolve("other")));
        Journal other = directories.journal(new JournalState(checkpoint(), 1), 1, NO_ROTATION);
        other.start();
        directories.runDisks();
        long note = other.append(pending(0, 3));
        // past the check of the callers
        hand(new JournalRecord.SettingsChange(new Settings(false, false, false, Map.of(), new FormatVersion(2, 0))));
        directories.disk(0).runBatch();
        directories.disk(1).runBatch();
        assertFalse(journal.isAvailable());
        assertTrue(other.isAvailable());
        assertEquals(2, other.copies().size());
        assertEquals(note, other.durableSequence());
        // without the switch, which is undone
        directories.clock.advance(1, TimeUnit.HOURS);
        journal.check();
        directories.runDisks();
        assertTrue(journal.isAvailable());
        other.close();
    }

    @Test
    public void testThreadsSurviveAnError() throws Exception
    {
        open(2, 60_000);
        boolean[] isThrown = new boolean[1];
        String first = directories.locations.get(0).directory.toString();
        try (Fault each = memory.faults.beforeEachOperation(file -> file.startsWith(first), () -> {
            if (!isThrown[0])
            {
                isThrown[0] = true;
                throw new OutOfMemoryError("Seeded");
            }
        }))
        {
            assertTrue(journal.note(pending(0, 3), TimeUnit.MINUTES.toNanos(1)));
            await(() -> isThrown[0]);
        }
        // the copy comes back once its back-off has passed
        await(() -> journal.copies().size() == 2);
        assertTrue(journal.note(pending(4, 5), TimeUnit.MINUTES.toNanos(1)));
        assertCrashKeepsTheState();
    }

    /**
     * Records that come without end are left to the next batches.
     */
    @Test
    public void testBatchEnds()
    {
        start(2, NO_ROTATION);
        journal.append(pending(0, 0));
        int[] count = new int[1];
        try (Fault each = memory.faults.beforeEachOperation(file -> true, () -> {
            if (count[0]++ < 100)
                journal.append(pending(count[0] % 16, count[0] % 16));
        }))
        {
            directories.disk(0).runBatch();
            // a write and a sync
            assertEquals(2, count[0]);
        }
    }

    /**
     * The first copy waits for a switch to write its file, which the second one, stuck, cannot sync.
     */
    @Test
    public void testCopyHeldByASwitchStays() throws IOException
    {
        start(2, NO_ROTATION);
        JournalCopy held = journal.copies().get(0);
        long sequence;
        try (Fault writes = memory.faults.failWrites(file(0).toString()::equals))
        {
            sequence = hand(replaceShard(3));
            directories.disk(0).runBatch();
        }
        directories.clock.advance(31, TimeUnit.SECONDS);
        journal.check();
        assertTrue(journal.isUndone(sequence));
        assertTrue(journal.isAvailable());
        assertTrue(journal.copies().contains(held));
        journal.check();
        assertTrue(journal.copies().contains(held));
        directories.runDisks();
        assertEquals(2, journal.copies().size());
        assertCrashKeepsTheState();
    }

    /**
     * In a single directory the copy that fails is not tried at each record of the other.
     */
    @Test
    public void testBackOffOfOneCopyInASingleDirectory()
    {
        start(1, NO_ROTATION);
        try (Fault writes = memory.faults.failWrites(file -> file.contains(".a.log")))
        {
            journal.append(pending(0, 0));
            directories.runDisks();
            int hits = writes.hits();
            for (int i = 0; i < 5; i++)
            {
                journal.append(pending(i, i));
                directories.runDisks();
                journal.check();
                directories.runDisks();
            }
            assertEquals(hits, writes.hits());
        }
    }

    /**
     * New files can be written and the records after them cannot: the journal comes back less and less often. Once it
     * has been written for a while the next failure is as the first one.
     */
    @Test
    public void testBackOffGrowsWhileTheNextRecordsFail()
    {
        start(2, NO_ROTATION);
        assertNull(journal.failure());
        int losses = 0;
        for (int second = 0; second < 60; second++)
        {
            if (journal.isAvailable())
            {
                failRecord();
                losses++;
            }
            tryAgain(1);
        }
        // after 1, 2, 4, 8, 16 and 32 seconds
        assertEquals(6, losses);
        tryAgain(60);
        assertNull(journal.failure());
        tryAgain(60);
        failRecord();
        tryAgain(1);
        assertTrue(journal.isAvailable());
    }

    private void failRecord()
    {
        try (Fault writes = memory.faults.failWrites(file -> true))
        {
            journal.append(pending(0, 0));
            directories.runDisks();
        }
        assertFalse(journal.isAvailable());
        assertThat(journal.failure()).contains("its files are tried again (java.io.IOException");
    }

    private void tryAgain(int seconds)
    {
        directories.clock.advance(seconds, TimeUnit.SECONDS);
        journal.check();
        directories.runDisks();
    }

    /**
     * The sync before a record too large fails: the file that replaces the failed one holds the record.
     */
    @Test
    public void testFailedSyncBeforeARecordTooLarge() throws IOException
    {
        start(2, NO_ROTATION);
        Path failed = file(0);
        long number = journal.copies().get(0).fileNumber();
        long numberOfOther = journal.copies().get(1).fileNumber();
        journal.append(pending(0, 3));
        long built = journal.append(new JournalRecord.Built(CodedValue.of(JournalRecord.BuiltKind.SOURCE_SCAN),
                                                            GENERATION, List.of(ModelTokens.range(0, 15)),
                                                            uuids(LARGE), 1));
        try (Fault syncs = memory.faults.failSyncs(failed.toString()::equals))
        {
            directories.disk(0).runBatch();
        }
        assertEquals(built, journal.copies().get(0).synced());
        assertEquals(Math.max(number, numberOfOther) + 1, journal.copies().get(0).fileNumber());
        directories.runDisks();
        assertCrashKeepsTheState();
    }

    // ---------------------------------------------------------------------------------------------------------------
    // the end

    /**
     * An index whose files are deleted once its journal is closed gets none back.
     */
    @Test
    public void testNoFileOnceClosed() throws Exception
    {
        directories = new JournalDirectories(memory, 1, true);
        journal = directories.journal(new JournalState(checkpoint(), 1), 1, NO_ROTATION);
        Path index = directories.locations.get(0).directory;
        String data = directories.locations.get(0).dataDirectory.toString();
        try (Fault blocked = memory.faults.blockDisk(file -> file.startsWith(data)))
        {
            journal.start();
            blocked.awaitHit();
            assertThatThrownBy(() -> journal.awaitClosed(0)).isInstanceOf(IllegalStateException.class);
            journal.close();
            assertFalse(journal.awaitClosed(TimeUnit.MILLISECONDS.toNanos(1)));
        }
        assertTrue(journal.awaitClosed(TimeUnit.MINUTES.toNanos(1)));
        new File(index).deleteRecursive();
        assertFalse(Files.exists(index));
        assertThatThrownBy(() -> journal.append(pending(0, 0))).isInstanceOf(IllegalStateException.class);
        assertTrue(directories.disks.shutdown(TimeUnit.MINUTES.toNanos(1)));
        assertFalse(Files.exists(index));
    }

    /**
     * The end of the node waits for a stuck disk only as long as it is told, and closes the journals still open.
     */
    @Test
    public void testShutdownWithAStuckDisk() throws Exception
    {
        open(2, 60_000);
        String stuck = directories.locations.get(0).dataDirectory.toString();
        try (Fault blocked = memory.faults.blockDisk(file -> file.startsWith(stuck)))
        {
            journal.append(pending(0, 3));
            blocked.awaitHit();
            assertFalse(directories.disks.shutdown(TimeUnit.MILLISECONDS.toNanos(10)));
            assertFalse(journal.isAvailable());
            assertThatThrownBy(() -> directories.disks.disk(directories.root))
                .isInstanceOf(IllegalStateException.class);
            Journal late = directories.journal(new JournalState(checkpoint(), 1), 100, NO_ROTATION);
            assertThatThrownBy(late::start).isInstanceOf(IllegalStateException.class);
        }
        assertTrue(directories.disks.shutdown(TimeUnit.MINUTES.toNanos(1)));
        assertTrue(journal.awaitClosed(0));
    }

    // ---------------------------------------------------------------------------------------------------------------
    // aborts

    /**
     * One copy is replaced while a failed drop is open: both hold its {@code abort}, and the sequences follow each
     * other in each file.
     */
    @Test
    public void testAbortsFollowTheCheckpointOfOneCopy() throws IOException
    {
        start(2, NO_ROTATION);
        TimeUUID drop = failedDrop();
        Path kept = file(1);
        try (Fault writes = memory.faults.failWrites(file(0).toString()::equals))
        {
            journal.append(pending(0, 3));
            directories.runDisks();
        }
        assertEquals(kept, file(1));
        long abort = journal.requestSync();
        journal.append(pending(4, 5));
        directories.runDisks();
        assertEquals(abort + 1, journal.durableSequence());

        JournalFiles.Read replaced = read(file(0));
        assertEquals(abort - 1, replaced.result.header().checkpointSequence());
        assertEquals(List.of(abort, abort + 1), sequences(replaced));
        assertEquals(new JournalRecord.Abort(drop), replaced.records().get(0).record());
        List<Long> sequences = sequences(read(kept));
        for (int i = 1; i < sequences.size(); i++)
            assertEquals(sequences.get(i - 1) + 1, (long) sequences.get(i));
        assertEquals(abort + 1, (long) sequences.get(sequences.size() - 1));
    }

    /**
     * A rotation between the {@code abort} of a drop and its end, then a crash right after the rename: the startup
     * checks the sstable that is gone, whichever file it reads.
     */
    @Test
    public void testCrashRightAfterTheRenameKeepsTheAborts() throws IOException
    {
        start(1, NO_ROTATION);
        failedDrop();
        directories.runDisks();
        journal.requireNewFiles();
        List<Map<Path, byte[]>> images = new ArrayList<>();
        try (Fault each = memory.faults.beforeEachOperation(file -> true, () -> {
            // the first operation once a copy has renamed its file is the sync of the directory
            for (CrashKind kind : CrashKind.values())
                images.add(directories.crash(kind).files());
        }))
        {
            directories.runDisks();
        }
        int checked = 0;
        for (Map<Path, byte[]> image : images)
        {
            JournalFiles.Read newest = JournalDirectories.newest(image);
            JournalState state = JournalDirectories.replay(newest);
            assertEquals(1, state.abortedTransactions().size());
            state.resolve(Set.of());
            assertEquals(1, state.checkpoint().pending().size());
            assertEquals(List.of(), state.checkpoint().known());
            if (newest.result.header().checkpointSequence() > 2)
                checked++;
        }
        assertTrue(checked > 1);
        assertCrashKeepsTheState();
    }

    /**
     * @return the transaction of a drop with its {@code abort}, which has not ended
     */
    private TimeUUID failedDrop()
    {
        TimeUUID flush = transaction();
        journal.append(new JournalRecord.Flush(flush, 1, List.of(sstable(id(7))), List.of()));
        assertTrue(journal.endTransaction(flush, true, Set.of(id(7))));
        TimeUUID drop = transaction();
        journal.append(new JournalRecord.Drop(drop, List.of(id(7)), List.of()));
        journal.append(new JournalRecord.Abort(drop));
        return drop;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // stuck disks

    /**
     * A disk that does not fail and does not answer: the journals of both tables drop their copies there and go on
     * with the other disk; when it answers again they come back to it.
     */
    @Test
    public void testStuckDiskWithTwoTables() throws Exception
    {
        open(2, 1_000);
        directories.locations.replaceAll(l -> new Journal.Location(l.dataDirectory, l.dataDirectory.resolve("other")));
        Journal other = directories.journal(new JournalState(checkpoint(), 1), 1, NO_ROTATION,
                                            TimeUnit.SECONDS.toNanos(1));
        assertEquals(2, other.open());
        List<Journal> journals = List.of(journal, other);
        String stuck = directories.locations.get(0).dataDirectory.toString();
        try (Fault blocked = memory.faults.blockDisk(file -> file.startsWith(stuck)))
        {
            // only the first table writes to the stuck disk
            long sequence = journal.append(pending(0, 3));
            assertTrue(journal.awaitDurable(sequence, TimeUnit.MINUTES.toNanos(1), true));
            blocked.awaitHit();
            for (Journal each : journals)
            {
                awaitCopies(each, 1);
                assertTrue(each.isAvailable());
                assertTrue(each.note(pending(4, 5), TimeUnit.MINUTES.toNanos(1)));
                assertEquals(SwitchResult.DURABLE, each.writeSwitch(replaceShard(3)));
            }
        }
        for (Journal each : journals)
        {
            awaitCopies(each, 2);
            assertTrue(each.note(pending(6, 7), TimeUnit.MINUTES.toNanos(1)));
        }
        other.close();
    }

    private void awaitCopies(Journal of, int count)
    {
        await(() -> of.copies().size() == count);
    }

    @Test
    public void testNoCopyCanBeOpened()
    {
        directories = new JournalDirectories(memory, 2, true);
        journal = directories.journal(new JournalState(checkpoint(), 1), 1, NO_ROTATION);
        String root = directories.root.toString();
        try (Fault writes = memory.faults.failWrites(file -> file.startsWith(root)))
        {
            assertThatThrownBy(() -> journal.open()).isInstanceOf(IOException.class)
                                                    .hasCauseInstanceOf(IOException.class)
                                                    .satisfies(t -> assertTrue(t.getMessage().endsWith(" ms: " +
                                                                                                       t.getCause())));
        }
        assertFalse(journal.isAvailable());
    }

    /** A range that no change of the state takes: that of another partitioner. */
    private static Range<Token> brokenRange()
    {
        return new Range<>(new RandomPartitioner.BigIntegerToken("5"), new RandomPartitioner.BigIntegerToken("9"));
    }

    private void assertBroken()
    {
        assertFalse(journal.isAvailable());
        assertTrue(journal.copies().isEmpty());
        journal.check();
        assertTrue(journal.copies().isEmpty());
        long later = journal.append(pending(4, 5));
        directories.runDisks();
        assertFalse(journal.awaitDurable(later, 0, false));
        assertFalse(journal.sync(0));
        assertEquals(SwitchResult.REFUSED, journal.writeSwitch(replaceShard(4)));
    }

    /**
     * An error in the change of the state while a switch waits: the switch is undone, and nothing more is written.
     */
    @Test
    public void testErrorInAChangeWhileASwitchWaits() throws Exception
    {
        start(2, NO_ROTATION);
        journal.append(pending(0, 3));
        directories.runDisks();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try
        {
            Future<SwitchResult> result = executor.submit(() -> journal.writeSwitch(replaceShard(3)));
            await(journal::isSwitchWaiting);
            long durable = journal.durableSequence();
            JournalRecord bad = new JournalRecord.Pending(List.of(new ReplacingEntry(entry(List.of(brokenRange())),
                                                                                     List.of())), null);
            assertThatThrownBy(() -> journal.append(bad)).isInstanceOf(RuntimeException.class);
            directories.runDisks();
            assertEquals(SwitchResult.UNDONE, result.get(1, TimeUnit.MINUTES));
            assertEquals(durable, journal.durableSequence());
            assertEquals(1, journal.read(JournalState::checkpoint).shards().get(0).id());
            assertThatThrownBy(journal::checkNoUndoneSwitchOnDisk).isInstanceOf(IllegalStateException.class);
            assertBroken();
        }
        finally
        {
            executor.shutdown();
        }
    }

    /**
     * A flush whose gap cannot be applied: no file says that its sstable is known, which would hide the gap.
     */
    @Test
    public void testErrorInAChangeWritesNothing() throws IOException
    {
        start(2, NO_ROTATION);
        Checkpoint before = journal.read(JournalState::checkpoint);
        JournalRecord.Flush flush =
            new JournalRecord.Flush(transaction(), 1, List.of(sstable(id(7))),
                                    List.of(new Gap(GENERATION, List.of(ModelTokens.range(2, 5), brokenRange()))));
        assertThatThrownBy(() -> journal.append(flush)).isInstanceOf(RuntimeException.class);
        directories.runDisks();
        assertEquals(before, journal.read(JournalState::checkpoint));
        assertCrashKeepsTheState();
        assertBroken();
    }

    @Test
    public void testErrorInAMarkBreaksTheJournal()
    {
        start(2, NO_ROTATION);
        assertThatThrownBy(() -> journal.markGap(1, 1, List.of(ModelTokens.range(2, 5), brokenRange())))
        .isInstanceOf(RuntimeException.class);
        directories.runDisks();
        assertBroken();
    }
}
