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
import java.nio.file.FileSystem;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.io.util.FileSystems;
import org.apache.cassandra.schema.TableId;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What a startup reads from the files of the copies of a journal, and which copy it takes. {@link JournalCrashTest}
 * reads those that a crash leaves at each operation of the writer.
 */
public class StoredJournalTest
{
    private static final String HASH = "a1b2c3d4e5f60718293a4b5c6d7e8f90";

    private FileSystem files;
    private Path first;
    private Path second;

    @Before
    public void createDirectories() throws IOException
    {
        files = FileSystems.jimfs();
        first = Files.createDirectories(files.getPath("/d0/journal"));
        second = Files.createDirectories(files.getPath("/d1/journal"));
    }

    @After
    public void closeFiles() throws IOException
    {
        files.close();
    }

    private static JournalHeader header(FormatVersion format, TableId table, String nonce, String hash, long number,
                                        int boot, long sequence)
    {
        return new JournalHeader(format, table, nonce, hash, number, boot, sequence, number * 31 + boot);
    }

    private static JournalHeader header(long number, int boot, long sequence)
    {
        return header(FormatVersion.V1_0, JournalSamples.TABLE, JournalSamples.NONCE, HASH, number, boot, sequence);
    }

    /** A checkpoint of this sequence, whose low-water mark names it, and records that end the epochs after it. */
    private static JournalFiles.Written file(JournalHeader header, int records)
    {
        List<JournalRecord> confirmed = new ArrayList<>();
        for (int i = 1; i <= records; i++)
            confirmed.add(new JournalRecord.Confirmed(header.checkpointSequence() + i));
        Checkpoint checkpoint = new Checkpoint(0, 0, 0, List.of(), List.of(), header.checkpointSequence(), List.of(),
                                               List.of(), List.of(), null, ReferenceState.SETTINGS, List.of(),
                                               List.of());
        return JournalFiles.write(header, checkpoint,
                                  JournalFiles.entries(header.checkpointSequence(), confirmed));
    }

    /** Writes a file whose name has the number of its header. */
    private static Path write(Path directory, String suffix, long number, int boot, long sequence, int records)
    throws IOException
    {
        return Files.write(directory.resolve(number + suffix), file(header(number, boot, sequence), records).content);
    }

    /** Writes a file with a byte of its checkpoint changed. */
    private static void writeWithoutCheckpoint(Path directory, long number, int boot, long sequence, int records)
    throws IOException
    {
        JournalFiles.Written file = file(header(number, boot, sequence), records);
        file.content[file.checkpointEnd() - 5] ^= 1;
        Files.write(directory.resolve(number + ".log"), file.content);
    }

    private StoredJournal read()
    {
        return StoredJournal.read(JournalSamples.TABLE, JournalSamples.NONCE, HASH, List.of(first, second),
                                  JournalSamples.PARTITIONER);
    }

    private StoredJournal found(int boot, long lastSequence)
    {
        StoredJournal stored = read();
        assertThat(stored.status()).as(stored.message()).isEqualTo(StoredJournal.Status.FOUND);
        assertThat(stored.state().lastSequence()).isEqualTo(lastSequence);
        // every record was applied, and those of no other file
        assertThat(stored.state().checkpoint().lowWaterMark()).isEqualTo(lastSequence);
        assertThat(stored.state().checkpoint().endedEpochs()).isEmpty();
        assertThat(stored.isBefore(boot, lastSequence)).isFalse();
        assertThat(stored.isBefore(boot - 1, lastSequence + 100)).isFalse();
        assertThat(stored.isBefore(boot, lastSequence + 1)).isTrue();
        assertThat(stored.isBefore(boot + 1, 1)).isTrue();
        return stored;
    }

    private void lost(String... reasons)
    {
        StoredJournal stored = read();
        assertThat(stored.status()).isEqualTo(StoredJournal.Status.LOST);
        assertThat(stored.message()).contains(reasons);
    }

    private List<Path> all() throws IOException
    {
        List<Path> all = new ArrayList<>();
        for (Path directory : List.of(first, second))
        {
            try (Stream<Path> listed = Files.list(directory))
            {
                all.addAll(listed.collect(Collectors.toList()));
            }
        }
        return all;
    }

    @Test
    public void testNoFile() throws IOException
    {
        lost("No journal file was found");
        assertThat(read().highestFileNumber()).isZero();
        assertThat(read().highestBootCounter()).isZero();
        // left by a crash or for a full disk, and never read
        Files.write(first.resolve("7.log.tmp"), new byte[10]);
        Files.write(first.resolve("spare"), new byte[10]);
        Files.delete(second);
        lost("No journal file was found");
    }

    @Test
    public void testNewestFileOfTheCopyWithTheLastSequence() throws IOException
    {
        Path older = write(first, ".log", 1, 1, 10, 5);
        Path newest = write(first, ".log", 4, 1, 15, 3);
        write(second, ".log", 2, 1, 10, 5);
        write(second, ".log", 3, 1, 15, 4);
        StoredJournal stored = found(1, 19);
        assertThat(stored.highestFileNumber()).isEqualTo(4);
        assertThat(stored.highestBootCounter()).isEqualTo(1);
        assertThat(stored.unusedFiles()).containsExactlyInAnyOrder(older, newest);
        assertThat(all()).hasSize(4);
    }

    @Test
    public void testTwoCopiesInOneDirectory() throws IOException
    {
        Path a = write(first, ".a.log", 2, 1, 10, 1);
        write(first, ".b.log", 1, 1, 10, 2);
        assertThat(found(1, 12).unusedFiles()).containsExactly(a);
        // the node had one data directory when it wrote them
        write(second, ".log", 3, 2, 13, 0);
        assertThat(found(2, 13).unusedFiles()).hasSize(2);
    }

    /** A copy that was away for a restart has a higher sequence and a higher file number, and is stale. */
    @Test
    public void testCopyAbsentForARestart() throws IOException
    {
        Path stale = write(first, ".log", 9, 1, 100, 50);
        write(second, ".log", 3, 2, 20, 1);
        StoredJournal stored = found(2, 21);
        assertThat(stored.unusedFiles()).containsExactly(stale);
        assertThat(stored.highestFileNumber()).isEqualTo(9);
    }

    @Test
    public void testTornTail() throws IOException
    {
        JournalFiles.Written file = file(header(1, 1, 10), 5);
        Files.write(first.resolve("1.log"), Arrays.copyOf(file.content, file.recordStart(4) + 9));
        found(1, 14);
    }

    @Test
    public void testDamagedRecord() throws IOException
    {
        JournalFiles.Written file = file(header(1, 2, 10), 5);
        file.content[file.recordStart(2)] ^= 1;
        Files.write(first.resolve("1.log"), file.content);
        lost("1.log", "Record 13 is not valid");
        assertThat(read().highestBootCounter()).isEqualTo(2);
        // the other copy is good, although it is behind
        write(second, ".log", 2, 2, 10, 1);
        assertThat(found(2, 11).message()).contains("Record 13 is not valid");
    }

    @Test
    public void testUnreadableHeader() throws IOException
    {
        write(first, ".log", 1, 1, 10, 5);
        Path newest = write(first, ".log", 2, 1, 15, 5);
        byte[] content = Files.readAllBytes(newest);
        content[70] ^= 1;
        Files.write(newest, content);
        // nothing says what the newest file had
        lost("2.log", "The header cannot be read");
    }

    @Test
    public void testDamagedCheckpoint() throws IOException
    {
        write(first, ".log", 1, 1, 10, 5);
        writeWithoutCheckpoint(first, 3, 1, 15, 4);
        StoredJournal stored = found(1, 19);
        assertThat(stored.message()).contains("The checkpoint is damaged");
        assertThat(stored.unusedFiles()).isEmpty();
    }

    @Test
    public void testDamagedCheckpointWithoutRecords() throws IOException
    {
        write(first, ".log", 1, 1, 10, 5);
        writeWithoutCheckpoint(first, 3, 1, 15, 0);
        found(1, 15);
    }

    /** As the checkpoint of a startup, or one that follows a failed write: no record says what changed. */
    @Test
    public void testDamagedCheckpointAfterAHole() throws IOException
    {
        write(first, ".log", 1, 1, 10, 5);
        writeWithoutCheckpoint(first, 3, 1, 16, 4);
        lost("checkpoint at 16 of boot 1 is damaged", "ends at 15 of boot 1");
    }

    /** The file before it is that of a stale copy, which ends at the same sequence by chance. */
    @Test
    public void testDamagedCheckpointAfterAFileOfAnotherBoot() throws IOException
    {
        write(first, ".log", 1, 1, 10, 5);
        writeWithoutCheckpoint(first, 3, 2, 15, 4);
        lost("checkpoint at 15 of boot 2 is damaged", "ends at 15 of boot 1");
        assertThat(read().highestBootCounter()).isEqualTo(2);
    }

    @Test
    public void testDamagedCheckpoints() throws IOException
    {
        writeWithoutCheckpoint(first, 2, 1, 10, 5);
        lost("there is no file before it");
        writeWithoutCheckpoint(first, 1, 1, 5, 5);
        lost("Its checkpoint and that of", "1.log are damaged");
        // only the file before the newest one is read
        write(first, ".log", 0, 1, 1, 4);
        lost("Its checkpoint and that of", "1.log are damaged");
    }

    @Test
    public void testOtherIndexes() throws IOException
    {
        TableId otherTable = TableId.generate();
        String otherNonce = "ff".repeat(16);
        Files.write(first.resolve("5.log"), file(header(FormatVersion.V1_0, otherTable, JournalSamples.NONCE, HASH, 5,
                                                        9, 10), 1).content);
        Files.write(second.resolve("5.log"), file(header(FormatVersion.V1_0, JournalSamples.TABLE, otherNonce, HASH,
                                                         5, 9, 10), 1).content);
        lost("It belongs to another index");
        Files.write(second.resolve("5.log"), file(header(FormatVersion.V1_0, JournalSamples.TABLE,
                                                         JournalSamples.NONCE, "ee".repeat(16), 5, 9, 10), 1).content);
        lost("The definition of the index has changed");
        Files.write(second.resolve("6.log"), file(header(4, 1, 10), 1).content);
        lost("It was renamed");
    }

    @Test
    public void testUnsupportedFormat() throws IOException
    {
        write(first, ".log", 9, 5, 100, 1);
        // of the older copy: nothing is written or deleted until a release that reads it is back
        JournalHeader header = header(new FormatVersion(2, 0), JournalSamples.TABLE, JournalSamples.NONCE, HASH, 1, 1,
                                      10);
        Files.write(second.resolve("1.log"), new JournalFormat(header).headerBytes().array());
        StoredJournal stored = read();
        assertThat(stored.status()).isEqualTo(StoredJournal.Status.UNSUPPORTED_FORMAT);
        assertThat(stored.message()).contains("1.log", "The format 2.0 cannot be read");
        assertThat(stored.unusedFiles()).isEmpty();
    }

    /** Records that no state can take in this order: the file is damaged, and the startup does not fail. */
    @Test
    public void testRecordsThatDoNotFollowEachOther() throws IOException
    {
        JournalRecord flush = new JournalRecord.Flush(JournalSamples.TRANSACTION, 1, List.of(), List.of());
        Files.write(first.resolve("1.log"), JournalFiles.write(header(1, 1, 10), JournalSamples.emptiestCheckpoint(),
                                                               JournalFiles.entries(10, List.of(flush, flush)))
                                                        .content);
        lost("Its records do not follow each other");
    }

    /** Nothing undoes a switch that a file holds. */
    @Test
    public void testSwitchIsDurable() throws IOException
    {
        Settings disabled = new Settings(true, false, false, Map.of(), FormatVersion.V1_0);
        List<JournalRecord> records = List.of(new JournalRecord.SettingsChange(disabled));
        Files.write(first.resolve("1.log"), JournalFiles.write(header(1, 1, 10), JournalSamples.emptiestCheckpoint(),
                                                               JournalFiles.entries(10, records)).content);
        StoredJournal stored = read();
        assertThat(stored.state().settings()).isEqualTo(disabled);
        assertThat(stored.state().waitingSwitches()).isEmpty();
    }
}
