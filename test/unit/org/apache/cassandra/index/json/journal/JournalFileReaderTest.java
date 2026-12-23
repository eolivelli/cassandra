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
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystem;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.zip.CRC32C;

import org.junit.Rule;
import org.junit.Test;

import org.apache.cassandra.index.json.fault.FaultRule;
import org.apache.cassandra.index.json.fault.FaultyFileSystem;
import org.apache.cassandra.index.json.fault.FileFaults;
import org.apache.cassandra.index.json.journal.JournalFileReader.Status;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.util.FileSystems;

import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;
import static org.apache.cassandra.index.json.journal.JournalFiles.WALL_CLOCK;
import static org.apache.cassandra.index.json.journal.JournalFiles.entries;
import static org.apache.cassandra.index.json.journal.JournalFiles.read;
import static org.apache.cassandra.index.json.journal.JournalFiles.write;
import static org.apache.cassandra.index.json.journal.JournalSamples.c;
import static org.apache.cassandra.index.json.journal.JournalSamples.header;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The reading of a journal file: what it returns for a complete file, a torn tail, damage and a format it does not
 * read, and that no cut and no flipped bit gives a record that was not written.
 */
public class JournalFileReaderTest
{
    private static final long CHECKPOINT_SEQUENCE = 1000;
    private static final int CHECKPOINT = JournalRecord.Type.CHECKPOINT.code();
    private static final int CHECKPOINT_DATA = JournalRecord.Type.CHECKPOINT_DATA.code();
    private static final int CHECKPOINT_END = JournalRecord.Type.CHECKPOINT_END.code();

    @Rule
    public final FaultRule faultRule = new FaultRule();

    private final JournalHeader header = header(1, 0, CHECKPOINT_SEQUENCE);

    @Test
    public void testComplete() throws IOException
    {
        JournalFiles.Written written = everyType(header);
        JournalFiles.Read read = read(written.content);
        assertThat(read.status()).isEqualTo(Status.COMPLETE);
        assertThat(read.result.isCheckpointDamaged()).isFalse();
        assertThat(read.result.header()).isEqualTo(header);
        assertThat(read.entries).isEqualTo(written.all());
        assertThat(read.checkpoint()).isEqualTo(JournalSamples.checkpoint());
        assertThat(read.result.records()).isEqualTo(written.all().size());
        assertThat(read.result.unknownRecords()).isEqualTo(2);
        assertThat(read.result.lastSequence()).isEqualTo(CHECKPOINT_SEQUENCE + written.records.size());
        assertThat(read.result.end()).isEqualTo(written.content.length);
        assertThat(read.result.droppedRecords()).isZero();
        assertThat(read.result.highestDroppedSequence()).isEqualTo(-1);
        assertThat(written.content.length % JournalFormat.ALIGNMENT).isZero();
    }

    @Test
    public void testHeaderRoundTrip() throws IOException
    {
        JournalHeader extreme = new JournalHeader(new FormatVersion(1, 65535), JournalSamples.TABLE, "ffffffffffffffffffffffffffffffff",
                                                  "00000000000000000000000000000000", Long.MAX_VALUE, JournalHeader.MAX_BOOT_COUNTER, 1,
                                                  Long.MIN_VALUE);
        JournalFiles.Written written = write(extreme, JournalSamples.emptiestCheckpoint(), List.of());
        assertThat(written.ends.get(0)).isEqualTo(96);
        JournalFiles.Read read = read(written.content);
        assertThat(read.status()).isEqualTo(Status.COMPLETE);
        assertThat(read.result.header()).isEqualTo(extreme);
        assertThat(read.entries).isEqualTo(written.all());
        assertThat(read.checkpoint()).isEqualTo(JournalSamples.emptiestCheckpoint());
    }

    /**
     * A header of a later version adds fields before its checksum, which this release skips; the frames are bound to
     * that header's checksum.
     */
    @Test
    public void testLaterHeaderVersion() throws IOException
    {
        ByteBuffer written = JournalFormat.serialize(header);
        byte[] extra = { 1, 2, 3, 4, 5, 6, 7, 8, 9 };
        int length = JournalFormat.HEADER_BYTES + extra.length;
        ByteBuffer later = ByteBuffer.allocate((int) JournalFormat.aligned(length));
        ByteBuffer fields = written.duplicate();
        fields.limit(JournalFormat.HEADER_BYTES - 4);
        later.put(fields).put(extra);
        later.putShort(8, (short) 2).putShort(10, (short) length);
        later.putInt(plainCrc(later, later.position()));
        later.position(0);
        JournalFormat format = new JournalFormat(header, later);
        List<ByteBuffer> parts = new ArrayList<>();
        parts.add(later);
        format.checkpoint(CHECKPOINT_SEQUENCE, CHECKPOINT_SEQUENCE - 1, WALL_CLOCK, JournalSamples.checkpoint(), parts::add);
        List<JournalEntry> records = entries(CHECKPOINT_SEQUENCE, JournalSamples.everyType());
        for (JournalEntry entry : records)
            parts.add(format.frame(entry));
        JournalFiles.Read read = read(JournalFiles.concat(parts));
        assertThat(read.status()).isEqualTo(Status.COMPLETE);
        assertThat(read.result.header()).isEqualTo(header);
        assertThat(read.checkpoint()).isEqualTo(JournalSamples.checkpoint());
        assertThat(read.records()).isEqualTo(records);

        // the frames of the header of version 1 are not those of this file
        List<ByteBuffer> mixed = new ArrayList<>();
        mixed.add(later);
        new JournalFormat(header).checkpoint(CHECKPOINT_SEQUENCE, CHECKPOINT_SEQUENCE - 1, WALL_CLOCK, JournalSamples.checkpoint(), mixed::add);
        read = read(JournalFiles.concat(mixed));
        assertThat(read.result.isCheckpointDamaged()).isTrue();
        assertThat(read.entries).isEmpty();
    }

    @Test
    public void testLaterMinorIsRead() throws IOException
    {
        JournalFiles.Written written = everyType(header(1, 7, CHECKPOINT_SEQUENCE));
        JournalFiles.Read read = read(written.content);
        assertThat(read.status()).isEqualTo(Status.COMPLETE);
        assertThat(read.entries).isEqualTo(written.all());
    }

    @Test
    public void testUnknownMajor() throws IOException
    {
        for (int major : new int[]{ 0, 2, 65535 })
        {
            JournalHeader other = header(major, 0, CHECKPOINT_SEQUENCE);
            JournalFiles.Read read = read(everyType(other).content);
            assertThat(read.status()).isEqualTo(Status.UNSUPPORTED_FORMAT);
            assertThat(read.result.header()).isEqualTo(other);
            assertThat(read.entries).isEmpty();
            assertThat(read.result.records()).isZero();
            assertThat(read.result.message()).contains(major + ".0");
        }
    }

    /**
     * A file holds one major format: a checkpoint or a {@code settings} record that writes another one is damage, which
     * a writer refuses.
     */
    @Test
    public void testFormatWrittenHasTheMajorOfTheFile() throws IOException
    {
        Settings other = new Settings(false, false, false, Map.of(), new FormatVersion(2, 0));
        JournalRecord.SettingsChange change = new JournalRecord.SettingsChange(other);
        JournalFormat format = new JournalFormat(header);
        JournalEntry entry = new JournalEntry(CHECKPOINT_SEQUENCE + 1, CHECKPOINT_SEQUENCE, 0, change);
        assertThatThrownBy(() -> format.frame(entry))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("of major 2 in a file of major 1");
        List<JournalEntry> entries = entries(CHECKPOINT_SEQUENCE, List.of(new JournalRecord.Confirmed(1), change));
        JournalFiles.Written written = JournalFiles.write(header, JournalSamples.emptiestCheckpoint(),
                                                          CHECKPOINT_SEQUENCE - 1, entries, false);
        JournalFiles.Read read = read(written.content);
        assertThat(read.status()).isEqualTo(Status.DAMAGED);
        assertThat(read.records()).isEqualTo(written.records.subList(0, 1));
        assertThat(read.result.message()).contains("another major format");

        Checkpoint checkpoint = new Checkpoint(0, 0, 0, List.of(), List.of(), 0, List.of(), List.of(), List.of(), null, other,
                                               List.of(), List.of());
        assertThatThrownBy(() -> format.checkpoint(CHECKPOINT_SEQUENCE, CHECKPOINT_SEQUENCE - 1, 0, checkpoint,
                                                   f -> {}))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("of major 2 in a file of major 1");
        assertThatThrownBy(() -> format.checkpoint(CHECKPOINT_SEQUENCE + 1, CHECKPOINT_SEQUENCE - 1, 0,
                                                   JournalSamples.emptiestCheckpoint(), f -> {}))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("whose header says " + CHECKPOINT_SEQUENCE);
        written = JournalFiles.write(header, checkpoint, CHECKPOINT_SEQUENCE - 1,
                                     entries(CHECKPOINT_SEQUENCE, List.of(new JournalRecord.Confirmed(1))), false);
        read = read(written.content);
        assertThat(read.result.isCheckpointDamaged()).isTrue();
        assertThat(read.status()).isEqualTo(Status.COMPLETE);
        assertThat(read.records()).isEqualTo(written.records);
        assertThat(read.result.message()).contains("another major format");
    }

    /**
     * A record of a type that a later minor format adds is passed on as unknown and counted, and the next ones are read;
     * inside a checkpoint too.
     */
    @Test
    public void testUnknownTypeIsSkipped() throws IOException
    {
        List<JournalRecord> records = new ArrayList<>(JournalSamples.emptiest());
        records.add(3, new JournalRecord.Unknown(19, ByteBuffer.wrap(new byte[]{ 1, 2, 3 })));
        records.add(new JournalRecord.Unknown(255, ByteBuffer.allocate(0)));
        records.add(new JournalRecord.Unknown(0, ByteBuffer.allocate(1)));
        JournalFiles.Written written = write(header, JournalSamples.emptiestCheckpoint(), entries(CHECKPOINT_SEQUENCE, records));
        JournalFiles.Read read = read(written.content);
        assertThat(read.status()).isEqualTo(Status.COMPLETE);
        assertThat(read.entries).isEqualTo(written.all());
        assertThat(read.result.unknownRecords()).isEqualTo(3);

        // a frame of an unknown type with the sequence of the checkpoint, between its data and its end
        List<ByteBuffer> frames = frames(written);
        ByteBuffer unknown = written.format.frame(200, CHECKPOINT_SEQUENCE, CHECKPOINT_SEQUENCE - 1, WALL_CLOCK, ByteBuffer.wrap(new byte[]{ 4 }));
        frames.add(written.checkpointFrames, unknown);
        read = read(JournalFiles.concat(frames));
        assertThat(read.status()).isEqualTo(Status.COMPLETE);
        assertThat(read.result.isCheckpointDamaged()).isFalse();
        assertThat(read.checkpoint()).isEqualTo(JournalSamples.emptiestCheckpoint());
        assertThat(read.result.unknownRecords()).isEqualTo(4);
        assertThat(read.checkpointEntries()).extracting(JournalEntry::record)
                                            .contains(new JournalRecord.Unknown(200, ByteBuffer.wrap(new byte[]{ 4 })));
    }

    /**
     * Fields that a later minor format adds at the end of a record or of an item are skipped by the reader of a file.
     */
    @Test
    public void testTrailingFieldsInAFile() throws IOException
    {
        Checkpoint checkpoint = JournalSamples.emptiestCheckpoint();
        JournalFormat format = new JournalFormat(header);
        // an ended epoch (kind 3) of 3 bytes: the epoch 5 and two bytes of a later field
        byte[] items = { 3, 3, 5, 7, 7 };
        CRC32C crc = new CRC32C();
        crc.update(items);
        JournalRecord.Confirmed confirmed = new JournalRecord.Confirmed(12);
        List<ByteBuffer> frames = new ArrayList<>();
        frames.add(format.headerBytes());
        frames.add(format.frame(CHECKPOINT, CHECKPOINT_SEQUENCE, 0, 0, longer(RecordSerializer.serialize(checkpoint.begin()), 3)));
        frames.add(format.frame(CHECKPOINT_DATA, CHECKPOINT_SEQUENCE, 0, 0, ByteBuffer.wrap(items)));
        JournalRecord.CheckpointEnd end = new JournalRecord.CheckpointEnd(1, items.length, (int) crc.getValue());
        frames.add(format.frame(CHECKPOINT_END, CHECKPOINT_SEQUENCE, 0, 0, longer(RecordSerializer.serialize(end), 2)));
        frames.add(format.frame(confirmed.code(), CHECKPOINT_SEQUENCE + 1, 0, 0, longer(RecordSerializer.serialize(confirmed), 1)));
        JournalFiles.Read read = read(JournalFiles.concat(frames));
        assertThat(read.status()).isEqualTo(Status.COMPLETE);
        assertThat(read.entries).extracting(JournalEntry::record)
                                .containsExactly(checkpoint.begin(), JournalRecord.CheckpointItem.endedEpoch(5), end, confirmed);
    }

    /**
     * The file is cut at every offset: the records before the cut are passed on, and nothing else.
     */
    @Test
    public void testCutAtEveryOffset() throws IOException
    {
        JournalFiles.Written written = everyType(header);
        List<Long> ends = written.ends;
        for (int cut = 0; cut < written.content.length; cut++)
        {
            JournalFiles.Read read = read(Arrays.copyOf(written.content, cut));
            if (cut < ends.get(0))
            {
                assertThat(read.status()).as("cut at %d", cut).isEqualTo(Status.DAMAGED);
                assertThat(read.result.header()).isNull();
                assertThat(read.entries).isEmpty();
                continue;
            }
            if (cut < written.checkpointEnd())
            {
                // a checkpoint cut is damaged, and nothing follows it
                assertThat(read.result.isCheckpointDamaged()).as("cut at %d", cut).isTrue();
                assertThat(read.status()).as("cut at %d", cut).isEqualTo(Status.COMPLETE);
                assertThat(read.entries.size()).isLessThan(written.checkpointEntries.size());
                assertThat(read.entries).as("cut at %d", cut).isEqualTo(written.checkpointEntries.subList(0, read.entries.size()));
                continue;
            }
            int whole = 0;
            while (whole < written.records.size() && written.recordStart(whole + 1) <= cut)
                whole++;
            assertThat(read.result.isCheckpointDamaged()).isFalse();
            assertThat(read.checkpointEntries()).isEqualTo(written.checkpointEntries);
            assertThat(read.records()).as("cut at %d", cut).isEqualTo(written.records.subList(0, whole));
            assertThat(read.result.end()).isEqualTo(written.recordStart(whole));
            boolean atBoundary = written.recordStart(whole) == cut;
            assertThat(read.status()).as("cut at %d", cut).isEqualTo(atBoundary ? Status.COMPLETE : Status.TORN_TAIL);
        }
    }

    /**
     * One bit is flipped at every offset: the change is always seen. In a record, the records passed on are those
     * before it; every record says that the one before it was durable, so damage before the last record is told from a
     * torn tail. In the checkpoint, the reader says it is damaged and passes on every record that follows it.
     */
    @Test
    public void testFlippedBitAtEveryOffset() throws IOException
    {
        JournalFiles.Written written = everyType(header);
        byte[] content = written.content;
        for (int offset = 0; offset < content.length; offset++)
        {
            for (int bit = 0; bit < 8; bit++)
            {
                byte[] flipped = content.clone();
                flipped[offset] ^= (byte) (1 << bit);
                JournalFiles.Read read = read(flipped);
                if (offset < written.ends.get(0))
                {
                    assertThat(read.status()).as("bit %d at %d", bit, offset).isEqualTo(Status.DAMAGED);
                    assertThat(read.result.header()).isNull();
                    assertThat(read.entries).isEmpty();
                    continue;
                }
                if (offset < written.checkpointEnd())
                {
                    assertThat(read.result.isCheckpointDamaged()).as("bit %d at %d", bit, offset).isTrue();
                    assertThat(read.status()).as("bit %d at %d", bit, offset).isEqualTo(Status.COMPLETE);
                    assertThat(read.records()).as("bit %d at %d", bit, offset).isEqualTo(written.records);
                    List<JournalEntry> checkpoint = read.checkpointEntries();
                    assertThat(checkpoint.size()).isLessThan(written.checkpointEntries.size());
                    assertThat(checkpoint).isEqualTo(written.checkpointEntries.subList(0, checkpoint.size()));
                    continue;
                }
                int record = 0;
                while (written.recordStart(record + 1) <= offset)
                    record++;
                assertThat(read.result.isCheckpointDamaged()).isFalse();
                assertThat(read.records()).as("bit %d at %d", bit, offset).isEqualTo(written.records.subList(0, record));
                assertThat(read.result.end()).isEqualTo(written.recordStart(record));
                Status expected = record == written.records.size() - 1 ? Status.TORN_TAIL : Status.DAMAGED;
                assertThat(read.status()).as("bit %d at %d", bit, offset).isEqualTo(expected);
            }
        }
    }

    /**
     * The unsynced records of a batch reach the disk in any order: a record that is lost before others that do not
     * say it was durable is a torn tail, and the reader says how many valid records it dropped after it.
     */
    @Test
    public void testLostRecordOfABatchIsATornTail() throws IOException
    {
        List<JournalRecord> records = JournalSamples.emptiest();
        List<JournalEntry> entries = new ArrayList<>();
        for (int i = 0; i < records.size(); i++)
        {
            long sequence = CHECKPOINT_SEQUENCE + 1 + i;
            // the records from the fourth on are written together, after the third was synced
            long durable = i < 4 ? sequence - 1 : CHECKPOINT_SEQUENCE + 3;
            entries.add(new JournalEntry(sequence, durable, i, records.get(i)));
        }
        JournalFiles.Written written = write(header, JournalSamples.emptiestCheckpoint(), entries);
        for (int lost = 4; lost < entries.size(); lost++)
        {
            byte[] torn = written.content.clone();
            Arrays.fill(torn, written.recordStart(lost), written.recordStart(lost + 1), (byte) 0);
            JournalFiles.Read read = read(torn);
            assertThat(read.status()).as("record %d lost", lost).isEqualTo(Status.TORN_TAIL);
            assertThat(read.records()).isEqualTo(entries.subList(0, lost));
            assertThat(read.result.end()).isEqualTo(written.recordStart(lost));
            assertThat(read.result.message()).contains("record " + (CHECKPOINT_SEQUENCE + 1 + lost));
            int dropped = entries.size() - lost - 1;
            assertThat(read.result.droppedRecords()).isEqualTo(dropped);
            assertThat(read.result.highestDroppedSequence()).isEqualTo(dropped == 0 ? -1 : CHECKPOINT_SEQUENCE + entries.size());
        }
        // the third was durable when the fourth was written
        byte[] damaged = written.content.clone();
        damaged[written.recordStart(2) + 40] ^= 1;
        JournalFiles.Read read = read(damaged);
        assertThat(read.status()).isEqualTo(Status.DAMAGED);
        assertThat(read.records()).isEqualTo(entries.subList(0, 2));
        assertThat(read.result.message()).contains("record " + (CHECKPOINT_SEQUENCE + 4) + " at " + written.recordStart(3));
    }

    /**
     * A checkpoint that cannot be read is reported, and the records that follow it are still passed on, from the next
     * sequence: startup takes the state from the previous file and goes on with them.
     */
    @Test
    public void testDamagedCheckpointKeepsTheRecordsThatFollow() throws IOException
    {
        JournalFiles.Written written = everyType(header);
        int start = (int) (long) written.ends.get(0);
        // the first frame, a data frame, the end
        for (int offset : new int[]{ start + 3, start + 40, (int) (long) written.ends.get(1) + 50, written.checkpointEnd() - 20 })
        {
            byte[] damaged = written.content.clone();
            damaged[offset] ^= 4;
            JournalFiles.Read read = read(damaged);
            assertThat(read.result.isCheckpointDamaged()).as("at %d", offset).isTrue();
            assertThat(read.status()).isEqualTo(Status.COMPLETE);
            assertThat(read.result.header()).isEqualTo(header);
            assertThat(read.records()).isEqualTo(written.records);
            assertThat(read.result.lastSequence()).isEqualTo(CHECKPOINT_SEQUENCE + written.records.size());
            assertThat(read.result.message()).contains("The checkpoint is damaged");
        }

        // the end of the checkpoint lost
        List<ByteBuffer> frames = frames(written);
        frames.remove(written.checkpointFrames);
        JournalFiles.Read read = read(JournalFiles.concat(frames));
        assertThat(read.result.isCheckpointDamaged()).isTrue();
        assertThat(read.records()).isEqualTo(written.records);
        assertThat(read.result.message()).contains("it has no end");

        // a damaged checkpoint and nothing after it: nothing holds
        byte[] alone = Arrays.copyOf(written.content, written.checkpointEnd());
        alone[(int) (long) written.ends.get(1) + 50] ^= 4;
        read = read(alone);
        assertThat(read.result.isCheckpointDamaged()).isTrue();
        assertThat(read.entries).isNotEmpty();
        assertThat(read.result.lastSequence()).isEqualTo(-1);
        assertThat(read.result.end()).isEqualTo(start);

        // a file with a header and nothing after it has lost its checkpoint
        read = read(Arrays.copyOf(written.content, start));
        assertThat(read.result.isCheckpointDamaged()).isTrue();
        assertThat(read.status()).isEqualTo(Status.COMPLETE);
        assertThat(read.entries).isEmpty();
        assertThat(read.result.header()).isEqualTo(header);

        // the checkpoint and the first record lost: the second says the first was durable
        byte[] damaged = written.content.clone();
        Arrays.fill(damaged, start, written.recordStart(1), (byte) 0);
        read = read(damaged);
        assertThat(read.result.isCheckpointDamaged()).isTrue();
        assertThat(read.status()).isEqualTo(Status.DAMAGED);
        assertThat(read.records()).isEmpty();

        // the checkpoint and the last record lost: a torn tail after a damaged checkpoint
        frames = frames(written);
        frames.set(1, ByteBuffer.allocate(frames.get(1).remaining()));
        int last = frames.size() - 1;
        frames.set(last, ByteBuffer.allocate(frames.get(last).remaining()));
        read = read(JournalFiles.concat(frames));
        assertThat(read.result.isCheckpointDamaged()).isTrue();
        assertThat(read.status()).isEqualTo(Status.TORN_TAIL);
        assertThat(read.records()).isEqualTo(written.records.subList(0, written.records.size() - 1));
    }

    /**
     * A checkpoint larger than a frame: its items are spread over several frames, an item over several of them, and a
     * damaged frame in the middle loses the checkpoint but not the records that follow.
     */
    @Test
    public void testLargeCheckpoint() throws IOException
    {
        Map<String, String> options = new LinkedHashMap<>();
        for (int i = 0; i < 10_000; i++)
            options.put("option_" + i, "value of option " + i + " ".repeat(i % 50));
        IndexDefinition document = new IndexDefinition("doc", JournalSamples.NONCE, options);
        Generation large = new Generation(1, Generation.State.SERVING, document, List.of(), Map.of(), FormatVersion.V1_0);
        List<Long> epochs = new ArrayList<>();
        for (long i = 0; i < 400_000; i++)
            epochs.add(i * 1000);
        Checkpoint checkpoint = new Checkpoint(1, 2, 3, List.of(large, large), List.of(), 0, epochs, List.of(), List.of(), null,
                                               new Settings(false, false, false, Map.of(), FormatVersion.V1_0), List.of(), List.of());
        JournalFiles.Written written = write(header, checkpoint, entries(CHECKPOINT_SEQUENCE, JournalSamples.everyType()));
        assertThat(written.checkpointFrames).isGreaterThan(4);
        for (int frame = 1; frame < written.checkpointFrames; frame++)
            assertThat(written.ends.get(frame) - written.ends.get(frame - 1)).isLessThanOrEqualTo(JournalFormat.frameLength(JournalFormat.MAX_PAYLOAD_BYTES));
        JournalFiles.Read read = read(written.content);
        assertThat(read.status()).isEqualTo(Status.COMPLETE);
        assertThat(read.result.isCheckpointDamaged()).isFalse();
        assertThat(read.checkpoint()).isEqualTo(checkpoint);
        assertThat(read.records()).isEqualTo(written.records);

        byte[] damaged = written.content.clone();
        damaged[(int) (long) written.ends.get(2) + 1000] ^= 1;
        read = read(damaged);
        assertThat(read.result.isCheckpointDamaged()).isTrue();
        assertThat(read.status()).isEqualTo(Status.COMPLETE);
        assertThat(read.records()).isEqualTo(written.records);
    }

    /**
     * Data that is not what the end of the checkpoint says, or items that are not well formed, damage the checkpoint.
     */
    @Test
    public void testCheckpointData() throws IOException
    {
        JournalFormat format = new JournalFormat(header);
        Checkpoint checkpoint = JournalSamples.emptiestCheckpoint();
        byte[][] cases = {
            // an item cut at the end of the data
            { 3, 2, 5 },
            // a prefix cut
            { 3 },
            // an item above the largest
            { 3, (byte) 0xf0, 0x04, 0, 0, 1 },
            // an item that is not well formed: an ended epoch with no number
            { 3, 0 },
        };
        String[] messages = { "not what its end says", "not what its end says", "An item of 67108865 bytes", "past the end" };
        for (int i = 0; i < cases.length; i++)
        {
            CRC32C crc = new CRC32C();
            crc.update(cases[i]);
            List<ByteBuffer> frames = new ArrayList<>();
            frames.add(format.headerBytes());
            frames.add(format.frame(CHECKPOINT, CHECKPOINT_SEQUENCE, 0, 0, RecordSerializer.serialize(checkpoint.begin())));
            frames.add(format.frame(CHECKPOINT_DATA, CHECKPOINT_SEQUENCE, 0, 0, ByteBuffer.wrap(cases[i])));
            frames.add(format.frame(CHECKPOINT_END, CHECKPOINT_SEQUENCE, 0, 0,
                                    RecordSerializer.serialize(new JournalRecord.CheckpointEnd(1, cases[i].length, (int) crc.getValue()))));
            frames.add(format.frame(JournalRecord.Type.CONFIRMED.code(), CHECKPOINT_SEQUENCE + 1, 0, 0,
                                    RecordSerializer.serialize(new JournalRecord.Confirmed(1))));
            JournalFiles.Read read = read(JournalFiles.concat(frames));
            assertThat(read.result.isCheckpointDamaged()).as(messages[i]).isTrue();
            assertThat(read.result.message()).contains(messages[i]);
            assertThat(read.records()).hasSize(1);
        }

        // counts or checksum that differ
        byte[] items = { 3, 1, 5 };
        CRC32C crc = new CRC32C();
        crc.update(items);
        int checksum = (int) crc.getValue();
        for (JournalRecord.CheckpointEnd end : List.of(new JournalRecord.CheckpointEnd(2, 3, checksum),
                                                       new JournalRecord.CheckpointEnd(1, 4, checksum),
                                                       new JournalRecord.CheckpointEnd(1, 3, checksum + 1)))
        {
            List<ByteBuffer> frames = new ArrayList<>();
            frames.add(format.headerBytes());
            frames.add(format.frame(CHECKPOINT, CHECKPOINT_SEQUENCE, 0, 0, RecordSerializer.serialize(checkpoint.begin())));
            frames.add(format.frame(CHECKPOINT_DATA, CHECKPOINT_SEQUENCE, 0, 0, ByteBuffer.wrap(items)));
            frames.add(format.frame(CHECKPOINT_END, CHECKPOINT_SEQUENCE, 0, 0, RecordSerializer.serialize(end)));
            JournalFiles.Read read = read(JournalFiles.concat(frames));
            assertThat(read.result.isCheckpointDamaged()).as("%s", end).isTrue();
            assertThat(read.result.message()).contains("not what its end says");
        }
    }

    @Test
    public void testSequencesOutOfOrder() throws IOException
    {
        JournalFiles.Written written = write(header, JournalSamples.emptiestCheckpoint(),
                                             entries(CHECKPOINT_SEQUENCE, JournalSamples.emptiest().subList(0, 3)));
        List<JournalRecord> records = JournalSamples.emptiest().subList(0, 3);
        // a hole
        assertDamaged(written, List.of(entry(CHECKPOINT_SEQUENCE + 2, records.get(1))),
                      "Sequence " + (CHECKPOINT_SEQUENCE + 2) + " where " + (CHECKPOINT_SEQUENCE + 1) + " is expected");
        // a sequence repeated
        assertDamaged(written, List.of(entry(CHECKPOINT_SEQUENCE + 1, records.get(0)), entry(CHECKPOINT_SEQUENCE + 1, records.get(1))),
                      "Sequence " + (CHECKPOINT_SEQUENCE + 1) + " where " + (CHECKPOINT_SEQUENCE + 2) + " is expected");
        // a part of a checkpoint after it
        List<ByteBuffer> frames = frames(written).subList(0, written.checkpointFrames + 1);
        frames = new ArrayList<>(frames);
        frames.add(written.format.frame(CHECKPOINT, CHECKPOINT_SEQUENCE + 1, CHECKPOINT_SEQUENCE, 0,
                                        RecordSerializer.serialize(JournalSamples.emptiestCheckpoint().begin())));
        JournalFiles.Read read = read(JournalFiles.concat(frames));
        assertThat(read.status()).isEqualTo(Status.DAMAGED);
        assertThat(read.result.message()).contains("A part of a checkpoint after the checkpoint");

        // the first record is not a checkpoint, or not of the sequence of the header
        frames = new ArrayList<>();
        frames.add(written.format.headerBytes());
        frames.add(written.format.frame(entry(CHECKPOINT_SEQUENCE + 1, records.get(0))));
        read = read(JournalFiles.concat(frames));
        assertThat(read.result.isCheckpointDamaged()).isTrue();
        assertThat(read.result.message()).contains("its first frame has sequence " + (CHECKPOINT_SEQUENCE + 1));
        assertThat(read.records()).hasSize(1);
        frames.set(1, written.format.frame(JournalRecord.Type.CONFIRMED.code(), CHECKPOINT_SEQUENCE, CHECKPOINT_SEQUENCE - 1, 0,
                                           RecordSerializer.serialize(new JournalRecord.Confirmed(1))));
        read = read(JournalFiles.concat(frames));
        assertThat(read.result.isCheckpointDamaged()).isTrue();
        assertThat(read.result.message()).contains("not the start of a checkpoint");
        // another record inside the checkpoint
        frames = frames(written);
        frames.add(2, written.format.frame(JournalRecord.Type.CONFIRMED.code(), CHECKPOINT_SEQUENCE, CHECKPOINT_SEQUENCE - 1, 0,
                                           RecordSerializer.serialize(new JournalRecord.Confirmed(1))));
        read = read(JournalFiles.concat(frames));
        assertThat(read.result.isCheckpointDamaged()).isTrue();
        assertThat(read.result.message()).contains("a record of type CONFIRMED inside it");
        assertThat(read.records()).isEqualTo(written.records);
    }

    @Test
    public void testDurableSequenceBelowItsRecord() throws IOException
    {
        JournalFormat format = new JournalFormat(header);
        ByteBuffer begin = RecordSerializer.serialize(JournalSamples.emptiestCheckpoint().begin());
        for (long durable : new long[]{ CHECKPOINT_SEQUENCE, -1 })
        {
            JournalFiles.Read read = read(JournalFiles.concat(List.of(format.headerBytes(),
                                                                      format.frame(CHECKPOINT, CHECKPOINT_SEQUENCE, durable, 0, begin))));
            assertThat(read.result.isCheckpointDamaged()).isTrue();
        }
        JournalFiles.Written written = write(header, JournalSamples.emptiestCheckpoint(), List.of());
        List<ByteBuffer> frames = frames(written);
        frames.add(format.frame(JournalRecord.Type.CONFIRMED.code(), CHECKPOINT_SEQUENCE + 1, CHECKPOINT_SEQUENCE + 1, 0,
                                RecordSerializer.serialize(new JournalRecord.Confirmed(1))));
        JournalFiles.Read read = read(JournalFiles.concat(frames));
        assertThat(read.status()).isEqualTo(Status.DAMAGED);
        assertThat(read.result.message()).contains("says sequence " + (CHECKPOINT_SEQUENCE + 1) + " was durable");
        // the frames of a checkpoint never say that it is durable
        assertThatThrownBy(() -> format.checkpoint(5, 5, 0, JournalSamples.emptiestCheckpoint(), f -> {}))
        .hasMessageContaining("Durable sequence 5 for checkpoint 5");
    }

    /**
     * Each new file has a salt of its own, which its text does not show.
     */
    @Test
    public void testSaltOfNewFiles() throws IOException
    {
        JournalHeader first = JournalHeader.forNewFile(FormatVersion.V1_0, JournalSamples.TABLE, JournalSamples.NONCE, JournalSamples.NONCE, 1, 1, 1);
        JournalHeader second = JournalHeader.forNewFile(FormatVersion.V1_0, JournalSamples.TABLE, JournalSamples.NONCE, JournalSamples.NONCE, 1, 1, 1);
        assertThat(first.salt()).isNotEqualTo(second.salt());
        assertThat(first).isNotEqualTo(second);
        assertThat(first.toString()).isEqualTo(second.toString())
                                    .doesNotContain("salt")
                                    .doesNotContain(Long.toString(first.salt()));
        JournalFiles.Read read = read(write(first, JournalSamples.emptiestCheckpoint(), List.of()).content);
        assertThat(read.result.header()).isEqualTo(first);
        assertThat(read.result.toString()).doesNotContain(Long.toString(first.salt()));
    }

    @Test
    public void testHeaderDomain()
    {
        assertThatThrownBy(() -> header(1, 0, 0)).hasMessageContaining("Sequences start at 1");
        assertThatThrownBy(() -> new JournalHeader(FormatVersion.V1_0, JournalSamples.TABLE, JournalSamples.NONCE, JournalSamples.NONCE, 0,
                                                   JournalHeader.MAX_BOOT_COUNTER + 1, 1, 0))
        .hasMessageContaining("boot counter");
        assertThatThrownBy(() -> new JournalHeader(FormatVersion.V1_0, JournalSamples.TABLE, JournalSamples.NONCE, "", 0, 0, 1, 0))
        .hasMessageContaining("Not 16 bytes");
        assertThatThrownBy(() -> new JournalHeader(FormatVersion.V1_0, JournalSamples.TABLE, JournalSamples.NONCE, "ab".repeat(17), 0, 0, 1, 0))
        .hasMessageContaining("Not 16 bytes");
        assertThatThrownBy(() -> new JournalHeader(FormatVersion.V1_0, JournalSamples.TABLE, "00", JournalSamples.NONCE, 0, 0, 1, 0))
        .hasMessageContaining("Not 16 bytes");
        assertThatThrownBy(() -> new JournalEntry(1, 1, 0, new JournalRecord.Confirmed(1))).hasMessageContaining("Durable sequence");
    }

    /**
     * A frame whose checksums are right but whose payload is not a record is damage, not a torn tail.
     */
    @Test
    public void testMalformedPayloadIsDamage() throws IOException
    {
        JournalFiles.Written written = write(header, JournalSamples.emptiestCheckpoint(), List.of());
        List<ByteBuffer> frames = frames(written);
        frames.add(written.format.frame(JournalRecord.Type.RETIRED.code(), CHECKPOINT_SEQUENCE + 1, 0, 0, ByteBuffer.wrap(new byte[]{ 9 })));
        JournalFiles.Read read = read(JournalFiles.concat(frames));
        assertThat(read.status()).isEqualTo(Status.DAMAGED);
        assertThat(read.records()).isEmpty();
        assertThat(read.result.message()).contains("cannot be read").contains("past the end");
    }

    /**
     * A length that its checksum covers is trusted; one above the limit, or past the end of the file, ends the file
     * without allocating memory for it. A record above the limit is not written.
     */
    @Test
    public void testLengths() throws IOException
    {
        JournalFiles.Written written = write(header, JournalSamples.emptiestCheckpoint(), List.of());
        for (int length : new int[]{ Integer.MAX_VALUE, JournalFormat.MAX_PAYLOAD_BYTES + 1, JournalFormat.MAX_PAYLOAD_BYTES, -1 })
        {
            ByteBuffer frame = ByteBuffer.allocate(64);
            frame.putInt(length).put((byte) JournalRecord.Type.CONFIRMED.code()).putLong(CHECKPOINT_SEQUENCE + 1)
                 .putLong(CHECKPOINT_SEQUENCE).putLong(0);
            frame.putInt(JournalFormat.crc(seed(written), frame, 0, JournalFormat.FRAME_HEAD_BYTES));
            frame.position(0);
            List<ByteBuffer> frames = frames(written);
            frames.add(frame);
            JournalFiles.Read read = read(JournalFiles.concat(frames));
            assertThat(read.status()).as("length %d", length).isEqualTo(Status.TORN_TAIL);
            assertThat(read.records()).isEmpty();
        }
        // the largest payload is read
        byte[] largest = new byte[JournalFormat.MAX_PAYLOAD_BYTES];
        JournalRecord unknown = new JournalRecord.Unknown(100, ByteBuffer.wrap(largest));
        JournalFiles.Read read = read(write(header, JournalSamples.emptiestCheckpoint(), entries(CHECKPOINT_SEQUENCE, List.of(unknown))).content);
        assertThat(read.status()).isEqualTo(Status.COMPLETE);
        assertThat(read.records()).extracting(JournalEntry::record).containsExactly(unknown);
        // one more byte is not written
        JournalEntry above = new JournalEntry(2, 1, 0, new JournalRecord.Unknown(100, ByteBuffer.allocate(JournalFormat.MAX_PAYLOAD_BYTES + 1)));
        assertThatThrownBy(() -> written.format.frame(above)).isInstanceOf(RecordTooLargeException.class);
    }

    @Test
    public void testDamagedHeader() throws IOException
    {
        byte[] content = everyType(header).content;
        assertHeaderDamaged(new byte[0], "shorter than a header");
        byte[] magic = content.clone();
        magic[0] = 'X';
        assertHeaderDamaged(magic, "not the magic of a journal");
        byte[] version = content.clone();
        version[8] = 0;
        version[9] = 0;
        assertHeaderDamaged(version, "header version 0");
        byte[] length = content.clone();
        length[10] = 0;
        length[11] = 20;
        assertHeaderDamaged(length, "a header length of 20");
        // a header of version 1 is exactly 96 bytes
        length[11] = 104;
        assertHeaderDamaged(length, "a header length of 104 in version 1");
        byte[] crc = content.clone();
        crc[20] ^= 1;
        assertHeaderDamaged(crc, "its checksum differs");
        // the checksum covers the salt
        byte[] salt = content.clone();
        salt[JournalFormat.HEADER_BYTES - 5] ^= 1;
        assertHeaderDamaged(salt, "its checksum differs");
    }

    /**
     * A frame is valid only in its own file: a frame of another file, a valid one, is not read as a record of this one.
     */
    @Test
    public void testFrameOfAnotherFile() throws IOException
    {
        JournalFiles.Written written = everyType(header);
        JournalHeader other = new JournalHeader(FormatVersion.V1_0, header.tableId(), header.nonce(), header.definitionHash(),
                                                header.fileNumber() + 1, header.bootCounter(), header.checkpointSequence(), header.salt());
        JournalFiles.Written foreign = everyType(other);
        List<ByteBuffer> frames = frames(written);
        int last = frames.size() - 1;
        frames.set(last - 1, frames(foreign).get(last - 1));
        JournalFiles.Read read = read(JournalFiles.concat(frames));
        // the last record says that the foreign one was durable
        assertThat(read.status()).isEqualTo(Status.DAMAGED);
        assertThat(read.records()).isEqualTo(written.records.subList(0, written.records.size() - 2));
        frames.remove(last);
        read = read(JournalFiles.concat(frames));
        assertThat(read.status()).isEqualTo(Status.TORN_TAIL);
        assertThat(read.result.droppedRecords()).isZero();
    }

    /**
     * A record cut by a crash, whose payload carries the bytes of a frame in a string: the bytes of that frame are not
     * read as a record that proves damage, whether its checksums are those of another file or of this one, because the
     * search starts at the end that the cut record claims.
     */
    @Test
    public void testFrameInsideAString() throws IOException
    {
        for (boolean ofThisFile : new boolean[]{ false, true })
        {
            JournalFormat format = new JournalFormat(header);
            byte[] forged = forgedFrame(ofThisFile ? format.headerBytes().getInt(JournalFormat.HEADER_BYTES - 4) : 0, ofThisFile);
            // one of the paddings puts the frame at a multiple of 8 bytes
            for (int pad = 0; pad < JournalFormat.ALIGNMENT; pad++)
            {
                Map<String, String> options = new LinkedHashMap<>();
                options.put("a", "x".repeat(pad));
                options.put("b", new String(forged, StandardCharsets.US_ASCII));
                IndexDefinition document = new IndexDefinition("doc_idx", JournalSamples.NONCE, options);
                Generation generation = new Generation(1, Generation.State.BUILDING, document, List.of(), Map.of(), FormatVersion.V1_0);
                JournalFiles.Written written = write(header, JournalSamples.emptiestCheckpoint(),
                                                     entries(CHECKPOINT_SEQUENCE, List.of(new JournalRecord.GenerationChange(1, generation))));
                for (int cut = 8; cut <= 24; cut += 8)
                {
                    JournalFiles.Read read = read(Arrays.copyOf(written.content, written.content.length - cut));
                    assertThat(read.status()).as("pad %d, cut %d", pad, cut).isEqualTo(Status.TORN_TAIL);
                    assertThat(read.records()).isEmpty();
                    assertThat(read.result.droppedRecords()).isZero();
                }
            }
        }
    }

    /**
     * @return the bytes of a frame, all of them ASCII, of a record that says a high sequence was durable
     */
    private static byte[] forgedFrame(int seed, boolean seeded)
    {
        for (long clock = 0; ; clock++)
        {
            ByteBuffer frame = ByteBuffer.allocate(40);
            frame.putInt(1).put((byte) JournalRecord.Type.CONFIRMED.code()).putLong(0x7f7fL).putLong(0x7f00L).putLong(clock);
            frame.putInt(seeded ? JournalFormat.crc(seed, frame, 0, 29) : plainCrc(frame, 29));
            frame.put((byte) 1);
            frame.putInt(seeded ? JournalFormat.crc(seed, frame, 0, 34) : plainCrc(frame, 34));
            boolean ascii = true;
            for (byte b : frame.array())
                ascii &= b >= 0;
            if (ascii)
                return frame.array();
        }
    }

    private static int plainCrc(ByteBuffer bytes, int length)
    {
        CRC32C crc = new CRC32C();
        crc.update(bytes.array(), 0, length);
        return (int) crc.getValue();
    }

    /**
     * The search for valid frames after an invalid one computes checksums over a bounded number of bytes per byte of
     * the file, also when the file holds heads whose checksum is right and that claim the rest of the file.
     */
    @Test
    public void testSearchIsLinear() throws IOException
    {
        JournalFiles.Written written = write(header, JournalSamples.emptiestCheckpoint(), List.of());
        int seed = seed(written);
        int region = 4 << 20;
        ByteBuffer heads = ByteBuffer.allocate(region);
        for (int offset = 0; offset + 40 < region; offset += 40)
        {
            int payload = region - offset - JournalFormat.FRAME_OVERHEAD_BYTES - 8;
            heads.putInt(offset, payload).put(offset + 4, (byte) JournalRecord.Type.BUILT.code())
                 .putLong(offset + 5, CHECKPOINT_SEQUENCE + 1).putLong(offset + 13, 1).putLong(offset + 21, 0);
            heads.putInt(offset + 29, JournalFormat.crc(seed, heads, offset, offset + 29));
        }
        List<ByteBuffer> frames = frames(written);
        // an invalid frame, then the heads
        frames.add(ByteBuffer.allocate(8));
        frames.add(heads);
        byte[] content = JournalFiles.concat(frames);
        JournalFiles.Read read = read(content);
        assertThat(read.status()).isEqualTo(Status.TORN_TAIL);
        assertThat(read.result.checksummedBytes()).isLessThan(5L * content.length);

        // the same at every multiple of 8 bytes, invalid heads
        byte[] noise = new byte[region];
        new java.util.Random(1).nextBytes(noise);
        frames = frames(written);
        frames.add(ByteBuffer.wrap(noise));
        content = JournalFiles.concat(frames);
        read = read(content);
        assertThat(read.status()).isEqualTo(Status.TORN_TAIL);
        assertThat(read.result.checksummedBytes()).isLessThan(5L * content.length);
    }

    @Test
    public void testRandomFiles() throws IOException
    {
        for (long seed = 0; seed < 30; seed++)
        {
            JournalSamples.RandomRecords random = new JournalSamples.RandomRecords(seed);
            Checkpoint checkpoint = random.checkpoint();
            List<JournalRecord> records = new ArrayList<>();
            for (int i = 0; i < 200; i++)
                records.add(random.next());
            JournalHeader randomHeader = header(1, (int) seed, (seed + 1) * 1000);
            JournalFiles.Written written = write(randomHeader, checkpoint, entries((seed + 1) * 1000, records));
            JournalFiles.Read read = read(written.content);
            assertThat(read.status()).as("seed %d", seed).isEqualTo(Status.COMPLETE);
            assertThat(read.entries).as("seed %d", seed).isEqualTo(written.all());
            assertThat(read.checkpoint()).as("seed %d", seed).isEqualTo(checkpoint);
        }
    }

    /**
     * A machine crash after some records were synced and others were not: whatever the crash keeps of the unsynced
     * writes, the synced records are read, and the end is complete or torn, never damage.
     */
    @Test
    public void testMachineCrashes() throws IOException
    {
        FileSystem real = FileSystems.jimfs();
        List<JournalRecord> records = JournalSamples.everyType();
        JournalFiles.Written written = write(header, JournalSamples.checkpoint(), List.of());
        Set<Status> statuses = EnumSet.noneOf(Status.class);
        int lost = 0;
        for (int seed = 0; seed < 300; seed++)
        {
            Path directory = Files.createDirectory(real.getPath("/" + seed));
            FaultyFileSystem disk = FaultyFileSystem.create(real, new FileFaults());
            Path file = disk.getPath(directory.toString()).resolve("1.log");
            int synced = seed % records.size();
            List<JournalEntry> entries = new ArrayList<>();
            try (FileChannel channel = FileChannel.open(file, CREATE_NEW, WRITE))
            {
                channel.write(ByteBuffer.wrap(written.content));
                for (int i = 0; i < records.size(); i++)
                {
                    long sequence = CHECKPOINT_SEQUENCE + 1 + i;
                    long durable = i <= synced ? sequence - 1 : CHECKPOINT_SEQUENCE + 1 + synced;
                    JournalEntry entry = new JournalEntry(sequence, durable, i, records.get(i));
                    entries.add(entry);
                    channel.write(written.format.frame(entry));
                    if (i == synced)
                        channel.force(false);
                }
            }
            disk.tornCrash(disk.getPath(directory.toString()), seed).restore();
            try (FileChannel channel = FileChannel.open(real.getPath(directory.toString(), "1.log"), READ))
            {
                JournalFiles.Read read = JournalFiles.read(channel);
                assertThat(read.status()).as("seed %d: %s", seed, read).isIn(Status.COMPLETE, Status.TORN_TAIL);
                assertThat(read.result.isCheckpointDamaged()).isFalse();
                assertThat(read.records().size()).as("seed %d", seed).isGreaterThan(synced);
                assertThat(read.records()).isEqualTo(entries.subList(0, read.records().size()));
                statuses.add(read.status());
                if (read.records().size() < entries.size())
                    lost++;
            }
        }
        assertThat(statuses).containsExactlyInAnyOrder(Status.COMPLETE, Status.TORN_TAIL);
        assertThat(lost).isGreaterThan(30);
    }

    /**
     * A frame forged in a string of a definition, with every field of the header known but its salt, is not valid in the
     * file: neither after a damaged frame of the checkpoint, where it would be applied as the next record, nor in a
     * record whose head did not reach the disk, where it would turn a torn tail into damage. With the salt known, both
     * would succeed.
     */
    @Test
    public void testForgedFramesNeedTheSalt() throws IOException
    {
        // sequences below 128, so that the frames forged are ASCII
        long checkpointSequence = 50;
        JournalHeader header = JournalSamples.header(1, 0, checkpointSequence);
        int realSeed = new JournalFormat(header).headerBytes().getInt(JournalFormat.HEADER_BYTES - 4);
        JournalHeader guessed = new JournalHeader(header.format(), header.tableId(), header.nonce(), header.definitionHash(),
                                                  header.fileNumber(), header.bootCounter(), header.checkpointSequence(), 0);
        int guessedSeed = new JournalFormat(guessed).headerBytes().getInt(JournalFormat.HEADER_BYTES - 4);
        for (boolean saltKnown : new boolean[]{ false, true })
        {
            int seed = saltKnown ? realSeed : guessedSeed;

            // a settings record that disables the index, as the record after the checkpoint
            // disabled, reads disabled, builds paused, no overrides, format 1.0, and fields of a later minor
            byte[] settings = forged(seed, JournalRecord.Type.SETTINGS.code(), checkpointSequence + 1, checkpointSequence,
                                     new byte[]{ 1, 1, 1, 0, 1, 0, 'A', 'A', 'A', 'A', 'A' });
            JournalFiles.Written written = null;
            for (int pad = 0; written == null; pad++)
            {
                Checkpoint checkpoint = new Checkpoint(0, 2, 0, List.of(withOption(pad, settings, Generation.State.SERVING)), List.of(), 0,
                                                       List.of(), List.of(), List.of(), null,
                                                       new Settings(false, false, false, Map.of(), FormatVersion.V1_0), List.of(), List.of());
                JournalFiles.Written candidate = write(header, checkpoint, entries(checkpointSequence, List.of(new JournalRecord.Confirmed(5))));
                if (indexOf(candidate.content, settings) % JournalFormat.ALIGNMENT == 0)
                    written = candidate;
            }
            byte[] damaged = written.content.clone();
            damaged[(int) (long) written.ends.get(1) + 6] ^= 1;
            JournalFiles.Read read = read(damaged);
            assertThat(read.result.isCheckpointDamaged()).isTrue();
            if (saltKnown)
                assertThat(read.records()).extracting(JournalEntry::record).hasOnlyElementsOfType(JournalRecord.SettingsChange.class);
            else
                assertThat(read.records()).isEqualTo(written.records);

            // a record that proves a high sequence durable, inside a record whose head was lost
            byte[] proof = forged(seed, JournalRecord.Type.CONFIRMED.code(), checkpointSequence + 70, checkpointSequence + 50,
                                  new byte[]{ 1, 'A', 'A', 'A', 'A', 'A', 'A', 'A', 'A', 'A', 'A' });
            written = null;
            for (int pad = 0; written == null; pad++)
            {
                List<JournalRecord> records = List.of(new JournalRecord.Confirmed(1),
                                                      new JournalRecord.GenerationChange(1, withOption(pad, proof, Generation.State.BUILDING)));
                JournalFiles.Written candidate = write(header, JournalSamples.emptiestCheckpoint(), entries(checkpointSequence, records));
                if (indexOf(candidate.content, proof) % JournalFormat.ALIGNMENT == 0)
                    written = candidate;
            }
            damaged = written.content.clone();
            Arrays.fill(damaged, written.recordStart(1), written.recordStart(1) + 40, (byte) 0);
            read = read(damaged);
            assertThat(read.status()).as("salt known: %s", saltKnown).isEqualTo(saltKnown ? Status.DAMAGED : Status.TORN_TAIL);
            assertThat(read.records()).isEqualTo(written.records.subList(0, 1));
        }
    }

    /**
     * @return the bytes of a frame with the seed, all of them below 0x80 so that a string in UTF-8 holds them as they are;
     * the payload is of a length that leaves no padding
     */
    private static byte[] forged(int seed, int type, long sequence, long durable, byte[] payload)
    {
        int length = JournalFormat.FRAME_HEAD_BYTES + 4 + payload.length + 4;
        assertThat(length % JournalFormat.ALIGNMENT).isZero();
        for (long clock = 0; ; clock++)
        {
            ByteBuffer frame = ByteBuffer.allocate(length);
            frame.putInt(payload.length).put((byte) type).putLong(sequence).putLong(durable).putLong(clock);
            frame.putInt(JournalFormat.crc(seed, frame, 0, JournalFormat.FRAME_HEAD_BYTES));
            frame.put(payload);
            frame.putInt(JournalFormat.crc(seed, frame, 0, frame.position()));
            boolean ascii = true;
            for (byte b : frame.array())
                ascii &= b >= 0;
            if (ascii)
                return frame.array();
        }
    }

    private static Generation withOption(int pad, byte[] frame, Generation.State state)
    {
        Map<String, String> options = new LinkedHashMap<>();
        options.put("a", "x".repeat(pad));
        options.put("b", new String(frame, StandardCharsets.US_ASCII));
        return new Generation(1, state, new IndexDefinition("doc_idx", JournalSamples.NONCE, options), List.of(), Map.of(), FormatVersion.V1_0);
    }

    private static int indexOf(byte[] content, byte[] part)
    {
        outer:
        for (int i = 0; i + part.length <= content.length; i++)
        {
            for (int j = 0; j < part.length; j++)
            {
                if (content[i + j] != part[j])
                    continue outer;
            }
            return i;
        }
        throw new AssertionError("Not found");
    }

    /**
     * Reading an item of the largest size, of the shapes that make the most objects from its bytes, allocates a bounded
     * multiple of it.
     */
    @Test
    public void testMemoryOfTheLargestItems() throws IOException
    {
        Settings settings = new Settings(false, false, false, Map.of(), FormatVersion.V1_0);
        List<SSTableId> ids = new ArrayList<>();
        for (int i = 0; i < 500_000; i++)
            ids.add(new UnknownSSTableId(3, ByteBuffer.allocate(0)));
        TruncateMarker marker = new TruncateMarker(TruncateMarker.Step.STARTED, 0, List.of(new TruncatedSSTables("", ids)));
        Map<String, String> options = new LinkedHashMap<>();
        for (int i = 0; i < 170_000; i++)
            options.put(Integer.toString(i, 36), "");
        Generation generation = new Generation(1, Generation.State.SERVING, new IndexDefinition("d", JournalSamples.NONCE, options),
                                               List.of(), Map.of(), FormatVersion.V1_0);
        List<Long> replaces = new ArrayList<>();
        // numbers of two bytes, each a new object
        for (int i = 0; i < 500_000; i++)
            replaces.add(128L + i % 16_000);
        Shard shard = new Shard(1, 1, JournalSamples.range(0, 1), "", 1, "", c(Shard.State.SERVING), replaces, null, false, 0);
        // UUID ids, the default kind
        TruncateMarker uuids = new TruncateMarker(TruncateMarker.Step.STARTED, 0, List.of(new TruncatedSSTables("", TransactionPartsTest.uuids(0, 58_000))));
        // open transactions: gaps of no range, one per target, entries of no range
        List<Gap> gaps = new ArrayList<>();
        for (int i = 0; i < 150_000; i++)
            gaps.add(new Gap(Target.shard(1 + i), List.of()));
        OpenTransaction flush = new OpenTransaction(1, new JournalRecord.Flush(JournalSamples.TRANSACTION, 1, List.of(), gaps));
        List<PendingEntry> entries = new ArrayList<>();
        for (int i = 0; i < 95_000; i++)
            entries.add(new PendingEntry(Target.shard(1), List.of(), null, c(PendingEntry.Mode.PLAIN), c(PendingEntry.Cause.GAP),
                                         c(PendingEntry.Report.INCOMPLETE), 0));
        OpenTransaction drop = new OpenTransaction(1, new JournalRecord.Drop(JournalSamples.TRANSACTION, List.of(), entries));
        List<Checkpoint> checkpoints = List.of(new Checkpoint(0, 0, 0, List.of(), List.of(), 0, List.of(), List.of(), List.of(), marker, settings, List.of(), List.of()),
                                               new Checkpoint(0, 0, 0, List.of(generation), List.of(), 0, List.of(), List.of(), List.of(), null, settings, List.of(), List.of()),
                                               new Checkpoint(0, 0, 0, List.of(), List.of(shard), 0, List.of(), List.of(), List.of(), null, settings, List.of(), List.of()),
                                               new Checkpoint(0, 0, 0, List.of(), List.of(), 0, List.of(), List.of(), List.of(), uuids, settings, List.of(), List.of()),
                                               new Checkpoint(0, 0, 0, List.of(), List.of(), 0, List.of(), List.of(), List.of(), null, settings, List.of(flush), List.of()),
                                               new Checkpoint(0, 0, 0, List.of(), List.of(), 0, List.of(), List.of(), List.of(), null, settings, List.of(drop), List.of()));
        // in units of the largest item, measured on JDK 21 at 18.3, 21.8, 18.2, 139.4 (a UUID id formats its text when
        // it is built), 57.4 and 43.4
        int[] bounds = { 32, 32, 32, 160, 72, 64 };
        com.sun.management.ThreadMXBean threads = (com.sun.management.ThreadMXBean) java.lang.management.ManagementFactory.getThreadMXBean();
        for (int c = 0; c < checkpoints.size(); c++)
        {
            Checkpoint checkpoint = checkpoints.get(c);
            JournalFiles.Written written = write(header, checkpoint, List.of());
            long item = 0;
            for (JournalRecord.CheckpointItem i : checkpoint.items())
                item = Math.max(item, RecordSerializer.serializeItem(i).remaining());
            assertThat(checkpoint.items()).hasSize(1);
            assertThat(item).isGreaterThan(JournalFormat.MAX_ITEM_BYTES - 100_000).isLessThanOrEqualTo(JournalFormat.MAX_ITEM_BYTES);
            Path path = Files.createTempFile("journal", ".log");
            try
            {
                Files.write(path, written.content);
                try (FileChannel channel = FileChannel.open(path, READ))
                {
                    long before = threads.getThreadAllocatedBytes(Thread.currentThread().getId());
                    JournalFileReader.Result result = JournalFileReader.read(channel, JournalSamples.PARTITIONER, entry -> {});
                    long allocated = threads.getThreadAllocatedBytes(Thread.currentThread().getId()) - before;
                    assertThat(result.status()).isEqualTo(Status.COMPLETE);
                    assertThat(allocated).as("%s", checkpoint.items().get(0).kind()).isLessThan((long) bounds[c] * JournalFormat.MAX_ITEM_BYTES);
                }
            }
            finally
            {
                Files.delete(path);
            }
        }
    }

    private void assertHeaderDamaged(byte[] content, String message) throws IOException
    {
        JournalFiles.Read read = read(content);
        assertThat(read.status()).isEqualTo(Status.DAMAGED);
        assertThat(read.result.header()).isNull();
        assertThat(read.entries).isEmpty();
        assertThat(read.result.message()).contains(message);
    }

    /**
     * Appends the entries to the checkpoint of the file and checks that the records before the first of them are read.
     */
    private void assertDamaged(JournalFiles.Written written, List<JournalEntry> entries, String message) throws IOException
    {
        List<ByteBuffer> frames = new ArrayList<>(frames(written).subList(0, written.checkpointFrames + 1));
        for (JournalEntry entry : entries)
            frames.add(written.format.frame(entry));
        JournalFiles.Read read = read(JournalFiles.concat(frames));
        assertThat(read.status()).isEqualTo(Status.DAMAGED);
        assertThat(read.result.message()).contains(message);
    }

    private static JournalEntry entry(long sequence, JournalRecord record)
    {
        return new JournalEntry(sequence, sequence - 1, 0, record);
    }

    private static ByteBuffer longer(ByteBuffer payload, int extra)
    {
        ByteBuffer longer = ByteBuffer.allocate(payload.remaining() + extra).put(payload.duplicate());
        for (int i = 0; i < extra; i++)
            longer.put((byte) 7);
        longer.flip();
        return longer;
    }

    private static int seed(JournalFiles.Written written)
    {
        return written.format.headerBytes().getInt(JournalFormat.HEADER_BYTES - 4);
    }

    /**
     * @return the header, then each frame of the file
     */
    private static List<ByteBuffer> frames(JournalFiles.Written written)
    {
        List<ByteBuffer> frames = new ArrayList<>();
        long start = 0;
        for (long end : written.ends)
        {
            frames.add(ByteBuffer.wrap(Arrays.copyOfRange(written.content, (int) start, (int) end)));
            start = end;
        }
        return frames;
    }

    /**
     * @param header of any major: the records write major 1, which a writer refuses in a file of another major
     */
    private static JournalFiles.Written everyType(JournalHeader header)
    {
        List<JournalEntry> entries = entries(header.checkpointSequence(), JournalSamples.everyType());
        return JournalFiles.write(header, JournalSamples.checkpoint(), header.checkpointSequence() - 1, entries,
                                  header.format().major() == 1);
    }
}
