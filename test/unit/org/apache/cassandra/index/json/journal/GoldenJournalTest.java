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

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.utils.Hex;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Compares a journal file with a checkpoint and a record of every type with the bytes in a file, which are the format
 * of the journal, one field by line with its name. The file is changed by hand only: a failure shows what differs, and
 * a difference is a change of the format. A later release must still read the bytes of the file and find the same
 * records. The lines are those of {@link JournalDump}, a decoder written from the design, so the bytes also follow the
 * tables of the design.
 */
public class GoldenJournalTest
{
    private static final Path FILE = Paths.get("test/data/json-index/journal-1.0.txt");
    private static final long CHECKPOINT_SEQUENCE = 1000;

    @Test
    public void testBytes() throws Exception
    {
        assertThat(JournalDump.dump(written().content)).isEqualTo(golden());
    }

    @Test
    public void testRead() throws Exception
    {
        ByteArrayOutputStream content = new ByteArrayOutputStream();
        for (String line : golden())
            content.write(Hex.hexToBytes(line.substring(0, line.indexOf(" #"))));
        JournalFiles.Read read = JournalFiles.read(content.toByteArray());
        JournalFiles.Written written = written();
        assertThat(read.status()).isEqualTo(JournalFileReader.Status.COMPLETE);
        assertThat(read.result.header()).isEqualTo(header());
        assertThat(read.entries).isEqualTo(written.all());
        assertThat(read.checkpoint()).isEqualTo(JournalSamples.checkpoint());
        assertThat(read.result.unknownRecords()).isEqualTo(3);
        // a code and a kind of sstable id that this release does not know
        assertThat(golden()).contains("09 # cause", "03 # ids[0].kind");
        // the parts of a transaction, passed on as one record
        for (String part : new String[]{ "00", "01", "03", "04", "02" })
            assertThat(golden()).contains(part + " # part times 2, plus 1 when more parts follow");
        assertThat(read.records()).hasSize(written.records.size() - 3);
    }

    /**
     * The decoder written from the design reads random files whole, and finds their bytes.
     */
    @Test
    public void testRandomFilesFollowTheDesign()
    {
        for (long seed = 0; seed < 200; seed++)
        {
            JournalSamples.RandomRecords random = new JournalSamples.RandomRecords(seed);
            Checkpoint checkpoint = random.checkpoint();
            List<JournalRecord> records = new ArrayList<>();
            for (int i = (int) (seed % 40); i > 0; i--)
                records.add(random.next());
            JournalFiles.Written written = JournalFiles.write(JournalSamples.header(1, (int) seed, seed + 1), checkpoint,
                                                              JournalFiles.entries(seed + 1, records));
            StringBuilder hex = new StringBuilder();
            for (String line : JournalDump.dump(written.content))
                hex.append(line, 0, line.indexOf(" #"));
            assertThat(hex.toString()).as("seed %d", seed).isEqualTo(Hex.bytesToHex(written.content));
        }
    }

    /**
     * The decoder written from the design follows a checkpoint larger than a frame, whose items continue from one data
     * frame to the next.
     */
    @Test
    public void testLargeCheckpointFollowsTheDesign()
    {
        JournalSamples.RandomRecords random = new JournalSamples.RandomRecords(42);
        List<KnownSSTable> known = new ArrayList<>();
        List<Long> epochs = new ArrayList<>();
        for (int i = 0; i < 40_000; i++)
        {
            known.add(new KnownSSTable(new org.apache.cassandra.io.sstable.SequenceBasedSSTableId(i), i, JournalSamples.c(KnownSSTable.CheckKind.STATISTICS),
                                       "0badf00d", JournalSamples.token(i), JournalSamples.token(i + 1)));
            epochs.add((long) i * 1000);
        }
        Checkpoint checkpoint = new Checkpoint(1, 2, 3, List.of(), List.of(), 0, epochs, known, List.of(), null,
                                               new Settings(false, false, false, java.util.Map.of(), FormatVersion.V1_0), List.of(), List.of());
        List<JournalRecord> records = new ArrayList<>();
        for (int i = 0; i < 20; i++)
            records.add(random.next());
        JournalFiles.Written written = JournalFiles.write(header(), checkpoint, JournalFiles.entries(CHECKPOINT_SEQUENCE, records));
        assertThat(written.checkpointFrames).isGreaterThan(3);
        StringBuilder hex = new StringBuilder();
        List<String> lines = JournalDump.dump(written.content);
        for (String line : lines)
            hex.append(line, 0, line.indexOf(" #"));
        assertThat(hex.toString()).isEqualTo(Hex.bytesToHex(written.content));
        // a data frame that starts inside an item
        boolean continued = false;
        for (int i = 1; i < lines.size(); i++)
        {
            if (lines.get(i - 1).endsWith("# head checksum") && i > 5 && lines.get(i - 5).endsWith("# type checkpoint-data")
                && !lines.get(i).endsWith(".kind"))
                continued = true;
        }
        assertThat(continued).isTrue();
    }

    private static JournalHeader header()
    {
        return JournalSamples.header(1, 0, CHECKPOINT_SEQUENCE);
    }

    private static JournalFiles.Written written()
    {
        List<JournalRecord> records = new ArrayList<>(JournalSamples.everyType());
        // codes that a later minor format may add: a cause and a kind of sstable id
        records.add(new JournalRecord.Add(JournalSamples.TRANSACTION, CodedValue.of(PendingEntry.Cause.class, 9), List.of(),
                                          List.of()));
        records.add(new JournalRecord.Drop(JournalSamples.TRANSACTION,
                                           List.of(new UnknownSSTableId(3, ByteBuffer.wrap(new byte[]{ 1, 2, 3 }))),
                                           List.of()));
        // a transaction written in three parts
        records.addAll(RecordSerializer.split(new JournalRecord.Replace(JournalSamples.TRANSACTION,
                                                                        List.of(JournalSamples.SEQUENCE_ID, JournalSamples.ULID_ID, JournalSamples.SEQUENCE_ID),
                                                                        List.of()),
                                              48));
        // a gap whose ranges continue from a part to the next
        List<Range<Token>> ranges = List.of(JournalSamples.range(0, 1), JournalSamples.range(2, 3),
                                            JournalSamples.range(4, 5));
        records.addAll(RecordSerializer.split(new JournalRecord.Flush(JournalSamples.TRANSACTION, 5, List.of(),
                                                                      List.of(new Gap(Target.shard(2), ranges))),
                                              90));
        records.add(new JournalRecord.Unknown(200, ByteBuffer.wrap(new byte[]{ 1, 2, 3, 4, 5 })));
        return JournalFiles.write(header(), JournalSamples.checkpoint(), JournalFiles.entries(CHECKPOINT_SEQUENCE, records));
    }

    /**
     * @return the lines of the file, without those that start with {@code #}
     */
    private static List<String> golden() throws Exception
    {
        List<String> golden = new ArrayList<>();
        for (String line : Files.readAllLines(FILE, StandardCharsets.UTF_8))
        {
            if (!line.startsWith("#"))
                golden.add(line);
        }
        return golden;
    }
}
