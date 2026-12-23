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
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.journal.JournalFileReader.Status;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.UUIDBasedSSTableId;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.index.json.journal.JournalSamples.c;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The records of transactions too large for one frame, written in parts and read back as one transaction.
 */
public class TransactionPartsTest
{
    private static final long CHECKPOINT_SEQUENCE = 1000;
    private static final JournalHeader HEADER = JournalSamples.header(1, 0, CHECKPOINT_SEQUENCE);
    private static final TimeUUID TRANSACTION = JournalSamples.TRANSACTION;
    private static final TimeUUID OTHER = TimeUUID.fromBytes(0x0123456789ab1defL, 0x8000000000000001L);
    /**
     * The bytes that reading the compaction of 100,000 sstables may allocate: it measures 615 MiB on JDK 21, of which
     * about 480 MiB are the text that each UUID id formats when it is built.
     */
    private static final long MEMORY_BOUND = 720L << 20;

    /**
     * A major compaction of 14,400 sstables into as many, with UUID ids.
     */
    @Test
    public void testReplaceOfUuidIds() throws IOException
    {
        JournalRecord.Replace replace = new JournalRecord.Replace(TRANSACTION, uuids(0, 14_400), known(14_400, 14_400));
        assertReadBack(replace);
    }

    /**
     * A stream of 900 sstables, each with the 48 ranges that a node of the default 16 tokens owns with three replicas.
     */
    @Test
    public void testAddOfManySources() throws IOException
    {
        List<AddedSSTable> sstables = new ArrayList<>();
        for (KnownSSTable sstable : known(0, 900))
            sstables.add(new AddedSSTable(sstable, ranges(48), c(PendingEntry.Report.NOT_INDEXED)));
        assertReadBack(new JournalRecord.Add(TRANSACTION, c(PendingEntry.Cause.BOOTSTRAP), sstables, uuids(100, 10)));
    }

    /**
     * A drop of 20,000 sstables, each with an entry of its own.
     */
    @Test
    public void testDropOfManyIds() throws IOException
    {
        List<SSTableId> ids = uuids(0, 20_000);
        List<PendingEntry> entries = new ArrayList<>();
        for (SSTableId id : ids)
            entries.add(new PendingEntry(Target.generation(1), List.of(JournalSamples.range(0, 1)), id, null,
                                         c(PendingEntry.Cause.REPAIR), c(PendingEntry.Report.INCOMPLETE), 0));
        assertReadBack(new JournalRecord.Drop(TRANSACTION, ids, entries));
    }

    /**
     * A flush whose gaps, target by target, pass the size of a frame.
     */
    @Test
    public void testFlushOfManyGaps() throws IOException
    {
        List<Gap> gaps = new ArrayList<>();
        for (int i = 0; i < 40; i++)
            gaps.add(new Gap(Target.shard(i), ranges(1_536)));
        assertReadBack(new JournalRecord.Flush(TRANSACTION, 77, known(0, 100), gaps));
    }

    /**
     * A gap, and an added sstable, of 100,000 ranges each: the ranges of each continue from the end of a part to the
     * start of the next one.
     */
    @Test
    public void testElementOfManyRanges() throws IOException
    {
        List<Gap> gaps = List.of(new Gap(Target.shard(1), ranges(10)), new Gap(Target.shard(2), ranges(100_000)),
                                 new Gap(Target.shard(3), ranges(10)));
        JournalRecord.Flush flush = new JournalRecord.Flush(TRANSACTION, 7, known(0, 3), gaps);
        List<JournalRecord.TransactionRecord> parts = assertReadBack(flush);
        int holding = 0;
        int ranges = 0;
        for (JournalRecord.TransactionRecord part : parts)
        {
            for (Gap gap : ((JournalRecord.Flush) part).gaps())
            {
                if (gap.target().equals(Target.shard(2)))
                {
                    holding++;
                    ranges += gap.ranges().size();
                }
            }
        }
        assertThat(holding).isGreaterThan(1);
        assertThat(ranges).isEqualTo(100_000);

        List<AddedSSTable> sstables = List.of(added(0, 10), added(1, 100_000), added(2, 10));
        JournalRecord.Add add = new JournalRecord.Add(TRANSACTION, c(PendingEntry.Cause.REPAIR), sstables,
                                                      uuids(50, 2));
        parts = assertReadBack(add);
        holding = 0;
        for (JournalRecord.TransactionRecord part : parts)
        {
            for (AddedSSTable added : ((JournalRecord.Add) part).sstables())
            {
                if (added.sstable().equals(sstables.get(1).sstable()))
                    holding++;
            }
        }
        assertThat(holding).isGreaterThan(1);
    }

    /**
     * The part field is 0 for a transaction of one record; else the number of the part times 2, plus 1 when more parts
     * follow.
     */
    @Test
    public void testPartField() throws MalformedRecordException
    {
        JournalRecord.Replace whole = new JournalRecord.Replace(TRANSACTION, uuids(0, 1), List.of());
        assertThat(whole.isWhole()).isTrue();
        assertThat(RecordSerializer.serialize(whole).get(16)).isEqualTo((byte) 0);
        List<JournalRecord.TransactionRecord> parts = smallParts();
        assertThat(parts.size()).isGreaterThan(2);
        for (int i = 0; i < parts.size(); i++)
        {
            boolean isLast = i == parts.size() - 1;
            assertThat(parts.get(i).part()).isEqualTo(i);
            assertThat(parts.get(i).hasMore()).isEqualTo(!isLast);
            assertThat(RecordSerializer.serialize(parts.get(i)).get(16)).isEqualTo((byte) (2 * i + (isLast ? 0 : 1)));
        }
        int max = JournalRecord.TransactionRecord.MAX_PART;
        JournalRecord.Replace highest = new JournalRecord.Replace(TRANSACTION, max, true, uuids(0, 1), List.of());
        ByteBuffer payload = RecordSerializer.serialize(highest);
        assertThat(ByteBufferUtil.getArray(payload, 16, 5)).containsExactly(0xf0, 0x7f, 0xff, 0xff, 0xff);
        JournalRecord read = RecordSerializer.deserialize(JournalRecord.Type.REPLACE.code(), payload,
                                                          JournalSamples.PARTITIONER);
        assertThat(read).isEqualTo(highest);
        assertThatThrownBy(() -> new JournalRecord.Replace(TRANSACTION, max + 1, false, uuids(0, 1), List.of()))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new JournalRecord.Replace(TRANSACTION, -1, false, uuids(0, 1), List.of()))
            .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * The parts of a transaction are read from 0, in order, each with an element: a file whose transaction starts at a
     * later part, misses a part or repeats one is damaged, never a smaller transaction; and so are parts that do not
     * merge.
     */
    @Test
    public void testPartsInOrder() throws IOException
    {
        List<JournalRecord.TransactionRecord> parts = smallParts();
        assertThat(parts.size()).isGreaterThan(2);
        List<List<JournalRecord>> cases = new ArrayList<>();
        // starting at part 1
        cases.add(new ArrayList<>(parts.subList(1, parts.size())));
        // without part 1
        List<JournalRecord> records = new ArrayList<>(parts);
        records.remove(1);
        cases.add(records);
        // part 1 twice
        records = new ArrayList<>(parts);
        records.add(1, parts.get(1));
        cases.add(records);
        // the whole transaction again after its first part
        records = new ArrayList<>(parts);
        records.add(1, new JournalRecord.Replace(TRANSACTION, uuids(0, 1), List.of()));
        cases.add(records);
        // an empty first part, an empty last part
        cases.add(List.of(new JournalRecord.Replace(TRANSACTION, 0, true, List.of(), List.of()),
                          new JournalRecord.Replace(TRANSACTION, 1, false, uuids(0, 1), List.of())));
        cases.add(List.of(new JournalRecord.Replace(TRANSACTION, 0, true, uuids(0, 1), List.of()),
                          new JournalRecord.Replace(TRANSACTION, 1, false, List.of(), List.of())));
        // an element of the first list after one of the second
        cases.add(List.of(new JournalRecord.Replace(TRANSACTION, 0, true, List.of(), known(0, 1)),
                          new JournalRecord.Replace(TRANSACTION, 1, false, uuids(1, 1), List.of())));
        // another epoch
        cases.add(List.of(new JournalRecord.Flush(TRANSACTION, 0, true, 5, known(0, 1), List.of()),
                          new JournalRecord.Flush(TRANSACTION, 1, false, 6, known(1, 1), List.of())));
        // an sstable added twice, not at the end of a part and the start of the next
        JournalRecord.Add base = new JournalRecord.Add(TRANSACTION, c(PendingEntry.Cause.IMPORT), List.of(), List.of());
        cases.add(List.of(new JournalRecord.Add(TRANSACTION, 0, true, base.cause(), List.of(added(0, 1)), List.of()),
                          new JournalRecord.Add(TRANSACTION, 1, true, base.cause(), List.of(added(1, 1)), List.of()),
                          new JournalRecord.Add(TRANSACTION, 2, false, base.cause(), List.of(added(0, 1)), List.of())));
        // an added sstable that continues with another report
        AddedSSTable other = new AddedSSTable(added(0, 1).sstable(), ranges(1), c(PendingEntry.Report.INCOMPLETE));
        cases.add(List.of(new JournalRecord.Add(TRANSACTION, 0, true, base.cause(), List.of(added(0, 1)), List.of()),
                          new JournalRecord.Add(TRANSACTION, 1, false, base.cause(), List.of(other), List.of())));
        // a gap of a target twice, not at the end of a part and the start of the next
        Gap gap = new Gap(Target.shard(1), ranges(1));
        cases.add(List.of(new JournalRecord.Flush(TRANSACTION, 0, true, 5, List.of(), List.of(gap)),
                          new JournalRecord.Flush(TRANSACTION, 1, true, 5, List.of(),
                                                  List.of(new Gap(Target.shard(2), ranges(1)))),
                          new JournalRecord.Flush(TRANSACTION, 2, false, 5, List.of(), List.of(gap))));
        for (List<JournalRecord> transaction : cases)
        {
            JournalFiles.Written written = JournalFiles.write(HEADER, JournalSamples.emptiestCheckpoint(),
                                                              JournalFiles.entries(CHECKPOINT_SEQUENCE, transaction));
            JournalFiles.Read read = JournalFiles.read(written.content);
            assertThat(read.status()).as("%s", transaction).isEqualTo(Status.DAMAGED);
            assertThat(read.records()).isEmpty();
            assertThat(read.result.lastSequence()).isEqualTo(CHECKPOINT_SEQUENCE);
            assertThat(read.result.end()).isEqualTo(written.recordStart(0));
        }
        // nor does a record hold two gaps of a target, or two added sstables of an id
        assertThatThrownBy(() -> new JournalRecord.Flush(TRANSACTION, 5, List.of(), List.of(gap, gap)))
            .isInstanceOf(IllegalArgumentException.class);
        List<AddedSSTable> twice = List.of(added(0, 1), added(0, 2));
        assertThatThrownBy(() -> new JournalRecord.Add(TRANSACTION, base.cause(), twice, List.of()))
            .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * A transaction of one record may have empty lists: a flush that wrote nothing and has no gap.
     */
    @Test
    public void testEmptyTransactionOfOneRecord() throws IOException
    {
        JournalRecord.Flush flush = new JournalRecord.Flush(TRANSACTION, 5, List.of(), List.of());
        assertThat(flush.isWhole()).isTrue();
        assertThat(TransactionParts.split(flush)).containsExactly(flush);
        JournalFiles.Written written = JournalFiles.write(HEADER, JournalSamples.emptiestCheckpoint(),
                                                          JournalFiles.entries(CHECKPOINT_SEQUENCE, List.of(flush)));
        JournalFiles.Read read = JournalFiles.read(written.content);
        assertThat(read.status()).isEqualTo(Status.COMPLETE);
        assertThat(read.records()).isEqualTo(written.records);
    }

    /**
     * Parts that break a rule of the merge are damage as soon as the part that breaks it is read, whether the last part
     * follows, is missing, or is not valid with a valid frame after it; the parts before it are dropped.
     */
    @Test
    public void testPartsThatBreakARuleBeforeTheirLast() throws IOException
    {
        CodedValue<PendingEntry.Cause> cause = c(PendingEntry.Cause.IMPORT);
        AddedSSTable other = new AddedSSTable(added(0, 1).sstable(), ranges(1), c(PendingEntry.Report.INCOMPLETE));
        Gap gap = new Gap(Target.shard(1), ranges(1));
        List<List<JournalRecord>> cases = new ArrayList<>();
        // another epoch
        cases.add(List.of(new JournalRecord.Flush(TRANSACTION, 0, true, 5, known(0, 1), List.of()),
                          new JournalRecord.Flush(TRANSACTION, 1, true, 6, known(1, 1), List.of()),
                          new JournalRecord.Flush(TRANSACTION, 2, false, 5, known(2, 1), List.of())));
        // a gap target again, not as a continuation
        cases.add(List.of(new JournalRecord.Flush(TRANSACTION, 0, true, 5, List.of(), List.of(gap)),
                          new JournalRecord.Flush(TRANSACTION, 1, true, 5, List.of(),
                                                  List.of(new Gap(Target.shard(2), ranges(1)), gap)),
                          new JournalRecord.Flush(TRANSACTION, 2, false, 5, List.of(),
                                                  List.of(new Gap(Target.shard(3), ranges(1))))));
        // an element of the first list after one of the second
        cases.add(List.of(new JournalRecord.Flush(TRANSACTION, 0, true, 5, List.of(), List.of(gap)),
                          new JournalRecord.Flush(TRANSACTION, 1, true, 5, known(0, 1), List.of()),
                          new JournalRecord.Flush(TRANSACTION, 2, false, 5, known(1, 1), List.of())));
        // an added sstable that continues with another report
        cases.add(List.of(new JournalRecord.Add(TRANSACTION, 0, true, cause, List.of(added(0, 1)), List.of()),
                          new JournalRecord.Add(TRANSACTION, 1, true, cause, List.of(other), List.of()),
                          new JournalRecord.Add(TRANSACTION, 2, false, cause, List.of(added(1, 1)), List.of())));
        for (List<JournalRecord> parts : cases)
        {
            List<JournalRecord> whole = new ArrayList<>();
            whole.add(new JournalRecord.Confirmed(1));
            whole.addAll(parts);
            List<JournalRecord> withoutLast = whole.subList(0, 3);
            List<JournalRecord> invalidLast = new ArrayList<>(whole);
            invalidLast.add(new JournalRecord.Confirmed(2));
            for (List<JournalRecord> records : List.of(whole, withoutLast, invalidLast))
            {
                List<JournalEntry> entries = new ArrayList<>();
                for (int i = 0; i < records.size(); i++)
                {
                    long sequence = CHECKPOINT_SEQUENCE + 1 + i;
                    JournalRecord record = records.get(i);
                    entries.add(new JournalEntry(sequence, CHECKPOINT_SEQUENCE, JournalFiles.WALL_CLOCK, record));
                }
                JournalFiles.Written written = JournalFiles.write(HEADER, JournalSamples.emptiestCheckpoint(), entries);
                if (records == invalidLast)
                    written.content[written.recordStart(3) + 40] ^= 1;
                JournalFiles.Read read = JournalFiles.read(written.content);
                assertThat(read.status()).as("%s", records).isEqualTo(Status.DAMAGED);
                assertThat(read.records()).isEqualTo(entries.subList(0, 1));
                assertThat(read.result.end()).isEqualTo(written.recordStart(1));
                assertThat(read.result.droppedRecords()).isEqualTo(1);
                assertThat(read.result.highestDroppedSequence()).isEqualTo(CHECKPOINT_SEQUENCE + 2);
            }
        }
    }

    /**
     * A part that is not valid, followed by the valid parts that end the transaction: the transaction is not passed on,
     * and the file is torn at its first part, or damaged when a later frame says that the invalid one was durable.
     */
    @Test
    public void testInvalidMiddlePart() throws IOException
    {
        List<JournalRecord.TransactionRecord> parts = smallParts();
        assertThat(parts.size()).isGreaterThan(2);
        List<JournalRecord> records = new ArrayList<>();
        records.add(new JournalRecord.Confirmed(1));
        records.addAll(parts);
        records.add(new JournalRecord.Confirmed(2));
        for (boolean isProven : new boolean[]{ false, true })
        {
            List<JournalEntry> entries = new ArrayList<>();
            for (int i = 0; i < records.size(); i++)
            {
                long sequence = CHECKPOINT_SEQUENCE + 1 + i;
                long durable = isProven && i == records.size() - 1 ? sequence - 1 : CHECKPOINT_SEQUENCE;
                entries.add(new JournalEntry(sequence, durable, JournalFiles.WALL_CLOCK, records.get(i)));
            }
            JournalFiles.Written written = JournalFiles.write(HEADER, JournalSamples.emptiestCheckpoint(), entries);
            // a byte of the payload of part 1
            written.content[written.recordStart(2) + 40] ^= 1;
            JournalFiles.Read read = JournalFiles.read(written.content);
            assertThat(read.status()).isEqualTo(isProven ? Status.DAMAGED : Status.TORN_TAIL);
            assertThat(read.records()).isEqualTo(entries.subList(0, 1));
            assertThat(read.result.lastSequence()).isEqualTo(CHECKPOINT_SEQUENCE + 1);
            assertThat(read.result.end()).isEqualTo(written.recordStart(1));
            if (!isProven)
            {
                // part 0, then the valid frames after the invalid one
                assertThat(read.result.droppedRecords()).isEqualTo(records.size() - 2);
                assertThat(read.result.highestDroppedSequence()).isEqualTo(CHECKPOINT_SEQUENCE + records.size());
            }
        }
    }

    /**
     * An open transaction in parts in a checkpoint is one item per part, with the sequence of the transaction, and is
     * passed on as one item.
     */
    @Test
    public void testOpenTransactionInCheckpoint() throws IOException
    {
        JournalRecord.Replace replace = new JournalRecord.Replace(TRANSACTION, uuids(0, 14_400), known(14_400, 14_400));
        OpenTransaction open = new OpenTransaction(CHECKPOINT_SEQUENCE - 3, replace);
        JournalRecord.Drop drop = new JournalRecord.Drop(OTHER, uuids(0, 1), List.of());
        OpenTransaction small = new OpenTransaction(CHECKPOINT_SEQUENCE - 2, drop);
        Checkpoint checkpoint = checkpoint(List.of(open, small), List.of());
        List<JournalRecord.CheckpointItem> items = checkpoint.items();
        assertThat(items.size()).isGreaterThan(2);
        assertThat(items.get(items.size() - 1)).isEqualTo(JournalRecord.CheckpointItem.of(small));
        for (int i = 0; i < items.size() - 1; i++)
        {
            OpenTransaction part = (OpenTransaction) items.get(i).value();
            assertThat(part.sequence()).isEqualTo(CHECKPOINT_SEQUENCE - 3);
            assertThat(((JournalRecord.TransactionRecord) part.record()).part()).isEqualTo(i);
            int bytes = RecordSerializer.serializeItem(items.get(i)).remaining();
            assertThat(bytes).isLessThanOrEqualTo(JournalFormat.MAX_ITEM_BYTES);
        }
        JournalFiles.Written written = JournalFiles.write(HEADER, checkpoint, confirmed());
        JournalFiles.Read read = JournalFiles.read(written.content);
        assertThat(read.status()).isEqualTo(Status.COMPLETE);
        assertThat(read.result.isCheckpointDamaged()).isFalse();
        assertThat(read.checkpoint()).isEqualTo(checkpoint);
        assertThat(read.checkpoint().openTransactions()).hasSize(2);
        assertThat(read.entries).isEqualTo(written.all());
    }

    /**
     * Parts without their last one are a torn tail: the transaction does not hold, wherever the file ends.
     */
    @Test
    public void testTornAfterEveryPart() throws IOException
    {
        JournalRecord.Replace replace = new JournalRecord.Replace(TRANSACTION, uuids(0, 30_000), known(30_000, 30_000));
        List<JournalRecord.TransactionRecord> parts = TransactionParts.split(replace);
        assertThat(parts.size()).isGreaterThan(2);
        List<JournalRecord> records = new ArrayList<>();
        records.add(new JournalRecord.Confirmed(1));
        records.addAll(parts);
        JournalFiles.Written written = JournalFiles.write(HEADER, JournalSamples.emptiestCheckpoint(),
                                                          JournalFiles.entries(CHECKPOINT_SEQUENCE, records));
        long first = CHECKPOINT_SEQUENCE + 2;
        for (int k = 1; k < parts.size(); k++)
        {
            int cut = written.recordStart(1 + k);
            byte[][] contents = { Arrays.copyOf(written.content, cut), Arrays.copyOf(written.content, cut + 40) };
            for (byte[] content : contents)
            {
                JournalFiles.Read read = JournalFiles.read(content);
                assertThat(read.status()).as("after part %d", k).isEqualTo(Status.TORN_TAIL);
                assertThat(read.records()).isEqualTo(written.records.subList(0, 1));
                assertThat(read.result.lastSequence()).isEqualTo(first - 1);
                assertThat(read.result.end()).isEqualTo(written.recordStart(1));
                assertThat(read.result.droppedRecords()).isEqualTo(k);
                assertThat(read.result.highestDroppedSequence()).isEqualTo(first + k - 1);
            }
        }
        JournalFiles.Read read = JournalFiles.read(written.content);
        assertThat(read.status()).isEqualTo(Status.COMPLETE);
        assertThat(read.result.lastSequence()).isEqualTo(first + parts.size() - 1);
        assertThat(read.records()).hasSize(2);
        assertThat(read.records().get(1)).isEqualTo(new JournalEntry(first + parts.size() - 1, first + parts.size() - 2,
                                                                     JournalFiles.WALL_CLOCK + parts.size(), replace));
    }

    /**
     * Nothing comes between the parts of a transaction, which all have its type, its id and its other fields.
     */
    @Test
    public void testOnlyPartsBetweenParts() throws IOException
    {
        JournalRecord.Flush flush = new JournalRecord.Flush(TRANSACTION, 5, known(0, 10), List.of());
        List<JournalRecord.TransactionRecord> parts = RecordSerializer.split(flush, 200);
        assertThat(parts).hasSizeGreaterThan(2);
        List<JournalRecord> between = List.of(new JournalRecord.Confirmed(1),
                                              new JournalRecord.Unknown(200, ByteBuffer.allocate(1)),
                                              new JournalRecord.Flush(OTHER, 1, true, 5, known(20, 1), List.of()),
                                              new JournalRecord.Replace(TRANSACTION, 1, true, uuids(0, 1), List.of()),
                                              new JournalRecord.Flush(TRANSACTION, 1, false, 6, known(20, 1),
                                                                      List.of()),
                                              new JournalRecord.Abort(TRANSACTION));
        for (JournalRecord record : between)
        {
            List<JournalRecord> records = new ArrayList<>(parts);
            records.add(1, record);
            JournalFiles.Written written = JournalFiles.write(HEADER, JournalSamples.emptiestCheckpoint(),
                                                              JournalFiles.entries(CHECKPOINT_SEQUENCE, records));
            JournalFiles.Read read = JournalFiles.read(written.content);
            assertThat(read.status()).as("%s", record).isEqualTo(Status.DAMAGED);
            assertThat(read.records()).isEmpty();
            assertThat(read.result.lastSequence()).isEqualTo(CHECKPOINT_SEQUENCE);
            assertThat(read.result.end()).isEqualTo(written.recordStart(0));
        }
    }

    /**
     * In a checkpoint too, the parts of an open transaction come from 0, in order, with nothing between them, all with
     * its sequence, and the checkpoint does not end inside them; a writer makes such parts only from a whole
     * transaction.
     */
    @Test
    public void testPartsInCheckpointThatDoNotHold() throws IOException
    {
        JournalRecord.Drop drop = new JournalRecord.Drop(TRANSACTION, uuids(0, 30), List.of());
        List<JournalRecord.TransactionRecord> parts = RecordSerializer.split(drop, 200);
        assertThat(parts).hasSizeGreaterThan(2);
        List<List<OpenTransaction>> cases = new ArrayList<>();
        // the last part missing
        List<OpenTransaction> open = new ArrayList<>();
        for (JournalRecord.TransactionRecord part : parts.subList(0, parts.size() - 1))
            open.add(new OpenTransaction(9, part));
        cases.add(open);
        // the first part missing, part 1 missing, part 1 twice
        for (int removed : new int[]{ 0, 1, -1 })
        {
            open = new ArrayList<>();
            for (JournalRecord.TransactionRecord part : parts)
                open.add(new OpenTransaction(9, part));
            if (removed >= 0)
                open.remove(removed);
            else
                open.add(1, new OpenTransaction(9, parts.get(1)));
            cases.add(open);
        }
        // another sequence in a part
        open = new ArrayList<>();
        for (int i = 0; i < parts.size(); i++)
            open.add(new OpenTransaction(i == 1 ? 10 : 9, parts.get(i)));
        cases.add(open);
        // another transaction between the parts
        open = new ArrayList<>();
        for (JournalRecord.TransactionRecord part : parts)
            open.add(new OpenTransaction(9, part));
        open.add(1, new OpenTransaction(8, new JournalRecord.Drop(OTHER, List.of(), List.of())));
        cases.add(open);
        for (List<OpenTransaction> transactions : cases)
        {
            assertThatThrownBy(() -> checkpoint(transactions, List.of()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("A part of a transaction");
            Checkpoint checkpoint = checkpoint(transactions, List.of(), false);
            JournalFiles.Written written = JournalFiles.write(HEADER, checkpoint, confirmed());
            JournalFiles.Read read = JournalFiles.read(written.content);
            assertThat(read.result.isCheckpointDamaged()).isTrue();
            assertThat(read.status()).isEqualTo(Status.COMPLETE);
            assertThat(read.records()).isEqualTo(written.records);
        }
        // an item of another kind after a part
        open = List.of(new OpenTransaction(9, parts.get(0)));
        JournalRecord.CheckpointItem unknown = JournalRecord.CheckpointItem.unknown(100, ByteBuffer.allocate(2));
        Checkpoint checkpoint = checkpoint(open, List.of(unknown), false);
        JournalFiles.Written written = JournalFiles.write(HEADER, checkpoint, confirmed());
        assertThat(JournalFiles.read(written.content).result.isCheckpointDamaged()).isTrue();
    }

    /**
     * A writer frames a transaction of more than {@link JournalFormat#MAX_PART_BYTES} only in parts.
     */
    @Test
    public void testFrameRefusesWholeLargeTransaction()
    {
        int one = RecordSerializer.serialize(new JournalRecord.Replace(TRANSACTION, uuids(0, 1), List.of()))
                                  .remaining();
        int two = RecordSerializer.serialize(new JournalRecord.Replace(TRANSACTION, uuids(0, 2), List.of()))
                                  .remaining();
        int count = 1 + (JournalFormat.MAX_PART_BYTES - one) / (two - one) + 1;
        JournalRecord.Replace replace = new JournalRecord.Replace(TRANSACTION, uuids(0, count), List.of());
        int bytes = RecordSerializer.serialize(replace).remaining();
        assertThat(bytes).isGreaterThan(JournalFormat.MAX_PART_BYTES)
                         .isLessThanOrEqualTo(JournalFormat.MAX_PAYLOAD_BYTES);
        JournalFormat format = new JournalFormat(HEADER);
        JournalEntry entry = new JournalEntry(CHECKPOINT_SEQUENCE + 1, CHECKPOINT_SEQUENCE, 0, replace);
        assertThatThrownBy(() -> format.frame(entry))
            .isInstanceOf(RecordTooLargeException.class).hasMessageContaining("not split in parts");
        List<JournalRecord.TransactionRecord> parts = TransactionParts.split(replace);
        assertThat(parts).hasSize(2);
        for (JournalRecord.TransactionRecord part : parts)
            format.frame(new JournalEntry(CHECKPOINT_SEQUENCE + 1, CHECKPOINT_SEQUENCE, 0, part));
    }

    /**
     * Reading a compaction of 100,000 sstables into as many, with UUID ids, allocates a bounded amount: the reader
     * holds all the parts of the transaction, and merges them once into lists of their final size.
     */
    @Test
    public void testMemoryOfALargeCompaction() throws IOException
    {
        JournalRecord.Replace replace = new JournalRecord.Replace(TRANSACTION, uuids(0, 100_000),
                                                                  known(100_000, 100_000));
        List<JournalRecord> records = new ArrayList<>(TransactionParts.split(replace));
        JournalFiles.Written written = JournalFiles.write(HEADER, JournalSamples.emptiestCheckpoint(),
                                                          JournalFiles.entries(CHECKPOINT_SEQUENCE, records));
        com.sun.management.ThreadMXBean threads = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
        Path path = Files.createTempFile("journal", ".log");
        try
        {
            Files.write(path, written.content);
            List<JournalRecord> passed = new ArrayList<>();
            try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ))
            {
                long before = threads.getThreadAllocatedBytes(Thread.currentThread().getId());
                JournalFileReader.Result result = JournalFileReader.read(channel, JournalSamples.PARTITIONER, e -> {
                    if (e.record() instanceof JournalRecord.Replace)
                        passed.add(e.record());
                });
                long allocated = threads.getThreadAllocatedBytes(Thread.currentThread().getId()) - before;
                assertThat(result.status()).isEqualTo(Status.COMPLETE);
                assertThat(passed.size()).isEqualTo(1);
                assertThat(passed.get(0).equals(replace)).isTrue();
                assertThat(allocated).isLessThan(MEMORY_BOUND);
            }
        }
        finally
        {
            Files.delete(path);
        }
    }

    private static List<JournalRecord.TransactionRecord> assertReadBack(JournalRecord.TransactionRecord record)
    throws IOException
    {
        assertThat(RecordSerializer.serialize(record).remaining()).isGreaterThan(JournalFormat.MAX_PAYLOAD_BYTES);
        List<JournalRecord.TransactionRecord> parts = TransactionParts.split(record);
        assertThat(parts).hasSizeGreaterThan(1);
        for (JournalRecord.TransactionRecord part : parts)
            assertThat(RecordSerializer.serialize(part).remaining()).isLessThanOrEqualTo(JournalFormat.MAX_PART_BYTES);
        List<JournalRecord> records = new ArrayList<>();
        records.add(new JournalRecord.Confirmed(1));
        records.addAll(parts);
        records.add(new JournalRecord.Abort(record.transaction()));
        JournalFiles.Written written = JournalFiles.write(HEADER, JournalSamples.emptiestCheckpoint(),
                                                          JournalFiles.entries(CHECKPOINT_SEQUENCE, records));
        JournalFiles.Read read = JournalFiles.read(written.content);
        assertThat(read.status()).isEqualTo(Status.COMPLETE);
        List<JournalEntry> passed = read.records();
        assertThat(passed).hasSize(3);
        long last = CHECKPOINT_SEQUENCE + 1 + parts.size();
        assertThat(passed.get(1).sequence()).isEqualTo(last);
        assertThat(passed.get(1).record()).isEqualTo(record);
        assertThat(read.result.lastSequence()).isEqualTo(last + 1);
        assertThat(read.result.records()).isEqualTo(written.all().size());

        // as an open transaction of a checkpoint
        Checkpoint checkpoint = checkpoint(List.of(new OpenTransaction(CHECKPOINT_SEQUENCE - 1, record)), List.of());
        assertThat(checkpoint.items()).hasSize(parts.size());
        written = JournalFiles.write(HEADER, checkpoint, List.of());
        read = JournalFiles.read(written.content);
        assertThat(read.status()).isEqualTo(Status.COMPLETE);
        assertThat(read.checkpoint()).isEqualTo(checkpoint);
        return parts;
    }

    private static Checkpoint checkpoint(List<OpenTransaction> open, List<JournalRecord.CheckpointItem> unknownItems)
    {
        return checkpoint(open, unknownItems, true);
    }

    private static Checkpoint checkpoint(List<OpenTransaction> open, List<JournalRecord.CheckpointItem> unknownItems,
                                         boolean isChecked)
    {
        Settings settings = new Settings(false, false, false, Map.of(), FormatVersion.V1_0);
        return new Checkpoint(0, 1, 1, List.of(), List.of(), 0, List.of(), List.of(), List.of(), null, settings, open,
                              unknownItems, isChecked);
    }

    /**
     * @return a replace of 30 ids in parts of at most 200 bytes, more than two
     */
    private static List<JournalRecord.TransactionRecord> smallParts()
    {
        return RecordSerializer.split(new JournalRecord.Replace(TRANSACTION, uuids(0, 30), List.of()), 200);
    }

    private static List<JournalEntry> confirmed()
    {
        return JournalFiles.entries(CHECKPOINT_SEQUENCE, List.of(new JournalRecord.Confirmed(1)));
    }

    private static AddedSSTable added(int id, int ranges)
    {
        return new AddedSSTable(known(id, 1).get(0), ranges(ranges), c(PendingEntry.Report.NOT_INDEXED));
    }

    static List<SSTableId> uuids(int from, int count)
    {
        List<SSTableId> ids = new ArrayList<>(count);
        for (int i = from; i < from + count; i++)
        {
            TimeUUID uuid = TimeUUID.atUnixMicrosWithLsb(1_700_000_000_000_000L + i, 0x8000_0000_0000_0000L + i);
            ids.add(new UUIDBasedSSTableId(uuid));
        }
        return ids;
    }

    private static List<KnownSSTable> known(int from, int count)
    {
        List<KnownSSTable> known = new ArrayList<>(count);
        for (SSTableId id : uuids(from, count))
            known.add(new KnownSSTable(id, 160L << 20, c(KnownSSTable.CheckKind.DIGEST_CRC64NVME), "0badf00d0badf00d",
                                       JournalSamples.token(Long.MIN_VALUE + 1), JournalSamples.token(Long.MAX_VALUE)));
        return known;
    }

    private static List<Range<Token>> ranges(int count)
    {
        List<Range<Token>> ranges = new ArrayList<>(count);
        long step = Long.MAX_VALUE / count;
        for (int i = 0; i < count; i++)
            ranges.add(JournalSamples.range(i * step, i * step + step / 2));
        return ranges;
    }
}
