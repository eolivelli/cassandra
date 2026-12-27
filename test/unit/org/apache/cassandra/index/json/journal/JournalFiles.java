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
import java.nio.file.FileSystem;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.cassandra.io.util.FileSystems;
import org.apache.cassandra.schema.TableId;

import static java.nio.file.StandardOpenOption.READ;

/**
 * Builds journal files in memory and reads them back.
 */
public final class JournalFiles
{
    static final long WALL_CLOCK = 1_700_000_000_000L;
    private static final FileSystem FILES = FileSystems.jimfs();
    /** Names the files, also of runs in parallel. */
    private static final AtomicInteger COUNT = new AtomicInteger();

    private JournalFiles()
    {
    }

    /** @return the header of a file that this release cannot read */
    public static byte[] headerOfLaterFormat(TableId table, String nonce)
    {
        JournalHeader header = new JournalHeader(new FormatVersion(2, 0), table, nonce, "00".repeat(16), 100, 1, 1, 1);
        return new JournalFormat(header).headerBytes().array();
    }

    /**
     * The entries of the records that follow a checkpoint, each with the next sequence and saying that the one before
     * it was durable.
     */
    static List<JournalEntry> entries(long checkpointSequence, List<JournalRecord> records)
    {
        List<JournalEntry> entries = new ArrayList<>();
        for (int i = 0; i < records.size(); i++)
        {
            long sequence = checkpointSequence + 1 + i;
            entries.add(new JournalEntry(sequence, sequence - 1, WALL_CLOCK + i, records.get(i)));
        }
        return entries;
    }

    static Written write(JournalHeader header, Checkpoint checkpoint, List<JournalEntry> records)
    {
        return write(header, checkpoint, header.checkpointSequence() - 1, records);
    }

    /**
     * @param durableSequence that of the frames of the checkpoint
     */
    static Written write(JournalHeader header, Checkpoint checkpoint, long durableSequence, List<JournalEntry> records)
    {
        return write(header, checkpoint, durableSequence, records, true);
    }

    /**
     * @param isChecked false to write what a writer refuses and a reader takes for damage
     */
    static Written write(JournalHeader header, Checkpoint checkpoint, long durableSequence, List<JournalEntry> records,
                         boolean isChecked)
    {
        JournalFormat format = new JournalFormat(header);
        List<ByteBuffer> frames = new ArrayList<>();
        frames.add(format.headerBytes());
        long sequence = header.checkpointSequence();
        format.checkpoint(sequence, durableSequence, WALL_CLOCK, checkpoint, frames::add, isChecked);
        int checkpointFrames = frames.size() - 1;
        for (JournalEntry entry : records)
            frames.add(format.frame(entry, isChecked));
        // the end of the checkpoint, as its last frame holds it
        ByteBuffer last = frames.get(checkpointFrames).duplicate();
        int payloadLength = last.getInt(0);
        last.position(JournalFormat.FRAME_HEAD_BYTES + 4).limit(JournalFormat.FRAME_HEAD_BYTES + 4 + payloadLength);
        JournalRecord end;
        try
        {
            end = RecordSerializer.deserialize(JournalRecord.Type.CHECKPOINT_END.code(), last, JournalSamples.PARTITIONER);
        }
        catch (MalformedRecordException e)
        {
            throw new AssertionError(e);
        }
        List<JournalEntry> checkpointEntries = new ArrayList<>();
        checkpointEntries.add(new JournalEntry(sequence, durableSequence, WALL_CLOCK, checkpoint.begin()));
        for (JournalRecord.CheckpointItem item : checkpoint.items())
            checkpointEntries.add(new JournalEntry(sequence, durableSequence, WALL_CLOCK, item));
        checkpointEntries.add(new JournalEntry(sequence, durableSequence, WALL_CLOCK, end));
        checkpointEntries = merged(checkpointEntries);
        List<Long> ends = new ArrayList<>();
        long position = 0;
        for (ByteBuffer frame : frames)
        {
            position += frame.remaining();
            ends.add(position);
        }
        return new Written(format, concat(frames), ends, checkpointFrames, checkpointEntries, records);
    }

    /**
     * @return the entries as a reader passes them on: the parts of a transaction, records or items of open
     * transactions, as one entry, the frame of its last part
     */
    static List<JournalEntry> merged(List<JournalEntry> entries)
    {
        List<JournalEntry> merged = new ArrayList<>();
        TransactionParts parts = new TransactionParts();
        try
        {
            for (JournalEntry entry : entries)
            {
                JournalRecord record = entry.record();
                OpenTransaction open = null;
                if (record instanceof JournalRecord.CheckpointItem && ((JournalRecord.CheckpointItem) record).value() instanceof OpenTransaction)
                {
                    open = (OpenTransaction) ((JournalRecord.CheckpointItem) record).value();
                    record = open.record();
                }
                if (!(record instanceof JournalRecord.TransactionRecord))
                {
                    merged.add(entry);
                    continue;
                }
                JournalRecord.TransactionRecord whole = parts.add((JournalRecord.TransactionRecord) record);
                if (whole == null)
                    continue;
                JournalRecord passed = open == null ? whole : JournalRecord.CheckpointItem.of(new OpenTransaction(open.sequence(), whole));
                merged.add(whole == record ? entry : new JournalEntry(entry.sequence(), entry.durableSequence(), entry.wallClock(), passed));
            }
        }
        catch (MalformedRecordException e)
        {
            // parts that a test writes to see them refused: a reader passes on none of them
            return entries;
        }
        return merged;
    }

    static byte[] concat(List<ByteBuffer> parts)
    {
        int length = 0;
        for (ByteBuffer part : parts)
            length += part.remaining();
        ByteBuffer all = ByteBuffer.allocate(length);
        for (ByteBuffer part : parts)
            all.put(part.duplicate());
        return all.array();
    }

    static Read read(byte[] content) throws IOException
    {
        Path path = FILES.getPath("/journal-" + COUNT.getAndIncrement() + ".log");
        Files.write(path, content);
        try (FileChannel channel = FileChannel.open(path, READ))
        {
            return read(channel);
        }
        finally
        {
            Files.delete(path);
        }
    }

    static Read read(FileChannel channel) throws IOException
    {
        List<JournalEntry> entries = new ArrayList<>();
        JournalFileReader.Result result = JournalFileReader.read(channel, JournalSamples.PARTITIONER, entries::add);
        return new Read(result, entries);
    }

    /**
     * A file and what a reader passes on from it.
     */
    static final class Written
    {
        final JournalFormat format;
        final byte[] content;
        /** The end of the header, then of each frame. */
        final List<Long> ends;
        final int checkpointFrames;
        final List<JournalEntry> checkpointEntries;
        final List<JournalEntry> records;

        Written(JournalFormat format, byte[] content, List<Long> ends, int checkpointFrames, List<JournalEntry> checkpointEntries,
                List<JournalEntry> records)
        {
            this.format = format;
            this.content = content;
            this.ends = ends;
            this.checkpointFrames = checkpointFrames;
            this.checkpointEntries = checkpointEntries;
            this.records = records;
        }

        /**
         * @return the offset of the end of the checkpoint
         */
        int checkpointEnd()
        {
            return (int) (long) ends.get(checkpointFrames);
        }

        /**
         * @return the offset of the start of the record at this index
         */
        int recordStart(int record)
        {
            return (int) (long) ends.get(checkpointFrames + record);
        }

        /**
         * @return what a reader passes on from the file
         */
        List<JournalEntry> all()
        {
            List<JournalEntry> all = new ArrayList<>(checkpointEntries);
            all.addAll(merged(records));
            return all;
        }
    }

    static final class Read
    {
        final JournalFileReader.Result result;
        final List<JournalEntry> entries;

        Read(JournalFileReader.Result result, List<JournalEntry> entries)
        {
            this.result = result;
            this.entries = entries;
        }

        JournalFileReader.Status status()
        {
            return result.status();
        }

        /**
         * @return the entries with the sequence of the checkpoint
         */
        List<JournalEntry> checkpointEntries()
        {
            List<JournalEntry> checkpoint = new ArrayList<>();
            for (JournalEntry entry : entries)
            {
                if (entry.sequence() == result.header().checkpointSequence())
                    checkpoint.add(entry);
            }
            return checkpoint;
        }

        /**
         * @return the entries that follow the checkpoint
         */
        List<JournalEntry> records()
        {
            List<JournalEntry> records = new ArrayList<>();
            for (JournalEntry entry : entries)
            {
                if (entry.sequence() > result.header().checkpointSequence())
                    records.add(entry);
            }
            return records;
        }

        Checkpoint checkpoint()
        {
            Checkpoint.Assembler assembler = new Checkpoint.Assembler();
            for (JournalEntry entry : checkpointEntries())
                assembler.add(entry.record());
            return assembler.checkpoint();
        }

        @Override
        public String toString()
        {
            return result.toString();
        }
    }
}
