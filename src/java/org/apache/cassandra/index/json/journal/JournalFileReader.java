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

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.Arrays;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.zip.CRC32C;
import javax.annotation.Nullable;

import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.utils.vint.VIntCoding;

import static org.apache.cassandra.index.json.journal.JournalFormat.ALIGNMENT;
import static org.apache.cassandra.index.json.journal.JournalFormat.FRAME_HEAD_BYTES;
import static org.apache.cassandra.index.json.journal.JournalFormat.HEADER_BYTES;
import static org.apache.cassandra.index.json.journal.JournalFormat.HEADER_PREFIX_BYTES;
import static org.apache.cassandra.index.json.journal.JournalFormat.MAGIC;
import static org.apache.cassandra.index.json.journal.JournalFormat.MAX_ITEM_BYTES;
import static org.apache.cassandra.index.json.journal.JournalFormat.MAX_PAYLOAD_BYTES;

/**
 * Reads a journal file from its start, one record at a time, and says how the file ends. It holds one frame and one
 * item of a checkpoint at a time, and all the parts of one transaction written in parts until its last part, which
 * is not capped; it uses no length before a checksum covers it.
 * <p>
 * The file starts with a checkpoint whose frames have the sequence of the header; each later record has the next
 * sequence. A frame is valid when both its checksums are right and its padding is zero.
 * <ul>
 * <li>When the checkpoint cannot be read, the reader says so, and passes on the records that follow it, from the next
 * sequence: the first valid frame of a later sequence, found as below.</li>
 * <li>At the first frame after the checkpoint that is not valid, the rest of the file is searched for valid frames: at
 * the claimed end of the invalid frame when its head checksum is right, else at every multiple of 8 bytes, and past
 * each frame whose head checksum is right. When a valid frame of a later sequence says that the sequence of the
 * invalid frame was durable, the file is damaged; else its tail was torn by a crash and the file ends at the invalid
 * frame. The valid frames found are counted as dropped.</li>
 * <li>A transaction written in parts ({@link TransactionParts}) is passed on once, merged, with the frame of its last
 * part, and an open transaction of the checkpoint in parts as one item. Parts without their last one at the end are a
 * torn tail; anything else between them, parts out of order, and an empty part are damage.</li>
 * </ul>
 * A record of a type, or an item of a kind, that this release does not know is passed on as unknown and counted.
 */
public final class JournalFileReader
{
    public enum Status
    {
        /** Every byte after the checkpoint belongs to a valid record. */
        COMPLETE,
        /**
         * The file ends at a frame that is not valid, which no later record says was durable: the normal end after a
         * crash.
         */
        TORN_TAIL,
        /** The header cannot be read, or the records before the end are not what was written. */
        DAMAGED,
        /** The header is valid and gives a format whose major this release does not read: no record is read. */
        UNSUPPORTED_FORMAT
    }

    /**
     * How the reading of a file ended. The records passed on are those of the file up to {@link #end()}.
     */
    public static final class Result extends JournalValue
    {
        private final Status status;
        @Nullable
        private final JournalHeader header;
        private final boolean isCheckpointDamaged;
        private final long records;
        private final long unknownRecords;
        private final long lastSequence;
        private final long end;
        private final long droppedRecords;
        private final long highestDroppedSequence;
        private final String message;
        private final long checksummedBytes;

        Result(Status status, @Nullable JournalHeader header, boolean isCheckpointDamaged, long records,
               long unknownRecords, long lastSequence, long end, long droppedRecords, long highestDroppedSequence,
               String message, long checksummedBytes)
        {
            this.status = status;
            this.header = header;
            this.isCheckpointDamaged = isCheckpointDamaged;
            this.records = records;
            this.unknownRecords = unknownRecords;
            this.lastSequence = lastSequence;
            this.end = end;
            this.droppedRecords = droppedRecords;
            this.highestDroppedSequence = highestDroppedSequence;
            this.message = message;
            this.checksummedBytes = checksummedBytes;
        }

        /**
         * @return how the records after the checkpoint end
         */
        public Status status()
        {
            return status;
        }

        /**
         * @return {@code null} when the header cannot be read
         */
        @Nullable
        public JournalHeader header()
        {
            return header;
        }

        /**
         * @return whether the checkpoint could not be read whole: the records of the checkpoint that were passed on do
         * not hold, those of later sequences do
         */
        public boolean isCheckpointDamaged()
        {
            return isCheckpointDamaged;
        }

        /**
         * @return the number of records passed on, the items of the checkpoint and those of unknown types included
         */
        public long records()
        {
            return records;
        }

        public long unknownRecords()
        {
            return unknownRecords;
        }

        /**
         * @return the sequence of the last record passed on that holds, -1 when there is none: the parts of a damaged
         * checkpoint do not count, and the sequence of the checkpoint counts once its end is passed on
         */
        public long lastSequence()
        {
            return lastSequence;
        }

        /**
         * @return the offset in the file after the last frame read in order: where a torn tail or the damage starts,
         * the length of a complete file; the end of the header when a damaged checkpoint has no record after it; the
         * start of the first part of a transaction whose last part is not read
         */
        public long end()
        {
            return end;
        }

        /**
         * @return the number of valid frames found after a torn tail or damage, and of the parts read of a transaction
         * whose last part is not, which are not passed on
         */
        public long droppedRecords()
        {
            return droppedRecords;
        }

        /**
         * @return the highest sequence of those frames, -1 when there is none
         */
        public long highestDroppedSequence()
        {
            return highestDroppedSequence;
        }

        /**
         * @return what was found, for the log
         */
        public String message()
        {
            return message;
        }

        /**
         * @return the number of bytes whose checksum was computed, which bounds the work of the reader
         */
        long checksummedBytes()
        {
            return checksummedBytes;
        }

        @Override
        Object[] fields()
        {
            return new Object[]{ "status", status, "header", header, "isCheckpointDamaged", isCheckpointDamaged,
                                 "records", records, "unknownRecords", unknownRecords, "lastSequence", lastSequence,
                                 "end", end, "droppedRecords", droppedRecords,
                                 "highestDroppedSequence", highestDroppedSequence, "message", message };
        }
    }

    /** A frame whose head checksum is right. */
    private static final class Head
    {
        final long position;
        final int payloadLength;
        final int type;
        final long sequence;
        final long durableSequence;
        final long wallClock;
        final long end;

        Head(long position, int payloadLength, int type, long sequence, long durableSequence, long wallClock)
        {
            this.position = position;
            this.payloadLength = payloadLength;
            this.type = type;
            this.sequence = sequence;
            this.durableSequence = durableSequence;
            this.wallClock = wallClock;
            this.end = position + JournalFormat.frameLength((long) payloadLength);
        }

        boolean isDurableValid()
        {
            return durableSequence >= 0 && durableSequence < sequence;
        }
    }

    private static final int WINDOW_BYTES = 1 << 16;

    private final FileChannel channel;
    private final IPartitioner partitioner;
    private final Consumer<JournalEntry> consumer;
    private final long size;
    private final ByteBuffer window = ByteBuffer.allocate(WINDOW_BYTES);
    private final CRC32C crc = new CRC32C();
    private long windowStart;
    private int windowLength;

    private JournalHeader header;
    private String headerProblem;
    private int seed;
    private boolean isCheckpointDamaged;
    private String checkpointProblem;
    private long resumeFrom;
    private long records;
    private long unknownRecords;
    private long lastSequence = -1;
    private long droppedRecords;
    private long highestDroppedSequence = -1;
    private long checksummedBytes;
    /** The parts of an open transaction of the checkpoint read so far, and the sequence they carry. */
    private final TransactionParts itemParts = new TransactionParts();
    private long itemPartsSequence;
    /**
     * The parts of a transaction read so far after the checkpoint, where the first starts and the sequence of the last.
     */
    private final TransactionParts parts = new TransactionParts();
    private long partsStart;
    private long partsLastSequence;

    private JournalFileReader(FileChannel channel, IPartitioner partitioner,
                              Consumer<JournalEntry> consumer) throws IOException
    {
        this.channel = channel;
        this.partitioner = partitioner;
        this.consumer = consumer;
        this.size = channel.size();
    }

    /**
     * Reads the file from its start and passes on its records in order.
     *
     * @param partitioner the partitioner of the table, for its tokens
     * @throws IOException only when the file cannot be read; what it holds is described by the result
     */
    public static Result read(FileChannel channel, IPartitioner partitioner,
                              Consumer<JournalEntry> records) throws IOException
    {
        return new JournalFileReader(channel, partitioner, records).read();
    }

    private Result read() throws IOException
    {
        long position = readHeader();
        if (header == null)
            return result(Status.DAMAGED, 0, "The header cannot be read: " + headerProblem);
        if (!header.format().isReadable())
            return result(Status.UNSUPPORTED_FORMAT, 0, "The format " + header.format().major() + '.'
                          + header.format().minor() + " cannot be read");
        long checkpointSequence = header.checkpointSequence();
        long next = readCheckpoint(position, checkpointSequence);
        long expected = checkpointSequence + 1;
        if (next < 0)
        {
            Head head = findAfter(resumeFrom, checkpointSequence);
            if (head == null)
                return result(Status.COMPLETE, position, "No record follows");
            if (head.sequence != expected)
                return tail(head.position, position, expected);
            next = head.position;
        }
        position = next;
        while (position < size)
        {
            Head head = probe(position);
            if (head == null)
                return tail(position + ALIGNMENT, position, expected);
            ByteBuffer payload = verify(head);
            if (payload == null)
                return tail(head.end, position, expected);
            if (head.sequence != expected)
                return result(Status.DAMAGED, position, "Sequence " + head.sequence + " where " + expected
                              + " is expected");
            if (!head.isDurableValid())
                return result(Status.DAMAGED, position, "Record " + head.sequence + " says sequence "
                              + head.durableSequence + " was durable");
            JournalRecord.Type type = JournalRecord.Type.of(head.type);
            if (type == JournalRecord.Type.CHECKPOINT || type == JournalRecord.Type.CHECKPOINT_DATA
                || type == JournalRecord.Type.CHECKPOINT_END)
                return result(Status.DAMAGED, position, "A part of a checkpoint after the checkpoint");
            JournalRecord record;
            try
            {
                record = RecordSerializer.deserialize(head.type, payload, partitioner);
            }
            catch (MalformedRecordException e)
            {
                return result(Status.DAMAGED, position, "Record " + head.sequence + " cannot be read: "
                              + e.getMessage());
            }
            if (record instanceof JournalRecord.SettingsChange
                && ((JournalRecord.SettingsChange) record).settings().formatWritten().major()
                   != header.format().major())
                return result(Status.DAMAGED, position, "Record " + head.sequence
                              + " writes another major format than the file's");
            if (record instanceof JournalRecord.TransactionRecord)
            {
                if (parts.isEmpty())
                    partsStart = position;
                JournalRecord.TransactionRecord whole;
                try
                {
                    whole = parts.add((JournalRecord.TransactionRecord) record);
                }
                catch (MalformedRecordException e)
                {
                    return result(Status.DAMAGED, position, "Record " + head.sequence + ": " + e.getMessage());
                }
                partsLastSequence = head.sequence;
                if (whole != null)
                    pass(head, whole);
            }
            else if (!parts.isEmpty())
            {
                return result(Status.DAMAGED, position, "Record " + head.sequence + " between the parts of transaction "
                                                        + parts.transaction());
            }
            else
            {
                pass(head, record);
            }
            expected++;
            position = head.end;
        }
        if (!parts.isEmpty())
            return result(Status.TORN_TAIL, position, "The file ends after " + parts.size() + " parts of transaction "
                                                         + parts.transaction());
        return result(Status.COMPLETE, position, "Complete");
    }

    /**
     * @return the position after the checkpoint, or -1 when it cannot be read whole, with {@link #resumeFrom} where to
     * look for the next record
     */
    private long readCheckpoint(long position, long sequence) throws IOException
    {
        Head head = probe(position);
        if (head == null)
            return checkpointDamaged(position + ALIGNMENT, "no valid frame at its start");
        ByteBuffer payload = verify(head);
        if (payload == null)
            return checkpointDamaged(head.end, "its first frame is not valid");
        if (head.sequence != sequence)
            return checkpointDamaged(head.sequence > sequence ? position : head.end, "its first frame has sequence "
                                     + head.sequence);
        if (head.type != JournalRecord.Type.CHECKPOINT.code() || !head.isDurableValid())
            return checkpointDamaged(head.end, "its first frame is not the start of a checkpoint");
        JournalRecord.CheckpointBegin begin;
        try
        {
            begin = (JournalRecord.CheckpointBegin) RecordSerializer.deserialize(head.type, payload, partitioner);
        }
        catch (MalformedRecordException e)
        {
            return checkpointDamaged(head.end, "its start cannot be read: " + e.getMessage());
        }
        if (begin.settings().formatWritten().major() != header.format().major())
            return checkpointDamaged(head.end, "it writes another major format than the file's");
        pass(head, begin);
        Items items = new Items();
        position = head.end;
        while (true)
        {
            head = probe(position);
            if (head == null)
                return checkpointDamaged(position + ALIGNMENT, "a frame of it is not valid");
            payload = verify(head);
            if (payload == null)
                return checkpointDamaged(head.end, "a frame of it is not valid");
            if (head.sequence != sequence)
                return checkpointDamaged(head.sequence > sequence ? position : head.end, "it has no end");
            if (!head.isDurableValid())
                return checkpointDamaged(head.end, "a frame of it says sequence " + head.durableSequence
                                         + " was durable");
            JournalRecord.Type type = JournalRecord.Type.of(head.type);
            try
            {
                if (type == JournalRecord.Type.CHECKPOINT_DATA)
                {
                    items.add(payload, head);
                }
                else if (type == JournalRecord.Type.CHECKPOINT_END)
                {
                    JournalRecord.CheckpointEnd end;
                    end = (JournalRecord.CheckpointEnd) RecordSerializer.deserialize(head.type, payload, partitioner);
                    if (!items.isAtBoundary() || end.items() != items.count || end.bytes() != items.bytes
                        || end.checksum() != (int) items.crc.getValue())
                        return checkpointDamaged(head.end, "its data is not what its end says");
                    if (!itemParts.isEmpty())
                        return checkpointDamaged(head.end, "it ends inside the parts of transaction "
                                                 + itemParts.transaction());
                    pass(head, end);
                    return head.end;
                }
                else if (type == null)
                {
                    pass(head, RecordSerializer.deserialize(head.type, payload, partitioner));
                }
                else
                {
                    return checkpointDamaged(head.end, "a record of type " + type + " inside it");
                }
            }
            catch (MalformedRecordException e)
            {
                return checkpointDamaged(head.end, "a part of it cannot be read: " + e.getMessage());
            }
            position = head.end;
        }
    }

    private long checkpointDamaged(long resumeFrom, String problem)
    {
        isCheckpointDamaged = true;
        checkpointProblem = problem;
        this.resumeFrom = resumeFrom;
        return -1;
    }

    /**
     * @return the first valid frame from {@code position} on whose sequence is above {@code sequence}
     */
    @Nullable
    private Head findAfter(long position, long sequence) throws IOException
    {
        while (position + FRAME_HEAD_BYTES + 4 <= size)
        {
            Head head = probe(position);
            if (head == null)
            {
                position += ALIGNMENT;
                continue;
            }
            if (head.end > size)
                return null;
            if (verify(head) != null && head.sequence > sequence)
                return head;
            position = head.end;
        }
        return null;
    }

    /**
     * The frame at {@code invalid} is not valid, and record {@code expected} is not in the file; the search starts at
     * {@code from}.
     */
    private Result tail(long from, long invalid, long expected) throws IOException
    {
        long position = from;
        while (position + FRAME_HEAD_BYTES + 4 <= size)
        {
            Head head = probe(position);
            if (head == null)
            {
                position += ALIGNMENT;
                continue;
            }
            if (head.end > size)
                break;
            if (verify(head) != null)
            {
                if (head.sequence > expected && head.durableSequence >= expected && head.isDurableValid())
                    return result(Status.DAMAGED, invalid, "Record " + expected + " is not valid, and record "
                                                           + head.sequence + " at " + position
                                                           + " says it was durable");
                droppedRecords++;
                highestDroppedSequence = Math.max(highestDroppedSequence, head.sequence);
            }
            position = head.end;
        }
        return result(Status.TORN_TAIL, invalid, "The file ends at an invalid frame where record " + expected
                      + " would start");
    }

    private void pass(Head head, JournalRecord record)
    {
        consumer.accept(new JournalEntry(head.sequence, head.durableSequence, head.wallClock, record));
        records++;
        if (record.type() == null || (record instanceof JournalRecord.CheckpointItem
                                      && ((JournalRecord.CheckpointItem) record).kind().known() == null))
            unknownRecords++;
        if (head.sequence != header.checkpointSequence() || record instanceof JournalRecord.CheckpointEnd)
            lastSequence = head.sequence;
    }

    /**
     * Passes on an item of the checkpoint; the parts of an open transaction as one item once its last part is read.
     */
    private void passItem(Head head, JournalRecord.CheckpointItem item) throws MalformedRecordException
    {
        Object value = item.value();
        if (value instanceof OpenTransaction
            && ((OpenTransaction) value).record() instanceof JournalRecord.TransactionRecord)
        {
            OpenTransaction open = (OpenTransaction) value;
            if (!itemParts.isEmpty() && open.sequence() != itemPartsSequence)
                throw new MalformedRecordException("Sequence " + open.sequence()
                                                   + " in a part of the open transaction of sequence "
                                                   + itemPartsSequence);
            itemPartsSequence = open.sequence();
            JournalRecord.TransactionRecord whole = itemParts.add((JournalRecord.TransactionRecord) open.record());
            if (whole != null)
                pass(head, whole == open.record() ? item
                     : JournalRecord.CheckpointItem.of(new OpenTransaction(open.sequence(), whole)));
            return;
        }
        if (!itemParts.isEmpty())
            throw new MalformedRecordException("An item between the parts of transaction " + itemParts.transaction());
        pass(head, item);
    }

    private Result result(Status status, long end, String message)
    {
        if (!parts.isEmpty())
        {
            // the parts read of a transaction whose last part is not read do not hold
            end = Math.min(end, partsStart);
            droppedRecords += parts.size();
            highestDroppedSequence = Math.max(highestDroppedSequence, partsLastSequence);
        }
        String text = isCheckpointDamaged
                      ? "The checkpoint is damaged: " + checkpointProblem + ". " + message
                      : message;
        return new Result(status, header, isCheckpointDamaged, records, unknownRecords, lastSequence, end,
                          droppedRecords, highestDroppedSequence, text, checksummedBytes);
    }

    /**
     * @return the position of the first record; the header stays {@code null} when it cannot be read
     */
    private long readHeader() throws IOException
    {
        if (!fill(0, HEADER_PREFIX_BYTES))
            return headerProblem("the file is shorter than a header");
        if (!Arrays.equals(Arrays.copyOfRange(window.array(), 0, MAGIC.length), MAGIC))
            return headerProblem("not the magic of a journal");
        int version = window.getShort(8) & 0xFFFF;
        int length = window.getShort(10) & 0xFFFF;
        if (version == 0)
            return headerProblem("header version 0");
        if (version == 1 ? length != HEADER_BYTES : length < HEADER_BYTES)
            return headerProblem("a header length of " + length + " in version " + version);
        long first = JournalFormat.aligned((long) length);
        if (!fill(0, (int) first))
            return headerProblem("the file is shorter than its header");
        ByteBuffer bytes = window;
        crc.reset();
        crc.update(bytes.array(), 0, length - 4);
        checksummedBytes += length - 4;
        if (bytes.getInt(length - 4) != (int) crc.getValue())
            return headerProblem("its checksum differs");
        for (int i = length; i < first; i++)
        {
            if (bytes.get(i) != 0)
                return headerProblem("its padding is not zero");
        }
        int major = bytes.getShort(12) & 0xFFFF;
        int minor = bytes.getShort(14) & 0xFFFF;
        TableId tableId = TableId.fromUUID(new UUID(bytes.getLong(16), bytes.getLong(24)));
        String nonce = hex(32, 16);
        String definitionHash = hex(48, JournalHeader.DEFINITION_HASH_BYTES);
        long fileNumber = bytes.getLong(64);
        int bootCounter = bytes.getInt(72);
        long checkpointSequence = bytes.getLong(76);
        if (fileNumber < 0 || bootCounter < 0 || bootCounter > JournalHeader.MAX_BOOT_COUNTER || checkpointSequence < 1)
            return headerProblem("a field out of its domain");
        long salt = bytes.getLong(84);
        header = new JournalHeader(new FormatVersion(major, minor), tableId, nonce, definitionHash, fileNumber,
                                   bootCounter, checkpointSequence, salt);
        seed = bytes.getInt(length - 4);
        return first;
    }

    private long headerProblem(String problem)
    {
        headerProblem = problem;
        return 0;
    }

    private String hex(int offset, int length)
    {
        StringBuilder hex = new StringBuilder(2 * length);
        for (int i = offset; i < offset + length; i++)
            hex.append(Character.forDigit((window.get(i) >> 4) & 0xF, 16))
               .append(Character.forDigit(window.get(i) & 0xF, 16));
        return hex.toString();
    }

    /**
     * @return the head of the frame at the position when its checksum is right and its length is allowed, else
     * {@code null}
     */
    @Nullable
    private Head probe(long position) throws IOException
    {
        if (!fill(position, FRAME_HEAD_BYTES + 4))
            return null;
        int offset = (int) (position - windowStart);
        crc.reset();
        JournalFormat.updateWithSeed(crc, seed);
        crc.update(window.array(), offset, FRAME_HEAD_BYTES);
        checksummedBytes += FRAME_HEAD_BYTES;
        if (window.getInt(offset + FRAME_HEAD_BYTES) != (int) crc.getValue())
            return null;
        int payloadLength = window.getInt(offset);
        if (payloadLength < 0 || payloadLength > MAX_PAYLOAD_BYTES)
            return null;
        return new Head(position, payloadLength, window.get(offset + 4) & 0xFF, window.getLong(offset + 5),
                        window.getLong(offset + 13), window.getLong(offset + 21));
    }

    /**
     * @return the payload of the frame when its checksum is right and its padding is zero, else {@code null}
     */
    @Nullable
    private ByteBuffer verify(Head head) throws IOException
    {
        if (head.end > size)
            return null;
        ByteBuffer payload = ByteBuffer.allocate(head.payloadLength);
        long from = head.position + FRAME_HEAD_BYTES + 4;
        while (payload.hasRemaining())
        {
            if (channel.read(payload, from + payload.position()) < 0)
                throw new EOFException("The file became shorter while it was read");
        }
        payload.flip();
        fill(head.position, FRAME_HEAD_BYTES + 4);
        crc.reset();
        JournalFormat.updateWithSeed(crc, seed);
        crc.update(window.array(), (int) (head.position - windowStart), FRAME_HEAD_BYTES + 4);
        crc.update(payload.duplicate());
        checksummedBytes += FRAME_HEAD_BYTES + 4 + head.payloadLength;
        long checksumPosition = from + head.payloadLength;
        int trailer = (int) (head.end - checksumPosition);
        fill(checksumPosition, trailer);
        int offset = (int) (checksumPosition - windowStart);
        if (window.getInt(offset) != (int) crc.getValue())
            return null;
        for (int i = offset + 4; i < offset + trailer; i++)
        {
            if (window.get(i) != 0)
                return null;
        }
        return payload;
    }

    /**
     * Makes the window hold the bytes from {@code position} on, {@code length} of them at least.
     *
     * @param length at most the size of the window
     * @return false when the file ends before
     */
    private boolean fill(long position, int length) throws IOException
    {
        if (position + length > size)
            return false;
        if (position >= windowStart && position + length <= windowStart + windowLength)
            return true;
        window.clear();
        while (window.hasRemaining() && position + window.position() < size)
        {
            if (channel.read(window, position + window.position()) < 0)
                throw new EOFException("The file became shorter while it was read");
        }
        windowStart = position;
        windowLength = window.position();
        return windowLength >= length;
    }

    /**
     * The items of a checkpoint, decoded from its data as its frames arrive: each is its kind and its length, unsigned
     * vints, and its bytes.
     */
    private final class Items
    {
        private final CRC32C crc = new CRC32C();
        private final byte[] prefix = new byte[18];
        private int prefixLength;
        private int kind;
        private ByteBuffer item;
        private long count;
        private long bytes;

        boolean isAtBoundary()
        {
            return item == null && prefixLength == 0;
        }

        void add(ByteBuffer data, Head head) throws MalformedRecordException
        {
            crc.update(data.duplicate());
            bytes += data.remaining();
            while (data.hasRemaining())
            {
                if (item == null && prefixLength == 0 && decodeInPlace(data, head))
                    continue;
                if (item == null)
                {
                    prefix[prefixLength++] = data.get();
                    readPrefix();
                }
                if (item != null)
                {
                    int length = Math.min(item.remaining(), data.remaining());
                    ByteBuffer slice = data.duplicate();
                    slice.limit(slice.position() + length);
                    item.put(slice);
                    data.position(data.position() + length);
                    if (!item.hasRemaining())
                    {
                        item.flip();
                        JournalRecord.CheckpointItem decoded;
                        decoded = RecordSerializer.deserializeItem(kind, item, partitioner);
                        item = null;
                        count++;
                        passItem(head, decoded);
                    }
                }
            }
        }

        /**
         * Decodes the item that starts at the position of the data when it lies whole in it, without copying it.
         *
         * @return whether it did
         */
        private boolean decodeInPlace(ByteBuffer data, Head head) throws MalformedRecordException
        {
            int position = data.position();
            int kindSize = vintSize(data.get(position));
            if (data.remaining() <= kindSize)
                return false;
            int lengthSize = vintSize(data.get(position + kindSize));
            if (data.remaining() < kindSize + lengthSize)
                return false;
            long kindValue = VIntCoding.getUnsignedVInt(data, position, data.limit());
            long lengthValue = VIntCoding.getUnsignedVInt(data, position + kindSize, data.limit());
            checkItem(kindValue, lengthValue);
            int start = position + kindSize + lengthSize;
            if (data.limit() - start < lengthValue)
                return false;
            ByteBuffer slice = data.duplicate();
            slice.position(start).limit(start + (int) lengthValue);
            data.position(slice.limit());
            JournalRecord.CheckpointItem decoded;
            decoded = RecordSerializer.deserializeItem((int) kindValue, slice, partitioner);
            count++;
            passItem(head, decoded);
            return true;
        }

        private void checkItem(long kindValue, long lengthValue) throws MalformedRecordException
        {
            if (kindValue < 0 || kindValue > Integer.MAX_VALUE)
                throw new MalformedRecordException("An item of kind " + kindValue);
            if (lengthValue < 0 || lengthValue > MAX_ITEM_BYTES)
                throw new MalformedRecordException("An item of " + lengthValue + " bytes");
        }

        private int vintSize(byte first)
        {
            return 1 + Integer.numberOfLeadingZeros(~first & 0xFF) - 24;
        }

        /**
         * Starts the item when the prefix holds its kind and its length.
         */
        private void readPrefix() throws MalformedRecordException
        {
            int kindSize = vintSize(prefix[0]);
            if (prefixLength <= kindSize)
                return;
            int lengthSize = vintSize(prefix[kindSize]);
            if (prefixLength < kindSize + lengthSize)
                return;
            ByteBuffer bytes = ByteBuffer.wrap(prefix, 0, prefixLength);
            long kindValue = VIntCoding.getUnsignedVInt(bytes, 0, prefixLength);
            long lengthValue = VIntCoding.getUnsignedVInt(bytes, kindSize, prefixLength);
            checkItem(kindValue, lengthValue);
            kind = (int) kindValue;
            item = ByteBuffer.allocate((int) lengthValue);
            prefixLength = 0;
        }
    }
}
