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
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import java.util.zip.CRC32C;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.utils.Hex;

/**
 * The bytes of a journal file: a header, then records, each in a frame. Every number of the header and of the frames is
 * big-endian; the payloads of the records are described in {@link RecordSerializer}.
 * <p>
 * Header, 96 bytes in version 1:
 * <pre>
 * magic "JSONJRNL" (8), header version (2), header length (2), format major (2), format minor (2), table id (16),
 * creation nonce (16), definition hash (16), file number (8), boot counter (4), sequence of the checkpoint (8),
 * random salt (8), CRC32C of all the bytes before it (4)
 * </pre>
 * The header length counts the bytes from the magic to the checksum. A later header version only adds fields before
 * the checksum, which a reader of an earlier one skips, and pads the header with zeros to a multiple of 8 bytes.
 * <p>
 * Frame of a record, padded with zeros to a multiple of 8 bytes:
 * <pre>
 * payload length (4), type (1), sequence (8), durable sequence (8), wall clock in milliseconds (8),
 * head checksum (4), payload, frame checksum (4)
 * </pre>
 * The head checksum is the CRC32C of the checksum of the header (4 bytes) then the 29 bytes before it; the frame
 * checksum, that of the checksum of the header then all the bytes of the frame before it. So a frame is valid only in
 * its file, and, the header's checksum covering the salt, nobody can compute it without reading the file. A reader
 * trusts the length once the head checksum is right.
 * <p>
 * A checkpoint is a frame of type {@code checkpoint}, frames of type {@code checkpoint-data} that carry its items one
 * after the other, each as its kind, its length (unsigned vints) and its bytes, possibly over several frames, and a
 * frame of type {@code checkpoint-end}; all have the sequence of the checkpoint.
 */
public final class JournalFormat
{
    static final byte[] MAGIC = "JSONJRNL".getBytes(StandardCharsets.US_ASCII);
    static final int HEADER_VERSION = 1;
    /** The length of a header of version 1. */
    static final int HEADER_BYTES = 8 + 2 + 2 + 2 + 2 + 16 + 16 + JournalHeader.DEFINITION_HASH_BYTES
                                    + 8 + 4 + 8 + 8 + 4;
    /** The bytes of the magic, the header version and the header length. */
    static final int HEADER_PREFIX_BYTES = 12;

    /** The largest payload of a frame. */
    public static final int MAX_PAYLOAD_BYTES = 1 << 20;
    /** The largest item of a checkpoint, which the rules of the writer keep below it. */
    public static final int MAX_ITEM_BYTES = 1 << 20;
    /**
     * The largest payload of the record of a transaction, or of a part of it: below {@link #MAX_PAYLOAD_BYTES} so that
     * the item of a checkpoint that holds it as an open transaction, with its sequence, type and length, fits in
     * {@link #MAX_ITEM_BYTES}.
     */
    public static final int MAX_PART_BYTES = MAX_PAYLOAD_BYTES - 64;
    static final int FRAME_HEAD_BYTES = 4 + 1 + 8 + 8 + 8;
    static final int FRAME_OVERHEAD_BYTES = FRAME_HEAD_BYTES + 4 + 4;
    static final int ALIGNMENT = 8;

    private final JournalHeader header;
    private final ByteBuffer headerBytes;
    private final int seed;

    /**
     * @param header the header of the file whose frames this writes
     */
    public JournalFormat(JournalHeader header)
    {
        this(header, serialize(header));
    }

    /**
     * @param headerBytes the bytes of the header, of any header version
     */
    @VisibleForTesting
    JournalFormat(JournalHeader header, ByteBuffer headerBytes)
    {
        this.header = header;
        this.headerBytes = headerBytes.duplicate();
        int headerLength = headerBytes.getShort(headerBytes.position() + 10) & 0xFFFF;
        this.seed = headerBytes.getInt(headerBytes.position() + headerLength - 4);
    }

    public JournalHeader header()
    {
        return header;
    }

    /**
     * @return the bytes of the header
     */
    public ByteBuffer headerBytes()
    {
        return headerBytes.duplicate();
    }

    static ByteBuffer serialize(JournalHeader header)
    {
        ByteBuffer bytes = ByteBuffer.allocate(HEADER_BYTES);
        bytes.put(MAGIC)
             .putShort((short) HEADER_VERSION)
             .putShort((short) HEADER_BYTES)
             .putShort((short) header.format().major())
             .putShort((short) header.format().minor())
             .putLong(header.tableId().asUUID().getMostSignificantBits())
             .putLong(header.tableId().asUUID().getLeastSignificantBits())
             .put(Hex.hexToBytes(header.nonce()))
             .put(Hex.hexToBytes(header.definitionHash()))
             .putLong(header.fileNumber())
             .putInt(header.bootCounter())
             .putLong(header.checkpointSequence())
             .putLong(header.salt());
        CRC32C crc = new CRC32C();
        crc.update(bytes.array(), 0, bytes.position());
        bytes.putInt((int) crc.getValue());
        bytes.flip();
        return bytes;
    }

    /**
     * Refuses a format written of another major than the file's, which a reader takes for damage.
     */
    private void checkMajor(Settings settings)
    {
        if (settings.formatWritten().major() != header.format().major())
            throw new IllegalArgumentException("A format written of major " + settings.formatWritten().major()
                                               + " in a file of major " + header.format().major());
    }

    /**
     * @return the frame of the entry, its padding included
     * @throws RecordTooLargeException when its payload is above {@link #MAX_PAYLOAD_BYTES}, or above
     * {@link #MAX_PART_BYTES} for a transaction, which is then written in parts ({@link TransactionParts#split})
     * @throws IllegalArgumentException for a part of a checkpoint, which {@link #checkpoint} writes, or a format
     * written of another major than the file's
     */
    public ByteBuffer frame(JournalEntry entry)
    {
        return frame(entry, true);
    }

    /**
     * @param isChecked false only to write records that a reader takes for damage
     */
    @VisibleForTesting
    ByteBuffer frame(JournalEntry entry, boolean isChecked)
    {
        JournalRecord record = entry.record();
        JournalRecord.Type type = record.type();
        if (type == JournalRecord.Type.CHECKPOINT || type == JournalRecord.Type.CHECKPOINT_DATA
            || type == JournalRecord.Type.CHECKPOINT_END)
            throw new IllegalArgumentException("A part of a checkpoint: " + record);
        if (isChecked && record instanceof JournalRecord.SettingsChange)
            checkMajor(((JournalRecord.SettingsChange) record).settings());
        ByteBuffer payload = RecordSerializer.serialize(record);
        if (payload.remaining() > MAX_PAYLOAD_BYTES)
            throw new RecordTooLargeException("A record of " + payload.remaining() + " bytes, above "
                                              + MAX_PAYLOAD_BYTES);
        if (isChecked && record instanceof JournalRecord.TransactionRecord && payload.remaining() > MAX_PART_BYTES)
            throw new RecordTooLargeException("A transaction of " + payload.remaining() + " bytes, above "
                                              + MAX_PART_BYTES + ", not split in parts");
        return frame(record.code(), entry.sequence(), entry.durableSequence(), entry.wallClock(), payload);
    }

    /**
     * Writes the frames of a checkpoint, one at a time: none holds more than {@link #MAX_PAYLOAD_BYTES} of payload,
     * and one item at a time is in memory.
     *
     * @param sequence the sequence of the checkpoint of the header
     * @param durableSequence below {@code sequence}
     * @throws RecordTooLargeException when an item is above {@link #MAX_ITEM_BYTES}
     * @throws IllegalArgumentException for another sequence, or a format written of another major than the file's
     */
    public void checkpoint(long sequence, long durableSequence, long wallClock, Checkpoint checkpoint,
                           Consumer<ByteBuffer> frames)
    {
        checkpoint(sequence, durableSequence, wallClock, checkpoint, frames, true);
    }

    /**
     * @param isChecked false only to write checkpoints that a reader takes for damage
     */
    @VisibleForTesting
    void checkpoint(long sequence, long durableSequence, long wallClock, Checkpoint checkpoint,
                    Consumer<ByteBuffer> frames, boolean isChecked)
    {
        if (durableSequence < 0 || durableSequence >= sequence)
            throw new IllegalArgumentException("Durable sequence " + durableSequence + " for checkpoint " + sequence);
        if (isChecked && sequence != header.checkpointSequence())
            throw new IllegalArgumentException("Checkpoint " + sequence + " in a file whose header says "
                                               + header.checkpointSequence());
        if (isChecked)
            checkMajor(checkpoint.settings());
        frames.accept(frame(JournalRecord.Type.CHECKPOINT.code(), sequence, durableSequence, wallClock,
                            RecordSerializer.serialize(checkpoint.begin())));
        ByteBuffer data = ByteBuffer.allocate(MAX_PAYLOAD_BYTES);
        CRC32C crc = new CRC32C();
        long items = 0;
        long bytes = 0;
        for (JournalRecord.CheckpointItem item : checkpoint.items())
        {
            ByteBuffer value = RecordSerializer.serializeItem(item);
            if (value.remaining() > MAX_ITEM_BYTES)
                throw new RecordTooLargeException("An item of " + value.remaining() + " bytes, above "
                                                  + MAX_ITEM_BYTES);
            ByteBuffer prefix = itemPrefix(item.kind().code(), value.remaining());
            for (ByteBuffer part : new ByteBuffer[]{ prefix, value })
            {
                while (part.hasRemaining())
                {
                    int length = Math.min(part.remaining(), data.remaining());
                    ByteBuffer slice = part.duplicate();
                    slice.limit(slice.position() + length);
                    crc.update(slice.duplicate());
                    data.put(slice);
                    part.position(part.position() + length);
                    bytes += length;
                    if (!data.hasRemaining())
                    {
                        data.flip();
                        frames.accept(frame(JournalRecord.Type.CHECKPOINT_DATA.code(), sequence, durableSequence,
                                            wallClock, data));
                        data.clear();
                    }
                }
            }
            items++;
        }
        if (data.position() > 0)
        {
            data.flip();
            frames.accept(frame(JournalRecord.Type.CHECKPOINT_DATA.code(), sequence, durableSequence, wallClock, data));
        }
        JournalRecord.CheckpointEnd end = new JournalRecord.CheckpointEnd(items, bytes, (int) crc.getValue());
        frames.accept(frame(JournalRecord.Type.CHECKPOINT_END.code(), sequence, durableSequence, wallClock,
                            RecordSerializer.serialize(end)));
    }

    private static ByteBuffer itemPrefix(int kind, int length)
    {
        try (DataOutputBuffer prefix = new DataOutputBuffer(20))
        {
            prefix.writeUnsignedVInt((long) kind);
            prefix.writeUnsignedVInt((long) length);
            return prefix.asNewBuffer();
        }
        catch (IOException e)
        {
            throw new AssertionError("A buffer in memory does not fail", e);
        }
    }

    ByteBuffer frame(int type, long sequence, long durableSequence, long wallClock, ByteBuffer payload)
    {
        ByteBuffer bytes = ByteBuffer.allocate(frameLength(payload.remaining()));
        bytes.putInt(payload.remaining())
             .put((byte) type)
             .putLong(sequence)
             .putLong(durableSequence)
             .putLong(wallClock);
        bytes.putInt(crc(seed, bytes, 0, FRAME_HEAD_BYTES));
        bytes.put(payload.duplicate());
        bytes.putInt(crc(seed, bytes, 0, bytes.position()));
        bytes.position(0);
        return bytes;
    }

    /**
     * @return the length of a frame with this payload, its padding included
     */
    static long frameLength(long payloadLength)
    {
        return aligned(FRAME_OVERHEAD_BYTES + payloadLength);
    }

    static int frameLength(int payloadLength)
    {
        return (int) frameLength((long) payloadLength);
    }

    static long aligned(long length)
    {
        return (length + ALIGNMENT - 1) & -ALIGNMENT;
    }

    /**
     * @return the CRC32C of the seed (4 bytes, big-endian) then of the bytes from {@code start} to {@code end},
     * whatever the position of the buffer
     */
    static int crc(int seed, ByteBuffer bytes, int start, int end)
    {
        CRC32C crc = new CRC32C();
        updateWithSeed(crc, seed);
        ByteBuffer range = bytes.duplicate();
        range.limit(end).position(start);
        crc.update(range);
        return (int) crc.getValue();
    }

    static void updateWithSeed(CRC32C crc, int seed)
    {
        crc.update(seed >>> 24);
        crc.update(seed >>> 16);
        crc.update(seed >>> 8);
        crc.update(seed);
    }
}
