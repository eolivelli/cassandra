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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.utils.TimeUUID;

/**
 * The payloads of the records and the bytes of the items of a checkpoint. A payload holds the fields of its record in
 * the order of their accessors. A value made of several fields (a shard, a pending entry, an sstable...) is written as
 * its length and its fields; so is an item. A later minor format adds fields only after the last ones of a value, an
 * item or a record, and a reader skips those it does not know.
 */
final class RecordSerializer
{
    private interface Reader<T>
    {
        T read(PayloadInput in) throws MalformedRecordException;
    }

    /** The fewest bytes of a list element of each kind, which bounds a count by the bytes left. */
    private static final int VINT_BYTES = 1;
    private static final int VALUE_BYTES = 1;
    private static final int ID_BYTES = 2;
    private static final int RANGE_BYTES = 8;

    private static final PayloadOutput.Fields<KnownSSTable> KNOWN_VALUE =
        (v, w) -> w.writeValue(v, RecordSerializer::writeKnown);
    private static final PayloadOutput.Fields<Gap> GAP_VALUE = (v, w) -> w.writeValue(v, RecordSerializer::writeGap);
    private static final PayloadOutput.Fields<AddedSSTable> ADDED_VALUE =
        (v, w) -> w.writeValue(v, RecordSerializer::writeAddedSSTable);
    private static final PayloadOutput.Fields<PendingEntry> ENTRY_VALUE =
        (v, w) -> w.writeValue(v, RecordSerializer::writeEntry);
    private static final PayloadOutput.Fields<SSTableId> ID = (v, w) -> w.writeSSTableId(v);
    private static final PayloadOutput.Fields<Range<Token>> RANGE = (v, w) -> w.writeRange(v);

    /** Makes a part of a transaction from its number, whether more follow, and a part of each of its two lists. */
    private interface PartFactory<A, B>
    {
        JournalRecord.TransactionRecord part(int part, boolean hasMore, List<A> first, List<B> second);
    }

    private RecordSerializer()
    {
    }

    /**
     * Splits the record of a transaction into parts whose payloads are at most {@code maxBytes} each, numbered from 0:
     * the elements of its first list, then those of its second, in order, as many as fit in each part; its other fields
     * in every part. A gap or an added sstable that does not fit in a part of its own continues from the end of a part
     * to the start of the next, with a part of its ranges in each.
     *
     * @return the record alone when its payload fits
     * @throws IllegalArgumentException when an element that has no ranges to share out does not fit in a part
     */
    static List<JournalRecord.TransactionRecord> split(JournalRecord.TransactionRecord record, int maxBytes)
    {
        if (!record.isWhole())
            throw new IllegalArgumentException("Already a part: " + record);
        if (serialize(record).remaining() <= maxBytes)
            return List.of(record);
        try
        {
            switch (record.type())
            {
                case FLUSH:
                {
                    JournalRecord.Flush flush = (JournalRecord.Flush) record;
                    Packer<KnownSSTable, Gap> packer = new Packer<>(maxBytes, (part, more, a, b) ->
                        new JournalRecord.Flush(flush.transaction(), part, more, flush.epoch(), a, b));
                    for (KnownSSTable sstable : flush.sstables())
                        packer.add(sstable, KNOWN_VALUE, null, true);
                    for (Gap gap : flush.gaps())
                        packer.add(gap, GAP_VALUE, TransactionParts.GAP, false);
                    return packer.finish();
                }
                case ADD:
                {
                    JournalRecord.Add add = (JournalRecord.Add) record;
                    Packer<AddedSSTable, Range<Token>> packer = new Packer<>(maxBytes, (part, more, a, b) ->
                        new JournalRecord.Add(add.transaction(), part, more, add.cause(), a, b));
                    for (AddedSSTable sstable : add.sstables())
                        packer.add(sstable, ADDED_VALUE, TransactionParts.ADDED, true);
                    for (Range<Token> range : add.notIndexed())
                        packer.add(range, RANGE, null, false);
                    return packer.finish();
                }
                case REPLACE:
                {
                    JournalRecord.Replace replace = (JournalRecord.Replace) record;
                    Packer<SSTableId, KnownSSTable> packer = new Packer<>(maxBytes, (part, more, a, b) ->
                        new JournalRecord.Replace(replace.transaction(), part, more, a, b));
                    for (SSTableId id : replace.inputs())
                        packer.add(id, ID, null, true);
                    for (KnownSSTable sstable : replace.outputs())
                        packer.add(sstable, KNOWN_VALUE, null, false);
                    return packer.finish();
                }
                case DROP:
                {
                    JournalRecord.Drop drop = (JournalRecord.Drop) record;
                    Packer<SSTableId, PendingEntry> packer = new Packer<>(maxBytes, (part, more, a, b) ->
                        new JournalRecord.Drop(drop.transaction(), part, more, a, b));
                    for (SSTableId id : drop.ids())
                        packer.add(id, ID, null, true);
                    for (PendingEntry entry : drop.entries())
                        packer.add(entry, ENTRY_VALUE, null, false);
                    return packer.finish();
                }
                default:
                    throw new AssertionError(record.type());
            }
        }
        catch (IOException e)
        {
            throw new AssertionError("A buffer in memory does not fail", e);
        }
    }

    /**
     * Fills the parts of a transaction one after the other.
     */
    private static final class Packer<A, B>
    {
        private final int maxBytes;
        private final PartFactory<A, B> factory;
        /**
         * The bytes of a part with empty lists, and 8 more: each count takes at most 3 bytes in a part of 1 MiB (1
         * here), and the part field at most 3 below part 2^20 (1 here).
         */
        private final int empty;
        private final List<JournalRecord.TransactionRecord> parts = new ArrayList<>();
        private final DataOutputBuffer buffer = new DataOutputBuffer();
        private final PayloadOutput out = new PayloadOutput(buffer);
        private List<A> first = new ArrayList<>();
        private List<B> second = new ArrayList<>();
        private int bytes;

        Packer(int maxBytes, PartFactory<A, B> factory)
        {
            this.maxBytes = maxBytes;
            this.factory = factory;
            this.empty = serialize(factory.part(1, true, List.of(), List.of())).remaining() + 8;
            this.bytes = empty;
        }

        @SuppressWarnings("unchecked")
        <T> void add(T value, PayloadOutput.Fields<? super T> fields, TransactionParts.Ranged<T> ranged,
                     boolean isFirst) throws IOException
        {
            List<T> list = isFirst ? (List<T>) first : (List<T>) second;
            int size = size(value, fields);
            if (bytes + size <= maxBytes)
            {
                list.add(value);
                bytes += size;
                return;
            }
            if (empty + size <= maxBytes || ranged == null || ranged.ranges(value).isEmpty())
            {
                if (empty + size > maxBytes)
                    throw new IllegalArgumentException("An element of " + size + " bytes does not fit in a part of "
                                                       + maxBytes + " bytes");
                next();
                (isFirst ? (List<T>) first : (List<T>) second).add(value);
                bytes += size;
                return;
            }
            // too large for a part of its own: it continues from part to part with a part of its ranges in each, and
            // its value length and its count take at most 4 more bytes each
            List<Range<Token>> ranges = ranged.ranges(value);
            int head = size(ranged.withRanges(value, List.of()), fields) + 8;
            int from = 0;
            while (from < ranges.size())
            {
                int to = from;
                int chunk = head;
                while (to < ranges.size())
                {
                    int range = size(ranges.get(to), (r, w) -> w.writeRange(r));
                    if (bytes + chunk + range > maxBytes)
                        break;
                    chunk += range;
                    to++;
                }
                if (to == from)
                {
                    if (bytes == empty)
                        throw new IllegalArgumentException("A range does not fit in a part of " + maxBytes + " bytes");
                    next();
                    continue;
                }
                (isFirst ? (List<T>) first : (List<T>) second).add(ranged.withRanges(value, ranges.subList(from, to)));
                bytes += chunk;
                from = to;
                if (from < ranges.size())
                    next();
            }
        }

        private void next()
        {
            parts.add(factory.part(parts.size(), true, first, second));
            first = new ArrayList<>();
            second = new ArrayList<>();
            bytes = empty;
        }

        List<JournalRecord.TransactionRecord> finish()
        {
            parts.add(factory.part(parts.size(), false, first, second));
            return parts;
        }

        private <T> int size(T value, PayloadOutput.Fields<? super T> fields) throws IOException
        {
            long before = buffer.position();
            fields.write(value, out);
            return (int) (buffer.position() - before);
        }
    }

    static ByteBuffer serialize(JournalRecord record)
    {
        try (DataOutputBuffer buffer = new DataOutputBuffer())
        {
            write(record, new PayloadOutput(buffer));
            return buffer.asNewBuffer();
        }
        catch (IOException e)
        {
            throw new AssertionError("A buffer in memory does not fail", e);
        }
    }

    /**
     * @return the bytes of an item of a checkpoint, without its kind and its length
     */
    static ByteBuffer serializeItem(JournalRecord.CheckpointItem item)
    {
        try (DataOutputBuffer buffer = new DataOutputBuffer())
        {
            writeItem(item, new PayloadOutput(buffer));
            return buffer.asNewBuffer();
        }
        catch (IOException e)
        {
            throw new AssertionError("A buffer in memory does not fail", e);
        }
    }

    /**
     * @param code the code of the type of the record
     * @param payload verified by its checksum
     */
    static JournalRecord deserialize(int code, ByteBuffer payload,
                                     IPartitioner partitioner) throws MalformedRecordException
    {
        JournalRecord.Type type = JournalRecord.Type.of(code);
        if (type == null)
            return new JournalRecord.Unknown(code, payload);
        if (type == JournalRecord.Type.CHECKPOINT_DATA)
            throw new MalformedRecordException("The data of a checkpoint is not a record");
        try
        {
            return read(type, new PayloadInput(payload.duplicate(), partitioner));
        }
        catch (IllegalArgumentException | NullPointerException e)
        {
            throw new MalformedRecordException("A value out of its domain in a record of type " + type, e);
        }
    }

    /**
     * @param kind the code of the kind of the item
     * @param bytes the bytes of the item, verified by the checksums of the frames that carry them
     */
    static JournalRecord.CheckpointItem deserializeItem(int kind, ByteBuffer bytes,
                                                        IPartitioner partitioner) throws MalformedRecordException
    {
        CodedValue<JournalRecord.CheckpointItem.Kind> coded;
        coded = CodedValue.of(JournalRecord.CheckpointItem.Kind.class, kind);
        if (coded.known() == null)
            return JournalRecord.CheckpointItem.unknown(kind, bytes);
        try
        {
            return readItem(coded.known(), new PayloadInput(bytes.duplicate(), partitioner));
        }
        catch (IllegalArgumentException | NullPointerException e)
        {
            throw new MalformedRecordException("A value out of its domain in an item of kind " + coded, e);
        }
    }

    private static void write(JournalRecord record, PayloadOutput out) throws IOException
    {
        JournalRecord.Type type = record.type();
        if (type == null)
        {
            out.writeRaw(((JournalRecord.Unknown) record).bytes());
            return;
        }
        switch (type)
        {
            case CHECKPOINT:
            {
                JournalRecord.CheckpointBegin begin = (JournalRecord.CheckpointBegin) record;
                out.writeSigned(begin.time());
                out.writeUnsigned(begin.nextGenerationId());
                out.writeUnsigned(begin.nextShardId());
                out.writeUnsigned(begin.lowWaterMark());
                out.writeBoolean(begin.truncate() != null);
                if (begin.truncate() != null)
                    out.writeValue(begin.truncate(), (t, o) -> {
                        o.writeCode(t.step());
                        o.writeSigned(t.truncatedAt());
                    });
                out.writeValue(begin.settings(), RecordSerializer::writeSettings);
                break;
            }
            case CHECKPOINT_DATA:
                throw new IllegalArgumentException("Items are written by the frames of a checkpoint: " + record);
            case CHECKPOINT_END:
            {
                JournalRecord.CheckpointEnd end = (JournalRecord.CheckpointEnd) record;
                out.writeUnsigned(end.items());
                out.writeUnsigned(end.bytes());
                out.writeFixedInt(end.checksum());
                break;
            }
            case GENERATION:
            {
                JournalRecord.GenerationChange change = (JournalRecord.GenerationChange) record;
                out.writeUnsigned(change.id());
                out.writeBoolean(change.generation() != null);
                if (change.generation() != null)
                    out.writeValue(change.generation(), RecordSerializer::writeGeneration);
                break;
            }
            case SHARDS:
            {
                JournalRecord.Shards shards = (JournalRecord.Shards) record;
                out.writeList(shards.removed(), (v, w) -> w.writeUnsigned(v));
                out.writeList(shards.added(), (v, w) -> w.writeValue(v, RecordSerializer::writeShard));
                out.writeBoolean(shards.generationSwitched() != null);
                if (shards.generationSwitched() != null)
                    out.writeUnsigned(shards.generationSwitched());
                out.writeList(shards.entries(), (v, w) -> w.writeValue(v, RecordSerializer::writeEntry));
                out.writeBoolean(shards.moved() != null);
                if (shards.moved() != null)
                    out.writeValue(shards.moved(), RecordSerializer::writeTarget);
                break;
            }
            case SHARD_FAILED:
            {
                JournalRecord.ShardFailed failed = (JournalRecord.ShardFailed) record;
                out.writeUnsigned(failed.shard());
                out.writeString(failed.reason());
                out.writeBoolean(failed.isCorrupt());
                out.writeUnsigned(failed.attempts());
                break;
            }
            case SHARD_REOPENED:
                out.writeUnsigned(((JournalRecord.ShardReopened) record).shard());
                break;
            case FLUSH:
            {
                JournalRecord.Flush flush = (JournalRecord.Flush) record;
                out.writeTimeUUID(flush.transaction());
                writePart(flush, out);
                out.writeUnsigned(flush.epoch());
                out.writeList(flush.sstables(), KNOWN_VALUE);
                out.writeList(flush.gaps(), GAP_VALUE);
                break;
            }
            case ADD:
            {
                JournalRecord.Add add = (JournalRecord.Add) record;
                out.writeTimeUUID(add.transaction());
                writePart(add, out);
                out.writeCoded(add.cause());
                out.writeList(add.sstables(), ADDED_VALUE);
                out.writeList(add.notIndexed(), RANGE);
                break;
            }
            case REPLACE:
            {
                JournalRecord.Replace replace = (JournalRecord.Replace) record;
                out.writeTimeUUID(replace.transaction());
                writePart(replace, out);
                out.writeList(replace.inputs(), ID);
                out.writeList(replace.outputs(), KNOWN_VALUE);
                break;
            }
            case DROP:
            {
                JournalRecord.Drop drop = (JournalRecord.Drop) record;
                out.writeTimeUUID(drop.transaction());
                writePart(drop, out);
                out.writeList(drop.ids(), ID);
                out.writeList(drop.entries(), ENTRY_VALUE);
                break;
            }
            case ABORT:
                out.writeTimeUUID(((JournalRecord.Abort) record).transaction());
                break;
            case BUILT:
            {
                JournalRecord.Built built = (JournalRecord.Built) record;
                out.writeCoded(built.kind());
                out.writeValue(built.target(), RecordSerializer::writeTarget);
                out.writeList(built.ranges(), (v, w) -> w.writeRange(v));
                out.writeList(built.read(), (v, w) -> w.writeSSTableId(v));
                out.writeUnsigned(built.startSequence());
                break;
            }
            case PENDING:
            {
                JournalRecord.Pending pending = (JournalRecord.Pending) record;
                out.writeList(pending.entries(), (v, w) -> w.writeValue(v, RecordSerializer::writeReplacingEntry));
                out.writeBoolean(pending.kept() != null);
                if (pending.kept() != null)
                    out.writeList(pending.kept(), (v, w) -> w.writeRange(v));
                break;
            }
            case CONFIRMED:
                out.writeUnsigned(((JournalRecord.Confirmed) record).epoch());
                break;
            case RETIRED:
            {
                JournalRecord.Retired retired = (JournalRecord.Retired) record;
                out.writeCoded(retired.kind());
                out.writeUnsigned(retired.value());
                break;
            }
            case TRUNCATE:
            {
                JournalRecord.Truncate truncate = (JournalRecord.Truncate) record;
                out.writeCode(truncate.step());
                out.writeSigned(truncate.truncatedAt());
                out.writeList(truncate.sstables(), (v, w) -> w.writeValue(v, RecordSerializer::writeTruncated));
                out.writeList(truncate.entries(), (v, w) -> w.writeValue(v, RecordSerializer::writeEntry));
                out.writeList(truncate.removed(), (v, w) -> w.writeUnsigned(v));
                out.writeList(truncate.added(), (v, w) -> w.writeValue(v, RecordSerializer::writeShard));
                out.writeList(truncate.retired(), (v, w) -> w.writeUnsigned(v));
                break;
            }
            case SETTINGS:
                writeSettings(((JournalRecord.SettingsChange) record).settings(), out);
                break;
            default:
                throw new AssertionError(type);
        }
    }

    private static JournalRecord read(JournalRecord.Type type, PayloadInput in) throws MalformedRecordException
    {
        switch (type)
        {
            case CHECKPOINT:
            {
                long time = in.readSigned();
                long nextGenerationId = in.readUnsigned();
                long nextShardId = in.readUnsigned();
                long lowWaterMark = in.readUnsigned();
                TruncateMarker truncate = null;
                if (in.readBoolean())
                {
                    PayloadInput marker = in.readValue();
                    truncate = new TruncateMarker(marker.readKnown(TruncateMarker.Step.class), marker.readSigned(),
                                                  List.of());
                }
                return new JournalRecord.CheckpointBegin(time, nextGenerationId, nextShardId, lowWaterMark, truncate,
                                                         readSettings(in.readValue()));
            }
            case CHECKPOINT_END:
                return new JournalRecord.CheckpointEnd(in.readUnsigned(), in.readUnsigned(), in.readFixedInt());
            case GENERATION:
            {
                long id = in.readUnsigned();
                return new JournalRecord.GenerationChange(id, in.readBoolean() ? readGeneration(in.readValue()) : null);
            }
            case SHARDS:
                return new JournalRecord.Shards(readList(in, VINT_BYTES, PayloadInput::readUnsigned),
                                                readList(in, VALUE_BYTES, i -> readShard(i.readValue())),
                                                in.readBoolean() ? in.readUnsigned() : null,
                                                readList(in, VALUE_BYTES, i -> readEntry(i.readValue())),
                                                in.readBoolean() ? readTarget(in.readValue()) : null);
            case SHARD_FAILED:
                return new JournalRecord.ShardFailed(in.readUnsigned(), in.readString(), in.readBoolean(),
                                                     in.readInt());
            case SHARD_REOPENED:
                return new JournalRecord.ShardReopened(in.readUnsigned());
            case FLUSH:
            {
                TimeUUID transaction = in.readTimeUUID();
                int part = in.readInt();
                return new JournalRecord.Flush(transaction,
                                               part >>> 1,
                                               (part & 1) == 1,
                                               in.readUnsigned(),
                                               readList(in, VALUE_BYTES, i -> readKnown(i.readValue())),
                                               readList(in, VALUE_BYTES, i -> readGap(i.readValue())));
            }
            case ADD:
            {
                TimeUUID transaction = in.readTimeUUID();
                int part = in.readInt();
                return new JournalRecord.Add(transaction,
                                             part >>> 1,
                                             (part & 1) == 1,
                                             in.readCoded(PendingEntry.Cause.class),
                                             readList(in, VALUE_BYTES, i -> readAddedSSTable(i.readValue())),
                                             readList(in, RANGE_BYTES, PayloadInput::readRange));
            }
            case REPLACE:
            {
                TimeUUID transaction = in.readTimeUUID();
                int part = in.readInt();
                return new JournalRecord.Replace(transaction,
                                                 part >>> 1,
                                                 (part & 1) == 1,
                                                 readList(in, ID_BYTES, PayloadInput::readSSTableId),
                                                 readList(in, VALUE_BYTES, i -> readKnown(i.readValue())));
            }
            case DROP:
            {
                TimeUUID transaction = in.readTimeUUID();
                int part = in.readInt();
                return new JournalRecord.Drop(transaction,
                                              part >>> 1,
                                              (part & 1) == 1,
                                              readList(in, ID_BYTES, PayloadInput::readSSTableId),
                                              readList(in, VALUE_BYTES, i -> readEntry(i.readValue())));
            }
            case ABORT:
                return new JournalRecord.Abort(in.readTimeUUID());
            case BUILT:
                return new JournalRecord.Built(in.readCoded(JournalRecord.BuiltKind.class),
                                               readTarget(in.readValue()),
                                               readList(in, RANGE_BYTES, PayloadInput::readRange),
                                               readList(in, ID_BYTES, PayloadInput::readSSTableId),
                                               in.readUnsigned());
            case PENDING:
                return new JournalRecord.Pending(readList(in, VALUE_BYTES, i -> readReplacingEntry(i.readValue())),
                                                 in.readBoolean() ? readList(in, RANGE_BYTES, PayloadInput::readRange)
                                                     : null);
            case CONFIRMED:
                return new JournalRecord.Confirmed(in.readUnsigned());
            case RETIRED:
                return new JournalRecord.Retired(in.readCoded(JournalRecord.RetiredKind.class), in.readUnsigned());
            case TRUNCATE:
                return new JournalRecord.Truncate(in.readKnown(TruncateMarker.Step.class),
                                                  in.readSigned(),
                                                  readList(in, VALUE_BYTES, i -> readTruncated(i.readValue())),
                                                  readList(in, VALUE_BYTES, i -> readEntry(i.readValue())),
                                                  readList(in, VINT_BYTES, PayloadInput::readUnsigned),
                                                  readList(in, VALUE_BYTES, i -> readShard(i.readValue())),
                                                  readList(in, VINT_BYTES, PayloadInput::readUnsigned));
            case SETTINGS:
                return new JournalRecord.SettingsChange(readSettings(in));
            default:
                throw new AssertionError(type);
        }
    }

    private static void writeItem(JournalRecord.CheckpointItem item, PayloadOutput out) throws IOException
    {
        JournalRecord.CheckpointItem.Kind kind = item.kind().known();
        if (kind == null)
        {
            out.writeRaw(item.unknownArray());
            return;
        }
        Object value = item.value();
        switch (kind)
        {
            case GENERATION:
                writeGeneration((Generation) value, out);
                break;
            case SHARD:
                writeShard((Shard) value, out);
                break;
            case ENDED_EPOCH:
                out.writeUnsigned((Long) value);
                break;
            case KNOWN:
                writeKnown((KnownSSTable) value, out);
                break;
            case PENDING:
            {
                CheckpointEntry entry = (CheckpointEntry) value;
                out.writeValue(entry.entry(), RecordSerializer::writeEntry);
                out.writeList(entry.sequences(), (v, w) -> w.writeUnsigned(v));
                break;
            }
            case TRUNCATED:
                writeTruncated((TruncatedSSTables) value, out);
                break;
            case OPEN_TRANSACTION:
            {
                OpenTransaction open = (OpenTransaction) value;
                out.writeUnsigned(open.sequence());
                out.writeUnsigned(open.record().code());
                out.writeBytesWithLength(serialize(open.record()));
                break;
            }
            default:
                throw new AssertionError(kind);
        }
    }

    private static JournalRecord.CheckpointItem readItem(JournalRecord.CheckpointItem.Kind kind,
                                                         PayloadInput in) throws MalformedRecordException
    {
        switch (kind)
        {
            case GENERATION:
                return JournalRecord.CheckpointItem.of(readGeneration(in));
            case SHARD:
                return JournalRecord.CheckpointItem.of(readShard(in));
            case ENDED_EPOCH:
                return JournalRecord.CheckpointItem.endedEpoch(in.readUnsigned());
            case KNOWN:
                return JournalRecord.CheckpointItem.of(readKnown(in));
            case PENDING:
            {
                PendingEntry entry = readEntry(in.readValue());
                List<Long> sequences = readList(in, VINT_BYTES, PayloadInput::readUnsigned);
                if (sequences.size() != entry.ranges().size())
                    throw new MalformedRecordException(sequences.size() + " sequences for " + entry.ranges().size()
                                                       + " ranges");
                return JournalRecord.CheckpointItem.of(new CheckpointEntry(entry, sequences));
            }
            case TRUNCATED:
                return JournalRecord.CheckpointItem.of(readTruncated(in));
            case OPEN_TRANSACTION:
            {
                long sequence = in.readUnsigned();
                int code = in.readInt();
                if (code > 0xFF)
                    throw new MalformedRecordException("Not the code of a record type: " + code);
                JournalRecord.Type type = JournalRecord.Type.of(code);
                if (type != null && type != JournalRecord.Type.FLUSH && type != JournalRecord.Type.ADD
                    && type != JournalRecord.Type.REPLACE && type != JournalRecord.Type.DROP)
                    throw new MalformedRecordException("An open transaction of type " + type);
                JournalRecord record = deserialize(code, in.readBytesWithLength(), in.partitioner());
                return JournalRecord.CheckpointItem.of(new OpenTransaction(sequence, record));
            }
            default:
                throw new AssertionError(kind);
        }
    }

    /**
     * Writes the number of the part and whether more follow as one number: the part times two, plus one when more
     * follow.
     */
    private static void writePart(JournalRecord.TransactionRecord record, PayloadOutput out) throws IOException
    {
        out.writeUnsigned(((long) record.part() << 1) | (record.hasMore() ? 1 : 0));
    }

    private static <T> List<T> readList(PayloadInput in, int minimumBytes,
                                        Reader<T> reader) throws MalformedRecordException
    {
        int count = in.readCount(minimumBytes);
        List<T> values = new ArrayList<>(count);
        for (int i = 0; i < count; i++)
            values.add(reader.read(in));
        return values;
    }

    private static Map<String, String> readMap(PayloadInput in) throws MalformedRecordException
    {
        int count = in.readCount(2);
        TreeMap<String, String> values = new TreeMap<>(Ids.UTF8_ORDER);
        String previous = null;
        for (int i = 0; i < count; i++)
        {
            String key = in.readString();
            if (previous != null && Ids.UTF8_ORDER.compare(previous, key) >= 0)
                throw new MalformedRecordException("Keys of a map out of order: " + previous + ", " + key);
            values.put(key, in.readString());
            previous = key;
        }
        return values;
    }

    private static FormatVersion readFormat(PayloadInput in) throws MalformedRecordException
    {
        long major = in.readUnsigned();
        long minor = in.readUnsigned();
        if (major > 0xFFFF || minor > 0xFFFF)
            throw new MalformedRecordException("Not a format version: " + major + '.' + minor);
        return new FormatVersion((int) major, (int) minor);
    }

    private static void writeFormat(FormatVersion format, PayloadOutput out) throws IOException
    {
        out.writeUnsigned(format.major());
        out.writeUnsigned(format.minor());
    }

    // The fields of the values below; their callers write them as a length and the fields, or as an item.

    private static void writeTarget(Target target, PayloadOutput out) throws IOException
    {
        out.writeCode(target.kind());
        out.writeUnsigned(target.id());
    }

    private static Target readTarget(PayloadInput in) throws MalformedRecordException
    {
        return new Target(in.readKnown(Target.Kind.class), in.readUnsigned());
    }

    private static void writeKnown(KnownSSTable sstable, PayloadOutput out) throws IOException
    {
        out.writeSSTableId(sstable.id());
        out.writeUnsigned(sstable.dataLength());
        out.writeCoded(sstable.checkKind());
        out.writeUnsigned(sstable.check().length() / 2);
        out.writeHex(sstable.check());
        out.writeToken(sstable.first());
        out.writeToken(sstable.last());
    }

    private static KnownSSTable readKnown(PayloadInput in) throws MalformedRecordException
    {
        SSTableId id = in.readSSTableId();
        long dataLength = in.readUnsigned();
        CodedValue<KnownSSTable.CheckKind> checkKind = in.readCoded(KnownSSTable.CheckKind.class);
        int checkLength = in.readInt();
        if (checkLength > KnownSSTable.MAX_CHECK_BYTES)
            throw new MalformedRecordException("A check value of " + checkLength + " bytes");
        return new KnownSSTable(id, dataLength, checkKind, in.readHex(checkLength), in.readToken(), in.readToken());
    }

    private static void writeGap(Gap gap, PayloadOutput out) throws IOException
    {
        out.writeValue(gap.target(), RecordSerializer::writeTarget);
        out.writeList(gap.ranges(), (v, w) -> w.writeRange(v));
    }

    private static Gap readGap(PayloadInput in) throws MalformedRecordException
    {
        return new Gap(readTarget(in.readValue()), readList(in, RANGE_BYTES, PayloadInput::readRange));
    }

    private static void writeEntry(PendingEntry entry, PayloadOutput out) throws IOException
    {
        out.writeValue(entry.target(), RecordSerializer::writeTarget);
        out.writeList(entry.ranges(), (v, w) -> w.writeRange(v));
        out.writeBoolean(entry.source() != null);
        if (entry.source() != null)
            out.writeSSTableId(entry.source());
        else
            out.writeCoded(entry.mode());
        out.writeCoded(entry.cause());
        out.writeCoded(entry.report());
        out.writeSigned(entry.since());
    }

    private static PendingEntry readEntry(PayloadInput in) throws MalformedRecordException
    {
        Target target = readTarget(in.readValue());
        List<Range<Token>> ranges = readList(in, RANGE_BYTES, PayloadInput::readRange);
        SSTableId source = null;
        CodedValue<PendingEntry.Mode> mode = null;
        if (in.readBoolean())
            source = in.readSSTableId();
        else
            mode = in.readCoded(PendingEntry.Mode.class);
        return new PendingEntry(target,
                                ranges,
                                source,
                                mode,
                                in.readCoded(PendingEntry.Cause.class),
                                in.readCoded(PendingEntry.Report.class),
                                in.readSigned());
    }

    private static void writeReplacingEntry(ReplacingEntry entry, PayloadOutput out) throws IOException
    {
        out.writeValue(entry.entry(), RecordSerializer::writeEntry);
        out.writeList(entry.replaces(), (v, w) -> w.writeSSTableId(v));
    }

    private static ReplacingEntry readReplacingEntry(PayloadInput in) throws MalformedRecordException
    {
        return new ReplacingEntry(readEntry(in.readValue()), readList(in, ID_BYTES, PayloadInput::readSSTableId));
    }

    private static void writeAddedSSTable(AddedSSTable added, PayloadOutput out) throws IOException
    {
        out.writeValue(added.sstable(), RecordSerializer::writeKnown);
        out.writeList(added.ranges(), (v, w) -> w.writeRange(v));
        out.writeCoded(added.report());
    }

    private static AddedSSTable readAddedSSTable(PayloadInput in) throws MalformedRecordException
    {
        return new AddedSSTable(readKnown(in.readValue()),
                                readList(in, RANGE_BYTES, PayloadInput::readRange),
                                in.readCoded(PendingEntry.Report.class));
    }

    private static void writeDefinition(IndexDefinition definition, PayloadOutput out) throws IOException
    {
        out.writeString(definition.name());
        out.writeHex(definition.nonce());
        out.writeMap(definition.options());
    }

    private static IndexDefinition readDefinition(PayloadInput in) throws MalformedRecordException
    {
        return new IndexDefinition(in.readString(), in.readHex(16), readMap(in));
    }

    private static void writeGeneration(Generation generation, PayloadOutput out) throws IOException
    {
        out.writeUnsigned(generation.id());
        out.writeCode(generation.state());
        out.writeValue(generation.documentIndex(), RecordSerializer::writeDefinition);
        out.writeList(generation.pathIndexes(), (v, w) -> w.writeValue(v, RecordSerializer::writeDefinition));
        out.writeMap(generation.analyzerVersions());
        writeFormat(generation.format(), out);
    }

    private static Generation readGeneration(PayloadInput in) throws MalformedRecordException
    {
        return new Generation(in.readUnsigned(),
                              in.readKnown(Generation.State.class),
                              readDefinition(in.readValue()),
                              readList(in, VALUE_BYTES, i -> readDefinition(i.readValue())),
                              readMap(in),
                              readFormat(in));
    }

    private static void writeShard(Shard shard, PayloadOutput out) throws IOException
    {
        out.writeUnsigned(shard.id());
        out.writeUnsigned(shard.generation());
        out.writeRange(shard.slice());
        out.writeString(shard.dataDirectory());
        out.writeUnsigned(shard.splitFactor());
        out.writeString(shard.luceneVersion());
        out.writeCoded(shard.state());
        out.writeList(shard.replaces(), (v, w) -> w.writeUnsigned(v));
        out.writeBoolean(shard.failure() != null);
        if (shard.failure() != null)
            out.writeString(shard.failure());
        out.writeBoolean(shard.isCorrupt());
        out.writeUnsigned(shard.attempts());
    }

    private static Shard readShard(PayloadInput in) throws MalformedRecordException
    {
        return new Shard(in.readUnsigned(),
                         in.readUnsigned(),
                         in.readRange(),
                         in.readString(),
                         in.readInt(),
                         in.readString(),
                         in.readCoded(Shard.State.class),
                         readList(in, VINT_BYTES, PayloadInput::readUnsigned),
                         in.readBoolean() ? in.readString() : null,
                         in.readBoolean(),
                         in.readInt());
    }

    private static void writeSettings(Settings settings, PayloadOutput out) throws IOException
    {
        out.writeBoolean(settings.isDisabled());
        out.writeBoolean(settings.areReadsDisabled());
        out.writeBoolean(settings.areBuildsPaused());
        out.writeMap(settings.overrides());
        writeFormat(settings.formatWritten(), out);
    }

    private static Settings readSettings(PayloadInput in) throws MalformedRecordException
    {
        return new Settings(in.readBoolean(), in.readBoolean(), in.readBoolean(), readMap(in), readFormat(in));
    }

    private static void writeTruncated(TruncatedSSTables truncated, PayloadOutput out) throws IOException
    {
        out.writeString(truncated.dataDirectory());
        out.writeList(truncated.ids(), (v, w) -> w.writeSSTableId(v));
    }

    private static TruncatedSSTables readTruncated(PayloadInput in) throws MalformedRecordException
    {
        return new TruncatedSSTables(in.readString(), readList(in, ID_BYTES, PayloadInput::readSSTableId));
    }
}
