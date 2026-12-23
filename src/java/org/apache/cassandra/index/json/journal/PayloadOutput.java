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
import java.util.List;
import java.util.Map;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.ULIDBasedSSTableId;
import org.apache.cassandra.io.sstable.UUIDBasedSSTableId;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.TimeUUID;

/**
 * Writes the values of a payload, the counterpart of {@link PayloadInput}.
 */
final class PayloadOutput
{
    /** Writes the fields of a value. */
    interface Fields<T>
    {
        void write(T value, PayloadOutput out) throws IOException;
    }

    private final DataOutputBuffer out;

    PayloadOutput(DataOutputBuffer out)
    {
        this.out = out;
    }

    void writeUnsigned(long value) throws IOException
    {
        out.writeUnsignedVInt(Ids.check(value));
    }

    void writeSigned(long value) throws IOException
    {
        out.writeVInt(value);
    }

    void writeFixedInt(int value) throws IOException
    {
        out.writeInt(value);
    }

    void writeBoolean(boolean value) throws IOException
    {
        out.writeByte(value ? 1 : 0);
    }

    void writeCoded(CodedValue<?> value) throws IOException
    {
        writeUnsigned(value.code());
    }

    void writeCode(Coded value) throws IOException
    {
        writeUnsigned(value.code());
    }

    void writeRaw(byte[] bytes) throws IOException
    {
        out.write(bytes);
    }

    void writeBytesWithLength(ByteBuffer bytes) throws IOException
    {
        writeUnsigned(bytes.remaining());
        // the output copies a read-only buffer on the heap as if it were direct
        if (bytes.isReadOnly() && !bytes.isDirect())
            out.write(ByteBufferUtil.getArray(bytes));
        else
            out.write(bytes.duplicate());
    }

    void writeHex(String hex) throws IOException
    {
        out.write(Hex.hexToBytes(hex));
    }

    void writeString(String value) throws IOException
    {
        writeBytesWithLength(ByteBuffer.wrap(value.getBytes(StandardCharsets.UTF_8)));
    }

    /**
     * Writes a value as its length and its fields, so that a reader that knows fewer fields skips the others.
     */
    <T> void writeValue(T value, Fields<? super T> fields) throws IOException
    {
        try (DataOutputBuffer nested = new DataOutputBuffer())
        {
            fields.write(value, new PayloadOutput(nested));
            writeBytesWithLength(nested.asNewBuffer());
        }
    }

    <T> void writeList(List<T> values, Fields<? super T> fields) throws IOException
    {
        writeUnsigned(values.size());
        for (T value : values)
            fields.write(value, this);
    }

    /**
     * @param values in the order of their keys
     */
    void writeMap(Map<String, String> values) throws IOException
    {
        writeUnsigned(values.size());
        for (Map.Entry<String, String> entry : values.entrySet())
        {
            writeString(entry.getKey());
            writeString(entry.getValue());
        }
    }

    void writeToken(Token token) throws IOException
    {
        ByteBuffer bytes = token.getPartitioner().getTokenFactory().toByteArray(token);
        out.writeInt(bytes.remaining());
        out.write(bytes.duplicate());
    }

    void writeRange(Range<Token> range) throws IOException
    {
        writeToken(range.left);
        writeToken(range.right);
    }

    void writeSSTableId(SSTableId id) throws IOException
    {
        if (id instanceof UnknownSSTableId)
        {
            writeUnsigned(((UnknownSSTableId) id).kind());
            writeBytesWithLength(ByteBuffer.wrap(((UnknownSSTableId) id).bytes()));
            return;
        }
        if (id instanceof SequenceBasedSSTableId)
            writeUnsigned(PayloadInput.SEQUENCE_ID);
        else if (id instanceof UUIDBasedSSTableId)
            writeUnsigned(PayloadInput.UUID_ID);
        else if (id instanceof ULIDBasedSSTableId)
            writeUnsigned(PayloadInput.ULID_ID);
        else
            throw new IllegalArgumentException("An sstable id of an unknown kind: " + id.getClass().getName());
        writeBytesWithLength(id.asBytes());
    }

    void writeTimeUUID(TimeUUID id) throws IOException
    {
        out.writeLong(id.msb());
        out.writeLong(id.lsb());
    }
}
