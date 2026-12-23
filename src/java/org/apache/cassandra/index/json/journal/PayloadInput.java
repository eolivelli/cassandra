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

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;

import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.ULIDBasedSSTableId;
import org.apache.cassandra.io.sstable.UUIDBasedSSTableId;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.vint.VIntCoding;

/**
 * Reads the values of a payload or of an item whose checksum is verified. Every length and count is checked against
 * the bytes left before anything is allocated for it.
 */
final class PayloadInput
{
    /** The kinds of sstable ids. */
    static final int SEQUENCE_ID = 0;
    static final int UUID_ID = 1;
    static final int ULID_ID = 2;
    static final int FIRST_UNKNOWN_ID_KIND = 3;

    private final ByteBuffer buffer;
    private final IPartitioner partitioner;

    /**
     * @param buffer the bytes, between its position and its limit; its position moves
     */
    PayloadInput(ByteBuffer buffer, IPartitioner partitioner)
    {
        this.buffer = buffer;
        this.partitioner = partitioner;
    }

    IPartitioner partitioner()
    {
        return partitioner;
    }

    int remaining()
    {
        return buffer.remaining();
    }

    /**
     * @return a value that is not negative
     */
    long readUnsigned() throws MalformedRecordException
    {
        int position = buffer.position();
        int size = VIntCoding.computeUnsignedVIntSize(buffer, position, buffer.limit());
        if (size < 0 || position + size > buffer.limit())
            throw new MalformedRecordException("A vint past the end of the value");
        long value = VIntCoding.getUnsignedVInt(buffer, position, buffer.limit());
        if (value < 0)
            throw new MalformedRecordException("A vint above 2^63 - 1");
        buffer.position(position + size);
        return value;
    }

    long readSigned() throws MalformedRecordException
    {
        int position = buffer.position();
        int size = VIntCoding.computeUnsignedVIntSize(buffer, position, buffer.limit());
        if (size < 0 || position + size > buffer.limit())
            throw new MalformedRecordException("A vint past the end of the value");
        long value = VIntCoding.getVInt(buffer, position);
        buffer.position(position + size);
        return value;
    }

    int readInt() throws MalformedRecordException
    {
        long value = readUnsigned();
        if (value > Integer.MAX_VALUE)
            throw new MalformedRecordException("A number above 2^31 - 1: " + value);
        return (int) value;
    }

    int readFixedInt() throws MalformedRecordException
    {
        if (buffer.remaining() < Integer.BYTES)
            throw new MalformedRecordException("4 bytes past the end of the value");
        return buffer.getInt();
    }

    /**
     * @return a count of values that take at least {@code minimumBytes} each
     */
    int readCount(int minimumBytes) throws MalformedRecordException
    {
        long count = readUnsigned();
        if (count > buffer.remaining() / minimumBytes)
            throw new MalformedRecordException("A count of " + count + " with " + buffer.remaining() + " bytes left");
        return (int) count;
    }

    boolean readBoolean() throws MalformedRecordException
    {
        if (!buffer.hasRemaining())
            throw new MalformedRecordException("A boolean past the end of the value");
        byte value = buffer.get();
        if (value != 0 && value != 1)
            throw new MalformedRecordException("Not a boolean: " + value);
        return value == 1;
    }

    /**
     * @return the value of the code, which may be one that this release does not know
     */
    <E extends Enum<E> & Coded> CodedValue<E> readCoded(Class<E> type) throws MalformedRecordException
    {
        return CodedValue.of(type, readInt());
    }

    /**
     * @return the value of a code of an enumeration to which only a new major format adds values
     * @throws MalformedRecordException for a code that this release does not know
     */
    <E extends Enum<E> & Coded> E readKnown(Class<E> type) throws MalformedRecordException
    {
        CodedValue<E> coded = readCoded(type);
        if (coded.known() == null)
            throw new MalformedRecordException("A code of " + type.getSimpleName()
                                               + " that only a new major format can add: " + coded.code());
        return coded.known();
    }

    /**
     * @return the next {@code length} bytes, without copying them
     */
    ByteBuffer readBytes(int length) throws MalformedRecordException
    {
        if (length < 0 || length > buffer.remaining())
            throw new MalformedRecordException(length + " bytes with " + buffer.remaining() + " left");
        ByteBuffer bytes = buffer.slice();
        bytes.limit(length);
        buffer.position(buffer.position() + length);
        return bytes;
    }

    ByteBuffer readBytesWithLength() throws MalformedRecordException
    {
        return readBytes(readInt());
    }

    String readHex(int length) throws MalformedRecordException
    {
        return ByteBufferUtil.bytesToHex(readBytes(length));
    }

    String readString() throws MalformedRecordException
    {
        int length = readInt();
        if (length == 0)
            return "";
        if (buffer.hasArray() && length <= buffer.remaining() && isAscii(buffer, length))
        {
            // the common case, without a decoder nor a copy of the buffer
            String value = new String(buffer.array(), buffer.arrayOffset() + buffer.position(), length,
                                      StandardCharsets.US_ASCII);
            buffer.position(buffer.position() + length);
            return value;
        }
        ByteBuffer bytes = readBytes(length);
        try
        {
            return StandardCharsets.UTF_8.newDecoder()
                                         .onMalformedInput(CodingErrorAction.REPORT)
                                         .onUnmappableCharacter(CodingErrorAction.REPORT)
                                         .decode(bytes)
                                         .toString();
        }
        catch (CharacterCodingException e)
        {
            throw new MalformedRecordException("A string that is not UTF-8", e);
        }
    }

    private static boolean isAscii(ByteBuffer bytes, int length)
    {
        for (int i = bytes.position(); i < bytes.position() + length; i++)
        {
            if (bytes.get(i) < 0)
                return false;
        }
        return true;
    }

    /**
     * @return the fields of the value that starts here; the fields that follow those a reader knows are skipped with it
     */
    PayloadInput readValue() throws MalformedRecordException
    {
        return new PayloadInput(readBytesWithLength(), partitioner);
    }

    /**
     * A token is the length of its bytes (4 bytes) and the bytes of its partitioner's {@code TokenFactory}; only the
     * bytes that the factory writes for the token they give are accepted.
     */
    Token readToken() throws MalformedRecordException
    {
        ByteBuffer bytes = readBytes(readFixedInt());
        Token token;
        try
        {
            Token.TokenFactory factory = partitioner.getTokenFactory();
            token = factory.fromByteArray(bytes.duplicate());
            if (!factory.toByteArray(token).equals(bytes))
                throw new MalformedRecordException("Not the bytes of a token of "
                                                   + partitioner.getClass().getSimpleName());
        }
        catch (RuntimeException e)
        {
            throw new MalformedRecordException("Not a token of " + partitioner.getClass().getSimpleName(), e);
        }
        return token;
    }

    Range<Token> readRange() throws MalformedRecordException
    {
        Token left = readToken();
        Token right = readToken();
        return new Range<>(left, right);
    }

    /**
     * An sstable id is its kind, the length of its bytes and its bytes; an id of a kind that this release does not
     * know is an {@link UnknownSSTableId}.
     */
    SSTableId readSSTableId() throws MalformedRecordException
    {
        int kind = readInt();
        int length = readInt();
        if (kind == SEQUENCE_ID)
        {
            // read in place: no slice of the buffer for the most frequent kind
            if (length != Integer.BYTES || buffer.remaining() < Integer.BYTES || buffer.getInt(buffer.position()) < 0)
                throw new MalformedRecordException("Not the bytes of a sequence of an sstable");
            return new SequenceBasedSSTableId(buffer.getInt());
        }
        if (kind >= FIRST_UNKNOWN_ID_KIND && length == 0)
            return new UnknownSSTableId(kind, ByteBufferUtil.EMPTY_BYTE_BUFFER);
        ByteBuffer bytes = readBytes(length);
        if (kind >= FIRST_UNKNOWN_ID_KIND)
            return new UnknownSSTableId(kind, bytes);
        if (bytes.remaining() != 16)
            throw new MalformedRecordException("An sstable id of kind " + kind + " with " + bytes.remaining()
                                               + " bytes");
        return kind == UUID_ID ? UUIDBasedSSTableId.Builder.instance.fromBytes(bytes)
                               : ULIDBasedSSTableId.Builder.instance.fromBytes(bytes);
    }

    TimeUUID readTimeUUID() throws MalformedRecordException
    {
        if (buffer.remaining() < 16)
            throw new MalformedRecordException("A transaction id past the end of the value");
        long msb = buffer.getLong();
        long lsb = buffer.getLong();
        if (((msb >>> 12) & 0xF) != 1)
            throw new MalformedRecordException("Not a transaction id: version " + ((msb >>> 12) & 0xF));
        return TimeUUID.fromBytes(msb, lsb);
    }
}
