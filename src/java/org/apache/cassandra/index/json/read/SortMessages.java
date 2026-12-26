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

package org.apache.cassandra.index.json.read;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.exceptions.IncompatibleSchemaException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.SortPosition;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

/**
 * What the messages of a sorted query are made of.
 */
final class SortMessages
{
    /** The first byte of each message: the release of a node does not tell which layout it writes. */
    static final byte VERSION = 1;

    private SortMessages()
    {
    }

    static void checkVersion(byte version) throws IncompatibleSchemaException
    {
        if (version != VERSION)
            throw new IncompatibleSchemaException(RequestFailureReason.INCOMPATIBLE_SCHEMA,
                                                  "Unknown layout " + version + " of a message of the JSON index");
    }

    static void writeTokens(TokenIntervals tokens, DataOutputPlus out) throws IOException
    {
        out.writeUnsignedVInt32(tokens.intervals().size());
        for (TokenIntervals.Interval interval : tokens.intervals())
        {
            out.writeLong(interval.first());
            out.writeLong(interval.last());
        }
    }

    static TokenIntervals readTokens(DataInputPlus in) throws IOException
    {
        int size = in.readUnsignedVInt32();
        List<TokenIntervals.Interval> intervals = new ArrayList<>();
        for (int i = 0; i < size; i++)
        {
            long first = in.readLong();
            intervals.add(new TokenIntervals.Interval(first, in.readLong()));
        }
        return TokenIntervals.of(intervals);
    }

    static long tokensSize(TokenIntervals tokens)
    {
        int size = tokens.intervals().size();
        return TypeSizes.sizeofUnsignedVInt(size) + 2L * TypeSizes.LONG_SIZE * size;
    }

    static void writePosition(@Nullable SortPosition position, DataOutputPlus out) throws IOException
    {
        // no position has 0 sort keys
        out.writeUnsignedVInt32(position == null ? 0 : position.sortKeys().size());
        if (position == null)
            return;
        for (Bytes sortKey : position.sortKeys())
            writeBytes(sortKey, out);
        out.writeLong(position.token());
        writeBytes(position.key(), out);
    }

    @Nullable
    static SortPosition readPosition(DataInputPlus in) throws IOException
    {
        int size = in.readUnsignedVInt32();
        if (size == 0)
            return null;
        List<Bytes> sortKeys = new ArrayList<>();
        for (int i = 0; i < size; i++)
            sortKeys.add(Bytes.wrap(readBytes(in, maxBytes())));
        long token = in.readLong();
        return new SortPosition(sortKeys, token, Bytes.wrap(readBytes(in, FBUtilities.MAX_UNSIGNED_SHORT)));
    }

    static long positionSize(@Nullable SortPosition position)
    {
        if (position == null)
            return TypeSizes.sizeofUnsignedVInt(0);
        long size = TypeSizes.sizeofUnsignedVInt(position.sortKeys().size()) + TypeSizes.LONG_SIZE
                    + bytesSize(position.key());
        for (Bytes sortKey : position.sortKeys())
            size += bytesSize(sortKey);
        return size;
    }

    /**
     * Reads the ordinal of a value, written as a byte.
     */
    static <E extends Enum<E>> E readEnum(DataInputPlus in, E[] values) throws IOException
    {
        int ordinal = in.readUnsignedByte();
        if (ordinal >= values.length)
            throw new IOException("A message of the JSON index has the unknown value " + ordinal);
        return values[ordinal];
    }

    private static void writeBytes(Bytes bytes, DataOutputPlus out) throws IOException
    {
        ByteBufferUtil.writeWithVIntLength(ByteBuffer.wrap(bytes.array()), out);
    }

    /**
     * @return the most bytes that a part of a message without a limit of its own can have
     */
    static int maxBytes()
    {
        return DatabaseDescriptor.getInternodeMaxMessageSizeInBytes();
    }

    /**
     * Reads what {@link ByteBufferUtil#writeWithVIntLength} wrote, and allocates nothing for a length over the limit.
     */
    static byte[] readBytes(DataInputPlus in, int max) throws IOException
    {
        int length = in.readUnsignedVInt32();
        if (length < 0 || length > max)
            throw new IOException("A message of the JSON index has a part of " + length + " bytes, over " + max);
        byte[] bytes = new byte[length];
        in.readFully(bytes);
        return bytes;
    }

    private static long bytesSize(Bytes bytes)
    {
        return ByteBufferUtil.serializedSizeWithVIntLength(ByteBuffer.wrap(bytes.array()));
    }
}
