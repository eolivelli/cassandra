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

package org.apache.cassandra.index;

import java.io.EOFException;
import java.io.IOException;

import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.TrackedDataInputPlus;

import static org.apache.cassandra.db.TypeSizes.sizeof;
import static org.apache.cassandra.db.TypeSizes.sizeofUnsignedVInt;

/**
 * Serializes a message parameter of an index read: a version byte, the length of the fields as an unsigned vint, then
 * the fields. Later versions only append fields, so a reader reads the fields it knows and skips the rest of that
 * length.
 * <p>
 * A value is read while the header of its message is parsed, where an exception closes the connection and drops every
 * message in flight on it. So a value that is wrong in itself, of an unknown version, shorter than its known fields or
 * with a field out of its range, is skipped to the end of its length and read as a malformed value, which fails only
 * the message that carries it. Only a length that the input cannot hold is an exception.
 *
 * @param <T> the type of the parameter
 */
abstract class IndexReadParamSerializer<T> implements IVersionedSerializer<T>
{
    /** The version of the fields that this node writes. */
    static final byte VERSION = 1;

    /** A field out of its range, or a value too long for its length. */
    static final class MalformedException extends Exception
    {
        MalformedException(String reason)
        {
            super(reason, null, false, false);
        }
    }

    @Override
    public void serialize(T value, DataOutputPlus out, int version) throws IOException
    {
        if (isMalformed(value))
            throw new IllegalStateException("A malformed index read parameter is never sent");
        out.writeByte(VERSION);
        out.writeUnsignedVInt(fieldsSize(value, version));
        serializeFields(value, out, version);
    }

    @Override
    public T deserialize(DataInputPlus in, int version) throws IOException
    {
        int fieldsVersion = in.readUnsignedByte();
        long length = in.readUnsignedVInt();
        if (length < 0 || length > Integer.MAX_VALUE)
            throw new IOException("Index read parameter of " + Long.toUnsignedString(length) + " bytes");
        if (fieldsVersion < VERSION)
        {
            in.skipBytesFully((int) length);
            return malformed("Unknown version " + fieldsVersion + " of an index read parameter");
        }

        TrackedDataInputPlus fields = new TrackedDataInputPlus(in, length);
        T value;
        try
        {
            value = deserializeFields(fields, length, version);
        }
        catch (MalformedException e)
        {
            value = malformed(e.getMessage());
        }
        catch (EOFException e)
        {
            // the input itself ended: the message cannot be read
            if (fields.getBytesRead() < length)
                throw e;
            value = malformed("Index read parameter of " + length + " bytes, shorter than its known fields");
        }
        in.skipBytesFully((int) (length - fields.getBytesRead()));
        return value;
    }

    @Override
    public long serializedSize(T value, int version)
    {
        long fieldsSize = fieldsSize(value, version);
        return sizeof(VERSION) + sizeofUnsignedVInt(fieldsSize) + fieldsSize;
    }

    abstract long fieldsSize(T value, int version);

    abstract void serializeFields(T value, DataOutputPlus out, int version) throws IOException;

    /**
     * @param in the fields, limited to their length
     * @param length the length of the fields
     */
    abstract T deserializeFields(TrackedDataInputPlus in, long length, int version)
    throws IOException, MalformedException;

    abstract T malformed(String reason);

    abstract boolean isMalformed(T value);
}
