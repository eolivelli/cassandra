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
import java.util.Arrays;

import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * The id of an sstable of a kind that this release does not know, written by a later minor format. It equals no id of
 * this release, so it names no live sstable, and it is written again with its kind and its bytes.
 * <p>
 * {@code SSTableIdFactory.COMPARATOR} does not know it: it must stay out of the sorted structures that use it.
 */
public final class UnknownSSTableId implements SSTableId<UnknownSSTableId>
{
    private static final byte[] EMPTY = new byte[0];

    private final int kind;
    private final byte[] bytes;

    /**
     * @param kind the code of its kind, unknown to this release
     * @param bytes copied
     */
    public UnknownSSTableId(int kind, ByteBuffer bytes)
    {
        if (kind < PayloadInput.FIRST_UNKNOWN_ID_KIND)
            throw new IllegalArgumentException("A kind of sstable id that this release knows: " + kind);
        this.kind = kind;
        this.bytes = bytes.hasRemaining() ? ByteBufferUtil.getArray(bytes) : EMPTY;
    }

    public int kind()
    {
        return kind;
    }

    @Override
    public ByteBuffer asBytes()
    {
        return ByteBuffer.wrap(bytes).asReadOnlyBuffer();
    }

    byte[] bytes()
    {
        return bytes;
    }

    @Override
    public int compareTo(UnknownSSTableId other)
    {
        int byKind = Integer.compare(kind, other.kind);
        return byKind != 0 ? byKind : Arrays.compareUnsigned(bytes, other.bytes);
    }

    @Override
    public boolean equals(Object other)
    {
        return other instanceof UnknownSSTableId && kind == ((UnknownSSTableId) other).kind
               && Arrays.equals(bytes, ((UnknownSSTableId) other).bytes);
    }

    @Override
    public int hashCode()
    {
        return 31 * kind + Arrays.hashCode(bytes);
    }

    @Override
    public String toString()
    {
        return "unknown-" + kind + '-' + ByteBufferUtil.bytesToHex(ByteBuffer.wrap(bytes));
    }
}
