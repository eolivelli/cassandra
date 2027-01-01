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
package org.apache.cassandra.index.json.vector;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Set;
import java.util.zip.CRC32C;

import com.google.common.collect.Sets;

/**
 * The first bytes of every file of a vector store. They tell a file from one of another kind, another store or another
 * incarnation, and from one that was renamed. All numbers are big endian:
 * <pre>
 *  0  magic "JSONVECS"
 *  8  format of the store, 4 bytes
 * 12  kind of the file, 4 bytes
 * 16  nonce of the index, 16 bytes
 * 32  incarnation, 8 bytes
 * 40  number of the file, 8 bytes: that of its name
 * 48  12 zeros
 * 60  CRC32C of the 60 bytes before
 * </pre>
 * The magic, the format and the checksum keep their places in every format, so that a file of a later one is refused and
 * not taken for a damaged one.
 */
final class VectorFileHeader
{
    enum Kind
    {
        MANIFEST(1), LOG(2), GRAPH(3), IDS(4), TOKENS(5), KEYS(6), CODES(7), SHARED_NODES(8), CODEBOOK(9);

        /** The kinds of the files of a segment. */
        static final Set<Kind> OF_SEGMENT = Sets.immutableEnumSet(GRAPH, IDS, TOKENS, KEYS, CODES, SHARED_NODES);

        final int code;

        Kind(int code)
        {
            this.code = code;
        }
    }

    static final int BYTES = 64;
    /** It grows with each change of a file, so that the files of an earlier build are refused and not found damaged. */
    static final int FORMAT = 2;
    static final long MAGIC = 0x4A534F4E56454353L;
    static final int CHECKSUM_OFFSET = BYTES - Integer.BYTES;

    private VectorFileHeader()
    {
    }

    /** @return the header, ready to be written; its last four bytes are its checksum */
    static ByteBuffer encode(Kind kind, StoreId store, long number)
    {
        ByteBuffer header = ByteBuffer.allocate(BYTES);
        header.putLong(MAGIC).putInt(FORMAT).putInt(kind.code)
              .putLong(store.nonceHigh()).putLong(store.nonceLow())
              .putLong(store.incarnation).putLong(number);
        header.putInt(CHECKSUM_OFFSET, checksum(header));
        header.position(0);
        return header;
    }

    static int checksum(ByteBuffer header)
    {
        CRC32C crc = new CRC32C();
        crc.update(header.array(), 0, CHECKSUM_OFFSET);
        return (int) crc.getValue();
    }

    /**
     * @param path for the messages
     * @return the checksum of the header
     * @throws UnsupportedVectorStoreException when the header is intact and of another format
     * @throws CorruptVectorFileException when it is not the header of this file
     */
    static int check(ReadFile file, Kind kind, StoreId store, long number) throws IOException
    {
        ByteBuffer header = ByteBuffer.allocate((int) Math.min(BYTES, file.size()));
        file.readFully(header, 0);
        header.flip();
        return check(header, file.path(), kind, store, number);
    }

    /**
     * As {@link #check(ReadFile, Kind, StoreId, long)}.
     *
     * @param content an array with the start of the file, or all of it
     */
    static int check(ByteBuffer content, Path path, Kind kind, StoreId store, long number) throws IOException
    {
        if (content.capacity() < BYTES)
            throw new CorruptVectorFileException(path + " ends in its header, after " + content.capacity() + " bytes");
        if (content.getLong(0) != MAGIC)
            throw new CorruptVectorFileException(path + " is not a file of a vector store");
        int checksum = checksum(content);
        if (content.getInt(CHECKSUM_OFFSET) != checksum)
            throw new CorruptVectorFileException("The header of " + path + " does not match its checksum");
        if (content.getInt(8) != FORMAT)
            throw new UnsupportedVectorStoreException(path + " has the format " + content.getInt(8)
                                                      + " of vector stores, and this release knows " + FORMAT + " only");
        ByteBuffer header = content.duplicate();
        header.position(0).limit(BYTES);
        if (!header.equals(encode(kind, store, number)))
            throw new CorruptVectorFileException(path + " is another file than file " + number + " of kind " + kind
                                                 + " of the vector store " + store);
        return checksum;
    }
}
