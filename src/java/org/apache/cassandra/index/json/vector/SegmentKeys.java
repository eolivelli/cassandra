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
import java.nio.file.Path;
import java.util.Objects;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.utils.FBUtilities;

/**
 * The key of each vector of a segment, by ordinal. After the header come the keys, each with its length in two bytes
 * before it, then the position in the file of the first key of each block of {@value #BLOCK}, in eight bytes. A key is
 * found from the first of its block.
 */
public final class SegmentKeys
{
    static final int BLOCK = 16;
    static final int MAX_KEY_BYTES = FBUtilities.MAX_UNSIGNED_SHORT;

    private final MappedFile file;
    private final Path path;
    private final int size;
    /** The position of the table of the blocks, which is the end of the keys. */
    private final long table;

    private SegmentKeys(MappedFile file, Path path, int size)
    {
        this.file = file;
        this.path = path;
        this.size = size;
        this.table = file.length() - tableBytes(size);
    }

    private static long tableBytes(int size)
    {
        return (size + BLOCK - 1L) / BLOCK * Long.BYTES;
    }

    interface Keys
    {
        Bytes key(int ordinal) throws IOException;
    }

    static void write(VectorFileWriter out, int size, Keys keys) throws IOException
    {
        // by block, its bytes
        IntPieces blocks = new IntPieces();
        long start = out.position();
        for (int i = 0; i < size; i++)
        {
            if (i > 0 && i % BLOCK == 0)
            {
                blocks.add((int) (out.position() - start));
                start = out.position();
            }
            byte[] key = keys.key(i).array();
            if (key.length > MAX_KEY_BYTES)
                throw new IllegalArgumentException("The key of vector " + i + " has " + key.length + " bytes");
            out.writeShort(key.length);
            out.write(key);
        }
        long block = VectorFileHeader.BYTES;
        out.writeLong(block);
        for (int i = 0; i < blocks.size(); i++)
        {
            block += blocks.get(i);
            out.writeLong(block);
        }
    }

    static SegmentKeys open(ReadFile file, int size) throws IOException
    {
        if (file.size() < VectorFileHeader.BYTES + size * (long) Short.BYTES + tableBytes(size))
            throw new CorruptVectorFileException(file.path() + " has " + file.size() + " bytes, too few for " + size + " keys");
        return new SegmentKeys(new MappedFile(file), file.path(), size);
    }

    MappedFile file()
    {
        return file;
    }

    public Bytes get(int ordinal) throws IOException
    {
        Objects.checkIndex(ordinal, size);
        long position = file.getLong(table + ordinal / BLOCK * (long) Long.BYTES);
        if (position < VectorFileHeader.BYTES)
            throw damaged(ordinal);
        int length = length(position, ordinal);
        for (int i = ordinal % BLOCK; i > 0; i--)
        {
            position += Short.BYTES + length;
            length = length(position, ordinal);
        }
        byte[] key = new byte[length];
        file.get(position + Short.BYTES, key, 0, length);
        return Bytes.wrap(key);
    }

    /** Never reads behind the keys, whatever the file holds. */
    private int length(long position, int ordinal) throws IOException
    {
        if (position > table - Short.BYTES)
            throw damaged(ordinal);
        int length = file.getUnsignedShort(position);
        if (position + Short.BYTES + length > table)
            throw damaged(ordinal);
        return length;
    }

    private CorruptVectorFileException damaged(int ordinal)
    {
        return new CorruptVectorFileException(path + " is damaged: the key of vector " + ordinal + " is not inside the keys");
    }
}
