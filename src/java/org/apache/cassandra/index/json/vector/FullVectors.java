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
import java.util.Objects;

import io.github.jbellis.jvector.vector.types.VectorFloat;

/**
 * The full vectors of a segment, one after the other by ordinal, from an offset in the graph file. The offset is that of
 * the manifest, so the vectors are read whatever the header of the graph holds. For one thread.
 */
public final class FullVectors
{
    private final VectorReader reader;
    private final long offset;
    private final int vectorBytes;
    private final int size;

    /**
     * @param length in bytes, of all the vectors
     */
    FullVectors(ReadFile file, long offset, long length, int dimension) throws IOException
    {
        vectorBytes = dimension * Float.BYTES;
        if (length % vectorBytes != 0 || offset + length > file.size())
            throw new CorruptVectorFileException("No vectors of dimension " + dimension + " in " + length
                                                 + " bytes at " + offset);
        this.reader = new VectorReader(file, dimension);
        this.offset = offset;
        this.size = Math.toIntExact(length / vectorBytes);
    }

    /** @return the vector, valid until the next call */
    public VectorFloat<?> read(int ordinal) throws IOException
    {
        return reader.readAt(offset + Objects.checkIndex(ordinal, size) * (long) vectorBytes);
    }

    /** @return the bytes of the last vector that was read */
    ByteBuffer bytes()
    {
        return reader.bytes();
    }
}
