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
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;

import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorFloat;

/**
 * The full vectors of a segment, one after the other by ordinal, from an offset in a file. Each is read with one
 * positional read. The offset is that of our manifest: no header of the file is read.
 * <p>
 * For one thread.
 */
final class FullVectors
{
    private final FileChannel file;
    private final long offset;
    private final float[] values;
    private final VectorFloat<?> vector;
    private final ByteBuffer buffer;

    /**
     * @param length in bytes, of all the vectors
     */
    FullVectors(FileChannel file, long offset, long length, int dimension) throws IOException
    {
        if (length % (dimension * (long) Float.BYTES) != 0 || offset + length > file.size())
            throw new IOException("No vectors of dimension " + dimension + " in " + length + " bytes at " + offset);
        this.file = file;
        this.offset = offset;
        this.values = new float[dimension];
        this.vector = VectorizationProvider.getInstance().getVectorTypeSupport().createFloatVector(values);
        this.buffer = ByteBuffer.allocateDirect(dimension * Float.BYTES).order(ByteOrder.BIG_ENDIAN);
    }

    /** @return the vector, valid until the next call */
    VectorFloat<?> read(int ordinal) throws IOException
    {
        buffer.clear();
        RecordReader.readAt(file, buffer, offset + ordinal * (long) buffer.capacity());
        buffer.flip();
        buffer.asFloatBuffer().get(values);
        return vector;
    }
}
