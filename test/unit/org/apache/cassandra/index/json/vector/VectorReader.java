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

import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorFloat;

/**
 * Reads vectors of a file, each with one positional read. The components are floats, big endian. For one thread.
 */
final class VectorReader
{
    private final ReadFile file;
    private final float[] values;
    private final VectorFloat<?> vector;
    private final ByteBuffer buffer;

    VectorReader(ReadFile file, int dimension)
    {
        this.file = file;
        this.values = new float[dimension];
        this.vector = VectorizationProvider.getInstance().getVectorTypeSupport().createFloatVector(values);
        this.buffer = ByteBuffer.allocateDirect(dimension * Float.BYTES);
    }

    /** @return the vector at a position of the file, valid until the next call */
    VectorFloat<?> readAt(long position) throws IOException
    {
        buffer.clear();
        file.readFully(buffer, position);
        return decode(buffer);
    }

    /** @return the bytes of the last vector that was read */
    ByteBuffer bytes()
    {
        buffer.position(0);
        return buffer;
    }

    /** @return the vector at the start of the bytes, valid until the next call */
    VectorFloat<?> decode(ByteBuffer bytes)
    {
        bytes.position(0);
        bytes.asFloatBuffer().get(values);
        return vector;
    }
}
