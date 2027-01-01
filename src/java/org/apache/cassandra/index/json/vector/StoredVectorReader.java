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

/**
 * Reads the stored vectors of a segment, in any order, each with one positional read at the place that the manifest gives,
 * and compares each with its checksum: to copy it, or to make something else of it. For one thread, which holds a
 * reference to the segment.
 */
public final class StoredVectorReader
{
    private final VectorSegment segment;
    private final ReadFile file;
    private final ByteBuffer buffer;

    StoredVectorReader(VectorSegment segment, ReadFile file, int vectorBytes)
    {
        this.segment = segment;
        this.file = file;
        this.buffer = ByteBuffer.allocate(vectorBytes);
    }

    /**
     * @return the stored vector, valid until the next call
     * @throws CorruptVectorFileException when it is damaged, as it was found before or now: see {@link
     * VectorSegment#damagedVectors}
     */
    public ByteBuffer read(int ordinal) throws IOException
    {
        if (segment.isAbsent(Objects.checkIndex(ordinal, segment.size())))
            throw segment.damagedVector(ordinal, null);
        buffer.clear();
        try
        {
            file.readFully(buffer, segment.entry.layout.storedVector(ordinal));
        }
        catch (CorruptVectorFileException e)
        {
            throw segment.damagedVector(ordinal, e);
        }
        buffer.flip();
        if (StoredVectors.checksum(buffer) != segment.ids().checksum(ordinal))
            throw segment.damagedVector(ordinal, null);
        return buffer;
    }
}
