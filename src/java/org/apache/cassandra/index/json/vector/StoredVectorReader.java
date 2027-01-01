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
import javax.annotation.Nullable;

/**
 * Reads the stored vectors of a segment, in any order, each with one positional read at the place that the manifest gives,
 * and compares each with its checksum: to copy it, or to make something else of it. For one thread, which holds a
 * reference to the segment.
 */
public final class StoredVectorReader implements RecordReader.Vectors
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
     * @throws CorruptVectorFileException when it is damaged, as it was found before or now, or has no name: see {@link
     * VectorSegment#isAbsent}
     */
    public ByteBuffer read(int ordinal) throws IOException
    {
        if (segment.isAbsent(ordinal))
            throw new CorruptVectorFileException("Vector " + ordinal + " of segment " + segment.number() + " is absent");
        return readStored(ordinal);
    }

    private ByteBuffer readStored(int ordinal) throws IOException
    {
        buffer.clear();
        try
        {
            file.readFully(buffer, segment.entry.layout.storedVector(Objects.checkIndex(ordinal, segment.size())));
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

    /**
     * @return the vector that stands for the ordinal in a walk, valid until the next call: also of one without a name, and
     * for a damaged one that is the node of others an equal one of these. {@code null} when there is none
     */
    @Nullable
    ByteBuffer readForWalks(int ordinal) throws IOException
    {
        if (!segment.isDamaged(ordinal))
        {
            try
            {
                return readStored(ordinal);
            }
            catch (CorruptVectorFileException e)
            {
                // the segment knows it now
            }
        }
        return readEqual(ordinal);
    }

    /** That of a walk: see {@link #readForWalks}. */
    @Override
    public boolean check(int ordinal, ByteBuffer stored) throws IOException
    {
        if (!segment.isDamaged(ordinal))
        {
            if (StoredVectors.checksum(stored) == segment.ids().checksum(ordinal))
                return true;
            segment.noteDamaged(ordinal);
        }
        ByteBuffer equal = readEqual(ordinal);
        if (equal == null)
            return false;
        stored.duplicate().put(equal);
        return true;
    }

    @Nullable
    private ByteBuffer readEqual(int node) throws IOException
    {
        for (int other = segment.equalToNode(node); other >= 0; other = segment.equalToNode(node))
        {
            try
            {
                return readStored(other);
            }
            catch (CorruptVectorFileException e)
            {
                // with too many damaged ones no more are noted
                if (!segment.isDamaged(other))
                    return null;
            }
        }
        return null;
    }
}
