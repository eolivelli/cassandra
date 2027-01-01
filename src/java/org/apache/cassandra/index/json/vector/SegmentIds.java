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
import java.util.Objects;

/**
 * The ids of a segment by ordinal, which ascend as unsigned numbers, and the checksum of the stored vector of each. After
 * the header of the file come all the ids, 8 bytes each, then all the checksums, 4 bytes each: a search for an id touches
 * the ids only. The file is kept twice.
 */
public final class SegmentIds
{
    private final MappedFile file;
    private final int size;

    /** Takes the mapping over. */
    private SegmentIds(MappedFile file, int size)
    {
        this.file = file;
        this.size = size;
    }

    static long fileBytes(int size)
    {
        return VectorFileHeader.BYTES + size * (long) (Long.BYTES + Integer.BYTES);
    }

    static SegmentIds open(ReadFile file, int size) throws IOException
    {
        if (file.size() != fileBytes(size))
            throw new CorruptVectorFileException(file.path() + " has " + file.size() + " bytes, which are not " + size
                                                 + " ids with checksums");
        return new SegmentIds(new MappedFile(file), size);
    }

    MappedFile file()
    {
        return file;
    }

    public int size()
    {
        return size;
    }

    public long get(int ordinal)
    {
        return file.getLong(VectorFileHeader.BYTES + Objects.checkIndex(ordinal, size) * (long) Long.BYTES);
    }

    /** @return the checksum of the stored vector. Equal vectors have the same one */
    public int checksum(int ordinal)
    {
        return file.getInt(VectorFileHeader.BYTES + size * (long) Long.BYTES
                           + Objects.checkIndex(ordinal, size) * (long) Integer.BYTES);
    }

    /** @return the ordinal of the id, or {@code -1 - n} when it is absent and {@code n} ids are lower */
    int find(long id)
    {
        int low = 0;
        int high = size - 1;
        while (low <= high)
        {
            int middle = low + high >>> 1;
            int comparison = Long.compareUnsigned(get(middle), id);
            if (comparison == 0)
                return middle;
            if (comparison < 0)
                low = middle + 1;
            else
                high = middle - 1;
        }
        return -1 - low;
    }
}
