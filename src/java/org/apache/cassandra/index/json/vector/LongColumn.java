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
 * A number of eight bytes for each vector of a segment, by ordinal, after the header of the file: the ids, which
 * ascend as unsigned numbers, or the tokens.
 */
public final class LongColumn
{
    private final MappedFile file;
    private final int size;

    /** Takes the mapping over. */
    private LongColumn(MappedFile file, int size)
    {
        this.file = file;
        this.size = size;
    }

    static long fileBytes(int size)
    {
        return VectorFileHeader.BYTES + size * (long) Long.BYTES;
    }

    static LongColumn open(ReadFile file, int size) throws IOException
    {
        if (file.size() != fileBytes(size))
            throw new CorruptVectorFileException(file.path() + " has " + file.size() + " bytes, which are not " + size
                                                 + " numbers");
        return new LongColumn(new MappedFile(file), size);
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
        return file.getLong(fileBytes(Objects.checkIndex(ordinal, size)));
    }

    /**
     * Only for a column whose numbers ascend as unsigned ones: the ids. Tokens are signed, and in no order.
     *
     * @return the ordinal of the number, or {@code -1 - n} when it is absent and {@code n} numbers are lower
     */
    public int find(long value)
    {
        int low = 0;
        int high = size - 1;
        while (low <= high)
        {
            int middle = low + high >>> 1;
            int comparison = Long.compareUnsigned(get(middle), value);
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
