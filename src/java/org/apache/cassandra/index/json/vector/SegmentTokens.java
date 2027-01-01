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
 * The token of each vector of a segment, by ordinal, in eight bytes, after the header of the file.
 */
public final class SegmentTokens
{
    private final MappedFile file;
    private final int size;

    /** Takes the mapping over. */
    private SegmentTokens(MappedFile file, int size)
    {
        this.file = file;
        this.size = size;
    }

    static long fileBytes(int size)
    {
        return VectorFileHeader.BYTES + size * (long) Long.BYTES;
    }

    static SegmentTokens open(ReadFile file, int size) throws IOException
    {
        if (file.size() != fileBytes(size))
            throw new CorruptVectorFileException(file.path() + " has " + file.size() + " bytes, which are not " + size
                                                 + " tokens");
        return new SegmentTokens(new MappedFile(file), size);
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
}
