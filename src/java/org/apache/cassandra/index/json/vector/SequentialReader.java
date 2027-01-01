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
import java.util.zip.CRC32C;

/**
 * Reads a file once from a position on, in large steps. For one thread.
 */
final class SequentialReader
{
    private static final int BUFFER_BYTES = 1 << 20;

    private final ReadFile file;
    private final long end;
    private final ByteBuffer buffer;
    /** That of the first byte after the buffer. */
    private long loaded;

    /** @param most the most bytes that are asked for at once */
    SequentialReader(ReadFile file, int most) throws IOException
    {
        this.file = file;
        this.end = file.size();
        this.buffer = ByteBuffer.allocate(Math.max(BUFFER_BYTES, most));
        this.buffer.limit(0);
    }

    long position()
    {
        return loaded - buffer.remaining();
    }

    /** @return the next bytes, valid until the next call; {@code null} when the file ends before */
    ByteBuffer next(int count) throws IOException
    {
        if (count > end - position())
            return null;
        if (count > buffer.remaining())
        {
            buffer.compact();
            buffer.limit((int) Math.min(buffer.capacity(), buffer.position() + end - loaded));
            int read = buffer.remaining();
            file.readFully(buffer, loaded);
            loaded += read;
            buffer.flip();
        }
        ByteBuffer next = buffer.slice();
        next.limit(count);
        buffer.position(buffer.position() + count);
        return next;
    }

    /** Adds the bytes up to a position to a checksum, or up to the end of the file. */
    void update(CRC32C crc, long position) throws IOException
    {
        long left = Math.min(position, end) - position();
        while (left > 0)
        {
            int count = (int) Math.min(left, BUFFER_BYTES);
            crc.update(next(count));
            left -= count;
        }
    }
}
