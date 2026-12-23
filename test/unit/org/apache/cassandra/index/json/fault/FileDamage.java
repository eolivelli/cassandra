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

package org.apache.cassandra.index.json.fault;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;

import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

/** Damages files. The damage is durable, and is not seen by a reader that already holds the content in memory. */
public final class FileDamage
{
    private FileDamage()
    {
    }

    /** Inverts every bit of {@code length} bytes. */
    public static void flip(Path file, long position, int length) throws IOException
    {
        try (FileChannel channel = FileChannel.open(file, READ, WRITE))
        {
            if (position + length > channel.size())
                throw new IllegalArgumentException(file + " has only " + channel.size() + " bytes");

            ByteBuffer bytes = ByteBuffer.allocate(length);
            while (bytes.hasRemaining())
                channel.read(bytes, position + bytes.position());
            for (int i = 0; i < length; i++)
                bytes.put(i, (byte) ~bytes.get(i));
            bytes.flip();
            while (bytes.hasRemaining())
                channel.write(bytes, position + bytes.position());
            channel.force(true);
        }
    }

    /** Drops the end of the file. */
    public static void truncate(Path file, long size) throws IOException
    {
        try (FileChannel channel = FileChannel.open(file, WRITE))
        {
            if (size >= channel.size())
                throw new IllegalArgumentException(file + " has only " + channel.size() + " bytes");

            channel.truncate(size);
            channel.force(true);
        }
    }
}
