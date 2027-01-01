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
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.zip.CRC32C;

import org.apache.cassandra.utils.SyncUtil;

/**
 * Reads, checksums and syncs of the files of the vector stores.
 */
final class VectorFiles
{
    private static final int CHECKSUM_BUFFER_BYTES = 1 << 20;

    private VectorFiles()
    {
    }

    /**
     * Fills the rest of the buffer with positional reads: one, unless the file ends or the buffer is very large.
     */
    static void readFully(FileChannel file, ByteBuffer buffer, long position) throws IOException
    {
        while (buffer.hasRemaining())
        {
            int read = file.read(buffer, position);
            if (read < 0)
                throw new CorruptVectorFileException("The file ends at " + file.size()
                                                     + ", before the end of a read at " + position);
            position += read;
        }
    }

    /**
     * Adds the bytes from a position to an end to the checksum.
     */
    static void update(CRC32C crc, FileChannel file, long position, long end) throws IOException
    {
        ByteBuffer buffer = ByteBuffer.allocate((int) Math.min(CHECKSUM_BUFFER_BYTES, Math.max(0, end - position)));
        while (position < end)
        {
            buffer.clear();
            buffer.limit((int) Math.min(buffer.capacity(), end - position));
            readFully(file, buffer, position);
            buffer.flip();
            position += buffer.remaining();
            crc.update(buffer);
        }
    }

    static int checksum(FileChannel file, long position, long length) throws IOException
    {
        CRC32C crc = new CRC32C();
        update(crc, file, position, position + length);
        return (int) crc.getValue();
    }

    static void checkLength(FileChannel file, Path path, FileSum expected) throws IOException
    {
        if (file.size() != expected.length)
            throw new CorruptVectorFileException(path + " has " + file.size() + " bytes, not " + expected.length);
    }

    /** Reads the whole file. */
    static void checkSum(FileChannel file, Path path, FileSum expected) throws IOException
    {
        checkLength(file, path, expected);
        if (checksum(file, 0, expected.length) != expected.checksum)
            throw new CorruptVectorFileException(path + " does not match its checksum");
    }

    /** Makes the names in the directory durable. */
    static void syncDirectory(Path directory) throws IOException
    {
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ))
        {
            SyncUtil.force(channel, true);
        }
    }

    /**
     * Creates a directory, and those above it that are missing, and makes their names durable.
     */
    static void createDirectories(Path directory) throws IOException
    {
        if (!Files.isDirectory(directory))
        {
            createDirectories(directory.getParent());
            Files.createDirectory(directory);
        }
        syncDirectory(directory.getParent());
    }
}
