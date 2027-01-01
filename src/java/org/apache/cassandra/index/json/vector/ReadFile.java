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

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import org.apache.cassandra.index.json.engine.OperationStoppedException;

/**
 * A file that many threads read at the same time. The interrupt of a thread that reads closes its channel; here only
 * that thread is stopped, and the next read opens the file again. The name must stay that of the file until
 * {@link #close}.
 */
final class ReadFile implements Closeable
{
    private final Path path;
    private volatile FileChannel channel;
    private boolean isClosed;

    private interface Operation<T>
    {
        T run(FileChannel channel) throws IOException;
    }

    ReadFile(Path path) throws IOException
    {
        this.path = path;
        this.channel = FileChannel.open(path, StandardOpenOption.READ);
    }

    Path path()
    {
        return path;
    }

    /**
     * @throws OperationStoppedException when the thread is interrupted; it still is afterwards
     */
    static void checkNotInterrupted()
    {
        if (Thread.currentThread().isInterrupted())
            throw new OperationStoppedException();
    }

    private <T> T run(Operation<T> operation) throws IOException
    {
        while (true)
        {
            checkNotInterrupted();
            FileChannel current = channel;
            try
            {
                return operation.run(current);
            }
            catch (ClosedByInterruptException e)
            {
                throw new OperationStoppedException();
            }
            catch (ClosedChannelException e)
            {
                reopen(current);
            }
        }
    }

    private synchronized void reopen(FileChannel closed) throws IOException
    {
        if (isClosed)
            throw new IOException(path + " is closed");
        if (channel == closed)
            channel = FileChannel.open(path, StandardOpenOption.READ);
    }

    long size() throws IOException
    {
        return run(FileChannel::size);
    }

    /**
     * Fills the rest of the buffer with positional reads: one, unless the file ends or the buffer is very large.
     */
    void readFully(ByteBuffer buffer, long position) throws IOException
    {
        int start = buffer.position();
        run(file -> {
            buffer.position(start);
            while (buffer.hasRemaining())
            {
                if (file.read(buffer, position + buffer.position() - start) < 0)
                    throw new CorruptVectorFileException(path + " ends at " + file.size()
                                                         + ", before the end of a read at " + position);
            }
            return null;
        });
    }

    MappedByteBuffer map(long position, long length) throws IOException
    {
        return run(file -> file.map(FileChannel.MapMode.READ_ONLY, position, length));
    }

    @Override
    public synchronized void close() throws IOException
    {
        isClosed = true;
        channel.close();
    }
}
