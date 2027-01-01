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

import io.github.jbellis.jvector.disk.RandomAccessReader;

/**
 * Reads the parts of a file that jvector loads whole: the header of a graph and a codebook. The channel stays open. For
 * one thread.
 */
final class ChannelReader implements RandomAccessReader
{
    private static final int BUFFER_BYTES = 1 << 13;

    private final FileChannel file;
    private final ByteBuffer buffer = ByteBuffer.allocate(BUFFER_BYTES);
    /** The position in the file of the end of the buffer. */
    private long bufferEnd;

    ChannelReader(FileChannel file)
    {
        this.file = file;
        buffer.limit(0);
    }

    @Override
    public void seek(long position)
    {
        bufferEnd = position;
        buffer.position(0).limit(0);
    }

    @Override
    public long getPosition()
    {
        return bufferEnd - buffer.remaining();
    }

    /** Makes the bytes available in the buffer. */
    private void require(int bytes) throws IOException
    {
        if (buffer.remaining() >= bytes)
            return;
        buffer.compact();
        long available = file.size() - bufferEnd;
        buffer.limit((int) Math.min(buffer.capacity(), buffer.position() + Math.max(0, available)));
        int read = buffer.remaining();
        VectorFiles.readFully(file, buffer, bufferEnd);
        bufferEnd += read;
        buffer.flip();
        if (buffer.remaining() < bytes)
            throw new CorruptVectorFileException("The file ends at " + bufferEnd + ", inside a number");
    }

    @Override
    public byte readByte() throws IOException
    {
        require(Byte.BYTES);
        return buffer.get();
    }

    @Override
    public int readInt() throws IOException
    {
        require(Integer.BYTES);
        return buffer.getInt();
    }

    @Override
    public float readFloat() throws IOException
    {
        require(Float.BYTES);
        return buffer.getFloat();
    }

    @Override
    public long readLong() throws IOException
    {
        require(Long.BYTES);
        return buffer.getLong();
    }

    @Override
    public void readFully(byte[] bytes) throws IOException
    {
        readFully(ByteBuffer.wrap(bytes));
    }

    @Override
    public void readFully(ByteBuffer target) throws IOException
    {
        while (target.hasRemaining() && buffer.hasRemaining())
            target.put(buffer.get());
        int rest = target.remaining();
        VectorFiles.readFully(file, target, bufferEnd);
        if (rest > 0)
            seek(bufferEnd + rest);
    }

    @Override
    public void readFully(long[] longs) throws IOException
    {
        for (int i = 0; i < longs.length; i++)
            longs[i] = readLong();
    }

    @Override
    public void read(int[] ints, int offset, int count) throws IOException
    {
        for (int i = 0; i < count; i++)
            ints[offset + i] = readInt();
    }

    @Override
    public void read(float[] floats, int offset, int count) throws IOException
    {
        for (int i = 0; i < count; i++)
            floats[offset + i] = readFloat();
    }

    @Override
    public void close()
    {
    }

    @Override
    public long length() throws IOException
    {
        return file.size();
    }
}
