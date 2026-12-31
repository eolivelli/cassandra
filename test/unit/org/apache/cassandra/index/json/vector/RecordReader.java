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

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.Arrays;

import org.agrona.collections.Long2LongHashMap;

import io.github.jbellis.jvector.disk.RandomAccessReader;

/**
 * Reads a graph file as a search does: the first seek into the record of a node reads the whole record, with one
 * positional read, and what jvector then reads of the record comes from the buffer. The last records stay, so that the
 * nodes found can be scored again at the end of the walk without another read.
 * <p>
 * For one thread.
 */
final class RecordReader implements RandomAccessReader
{
    private static final long ABSENT = Long.MIN_VALUE;

    private final FileChannel file;
    private final RecordLayout layout;
    /** One record in each, the oldest replaced first. */
    private final ByteBuffer[] records;
    private final long[] nodes;
    /** By node, the place of its record. */
    private final Long2LongHashMap places = new Long2LongHashMap(ABSENT);
    private int next;

    private ByteBuffer current;
    private long currentStart;
    private long reads;

    /**
     * @param kept the records that stay in memory
     */
    RecordReader(FileChannel file, RecordLayout layout, int kept)
    {
        this.file = file;
        this.layout = layout;
        this.records = new ByteBuffer[kept];
        this.nodes = new long[kept];
        Arrays.fill(nodes, ABSENT);
    }

    /** @return the positional reads of the file since the start */
    long reads()
    {
        return reads;
    }

    /** Forgets the records, as at the end of a search. */
    void clear()
    {
        places.clear();
        Arrays.fill(nodes, ABSENT);
        next = 0;
        current = null;
    }

    @Override
    public void seek(long position) throws IOException
    {
        long node = layout.nodeAt(position);
        if (node < 0)
            throw new IOException("Position " + position + " is outside the records");
        long place = places.get(node);
        if (place == ABSENT)
        {
            place = next;
            next = (next + 1) % records.length;
            if (nodes[(int) place] != ABSENT)
                places.remove(nodes[(int) place]);
            nodes[(int) place] = ABSENT;
            if (records[(int) place] == null)
                records[(int) place] = ByteBuffer.allocateDirect(layout.recordBytes);
            ByteBuffer record = records[(int) place];
            record.clear();
            readAt(file, record, layout.start(node));
            reads++;
            nodes[(int) place] = node;
            places.put(node, place);
        }
        current = records[(int) place];
        currentStart = layout.start(node);
        current.position((int) (position - currentStart));
    }

    /**
     * Fills the rest of the buffer. A file gives fewer bytes than asked only at its end or for very large buffers, so
     * the loop runs once.
     */
    static void readAt(FileChannel file, ByteBuffer buffer, long position) throws IOException
    {
        while (buffer.hasRemaining())
        {
            int read = file.read(buffer, position);
            if (read < 0)
                throw new EOFException();
            position += read;
        }
    }

    @Override
    public long getPosition()
    {
        return currentStart + current.position();
    }

    @Override
    public byte readByte()
    {
        return current.get();
    }

    @Override
    public int readInt()
    {
        return current.getInt();
    }

    @Override
    public float readFloat()
    {
        return current.getFloat();
    }

    @Override
    public long readLong()
    {
        return current.getLong();
    }

    @Override
    public void readFully(byte[] bytes)
    {
        current.get(bytes);
    }

    @Override
    public void readFully(ByteBuffer buffer)
    {
        ByteBuffer source = current.duplicate();
        source.limit(source.position() + buffer.remaining());
        buffer.put(source);
        current.position(source.position());
    }

    @Override
    public void readFully(long[] longs)
    {
        for (int i = 0; i < longs.length; i++)
            longs[i] = current.getLong();
    }

    @Override
    public void read(int[] ints, int offset, int count)
    {
        for (int i = 0; i < count; i++)
            ints[offset + i] = current.getInt();
    }

    @Override
    public void read(float[] floats, int offset, int count)
    {
        for (int i = 0; i < count; i++)
            floats[offset + i] = current.getFloat();
    }

    @Override
    public void close()
    {
        clear();
    }

    @Override
    public long length() throws IOException
    {
        return file.size();
    }
}
