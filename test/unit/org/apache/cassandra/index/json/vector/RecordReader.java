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
 * nodes found can be scored again at the end of the walk without another read. A record begins with the number of its
 * node, which is checked.
 * <p>
 * For one thread.
 */
final class RecordReader implements RandomAccessReader
{
    private static final long ABSENT = Long.MIN_VALUE;

    private final FileChannel file;
    private final RecordLayout layout;
    /** The reads begin and end at a multiple of it: 1, or the pages of a file that is read without the page cache. */
    private final int blockBytes;
    /** One record in each, the oldest replaced first. */
    private final ByteBuffer[] records;
    private final long[] nodes;
    /** By node, the place of its record. */
    private final Long2LongHashMap places = new Long2LongHashMap(ABSENT);
    private int next;

    private ByteBuffer current;
    private long currentStart;
    private long reads;

    RecordReader(FileChannel file, RecordLayout layout, int kept)
    {
        this(file, layout, kept, 1);
    }

    /**
     * @param kept the records that stay in memory
     * @param blockBytes a power of two
     */
    RecordReader(FileChannel file, RecordLayout layout, int kept, int blockBytes)
    {
        this.file = file;
        this.blockBytes = blockBytes;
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

    /** @return whether a seek into the record of the node reads nothing */
    boolean has(long node)
    {
        return places.get(node) != ABSENT;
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
        long start = layout.start(node);
        long firstByte = start & -blockBytes;
        int inBlocks = (int) (start - firstByte);
        long place = places.get(node);
        if (place == ABSENT)
        {
            place = next;
            next = (next + 1) % records.length;
            if (nodes[(int) place] != ABSENT)
                places.remove(nodes[(int) place]);
            nodes[(int) place] = ABSENT;
            if (records[(int) place] == null)
                records[(int) place] = allocate();
            ByteBuffer record = records[(int) place];
            record.clear();
            record.limit(inBlocks + layout.recordBytes + blockBytes - 1 & -blockBytes);
            readAt(file, record, firstByte);
            reads++;
            if (record.getInt(inBlocks) != node)
                throw new IOException("The record of node " + node + " is that of " + record.getInt(inBlocks));
            nodes[(int) place] = node;
            places.put(node, place);
        }
        current = records[(int) place];
        currentStart = firstByte;
        current.position((int) (position - currentStart));
    }

    private ByteBuffer allocate()
    {
        if (blockBytes == 1)
            return ByteBuffer.allocateDirect(layout.recordBytes);
        // a record can begin at the end of a block
        int bytes = layout.recordBytes + 2 * blockBytes & -blockBytes;
        return ByteBuffer.allocateDirect(bytes + blockBytes).alignedSlice(blockBytes);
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
