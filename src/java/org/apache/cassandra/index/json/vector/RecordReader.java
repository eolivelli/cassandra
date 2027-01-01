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
import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

import org.agrona.collections.Long2LongHashMap;

import io.github.jbellis.jvector.disk.RandomAccessReader;

import org.apache.cassandra.io.util.FileUtils;

/**
 * Reads a graph file as a search does, for a jvector {@code View}: the first seek into the record of a node reads the
 * whole record, with one positional read, and what jvector then reads of the record comes from the buffer. The last
 * records stay, so that the nodes found can be scored again at the end of the walk without another read. A record begins
 * with the number of its node, which is checked.
 * <p>
 * For one thread.
 */
public class RecordReader implements RandomAccessReader
{
    private static final long ABSENT = Long.MIN_VALUE;

    private final ReadFile file;
    private final RecordLayout layout;
    private final int vectorBytes;
    private final int degree;
    private final OrdinalSet damaged;
    private final AtomicLong nativeBytes;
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
     * @param degree the most neighbours that a node can have
     * @param vectorBytes those of a stored vector
     * @param kept the records that stay in memory, at least one
     * @param damaged the nodes whose stored vector is damaged: they have no neighbours here
     * @param nativeBytes counts what the reader allocates
     */
    RecordReader(ReadFile file, RecordLayout layout, int vectorBytes, int degree, int kept, OrdinalSet damaged,
                 AtomicLong nativeBytes)
    {
        if (kept <= 0)
            throw new IllegalArgumentException("A reader cannot keep " + kept + " records");
        this.vectorBytes = vectorBytes;
        this.degree = degree;
        this.damaged = damaged;
        this.nativeBytes = nativeBytes;
        this.file = file;
        this.layout = layout;
        this.records = new ByteBuffer[kept];
        this.nodes = new long[kept];
        Arrays.fill(nodes, ABSENT);
    }

    /** @return the positional reads of the file since the start */
    public long reads()
    {
        return reads;
    }

    /** @return whether a seek into the record of the node reads nothing */
    public boolean has(long node)
    {
        return places.get(node) != ABSENT;
    }

    /** Forgets the records, as at the end of a search. */
    public void clear()
    {
        places.clear();
        Arrays.fill(nodes, ABSENT);
        next = 0;
        current = null;
    }

    @Override
    public void seek(long position) throws IOException
    {
        long node = layout.ordinalAt(position);
        if (node < 0)
            throw new CorruptVectorFileException("Position " + position + " is outside the records");
        long start = layout.start(node);
        current = record(node, start);
        RecordLayout.checkNode(current.getInt(0), node);
        currentStart = start;
        current.position((int) (position - start));
    }

    /**
     * @return the stored vector of an ordinal, with a node or without, in the record: valid until the next read of another
     * record. It is not compared with its checksum
     */
    public ByteBuffer storedVector(int ordinal) throws IOException
    {
        ByteBuffer vector = record(Objects.checkIndex(ordinal, layout.size), layout.start(ordinal)).duplicate();
        vector.position(Integer.BYTES).limit(Integer.BYTES + vectorBytes);
        return vector.slice();
    }

    private ByteBuffer record(long node, long start) throws IOException
    {
        long known = places.get(node);
        return records[known == ABSENT ? load(node, start) : (int) known];
    }

    /** @return the place of the record, which replaces the oldest one */
    private int load(long node, long start) throws IOException
    {
        int place = next;
        next = (next + 1) % records.length;
        if (nodes[place] != ABSENT)
            places.remove(nodes[place]);
        nodes[place] = ABSENT;
        if (records[place] == null)
        {
            records[place] = ByteBuffer.allocateDirect(layout.recordBytes);
            nativeBytes.addAndGet(layout.recordBytes);
        }
        ByteBuffer record = records[place];
        record.clear();
        read(file, record, start);
        reads++;
        if (record.getInt(0) != RecordLayout.NO_NODE)
            RecordLayout.checkNode(record.getInt(0), node);
        if (damaged.contains((int) node))
            record.putInt(neighbours(), 0);
        checkNeighbours(record, node);
        nodes[place] = node;
        places.put(node, place);
        return place;
    }

    /** @return the place of the number of the neighbours: room for as many as there can be follows, and ends the record */
    private int neighbours()
    {
        return layout.recordBytes - degree * Integer.BYTES - Integer.BYTES;
    }

    private void checkNeighbours(ByteBuffer record, long node) throws IOException
    {
        int first = neighbours() + Integer.BYTES;
        int neighbours = record.getInt(neighbours());
        boolean isValid = neighbours >= 0 && neighbours <= degree;
        for (int i = 0; isValid && i < neighbours; i++)
        {
            int neighbour = record.getInt(first + i * Integer.BYTES);
            isValid = neighbour >= 0 && neighbour < layout.size;
        }
        if (!isValid)
            throw new CorruptVectorFileException("The record of node " + node + " has neighbours that do not exist");
    }

    /** Fills the buffer. */
    void read(ReadFile file, ByteBuffer record, long position) throws IOException
    {
        file.readFully(record, position);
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
        for (int i = 0; i < records.length; i++)
        {
            if (records[i] != null)
            {
                FileUtils.clean(records[i]);
                nativeBytes.addAndGet(-layout.recordBytes);
            }
            records[i] = null;
        }
    }

    @Override
    public long length() throws IOException
    {
        return file.size();
    }
}
