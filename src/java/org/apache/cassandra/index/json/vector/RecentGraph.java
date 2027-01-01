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
import java.util.BitSet;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicReferenceArray;

import org.agrona.collections.IntArrayQueue;
import org.agrona.collections.IntHashSet;
import org.agrona.collections.Long2LongHashMap;

import io.github.jbellis.jvector.disk.ByteBufferReader;
import io.github.jbellis.jvector.graph.GraphIndexBuilder;
import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.OnHeapGraphIndex;
import io.github.jbellis.jvector.graph.RandomAccessVectorValues;
import io.github.jbellis.jvector.graph.diversity.VamanaDiversityProvider;
import io.github.jbellis.jvector.graph.similarity.BuildScoreProvider;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.utils.ObjectSizes;

/**
 * The vectors of one log: a graph on heap of those that were inserted, and the queue of those that were not yet. A
 * vector has a position, the order of its arrival, from the moment it is in the log; its bit in the live set and its
 * place in the queue go by it. Now each vector gets a node of its own, whose number is its position.
 * <p>
 * The queue holds positions: a vector comes to the heap when it is inserted. The graph never loses a node, as searches
 * in old views go on in it. It compares the full vectors; a vector whose record in the log has the stored one only is
 * compared as it is {@linkplain StoredVectors#decode decoded}.
 * <p>
 * The {@linkplain #stored stored vector} of a position is made once, when it is inserted or when a search needs it
 * before, and kept outside the heap. Searches compare with it, and the segment gets it. Every read of the log compares the
 * checksums, so that no damaged vector comes to a segment: one whose record is damaged is lost, and never gets a node.
 * <p>
 * Thread-safe. It lives as long as somebody has a reference: the store, each view, and each thread that inserts. Its
 * heap counts in the {@link RecentSpace}, and the stored vectors exist, until the last one is released.
 */
public final class RecentGraph
{
    static final int MAX_CONNECTIONS = 32;
    static final int CONSTRUCTION_BEAM = 100;
    private static final float NEIGHBOUR_OVERFLOW = 1.2f;
    private static final float ALPHA = 1.2f;

    private static final int CHUNK_SHIFT = 10;
    private static final int CHUNK_SIZE = 1 << CHUNK_SHIFT;
    /**
     * The id, token, record, references, flags and number of a vector, its slots in the map of the ids, and its place in
     * the queue.
     */
    private static final long POSITION_BYTES = 3 * Long.BYTES + 3 * Integer.BYTES + 1 + 4 * Long.BYTES + 32;
    private static final long KEY_BYTES = ObjectSizes.measure(Bytes.wrap());
    private static final int MISSING = -1;
    private static final int IS_STORED = 1;
    private static final int IS_UNIT_LENGTH = 2;

    /** The vectors of 1,024 positions in a row. An element is written once, before its position is told to anybody. */
    private static final class Chunk
    {
        final long[] ids = new long[CHUNK_SIZE];
        final long[] tokens = new long[CHUNK_SIZE];
        final Bytes[] keys = new Bytes[CHUNK_SIZE];
        /** The positions of the records in the log. */
        final long[] records = new long[CHUNK_SIZE];
        /** Set before the node is made. */
        final AtomicReferenceArray<VectorFloat<?>> vectors = new AtomicReferenceArray<>(CHUNK_SIZE);
        final byte[] flags = new byte[CHUNK_SIZE];
        /** One more than the number of the stored vector, 0 until it is made. */
        final AtomicIntegerArray stored = new AtomicIntegerArray(CHUNK_SIZE);
    }

    /** The vectors by node. */
    private final class Values implements RandomAccessVectorValues
    {
        @Override
        public int size()
        {
            return RecentGraph.this.size();
        }

        @Override
        public int dimension()
        {
            return dimension;
        }

        @Override
        public VectorFloat<?> getVector(int node)
        {
            return vectorOnHeap(node);
        }

        @Override
        public boolean isValueShared()
        {
            return false;
        }

        @Override
        public RandomAccessVectorValues copy()
        {
            return this;
        }
    }

    private final VectorLog log;
    private final int dimension;
    private final VectorSimilarityFunction similarity;
    private final ForkJoinPool pool;
    private final RecentSpace space;
    private final BuildScoreProvider scores;
    private final GraphIndexBuilder builder;
    private final OnHeapGraphIndex graph;
    private final StoredVectors encoding;
    private final NativeVectors storedVectors;
    private final AtomicInteger references = new AtomicInteger(1);

    private volatile Chunk[] chunks = new Chunk[0];
    // guarded by this
    private int size;
    private final Long2LongHashMap positions = new Long2LongHashMap(MISSING);
    private final IntArrayQueue queue = new IntArrayQueue(MISSING);
    /** The positions that threads insert now. */
    private final IntHashSet inserting = new IntHashSet();
    /** The positions whose record is damaged. Their ids are not in {@link #positions}. */
    private final BitSet lost = new BitSet();
    private long bytes;
    private long frozenLength;

    /**
     * @param log acquired for as long as this lives
     * @param pool runs what jvector does in parallel
     */
    RecentGraph(VectorLog log, int dimension, VectorSimilarityFunction similarity, RecentSpace space, ForkJoinPool pool)
    {
        this.dimension = dimension;
        this.similarity = similarity;
        this.space = space;
        this.pool = pool;
        this.log = log;
        this.encoding = log.directory.vectors;
        this.storedVectors = new NativeVectors(encoding.bytes(), log.directory.nativeBytes);
        this.scores = BuildScoreProvider.randomAccessScoreProvider(new Values(), similarity);
        this.builder = builder(scores);
        this.graph = (OnHeapGraphIndex) builder.getGraph();
        if (!log.tryAcquire())
            throw new IllegalStateException(log.path() + " is closed");
    }

    @SuppressWarnings("deprecation") // the other constructors take the pools that jvector has for the whole process
    private GraphIndexBuilder builder(BuildScoreProvider scores)
    {
        return new GraphIndexBuilder(scores, dimension, MAX_CONNECTIONS, CONSTRUCTION_BEAM, NEIGHBOUR_OVERFLOW, ALPHA,
                                     false, false, pool, pool);
    }

    boolean tryAcquire()
    {
        int current = references.get();
        while (current > 0)
        {
            if (references.compareAndSet(current, current + 1))
                return true;
            current = references.get();
        }
        return false;
    }

    void release()
    {
        int left = references.decrementAndGet();
        if (left < 0)
            throw new IllegalStateException("The recent graph of " + log.path() + " was released more often than acquired");
        if (left > 0)
            return;
        SharedFiles.close(builder);
        storedVectors.close();
        log.release();
        space.giveBack(bytes());
    }

    VectorLog log()
    {
        return log;
    }

    private synchronized void take(long taken)
    {
        bytes += taken;
        space.take(taken);
    }

    synchronized long bytes()
    {
        return bytes;
    }

    /** To be called once the log takes no record any more. */
    synchronized void freeze()
    {
        frozenLength = log.length();
    }

    /** @return the length of the log whose vectors are here */
    synchronized long frozenLength()
    {
        return frozenLength;
    }

    /** @return the vectors so far, in the graph or not */
    public synchronized int size()
    {
        return size;
    }

    private Chunk chunk(int position)
    {
        return chunks[position >>> CHUNK_SHIFT];
    }

    private static int index(int position)
    {
        return position & CHUNK_SIZE - 1;
    }

    public long id(int position)
    {
        return chunk(position).ids[index(position)];
    }

    public long token(int position)
    {
        return chunk(position).tokens[index(position)];
    }

    public Bytes key(int position)
    {
        return chunk(position).keys[index(position)];
    }

    /** @return that of a node of the graph */
    private VectorFloat<?> vectorOnHeap(int position)
    {
        return chunk(position).vectors.get(index(position));
    }

    private boolean has(int position, int flag)
    {
        return (chunk(position).flags[index(position)] & flag) != 0;
    }

    /** @return whether the length of the full vector is 1, but for rounding */
    boolean isUnitLength(int position)
    {
        return has(position, IS_UNIT_LENGTH);
    }

    private long record(int position)
    {
        return chunk(position).records[index(position)];
    }

    /**
     * @return the vector of any position, which a position in the queue has in the log only: the full one, or what the
     * stored one gives when the record has no other
     * @throws CorruptVectorFileException when the record is damaged: a search leaves the vector out
     */
    public VectorFloat<?> vector(int position) throws IOException
    {
        VectorFloat<?> vector = vectorOnHeap(position);
        if (vector != null)
            return vector;
        return has(position, IS_STORED) ? encoding.decode(stored(position)) : log.read(record(position)).vector;
    }

    /**
     * @return the stored vector of any position, outside the heap: valid while the caller has its reference
     * @throws CorruptVectorFileException as {@link #vector}
     */
    public ByteBuffer stored(int position) throws IOException
    {
        AtomicIntegerArray numbers = chunk(position).stored;
        int index = index(position);
        int number = numbers.get(index);
        if (number == 0)
        {
            // two threads can encode it, and get the same bytes
            ByteBuffer stored = has(position, IS_STORED) ? log.read(record(position)).stored
                                                         : encoding.encode(vector(position));
            synchronized (storedVectors)
            {
                number = numbers.get(index);
                if (number == 0)
                {
                    number = storedVectors.add(stored) + 1;
                    numbers.set(index, number);
                }
            }
        }
        return storedVectors.get(number - 1);
    }

    /**
     * Queues a vector of the log.
     *
     * @param isStored whether the record has the stored vector, not the full one
     * @param isUnitLength whether the length of the full vector is 1, but for rounding
     * @param record the position of the record in the log
     * @return whether it was queued: an id that is here already stays where it is
     */
    synchronized boolean add(long id, long token, Bytes key, boolean isStored, boolean isUnitLength, long record)
    {
        int position = size;
        if (positions.putIfAbsent(id, position) != MISSING)
            return false;
        if (position >>> CHUNK_SHIFT == chunks.length)
        {
            Chunk[] grown = Arrays.copyOf(chunks, chunks.length + 1);
            grown[chunks.length] = new Chunk();
            chunks = grown;
        }
        Chunk chunk = chunk(position);
        int index = index(position);
        chunk.ids[index] = id;
        chunk.tokens[index] = token;
        chunk.keys[index] = key;
        chunk.records[index] = record;
        chunk.flags[index] = (byte) ((isStored ? IS_STORED : 0) | (isUnitLength ? IS_UNIT_LENGTH : 0));
        size = position + 1;
        queue.addInt(position);
        take(POSITION_BYTES + KEY_BYTES + ObjectSizes.sizeOfArray(key.array()));
        return true;
    }

    /** @return the vectors whose record is damaged */
    synchronized BitSet lost()
    {
        return (BitSet) lost.clone();
    }

    synchronized boolean isLost(int position)
    {
        return lost.get(position);
    }

    /** The id can come again, with another position. */
    private synchronized void lose(int position)
    {
        lost.set(position);
        positions.remove(id(position));
    }

    /** @return the position of the vector with the id, -1 when it is not here */
    synchronized int find(long id)
    {
        return (int) positions.get(id);
    }

    /** @return the vectors that are not in the graph yet, those being inserted included */
    synchronized int queued()
    {
        return queue.size() + inserting.size();
    }

    /** The vectors at one moment. Who looks at the graph later finds each of them there, or queued here, or in both. */
    static final class Contents
    {
        final int size;
        /** The positions that were not in the graph. */
        final int[] queued;

        private Contents(int size, int[] queued)
        {
            this.size = size;
            this.queued = queued;
        }
    }

    synchronized Contents contents()
    {
        int[] copy = new int[queued()];
        int next = 0;
        for (IntArrayQueue.IntIterator i = queue.iterator(); i.hasNext();)
            copy[next++] = i.nextValue();
        for (IntHashSet.IntIterator i = inserting.iterator(); i.hasNext();)
            copy[next++] = i.nextValue();
        return new Contents(size, copy);
    }

    /** @return the next position to {@link #insert}, by the caller; -1 when none is left */
    synchronized int takeQueued()
    {
        int position = queue.pollInt();
        if (position != MISSING)
            inserting.add(position);
        return position;
    }

    /**
     * Makes the position a part of the graph: now a node of its own. Nothing else turns a position into one. After a
     * failure it is in the queue again, and can be taken again.
     *
     * @return {@code false} when its record is damaged, and it is {@linkplain #lost lost}
     */
    boolean insert(int position) throws IOException
    {
        boolean isDone = false;
        try
        {
            if (vectorOnHeap(position) == null)
            {
                VectorFloat<?> vector;
                try
                {
                    vector = vector(position);
                }
                catch (CorruptVectorFileException e)
                {
                    lose(position);
                    isDone = true;
                    return false;
                }
                // stays after a failure: a neighbour can have an edge to the node, which a search then scores
                chunk(position).vectors.set(index(position), vector);
                take(vector.ramBytesUsed());
            }
            // no search has to encode a candidate of the graph
            stored(position);
            take(builder.addGraphNode(position, vectorOnHeap(position)));
            isDone = true;
            return true;
        }
        finally
        {
            if (!isDone && graph.containsNode(position))
                graph.removeNode(position);
            synchronized (this)
            {
                inserting.remove(position);
                if (!isDone)
                    queue.addInt(position);
            }
        }
    }

    /** @return the graph as it is now: it goes on growing. A node is a position */
    public ImmutableGraphIndex graph()
    {
        return graph;
    }

    /** @return the vectors by node */
    public RandomAccessVectorValues vectors()
    {
        return new Values();
    }

    /**
     * To be called once nothing is queued and nothing will be.
     *
     * @param leftOut positions, those that are {@linkplain #lost lost} included
     * @return the graph without these nodes: this one when there are none, else a copy
     */
    ImmutableGraphIndex finished(BitSet leftOut) throws IOException
    {
        builder.cleanup();
        BitSet removed = (BitSet) leftOut.clone();
        removed.andNot(lost());
        if (removed.isEmpty())
            return graph;
        OnHeapGraphIndex copy = OnHeapGraphIndex.load(new ByteBufferReader(saved()), dimension,
                                                      NEIGHBOUR_OVERFLOW, new VamanaDiversityProvider(scores, ALPHA),
                                                      similarity);
        try (GraphIndexBuilder shrinking = new GraphIndexBuilder(scores, dimension, copy, CONSTRUCTION_BEAM,
                                                                 NEIGHBOUR_OVERFLOW, ALPHA, false, pool, pool))
        {
            for (int position = removed.nextSetBit(0); position >= 0; position = removed.nextSetBit(position + 1))
                shrinking.markNodeDeleted(position);
            shrinking.cleanup();
            return shrinking.getGraph();
        }
    }

    private ByteBuffer saved() throws IOException
    {
        try (DataOutputBuffer saved = new DataOutputBuffer())
        {
            graph.save(saved);
            return saved.asNewBuffer();
        }
    }
}
