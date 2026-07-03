/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.index.sai.disk;

import java.io.IOException;
import javax.annotation.Nullable;

import org.agrona.collections.IntArrayList;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.ByteBlockPool;
import org.apache.lucene.util.Counter;
import org.apache.lucene.util.mutable.MutableValueInt;

/**
 * Encodes postings as variable integers into "slices" of byte blocks for efficient memory usage.
 * <p>
 * Each posting is stored as {@code [rowIdDelta]}, optionally followed by {@code [frequency]} (analyzed indexes
 * on BM25-capable versions) and, when token positions are tracked (the {@code 'index_positions'} option),
 * {@code [positionCount][positionDelta]*}. The position count is stored independently of the frequency so that
 * positions may be enabled with frequencies disabled and always reflect the true (uncapped) token count.
 */
class RAMPostingSlices
{
    static final int DEFAULT_TERM_DICT_SIZE = 1024;

    /** Pool of byte blocks storing the actual posting data */
    private final ByteBlockPool postingsPool;
    /** true if we're also writing term frequencies for an analyzed index */
    private final boolean includeFrequencies;
    /** true if we're also writing per-posting token positions for an analyzed index */
    private final boolean includePositions;
    /** true if we're also writing per-posting element ordinals (nested-data stage N3.2, values(col).field indexes) */
    private final boolean includeOrdinals;

    /** The starting positions of postings for each term.  Term id = index in array. */
    private int[] postingStarts = new int[DEFAULT_TERM_DICT_SIZE];
    /** The current write positions for each term's postings.  Term id = index in array. */
    private int[] postingUptos = new int[DEFAULT_TERM_DICT_SIZE];
    /** The number of postings for each term.  Term id = index in array. */
    private int[] sizes = new int[DEFAULT_TERM_DICT_SIZE];

    RAMPostingSlices(Counter memoryUsage, boolean includeFrequencies)
    {
        this(memoryUsage, includeFrequencies, false);
    }

    RAMPostingSlices(Counter memoryUsage, boolean includeFrequencies, boolean includePositions)
    {
        this(memoryUsage, includeFrequencies, includePositions, false);
    }

    RAMPostingSlices(Counter memoryUsage, boolean includeFrequencies, boolean includePositions, boolean includeOrdinals)
    {
        postingsPool = new ByteBlockPool(new ByteBlockPool.DirectTrackingAllocator(memoryUsage));
        this.includeFrequencies = includeFrequencies;
        this.includePositions = includePositions;
        this.includeOrdinals = includeOrdinals;
    }

    long arrayMemoryUsage()
    {
        return postingStarts.length * 4L + postingUptos.length * 4L + sizes.length * 4L;
    }

    /**
     * Creates and returns a PostingList for the given term ID. The returned list implements
     * {@link PostingListWithPositions}; {@link PostingListWithPositions#positions()} returns non-null values
     * only when this instance tracks positions.
     */
    PostingList postingList(int termID, final ByteSliceReader reader, long maxSegmentRowID)
    {
        initReader(reader, termID);

        final MutableValueInt lastSegmentRowId = new MutableValueInt();

        return new OrdinalExpandingPostingList()
        {
            int frequency = Integer.MIN_VALUE;
            int[] positions = null;
            // element ordinals of the current row (nested-data stage N3.2); the row id is re-emitted once per
            // ordinal, in ascending ordinal order, producing repeated row ids in the expanded posting stream
            int[] ordinals = null;
            int ordinalIdx = 0;

            @Override
            public int nextPosting() throws IOException
            {
                if (includeOrdinals && ordinals != null && ordinalIdx < ordinals.length)
                {
                    ordinalIdx++;
                    return lastSegmentRowId.value;
                }

                if (reader.eof())
                {
                    frequency = Integer.MIN_VALUE;
                    positions = null;
                    ordinals = null;
                    return PostingList.END_OF_STREAM;
                }
                else
                {
                    lastSegmentRowId.value += reader.readVInt();
                    if (includeFrequencies)
                        frequency = reader.readVInt();
                    if (includePositions)
                    {
                        int count = reader.readVInt();
                        positions = new int[count];
                        int previous = 0;
                        for (int i = 0; i < count; i++)
                        {
                            previous += reader.readVInt();
                            positions[i] = previous;
                        }
                    }
                    if (includeOrdinals)
                    {
                        int count = reader.readVInt();
                        ordinals = new int[count];
                        for (int i = 0; i < count; i++)
                            ordinals[i] = reader.readVInt();
                        ordinalIdx = 1;
                    }
                    return lastSegmentRowId.value;
                }
            }

            @Override
            public int elementOrdinal()
            {
                if (!includeOrdinals || ordinals == null)
                    return -1;
                return ordinals[ordinalIdx - 1];
            }

            @Override
            public int frequency()
            {
                if (!includeFrequencies)
                    return 1;
                if (frequency <= 0)
                    throw new IllegalStateException("frequency() called before nextPosting()");
                return frequency;
            }

            @Override
            public int[] positions()
            {
                return positions;
            }

            @Override
            public int size()
            {
                return sizes[termID];
            }

            @Override
            public int advance(int targetRowID)
            {
                throw new UnsupportedOperationException();
            }
        };
    }

    /**
     * Initializes a ByteSliceReader for reading postings for a specific term.
     */
    void initReader(ByteSliceReader reader, int termID)
    {
        final int upto = postingUptos[termID];
        reader.init(postingsPool, postingStarts[termID], upto);
    }

    /**
     * Creates a new slice for storing postings for a given term ID.
     * Grows the internal arrays if necessary and allocates a new block
     * if the current block cannot accommodate a new slice.
     */
    void createNewSlice(int termID)
    {
        if (termID >= postingStarts.length - 1)
        {
            postingStarts = ArrayUtil.grow(postingStarts, termID + 1);
            postingUptos = ArrayUtil.grow(postingUptos, termID + 1);
            sizes = ArrayUtil.grow(sizes, termID + 1);
        }

        // the slice will not fit in the current block, create a new block
        if ((ByteBlockPool.BYTE_BLOCK_SIZE - postingsPool.byteUpto) < ByteBlockPool.FIRST_LEVEL_SIZE)
        {
            postingsPool.nextBuffer();
        }

        final int upto = postingsPool.newSlice(ByteBlockPool.FIRST_LEVEL_SIZE);
        postingStarts[termID] = upto + postingsPool.byteOffset;
        postingUptos[termID] = upto + postingsPool.byteOffset;
    }

    void writePosting(int termID, int deltaRowId, int frequency)
    {
        writePosting(termID, deltaRowId, frequency, null, null);
    }

    void writePosting(int termID, int deltaRowId, int frequency, @Nullable IntArrayList positions)
    {
        writePosting(termID, deltaRowId, frequency, positions, null);
    }

    /**
     * Writes a posting (row id delta, optional frequency, optional token positions, optional element ordinals)
     * for the given term ID.
     *
     * @param positions the ordered token positions of the term within the row's analyzed value; must be non-null
     *                  when this instance tracks positions, ignored otherwise
     * @param ordinals the sorted (ascending) element ordinals of the row's elements matching the term; must be
     *                 non-null and non-empty when this instance tracks ordinals, ignored otherwise. The posting
     *                 counts once per ordinal in the expanded posting stream (see {@link #postingList}).
     */
    void writePosting(int termID, int deltaRowId, int frequency, @Nullable IntArrayList positions, @Nullable IntArrayList ordinals)
    {
        assert termID >= 0 : termID;
        assert deltaRowId >= 0 : deltaRowId;
        writeVInt(termID, deltaRowId);

        if (includeFrequencies)
        {
            assert frequency > 0 : frequency;
            writeVInt(termID, frequency);
        }

        if (includePositions)
        {
            assert positions != null : "positions must be provided when they are tracked";
            writeVInt(termID, positions.size());
            int previous = 0;
            for (int i = 0; i < positions.size(); i++)
            {
                int position = positions.getInt(i);
                assert position >= previous : "positions must be ascending: " + position + " after " + previous;
                writeVInt(termID, position - previous);
                previous = position;
            }
        }

        if (includeOrdinals)
        {
            assert ordinals != null && !ordinals.isEmpty() : "ordinals must be provided when they are tracked";
            writeVInt(termID, ordinals.size());
            int previous = -1;
            for (int i = 0; i < ordinals.size(); i++)
            {
                int ordinal = ordinals.getInt(i);
                assert ordinal >= 0 : "ordinals must be non-negative: " + ordinal;
                assert ordinal >= previous : "ordinals must be ascending: " + ordinal + " after " + previous;
                writeVInt(termID, ordinal);
                previous = ordinal;
            }
            // the expanded posting stream repeats the row id once per ordinal
            sizes[termID] += ordinals.size();
            return;
        }

        sizes[termID]++;
    }

    /**
     * Union of the two posting carrier interfaces implemented by the lists returned from {@link #postingList}:
     * positions when tracked, element ordinals when tracked (never both in practice — ordinal-carrying targets
     * are not analyzed).
     */
    private interface OrdinalExpandingPostingList extends PostingListWithPositions, PostingListWithOrdinals
    {
    }

    /**
     * Writes a variable-length integer to the posting list for a given term.
     * The integer is encoded using a variable-length encoding scheme where each
     * byte uses 7 bits for the value and 1 bit to indicate if more bytes follow.
     */
    private void writeVInt(int termID, int i)
    {
        while ((i & ~0x7F) != 0)
        {
            writeByte(termID, (byte) ((i & 0x7f) | 0x80));
            i >>>= 7;
        }
        writeByte(termID, (byte) i);
    }

    /**
     * Writes a single byte to the posting list for a given term.
     * If the current slice is full, it automatically allocates a new slice.
     */
    private void writeByte(int termID, byte b)
    {
        int upto = postingUptos[termID];
        byte[] block = postingsPool.buffers[upto >> ByteBlockPool.BYTE_BLOCK_SHIFT];
        assert block != null;
        int offset = upto & ByteBlockPool.BYTE_BLOCK_MASK;
        if (block[offset] != 0)
        {
            // End of slice; allocate a new one
            offset = postingsPool.allocSlice(block, offset);
            block = postingsPool.buffer;
            postingUptos[termID] = offset + postingsPool.byteOffset;
        }
        block[offset] = b;
        postingUptos[termID]++;
    }
}
