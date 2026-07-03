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

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.NoSuchElementException;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.agrona.collections.Int2IntHashMap;
import org.agrona.collections.Int2ObjectHashMap;
import org.agrona.collections.IntArrayList;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.ByteBlockPool;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefHash;
import org.apache.lucene.util.Counter;

/**
 * Indexes strings into an on-heap inverted index to be flushed in an SSTable attached index later.
 * For flushing use the PostingTerms interface.
 */
public class RAMStringIndexer
{
    @VisibleForTesting
    public static int MAX_BLOCK_BYTE_POOL_SIZE = Integer.MAX_VALUE;

    /**
     * Int2IntHashMap "docLengths" needs to resize when size reaches 348_966_081 (capacity * loadFactor). At that point, its capacity is 536870912.
     * Its new capacity will be quadrupled and exceed Integer.MAX_VALUE.
     *
     * Pick 300_000_000 for simplicity to trigger segment flush.
     */
    private static final int MAX_DOCS_SIZE = 300_000_000;

    private final BytesRefHash termsHash;
    private final RAMPostingSlices slices;
    // counters need to be separate so that we can trigger flushes if either ByteBlockPool hits maximum size
    private final Counter termsBytesUsed;
    private final Counter slicesBytesUsed;

    private int[] lastSegmentRowID = new int[RAMPostingSlices.DEFAULT_TERM_DICT_SIZE];

    private final boolean writeFrequencies;
    private final boolean writePositions;
    private final boolean writeOrdinals;
    private final int maxDocSize;
    private final Int2IntHashMap docLengths = new Int2IntHashMap(Integer.MIN_VALUE);

    public RAMStringIndexer(boolean writeFrequencies)
    {
        this(writeFrequencies, false, MAX_DOCS_SIZE);
    }

    public RAMStringIndexer(boolean writeFrequencies, boolean writePositions)
    {
        this(writeFrequencies, writePositions, false, MAX_DOCS_SIZE);
    }

    /**
     * @param writeOrdinals whether each (term, row) pair carries the element ordinals of the row's collection
     *        elements matching the term (nested-data stage N3.2, opensearch-catchup W2-N3b); posting lists
     *        produced by {@link #getTermsWithPostings} then expand to one posting per (rowId, ordinal) pair and
     *        implement {@link PostingListWithOrdinals}.
     */
    public RAMStringIndexer(boolean writeFrequencies, boolean writePositions, boolean writeOrdinals)
    {
        this(writeFrequencies, writePositions, writeOrdinals, MAX_DOCS_SIZE);
    }

    @VisibleForTesting
    RAMStringIndexer(boolean writeFrequencies, int maxDocSize)
    {
        this(writeFrequencies, false, false, maxDocSize);
    }

    @VisibleForTesting
    RAMStringIndexer(boolean writeFrequencies, boolean writePositions, int maxDocSize)
    {
        this(writeFrequencies, writePositions, false, maxDocSize);
    }

    @VisibleForTesting
    RAMStringIndexer(boolean writeFrequencies, boolean writePositions, boolean writeOrdinals, int maxDocSize)
    {
        this.writeFrequencies = writeFrequencies;
        this.writePositions = writePositions;
        this.writeOrdinals = writeOrdinals;
        this.maxDocSize = maxDocSize;
        termsBytesUsed = Counter.newCounter();
        slicesBytesUsed = Counter.newCounter();

        ByteBlockPool termsPool = new ByteBlockPool(new ByteBlockPool.DirectTrackingAllocator(termsBytesUsed));

        termsHash = new BytesRefHash(termsPool);

        slices = new RAMPostingSlices(slicesBytesUsed, writeFrequencies, writePositions, writeOrdinals);
    }

    public long estimatedBytesUsed()
    {
        // record the array memory usage from Int2IntHashMap docLengths:
        //  * array size is capacity * 2
        //  * 4 bytes per int
        long docLengthsMemoryUsage = docLengths.capacity() * 2 * 4L;
        return docLengthsMemoryUsage + termsBytesUsed.get() + slicesBytesUsed.get() + slices.arrayMemoryUsage();
    }

    public boolean requiresFlush()
    {
        // ByteBlockPool can't handle more than Integer.MAX_VALUE bytes. These are allocated in fixed-size chunks,
        // and additions are guaranteed to be smaller than the chunks. This means that the last chunk allocation will
        // be triggered by an addition, and the rest of the space in the final chunk will be wasted, as the bytesUsed
        // counters track block allocation, not the size of additions. This means that we can't pass this check and then
        // fail to add a term.
        return termsBytesUsed.get() >= MAX_BLOCK_BYTE_POOL_SIZE || slicesBytesUsed.get() >= MAX_BLOCK_BYTE_POOL_SIZE
               // to avoid Int2IntHashMap new capacity overflow
               || docLengths.size() >= maxDocSize;
    }

    public boolean isEmpty()
    {
        return docLengths.isEmpty();
    }

    public Int2IntHashMap getDocLengths()
    {
        return docLengths;
    }

    /**
     * EXPENSIVE OPERATION due to sorting the terms, only call once.
     */
    // TODO: assert or throw and exception if getTermsWithPostings is called > 1
    public TermsIterator getTermsWithPostings(ByteBuffer minTerm, ByteBuffer maxTerm, ByteComparable.Version byteComparableVersion)
    {
        final int[] sortedTermIDs = termsHash.sort();

        final int valueCount = termsHash.size();
        final ByteSliceReader sliceReader = new ByteSliceReader();

        return new TermsIterator()
        {
            private int ordUpto = 0;
            private final BytesRef br = new BytesRef();

            @Override
            public ByteBuffer getMinTerm()
            {
                return minTerm;
            }

            @Override
            public ByteBuffer getMaxTerm()
            {
                return maxTerm;
            }

            public void close() {}

            @Override
            public PostingList postings()
            {
                int termID = sortedTermIDs[ordUpto - 1];
                final int maxSegmentRowId = lastSegmentRowID[termID];
                return slices.postingList(termID, sliceReader, maxSegmentRowId);
            }

            @Override
            public boolean hasNext() {
                return ordUpto < valueCount;
            }

            @Override
            public ByteComparable next()
            {
                if (!hasNext())
                    throw new NoSuchElementException();

                termsHash.get(sortedTermIDs[ordUpto], br);
                ordUpto++;
                return asByteComparable(br.bytes, br.offset, br.length);
            }

            private ByteComparable asByteComparable(byte[] bytes, int offset, int length)
            {
                // The bytes were encoded when they were inserted into the termsHash.
                return ByteComparable.preencoded(byteComparableVersion, bytes, offset, length);
            }
        };
    }

    /**
     * @return bytes allocated.  may be zero if the (term, row) pair is a duplicate
     */
    public long addAll(List<BytesRef> terms, int segmentRowId)
    {
        return addAll(terms, null, segmentRowId);
    }

    /**
     * Adds all the (already analyzed and encoded) terms of a row, optionally with their token positions.
     *
     * @param terms the row's analyzed terms, in token order
     * @param positions the token position of each term within the row's analyzed value (parallel to {@code terms});
     *                  must be non-null when this indexer writes positions, ignored otherwise
     * @return bytes allocated.  may be zero if the (term, row) pair is a duplicate
     */
    public long addAll(List<BytesRef> terms, @Nullable int[] positions, int segmentRowId)
    {
        return addAll(terms, positions, null, segmentRowId);
    }

    /**
     * Same as {@link #addAll(List, int[], int)}, additionally providing the element ordinal of each term
     * (parallel to {@code terms}; required when this indexer writes ordinals, ignored otherwise). All the terms
     * of one row must be added in a single call so the per-(term, row) ordinal sets can be sorted before they
     * are recorded (nested-data stage N3.2).
     */
    public long addAll(List<BytesRef> terms, @Nullable int[] positions, @Nullable int[] ordinals, int segmentRowId)
    {
        assert !writePositions || (positions != null && positions.length == terms.size())
               : "positions must be provided for every term when position writing is enabled";
        assert !writeOrdinals || (ordinals != null && ordinals.length == terms.size())
               : "ordinals must be provided for every term when ordinal writing is enabled";

        long startBytes = estimatedBytesUsed();
        Int2IntHashMap frequencies = new Int2IntHashMap(Integer.MIN_VALUE);
        Int2IntHashMap deltas = new Int2IntHashMap(Integer.MIN_VALUE);
        // per-term ordered token positions of this row; only allocated when positions are written
        Int2ObjectHashMap<IntArrayList> termPositions = writePositions ? new Int2ObjectHashMap<>() : null;
        // per-term element ordinals of this row; only allocated when ordinals are written
        Int2ObjectHashMap<IntArrayList> termOrdinals = writeOrdinals ? new Int2ObjectHashMap<>() : null;

        for (int i = 0; i < terms.size(); i++)
        {
            BytesRef term = terms.get(i);
            int termID = termsHash.add(term);
            boolean firstOccurrence = termID >= 0;

            if (firstOccurrence)
            {
                // first time seeing this term in any row, create the term's first slice !
                slices.createNewSlice(termID);
                // grow the termID -> last segment array if necessary
                if (termID >= lastSegmentRowID.length - 1)
                    lastSegmentRowID = ArrayUtil.grow(lastSegmentRowID, termID + 1);
                if (writeFrequencies)
                    frequencies.put(termID, 1);
                if (writePositions)
                    addPosition(termPositions, termID, positions[i]);
                if (writeOrdinals)
                    addPosition(termOrdinals, termID, ordinals[i]);
            }
            else
            {
                termID = (-termID) - 1;
                // compaction should call this method only with increasing segmentRowIds
                assert segmentRowId >= lastSegmentRowID[termID];
                // increment frequency
                if (writeFrequencies)
                    frequencies.put(termID, frequencies.getOrDefault(termID, 0) + 1);
                if (writePositions)
                    addPosition(termPositions, termID, positions[i]);
                if (writeOrdinals)
                    addPosition(termOrdinals, termID, ordinals[i]);
                // Skip computing a delta if we've already seen this term in this row
                if (segmentRowId == lastSegmentRowID[termID])
                    continue;
            }

            // Compute the delta from the last time this term was seen, to this row
            int delta = segmentRowId - lastSegmentRowID[termID];
            // sanity check that we're advancing the row id, i.e. no duplicate entries.
            assert firstOccurrence || delta > 0;
            deltas.put(termID, delta);
            lastSegmentRowID[termID] = segmentRowId;
        }

        // add the postings now that we know the frequencies (and the positions/ordinals)
        deltas.forEachInt((termID, delta) -> {
            IntArrayList rowOrdinals = termOrdinals == null ? null : termOrdinals.get(termID);
            if (rowOrdinals != null && rowOrdinals.size() > 1)
            {
                // the element order is not guaranteed by the collection cell iteration, and the on-disk
                // interleave requires ascending ordinals within a row
                int[] sorted = rowOrdinals.toIntArray();
                Arrays.sort(sorted);
                IntArrayList sortedList = new IntArrayList();
                for (int ordinal : sorted)
                    sortedList.addInt(ordinal);
                rowOrdinals = sortedList;
            }
            slices.writePosting(termID, delta, frequencies.get(termID),
                                termPositions == null ? null : termPositions.get(termID),
                                rowOrdinals);
        });

        docLengths.put(segmentRowId, terms.size());

        return estimatedBytesUsed() - startBytes;
    }

    private static void addPosition(Int2ObjectHashMap<IntArrayList> termPositions, int termID, int position)
    {
        IntArrayList list = termPositions.get(termID);
        if (list == null)
        {
            list = new IntArrayList();
            termPositions.put(termID, list);
        }
        list.add(position);
    }
}
