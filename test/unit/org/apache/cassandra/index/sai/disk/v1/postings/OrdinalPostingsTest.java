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
package org.apache.cassandra.index.sai.disk.v1.postings;

import java.util.ArrayList;
import java.util.List;

import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.PostingListWithOrdinals;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.io.IndexInput;
import org.apache.cassandra.index.sai.iterators.NestedIntersectionIterator;
import org.apache.cassandra.index.sai.metrics.QueryEventListener;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.index.sai.utils.SaiRandomizedTest;

/**
 * Round-trip tests for element-ordinal-bearing posting lists (nested-data stage N3.2, opensearch-catchup
 * W2-N3b): the {@code [delta][ordinal]} (and {@code [delta][freq][ordinal]}) interleave written by
 * {@link PostingsWriter} and decoded by {@link PostingsReader}, including repeated row ids (one posting per
 * element of a row) and the sstable-scoped concatenation across segments
 * ({@link NestedIntersectionIterator.SegmentOrdinalPostings}).
 */
public class OrdinalPostingsTest extends SaiRandomizedTest
{
    private IndexDescriptor indexDescriptor;
    private IndexContext indexContext;

    @Before
    public void setup() throws Throwable
    {
        indexDescriptor = newIndexDescriptor();
        indexContext = SAITester.createIndexContext(newIndex(), UTF8Type.instance);
    }

    /** In-memory ordinal-bearing posting list used as writer input and as the expected stream. */
    static class OrdinalArrayPostingList implements PostingListWithOrdinals
    {
        private final int[] rowIds;
        private final int[] ordinals;
        private final int[] frequencies;
        private int idx = -1;

        OrdinalArrayPostingList(int[] rowIds, int[] ordinals)
        {
            this(rowIds, ordinals, null);
        }

        OrdinalArrayPostingList(int[] rowIds, int[] ordinals, int[] frequencies)
        {
            assert rowIds.length == ordinals.length;
            this.rowIds = rowIds;
            this.ordinals = ordinals;
            this.frequencies = frequencies;
        }

        @Override
        public int nextPosting()
        {
            return ++idx < rowIds.length ? rowIds[idx] : PostingList.END_OF_STREAM;
        }

        @Override
        public int elementOrdinal()
        {
            return ordinals[idx];
        }

        @Override
        public int frequency()
        {
            return frequencies == null ? 1 : frequencies[idx];
        }

        @Override
        public int size()
        {
            return rowIds.length;
        }

        @Override
        public int advance(int targetRowID)
        {
            throw new UnsupportedOperationException();
        }
    }

    private long write(IndexComponents.ForWrite components, boolean writeFrequencies, PostingListWithOrdinals postings) throws Exception
    {
        try (PostingsWriter writer = new PostingsWriter(components, writeFrequencies, true))
        {
            long pointer = writer.write(postings);
            writer.complete();
            return pointer;
        }
    }

    private PostingsReader openReader(IndexComponents.ForWrite components, long pointer, boolean readFrequencies) throws Exception
    {
        IndexInput input = components.get(IndexComponentType.POSTING_LISTS).openInput();
        SAICodecUtils.validate(input);
        input.seek(pointer);
        // this constructor closes the input (and summary) when the reader is closed
        return new PostingsReader(input,
                                  new PostingsReader.BlocksSummary(input, pointer, true, PostingsReader.InputCloser.NOOP),
                                  readFrequencies,
                                  true,
                                  QueryEventListener.PostingListEventListener.NO_OP);
    }

    @Test
    public void testOrdinalInterleaveRoundTripWithRepeatedRowIds() throws Exception
    {
        // repeated row ids (multi-element rows) with ascending ordinals within a row
        int[] rowIds =   {  3,  3,  3,  7, 10, 10, 11, 50, 50 };
        int[] ordinals = { 17, 42, 99,  5,  0,  8, 33,  1,  2 };

        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);
        long pointer = write(components, false, new OrdinalArrayPostingList(rowIds, ordinals));

        try (PostingsReader reader = openReader(components, pointer, false))
        {
            assertEquals(rowIds.length, reader.size());
            // distinct rows (review round 2, m25): 3, 7, 10, 11, 50 — repeated ids count once
            assertEquals(5, reader.distinctRowCount());
            assertTrue(reader.readsOrdinals());
            for (int i = 0; i < rowIds.length; i++)
            {
                assertEquals(rowIds[i], reader.nextPosting());
                assertEquals(ordinals[i], reader.elementOrdinal());
            }
            assertEquals(PostingList.END_OF_STREAM, reader.nextPosting());
        }
    }

    @Test
    public void testAdvanceLandsOnFirstOrdinalOfRow() throws Exception
    {
        int[] rowIds =   {  3,  3,  7, 10, 10, 10, 42 };
        int[] ordinals = {  1,  2,  9,  4,  6,  8, 12 };

        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);
        long pointer = write(components, false, new OrdinalArrayPostingList(rowIds, ordinals));

        try (PostingsReader reader = openReader(components, pointer, false))
        {
            // advance to a repeated row id must land on its FIRST posting, so all its ordinals are readable
            assertEquals(10, reader.advance(8));
            assertEquals(4, reader.elementOrdinal());
            assertEquals(10, reader.nextPosting());
            assertEquals(6, reader.elementOrdinal());
            assertEquals(10, reader.nextPosting());
            assertEquals(8, reader.elementOrdinal());
            assertEquals(42, reader.nextPosting());
            assertEquals(12, reader.elementOrdinal());
            assertEquals(PostingList.END_OF_STREAM, reader.nextPosting());
        }
    }

    @Test
    public void testFrequenciesAndOrdinalsInterleave() throws Exception
    {
        int[] rowIds =      { 1, 1,  5,  9 };
        int[] ordinals =    { 3, 7, 11, 13 };
        int[] frequencies = { 2, 4,  1,  6 };

        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);
        long pointer = write(components, true, new OrdinalArrayPostingList(rowIds, ordinals, frequencies));

        try (PostingsReader reader = openReader(components, pointer, true))
        {
            for (int i = 0; i < rowIds.length; i++)
            {
                assertEquals(rowIds[i], reader.nextPosting());
                assertEquals(ordinals[i], reader.elementOrdinal());
                assertEquals(frequencies[i], reader.frequency());
            }
            assertEquals(PostingList.END_OF_STREAM, reader.nextPosting());
        }
    }

    @Test
    public void testMultiBlockRoundTripRandomized() throws Exception
    {
        // enough postings for several 128-entry blocks, with random multi-element rows and 31-bit ordinals
        int rows = between(1000, 4000);
        List<Integer> rowIdList = new ArrayList<>();
        List<Integer> ordinalList = new ArrayList<>();
        int rowId = 0;
        for (int i = 0; i < rows; i++)
        {
            rowId += between(1, 5);
            int elements = between(1, 4);
            int ordinal = 0;
            for (int e = 0; e < elements; e++)
            {
                ordinal += between(1, Integer.MAX_VALUE / 8);
                rowIdList.add(rowId);
                ordinalList.add(ordinal);
            }
        }
        int[] rowIds = rowIdList.stream().mapToInt(Integer::intValue).toArray();
        int[] ordinals = ordinalList.stream().mapToInt(Integer::intValue).toArray();

        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);
        long pointer = write(components, false, new OrdinalArrayPostingList(rowIds, ordinals));

        // sequential scan
        try (PostingsReader reader = openReader(components, pointer, false))
        {
            // pins the distinct-row counting under randomized multi-element, multi-block data (m25 review):
            // the generator emits exactly `rows` distinct row ids
            assertEquals(rows, reader.distinctRowCount());
            for (int i = 0; i < rowIds.length; i++)
            {
                assertEquals("posting " + i, rowIds[i], reader.nextPosting());
                assertEquals("ordinal " + i, ordinals[i], reader.elementOrdinal());
            }
            assertEquals(PostingList.END_OF_STREAM, reader.nextPosting());
        }

        // random advances always land on the first ordinal of the target row
        try (PostingsReader reader = openReader(components, pointer, false))
        {
            int target = 0;
            while (true)
            {
                target += between(1, 50);
                int advanced = reader.advance(target);
                // find expected: first posting with rowId >= target
                int expectedIdx = -1;
                for (int i = 0; i < rowIds.length; i++)
                {
                    if (rowIds[i] >= target)
                    {
                        expectedIdx = i;
                        break;
                    }
                }
                if (expectedIdx == -1)
                {
                    assertEquals(PostingList.END_OF_STREAM, advanced);
                    break;
                }
                assertEquals(rowIds[expectedIdx], advanced);
                assertEquals(ordinals[expectedIdx], reader.elementOrdinal());
                target = advanced; // next target beyond current row
            }
        }
    }

    @Test
    public void testSegmentConcatMergesSegmentsIntoSSTableRowSpace() throws Exception
    {
        // "merge across segments": two segments of the same index over one sstable, with row-id offsets
        int[] rowIdsA =   { 0, 0, 5, 9 };
        int[] ordinalsA = { 4, 8, 1, 3 };
        int[] rowIdsB =   { 1, 6, 6 };
        int[] ordinalsB = { 9, 2, 7 };

        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);
        long pointerA;
        long pointerB;
        try (PostingsWriter writer = new PostingsWriter(components, false, true))
        {
            pointerA = writer.write(new OrdinalArrayPostingList(rowIdsA, ordinalsA));
            pointerB = writer.write(new OrdinalArrayPostingList(rowIdsB, ordinalsB));
            writer.complete();
        }

        long offsetB = 100;
        PostingsReader readerA = openReader(components, pointerA, false);
        PostingsReader readerB = openReader(components, pointerB, false);
        NestedIntersectionIterator.SegmentOrdinalPostings concat =
            NestedIntersectionIterator.SegmentOrdinalPostings.concat(List.of(readerA, readerB), List.of(0L, offsetB));

        try (NestedIntersectionIterator.SegmentOrdinalPostings postings = concat)
        {
            assertEquals(2, postings.segmentCount());
            assertEquals(rowIdsA.length + rowIdsB.length, postings.size());
            // per-segment distinct rows sum exactly across the disjoint row-id spaces (m25):
            // segment A: 0, 5, 9 (three); segment B: 1, 6 (two)
            assertEquals(5, postings.distinctRowCount());

            long[] expectedRowIds = { 0, 0, 5, 9, 101, 106, 106 };
            int[] expectedOrdinals = { 4, 8, 1, 3, 9, 2, 7 };
            for (int i = 0; i < expectedRowIds.length; i++)
            {
                assertEquals(expectedRowIds[i], postings.nextSSTablePosting());
                assertEquals(expectedOrdinals[i], postings.elementOrdinal());
            }
            assertEquals(PostingList.END_OF_STREAM, postings.nextSSTablePosting());
        }

        // advance across the segment boundary
        readerA = openReader(components, pointerA, false);
        readerB = openReader(components, pointerB, false);
        try (NestedIntersectionIterator.SegmentOrdinalPostings postings =
                 NestedIntersectionIterator.SegmentOrdinalPostings.concat(List.of(readerA, readerB), List.of(0L, offsetB)))
        {
            assertEquals(5, postings.advanceSSTable(2));
            assertEquals(1, postings.elementOrdinal());
            assertEquals(106, postings.advanceSSTable(102));
            assertEquals(2, postings.elementOrdinal());
            assertEquals(106, postings.nextSSTablePosting());
            assertEquals(7, postings.elementOrdinal());
            assertEquals(PostingList.END_OF_STREAM, postings.advanceSSTable(200));
        }
    }

    @Test
    public void testDescendingOrdinalsWithinRowRejected() throws Exception
    {
        int[] rowIds =   { 3, 3 };
        int[] ordinals = { 9, 4 }; // descending within the row: illegal

        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);
        try (PostingsWriter writer = new PostingsWriter(components, false, true))
        {
            try
            {
                writer.write(new OrdinalArrayPostingList(rowIds, ordinals));
                fail("expected IllegalArgumentException for descending ordinals within a row");
            }
            catch (IllegalArgumentException e)
            {
                // expected
            }
        }
    }

    @Test
    public void testNonOrdinalListRejectedByOrdinalWriter() throws Exception
    {
        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);
        try (PostingsWriter writer = new PostingsWriter(components, false, true))
        {
            try
            {
                writer.write(new org.apache.cassandra.index.sai.postings.IntArrayPostingList(new int[]{ 1, 2, 3 }));
                fail("expected IllegalArgumentException for a posting list without ordinals");
            }
            catch (IllegalArgumentException e)
            {
                // expected
            }
        }
    }
}
