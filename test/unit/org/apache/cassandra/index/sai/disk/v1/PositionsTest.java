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
package org.apache.cassandra.index.sai.disk.v1;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.agrona.collections.Int2IntHashMap;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.analyzer.LuceneAnalyzer;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.PostingListWithPositions;
import org.apache.cassandra.index.sai.disk.TermsIterator;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.io.IndexFileUtils;
import org.apache.cassandra.index.sai.disk.v1.postings.PostingsReader;
import org.apache.cassandra.index.sai.disk.v1.trie.InvertedIndexWriter;
import org.apache.cassandra.index.sai.disk.v1.trie.TrieTermsDictionaryReader;
import org.apache.cassandra.index.sai.disk.v9.V9OnDiskFormat;
import org.apache.cassandra.index.sai.utils.NamedMemoryLimiter;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.index.sai.utils.SaiRandomizedTest;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.ReadPattern;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.MockSchema;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.lucene.store.IndexInput;

import static org.apache.cassandra.index.sai.metrics.QueryEventListeners.NO_OP_POSTINGS_LISTENER;

/**
 * Unit tests for the {@code POSITIONS} component writer/reader ({@link PositionsWriter} / {@link PositionsReader})
 * on synthetic data: random position lists (including empty and large ones), delta encoding, multi-segment
 * appends, whole-file structural/checksum validation, the empty flush-path region, and the wiring through
 * {@link InvertedIndexWriter} keyed by the real postings offsets stored in the terms dictionary trie.
 */
public class PositionsTest extends SaiRandomizedTest
{
    @Before
    public void setVersion()
    {
        SAIUtil.setCurrentVersion(Version.GA);
    }

    @After
    public void resetVersion()
    {
        SAIUtil.resetCurrentVersion();
    }

    @Test
    public void testWriterReaderRoundTrip() throws Exception
    {
        IndexDescriptor indexDescriptor = newIndexDescriptor();
        IndexContext indexContext = SAITester.createIndexContext(newIndex(), UTF8Type.instance);
        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);

        int termCount = randomIntBetween(1, 60);
        long[] postingsOffsets = new long[termCount];
        int[][][] positionsPerTerm = new int[termCount][][];
        long offset = randomIntBetween(16, 200);
        for (int t = 0; t < termCount; t++)
        {
            postingsOffsets[t] = offset;
            offset += randomIntBetween(1, 10_000);
            int postings = randomIntBetween(1, 20);
            positionsPerTerm[t] = new int[postings][];
            for (int p = 0; p < postings; p++)
                positionsPerTerm[t][p] = randomPositions();
        }

        SegmentMetadata.ComponentMetadataMap metadataMap = new SegmentMetadata.ComponentMetadataMap();
        writeSyntheticPositions(components, metadataMap, postingsOffsets, positionsPerTerm);

        SegmentMetadata.ComponentMetadata componentMetadata = metadataMap.get(IndexComponentType.POSITIONS);
        assertEquals("true", componentMetadata.attributes.get(PositionsWriter.HAS_POSITIONS));
        assertEquals(Integer.toString(termCount), componentMetadata.attributes.get(PositionsWriter.ATTR_TERM_COUNT));

        FileHandle file = components.get(IndexComponentType.POSITIONS).createFileHandle();
        try (PositionsReader reader = new PositionsReader(file, componentMetadata))
        {
            assertEquals(termCount, reader.termCount());

            // read the terms in random order; within a term, positions are consumed sequentially per posting
            List<Integer> termOrder = new ArrayList<>();
            for (int t = 0; t < termCount; t++)
                termOrder.add(t);
            Collections.shuffle(termOrder, getRandom());

            for (int t : termOrder)
            {
                PositionsReader.TermPositions termPositions = reader.positionsForTerm(postingsOffsets[t]);
                for (int p = 0; p < positionsPerTerm[t].length; p++)
                    assertArrayEquals("term " + t + " posting " + p, positionsPerTerm[t][p], termPositions.nextPositions());
            }

            // an offset that belongs to no term must throw
            try
            {
                reader.positionsForTerm(postingsOffsets[termCount - 1] + 1);
                fail("expected IllegalArgumentException for unknown postings offset");
            }
            catch (IllegalArgumentException e)
            {
                // expected
            }
        }

        validateWholeFileChecksum(components);
    }

    @Test
    public void testMultiSegmentAppend() throws Exception
    {
        IndexDescriptor indexDescriptor = newIndexDescriptor();
        IndexContext indexContext = SAITester.createIndexContext(newIndex(), UTF8Type.instance);
        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);

        int segments = randomIntBetween(2, 4);
        SegmentMetadata.ComponentMetadataMap[] metadataMaps = new SegmentMetadata.ComponentMetadataMap[segments];
        long[][] postingsOffsets = new long[segments][];
        int[][][][] positions = new int[segments][][][];

        for (int s = 0; s < segments; s++)
        {
            int termCount = randomIntBetween(1, 20);
            postingsOffsets[s] = new long[termCount];
            positions[s] = new int[termCount][][];
            long offset = randomIntBetween(16, 100);
            for (int t = 0; t < termCount; t++)
            {
                postingsOffsets[s][t] = offset;
                offset += randomIntBetween(1, 1000);
                int postingCount = randomIntBetween(1, 5);
                positions[s][t] = new int[postingCount][];
                for (int p = 0; p < postingCount; p++)
                    positions[s][t][p] = randomPositions();
            }
            metadataMaps[s] = new SegmentMetadata.ComponentMetadataMap();
            writeSyntheticPositions(components, metadataMaps[s], postingsOffsets[s], positions[s]);
        }

        for (int s = 0; s < segments; s++)
        {
            FileHandle file = components.get(IndexComponentType.POSITIONS).createFileHandle();
            try (PositionsReader reader = new PositionsReader(file, metadataMaps[s].get(IndexComponentType.POSITIONS)))
            {
                for (int t = 0; t < postingsOffsets[s].length; t++)
                {
                    PositionsReader.TermPositions termPositions = reader.positionsForTerm(postingsOffsets[s][t]);
                    for (int p = 0; p < positions[s][t].length; p++)
                        assertArrayEquals(positions[s][t][p], termPositions.nextPositions());
                }
            }
        }

        // The whole appended file (header + lists + term index + footer per segment) must still pass standard
        // SAI validation, both structural and checksummed.
        validateWholeFileChecksum(components);
    }

    @Test
    public void testEmptyFlushRegionIsMarkedPositionLess() throws Exception
    {
        IndexDescriptor indexDescriptor = newIndexDescriptor();
        IndexContext indexContext = SAITester.createIndexContext(newIndex(), UTF8Type.instance);
        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);

        // this is what the memtable flush path appends for a positions-enabled index
        SegmentMetadata.ComponentMetadataMap metadataMap = new SegmentMetadata.ComponentMetadataMap();
        try (PositionsWriter writer = new PositionsWriter(components, false))
        {
            assertFalse(writer.writesPositions());
            writer.complete(metadataMap);
        }

        SegmentMetadata.ComponentMetadata componentMetadata = metadataMap.get(IndexComponentType.POSITIONS);
        assertEquals("false", componentMetadata.attributes.get(PositionsWriter.HAS_POSITIONS));
        assertEquals("0", componentMetadata.attributes.get(PositionsWriter.ATTR_TERM_COUNT));

        validateWholeFileChecksum(components);
    }

    /**
     * Wires positions through {@link InvertedIndexWriter} and reads them back keyed by the postings offsets that
     * the terms dictionary trie stores, exactly like a future phrase-verify consumer would: term lookup in the
     * trie, postings iteration through {@link PostingsReader}, positions in lockstep through
     * {@link PositionsReader}.
     */
    @Test
    public void testInvertedIndexWriterWiring() throws Exception
    {
        IndexDescriptor indexDescriptor = newIndexDescriptor();
        IndexContext indexContext = positionsIndexContext(newIndex());
        assertTrue(V9OnDiskFormat.supportsPositions(indexContext));

        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);
        assertTrue(components.expectedComponentsForVersion().contains(IndexComponentType.POSITIONS));

        // synthetic terms in sorted order, each with sorted row ids, frequencies and positions
        int termCount = randomIntBetween(2, 30);
        List<ByteComparable.Preencoded> terms = new ArrayList<>();
        int[][] rowIds = new int[termCount][];
        int[][][] positions = new int[termCount][][];
        for (int t = 0; t < termCount; t++)
        {
            String term = String.format("term%05d", t);
            terms.add(components.onDiskFormat()
                                .encodeForTrie(UTF8Type.instance.decompose(term), UTF8Type.instance)
                                .preencode(TypeUtil.BYTE_COMPARABLE_VERSION));
            int postingCount = randomIntBetween(1, 10);
            rowIds[t] = new int[postingCount];
            positions[t] = new int[postingCount][];
            int rowId = 0;
            for (int p = 0; p < postingCount; p++)
            {
                rowId += randomIntBetween(1, 10);
                rowIds[t][p] = rowId;
                // at least one position per posting: every occurrence of a term has a position
                positions[t][p] = randomPositions(1, 300);
            }
        }

        SegmentMetadata.ComponentMetadataMap metadataMap;
        try (InvertedIndexWriter writer = new InvertedIndexWriter(components, true, true, true))
        {
            Int2IntHashMap docLengths = new Int2IntHashMap(Integer.MIN_VALUE);
            for (int t = 0; t < termCount; t++)
                for (int p = 0; p < rowIds[t].length; p++)
                    docLengths.put(rowIds[t][p], 1);
            metadataMap = writer.writeAll(syntheticTerms(terms, rowIds, positions), docLengths);
        }

        SegmentMetadata.ComponentMetadata positionsMetadata = metadataMap.get(IndexComponentType.POSITIONS);
        assertEquals("true", positionsMetadata.attributes.get(PositionsWriter.HAS_POSITIONS));
        assertEquals(Integer.toString(termCount), positionsMetadata.attributes.get(PositionsWriter.ATTR_TERM_COUNT));

        long root = metadataMap.get(IndexComponentType.TERMS_DATA).root;
        try (FileHandle termsFile = components.get(IndexComponentType.TERMS_DATA).createFileHandle();
             FileHandle postingsFile = components.get(IndexComponentType.POSTING_LISTS).createFileHandle();
             FileHandle positionsFile = components.get(IndexComponentType.POSITIONS).createFileHandle())
        {
            try (PositionsReader positionsReader = new PositionsReader(positionsFile.sharedCopy(), positionsMetadata))
            {
                for (int t = 0; t < termCount; t++)
                {
                    long postingsOffset;
                    try (TrieTermsDictionaryReader trie = new TrieTermsDictionaryReader(termsFile.instantiateRebufferer(null, ReadPattern.SEQUENTIAL),
                                                                                        root,
                                                                                        components.byteComparableVersionFor(IndexComponentType.TERMS_DATA)))
                    {
                        postingsOffset = trie.exactMatch(terms.get(t));
                    }
                    assertTrue("term " + t + " must be in the dictionary", postingsOffset >= 0);

                    PositionsReader.TermPositions termPositions = positionsReader.positionsForTerm(postingsOffset);
                    var postingsInput = IndexFileUtils.instance().openInput(postingsFile);
                    var summaryInput = IndexFileUtils.instance().openInput(postingsFile);
                    try (PostingsReader postingsReader = new PostingsReader(postingsInput,
                                                                            new PostingsReader.BlocksSummary(summaryInput, postingsOffset),
                                                                            true,
                                                                            NO_OP_POSTINGS_LISTENER))
                    {
                        for (int p = 0; p < rowIds[t].length; p++)
                        {
                            assertEquals(rowIds[t][p], postingsReader.nextPosting());
                            // the posting frequency is capped at 255; positions record the true count
                            assertEquals(Math.min(positions[t][p].length, 255), postingsReader.frequency());
                            assertArrayEquals("term " + t + " posting " + p, positions[t][p], termPositions.nextPositions());
                        }
                        assertEquals(PostingList.END_OF_STREAM, postingsReader.nextPosting());
                    }
                }
            }
        }

        try (IndexInput input = components.get(IndexComponentType.POSITIONS).openInput())
        {
            SAICodecUtils.validate(input);
        }
    }

    /**
     * Regression test (review round 2, M9): the on-heap term index (two longs per distinct term) must be
     * charged to the segment build memory limiter while it accumulates, and fully released on close.
     */
    @Test
    public void testTermIndexChargedToLimiter() throws Exception
    {
        IndexDescriptor indexDescriptor = newIndexDescriptor();
        IndexContext indexContext = positionsIndexContext(newIndex());
        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);
        int termCount = randomIntBetween(50, 200);
        List<ByteComparable.Preencoded> terms = new ArrayList<>(termCount);
        int[][] rowIds = new int[termCount][];
        int[][][] positions = new int[termCount][][];
        for (int t = 0; t < termCount; t++)
        {
            String term = String.format("term%05d", t);
            terms.add(components.onDiskFormat()
                                .encodeForTrie(UTF8Type.instance.decompose(term), UTF8Type.instance)
                                .preencode(TypeUtil.BYTE_COMPARABLE_VERSION));
            rowIds[t] = new int[]{ t + 1 };
            positions[t] = new int[][]{ { 0 } };
        }

        NamedMemoryLimiter limiter = new NamedMemoryLimiter(1L << 30, "PositionsTest");
        try (InvertedIndexWriter writer = new InvertedIndexWriter(components, true, true, true, false, limiter))
        {
            Int2IntHashMap docLengths = new Int2IntHashMap(Integer.MIN_VALUE);
            for (int t = 0; t < termCount; t++)
                docLengths.put(rowIds[t][0], 1);
            writer.writeAll(syntheticTerms(terms, rowIds, positions), docLengths);
            assertEquals((long) termCount * PositionsWriter.TERM_INDEX_ENTRY_BYTES, limiter.currentBytesUsed());
        }
        assertEquals(0, limiter.currentBytesUsed());
    }

    private TermsIterator syntheticTerms(List<ByteComparable.Preencoded> terms, int[][] rowIds, int[][][] positions)
    {
        return new TermsIterator()
        {
            int current = -1;

            @Override
            public PostingList postings()
            {
                int t = current;
                return new PostingListWithPositions()
                {
                    int upto = -1;

                    @Override
                    public int nextPosting()
                    {
                        if (upto + 1 >= rowIds[t].length)
                            return PostingList.END_OF_STREAM;
                        upto++;
                        return rowIds[t][upto];
                    }

                    @Override
                    public int[] positions()
                    {
                        return positions[t][upto];
                    }

                    @Override
                    public int frequency()
                    {
                        return positions[t][upto].length;
                    }

                    @Override
                    public int size()
                    {
                        return rowIds[t].length;
                    }

                    @Override
                    public int advance(int targetRowID)
                    {
                        throw new UnsupportedOperationException();
                    }
                };
            }

            @Override
            public java.nio.ByteBuffer getMinTerm()
            {
                return null;
            }

            @Override
            public java.nio.ByteBuffer getMaxTerm()
            {
                return null;
            }

            @Override
            public void close()
            {
            }

            @Override
            public boolean hasNext()
            {
                return current + 1 < terms.size();
            }

            @Override
            public ByteComparable next()
            {
                current++;
                return terms.get(current);
            }
        };
    }

    /**
     * Writes one segment of synthetic positions with the provided fake (but strictly increasing) postings
     * offsets, driving the writer exactly as InvertedIndexWriter does: startTerm, consume the intercepted
     * postings, finishTerm, complete.
     */
    private void writeSyntheticPositions(IndexComponents.ForWrite components,
                                         SegmentMetadata.ComponentMetadataMap metadataMap,
                                         long[] postingsOffsets,
                                         int[][][] positionsPerTerm) throws IOException
    {
        try (PositionsWriter writer = new PositionsWriter(components, true))
        {
            for (int t = 0; t < postingsOffsets.length; t++)
            {
                int[][] termPositions = positionsPerTerm[t];
                int[] fakeRowIds = new int[termPositions.length];
                for (int p = 0; p < termPositions.length; p++)
                    fakeRowIds[p] = p;

                writer.startTerm();
                int finalT = t;
                PostingList intercepted = writer.intercept(new PostingListWithPositions()
                {
                    int upto = -1;

                    @Override
                    public int nextPosting()
                    {
                        if (upto + 1 >= fakeRowIds.length)
                            return PostingList.END_OF_STREAM;
                        upto++;
                        return fakeRowIds[upto];
                    }

                    @Override
                    public int[] positions()
                    {
                        return positionsPerTerm[finalT][upto];
                    }

                    @Override
                    public int size()
                    {
                        return fakeRowIds.length;
                    }

                    @Override
                    public int advance(int targetRowID)
                    {
                        throw new UnsupportedOperationException();
                    }
                });
                while (intercepted.nextPosting() != PostingList.END_OF_STREAM)
                {
                    // consuming the postings persists the positions
                }
                writer.finishTerm(postingsOffsets[t]);
            }
            writer.complete(metadataMap);
        }
    }

    /** Random ascending position list; may be empty, large (> 255 entries) and contain large gaps. */
    private int[] randomPositions()
    {
        return randomPositions(0, 400);
    }

    private int[] randomPositions(int minSize, int maxSize)
    {
        int size = randomIntBetween(minSize, maxSize);
        int[] positions = new int[size];
        int position = randomIntBetween(0, 5);
        for (int i = 0; i < size; i++)
        {
            positions[i] = position;
            // occasional large gaps to exercise multi-byte vints
            position += randomIntBetween(0, 10) == 0 ? randomIntBetween(1_000, 1_000_000) : randomIntBetween(1, 5);
        }
        return positions;
    }

    private static IndexContext positionsIndexContext(String name)
    {
        Map<String, String> options = new HashMap<>();
        options.put(LuceneAnalyzer.INDEX_ANALYZER, "{\"tokenizer\" : {\"name\" : \"standard\"}}");
        options.put(IndexWriterConfig.INDEX_POSITIONS, "true");
        return new IndexContext("test_ks",
                                "test_cf",
                                TableId.generate(),
                                UTF8Type.instance,
                                new ClusteringComparator(),
                                ColumnMetadata.regularColumn("sai", "internal", name, UTF8Type.instance),
                                IndexTarget.Type.SIMPLE,
                                IndexMetadata.fromSchemaMetadata(name, IndexMetadata.Kind.CUSTOM, options),
                                MockSchema.newCFS("test_ks"));
    }

    private static void validateWholeFileChecksum(IndexComponents.ForWrite components) throws IOException
    {
        try (IndexInput input = components.get(IndexComponentType.POSITIONS).openInput())
        {
            SAICodecUtils.validate(input);
        }
        try (IndexInput input = components.get(IndexComponentType.POSITIONS).openInput())
        {
            SAICodecUtils.validateChecksum(input, components.version());
        }
    }
}
