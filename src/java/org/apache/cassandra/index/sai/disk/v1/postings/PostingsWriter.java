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
package org.apache.cassandra.index.sai.disk.v1.postings;


import java.io.Closeable;
import java.io.IOException;
import javax.annotation.concurrent.NotThreadSafe;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.agrona.collections.LongArrayList;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.PostingListWithOrdinals;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.io.IndexOutput;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.io.IndexOutputWriter;
import org.apache.cassandra.index.sai.disk.oldlucene.DirectWriterAdapter;
import org.apache.cassandra.index.sai.disk.oldlucene.LuceneCompat;
import org.apache.cassandra.index.sai.disk.oldlucene.ResettableByteBuffersIndexOutput;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.lucene.store.DataOutput;

import static com.google.common.base.Preconditions.checkArgument;
import static java.lang.Math.max;
import static java.lang.Math.min;


/**
 * Encodes, compresses and writes postings lists to disk.
 *
 * All row IDs in the posting list are delta encoded, then deltas are divided into blocks for compression.
 * <p>
 * In packed blocks, longs are encoded with the same bit width (FoR compression). The block size (i.e. number of
 * longs inside block) is fixed (currently 128). Additionally blocks that are all the same value are encoded in an
 * optimized way.
 * </p>
 * <p>
 * In VLong blocks, longs are compressed with {@link DataOutput#writeVLong}. The block size is variable.
 * </p>
 *
 * <p>
 * Packed blocks are favoured, meaning when the postings are long enough, {@link PostingsWriter} will try
 * to encode most data as a packed block. Take a term with 259 row IDs as an example, the first 256 IDs are encoded
 * as two packed blocks, while the remaining 3 are encoded as one VLong block.
 * </p>
 * <p>
 * Each posting list ends with a meta section and a skip table, that are written right after all postings blocks. Skip
 * interval is the same as block size, and each skip entry points to the end of each block.  Skip table consist of
 * block offsets and maximum rowids of each block, compressed as two FoR blocks.
 * </p>
 *
 * Visual representation of the disk format:
 * <pre>
 *
 * +========+========================+=====+==============+===============+============+=====+========================+========+
 * | HEADER | POSTINGS LIST (TERM 1)                                                   | ... | POSTINGS LIST (TERM N) | FOOTER |
 * +========+========================+=====+==============+===============+============+=====+========================+========+
 *          | FOR BLOCK (1)          | ... | FOR BLOCK (N)| BLOCK SUMMARY              |
 *          +------------------------+-----+--------------+---------------+------------+
 *                                                        | BLOCK SIZE    |            |
 *                                                        | LIST SIZE     | SKIP TABLE |
 *                                                        +---------------+------------+
 *                                                                        | BLOCKS POS.|
 *                                                                        | MAX ROWIDS |
 *                                                                        +------------+
 *
 *  </pre>
 */
@NotThreadSafe
public class PostingsWriter implements Closeable
{
    protected static final Logger logger = LoggerFactory.getLogger(PostingsWriter.class);

    // import static org.apache.lucene.codecs.lucene50.Lucene50PostingsFormat.BLOCK_SIZE;
    private final static int BLOCK_ENTRIES = 128;

    private static final String POSTINGS_MUST_BE_SORTED_ERROR_MSG = "Postings must be sorted ascending, got [%s] after [%s]";

    private final IndexOutput dataOutput;
    private final int blockEntries;
    private final long[] deltaBuffer;
    private final int[] freqBuffer; // frequency is capped at 255
    private final int[] ordinalBuffer; // element ordinals, non-negative (see PostingListWithOrdinals)
    private final LongArrayList blockOffsets = new LongArrayList();
    private final LongArrayList blockMaxIDs = new LongArrayList();
    private final ResettableByteBuffersIndexOutput inMemoryOutput;

    private final long startOffset;

    private int bufferUpto;
    private long lastSegmentRowId;
    private int lastOrdinal;
    private boolean firstPostingOfList;
    // This number is the count of row ids written to the postings for this segment. Because a segment row id can be in
    // multiple postings list for the segment, this number could exceed Integer.MAX_VALUE, so we use a long.
    private long totalPostings;
    private final boolean writeFrequencies;
    private final boolean writeOrdinals;

    public PostingsWriter(IndexComponents.ForWrite components) throws IOException
    {
        this(components, BLOCK_ENTRIES);
    }

    public PostingsWriter(IndexComponents.ForWrite components, boolean writeFrequencies) throws IOException
    {
        this(components.addOrGet(IndexComponentType.POSTING_LISTS).openOutput(true), BLOCK_ENTRIES, writeFrequencies, false);
    }

    /**
     * @param writeOrdinals whether each posting additionally interleaves the element ordinal of the posting.
     *        Posting lists given to {@link #write} must then implement {@link PostingListWithOrdinals} and are
     *        allowed to repeat a row id (once per element, with ascending ordinals within the row); see
     *        nested-data stage N3.2 (opensearch-catchup W2-N3b).
     */
    public PostingsWriter(IndexComponents.ForWrite components, boolean writeFrequencies, boolean writeOrdinals) throws IOException
    {
        this(components.addOrGet(IndexComponentType.POSTING_LISTS).openOutput(true), BLOCK_ENTRIES, writeFrequencies, writeOrdinals);
    }


    public PostingsWriter(IndexOutput dataOutput) throws IOException
    {
        this(dataOutput, BLOCK_ENTRIES, false, false);
    }

    @VisibleForTesting
    public PostingsWriter(IndexOutput dataOutput, boolean writeFrequencies, boolean writeOrdinals) throws IOException
    {
        this(dataOutput, BLOCK_ENTRIES, writeFrequencies, writeOrdinals);
    }

    @VisibleForTesting
    PostingsWriter(IndexComponents.ForWrite components, int blockEntries) throws IOException
    {
        this(components.addOrGet(IndexComponentType.POSTING_LISTS).openOutput(true), blockEntries, false, false);
    }

    private PostingsWriter(IndexOutput dataOutput, int blockEntries, boolean writeFrequencies, boolean writeOrdinals) throws IOException
    {
        assert dataOutput instanceof IndexOutputWriter;
        logger.debug("Creating postings writer for output {}", dataOutput);
        this.writeFrequencies = writeFrequencies;
        this.writeOrdinals = writeOrdinals;
        this.blockEntries = blockEntries;
        this.dataOutput = dataOutput;
        startOffset = dataOutput.getFilePointer();
        deltaBuffer = new long[blockEntries];
        freqBuffer = new int[blockEntries];
        ordinalBuffer = new int[blockEntries];
        inMemoryOutput = LuceneCompat.getResettableByteBuffersIndexOutput(dataOutput.order(), 1024, "blockOffsets", dataOutput.version());
        SAICodecUtils.writeHeader(dataOutput);
    }

    /**
     * @return current file pointer
     */
    public long getFilePointer()
    {
        return dataOutput.getFilePointer();
    }

    /**
     * @return file pointer where index structure begins (before header)
     */
    public long getStartOffset()
    {
        return startOffset;
    }

    /**
     * write footer to the postings
     */
    public void complete() throws IOException
    {
        SAICodecUtils.writeFooter(dataOutput);
    }

    @Override
    public void close() throws IOException
    {
        dataOutput.close();
    }

    /**
     * Encodes, compresses and flushes given posting list to disk.
     *
     * @param postings posting list to write to disk
     *
     * @return file offset to the summary block of this posting list
     */
    public long write(PostingList postings) throws IOException
    {
        checkArgument(postings != null, "Expected non-null posting list.");
        checkArgument(postings.size() > 0, "Expected non-empty posting list.");
        checkArgument(!writeOrdinals || postings instanceof PostingListWithOrdinals,
                      "Posting lists must carry element ordinals when ordinals are written.");

        resetBlockCounters();
        blockOffsets.clear();
        blockMaxIDs.clear();
        firstPostingOfList = true;
        lastOrdinal = 0;

        int segmentRowId;
        // When postings list are merged, we don't know exact size, just an upper bound.
        // We need to count how many postings we added to the block ourselves.
        int size = 0;
        // Ordinal-bearing lists may repeat a row id once per matching element; the distinct-row count (the
        // quantity row estimates actually need, see the summary trailer below) is counted on row transitions,
        // which is exact because postings arrive in non-decreasing row id order.
        int distinctRows = 0;
        long previousRowId = -1;
        while ((segmentRowId = postings.nextPosting()) != PostingList.END_OF_STREAM)
        {
            writePosting(segmentRowId,
                         postings.frequency(),
                         writeOrdinals ? ((PostingListWithOrdinals) postings).elementOrdinal() : 0);
            if (segmentRowId != previousRowId)
            {
                distinctRows++;
                previousRowId = segmentRowId;
            }
            size++;
            totalPostings++;
        }
        if (size == 0)
            return -1;

        finish();

        final long summaryOffset = dataOutput.getFilePointer();
        writeSummary(size, distinctRows);
        return summaryOffset;
    }

    public long getTotalPostings()
    {
        return totalPostings;
    }

    private void writePosting(long segmentRowId, int freq, int ordinal) throws IOException {
        // Row ids must be non-decreasing. Only ordinal-bearing posting lists (nested-data stage N3.2) may
        // legitimately repeat a row id (once per element of the row, with non-descending ordinals); without
        // ordinals a repeated row id keeps the historical, tolerated behavior of plain duplicates.
        if (!(segmentRowId >= lastSegmentRowId || lastSegmentRowId == 0))
            throw new IllegalArgumentException(String.format(POSTINGS_MUST_BE_SORTED_ERROR_MSG, segmentRowId, lastSegmentRowId));
        if (writeOrdinals && segmentRowId == lastSegmentRowId && !firstPostingOfList && ordinal < lastOrdinal)
            throw new IllegalArgumentException(String.format("Ordinals must be non-descending within a row, got [%s] after [%s] for row [%s]",
                                                             ordinal, lastOrdinal, segmentRowId));

        assert freq > 0;
        assert !writeOrdinals || ordinal >= 0 : "element ordinals must be non-negative: " + ordinal;
        final long delta = segmentRowId - lastSegmentRowId;
        deltaBuffer[bufferUpto] = delta;
        freqBuffer[bufferUpto] = min(freq, 255);
        ordinalBuffer[bufferUpto] = ordinal;
        bufferUpto++;

        if (bufferUpto == blockEntries) {
            addBlockToSkipTable(segmentRowId);
            writePostingsBlock(bufferUpto);
            resetBlockCounters();
        }
        lastSegmentRowId = segmentRowId;
        lastOrdinal = ordinal;
        firstPostingOfList = false;
    }

    private void finish() throws IOException
    {
        if (bufferUpto > 0)
        {
            addBlockToSkipTable(lastSegmentRowId);

            writePostingsBlock(bufferUpto);
        }
    }

    private void resetBlockCounters()
    {
        bufferUpto = 0;
        lastSegmentRowId = 0;
    }

    private void addBlockToSkipTable(long maxSegmentRowID)
    {
        blockOffsets.add(dataOutput.getFilePointer());
        blockMaxIDs.add(maxSegmentRowID);
    }

    private void writeSummary(int exactSize, int distinctRows) throws IOException
    {
        dataOutput.writeVInt(blockEntries);
        dataOutput.writeVInt(exactSize);
        // Ordinal-bearing lists (HAS_ORDINALS segments, Version.NESTED_EARLIEST+, review round 2 m25) also
        // record the DISTINCT row count: their posting count is (rowId, ordinal) PAIRS, which over-reports the
        // matching-row estimates by the per-row element multiplicity. Written only in ordinal mode, so the
        // summary layout of every released (ordinal-free) format is unchanged; readers key the extra field on
        // the same per-segment HAS_ORDINALS flag that keys the posting layout itself.
        if (writeOrdinals)
            dataOutput.writeVInt(distinctRows);
        writeSkipTable();
    }

    private void writeSkipTable() throws IOException
    {
        assert blockOffsets.size() == blockMaxIDs.size();
        dataOutput.writeVInt(blockOffsets.size());

        // compressing offsets in memory first, to know the exact length (with padding)
        inMemoryOutput.reset();

        writeSortedFoRBlock(blockOffsets, inMemoryOutput);
        dataOutput.writeVLong(inMemoryOutput.getFilePointer());
        inMemoryOutput.copyTo(dataOutput);
        writeSortedFoRBlock(blockMaxIDs, dataOutput);
    }

    private void writePostingsBlock(int entries) throws IOException {
        // Find max value to determine bits needed
        long maxValue = 0;
        for (int i = 0; i < entries; i++) {
            maxValue = max(maxValue, deltaBuffer[i]);
            if (writeFrequencies)
                maxValue = max(maxValue, freqBuffer[i]);
            if (writeOrdinals)
                maxValue = max(maxValue, ordinalBuffer[i]);
        }

        // Use the maximum bits needed for either value type
        final int bitsPerValue = maxValue == 0 ? 0 : LuceneCompat.directWriterUnsignedBitsRequired(dataOutput.order(), maxValue);

        // Values interleaved per posting: [delta] then, when enabled, [freq] and/or [ordinal]
        final int valuesPerPosting = 1 + (writeFrequencies ? 1 : 0) + (writeOrdinals ? 1 : 0);

        dataOutput.writeByte((byte) bitsPerValue);
        if (bitsPerValue > 0) {
            // Write interleaved [delta][freq?][ordinal?] tuples
            final DirectWriterAdapter writer = LuceneCompat.directWriterGetInstance(dataOutput.order(),
                                                                                    dataOutput,
                                                                                    (long) entries * valuesPerPosting,
                                                                                    bitsPerValue);
            for (int i = 0; i < entries; ++i) {
                writer.add(deltaBuffer[i]);
                if (writeFrequencies)
                    writer.add(freqBuffer[i]);
                if (writeOrdinals)
                    writer.add(ordinalBuffer[i]);
            }
            writer.finish();
        }
    }

    private void writeSortedFoRBlock(LongArrayList values, IndexOutput output) throws IOException
    {
        assert !values.isEmpty();
        final long maxValue = values.getLong(values.size() - 1);

        final int bitsPerValue = maxValue == 0 ? 0 : LuceneCompat.directWriterUnsignedBitsRequired(output.order(), maxValue);
        output.writeByte((byte) bitsPerValue);
        if (bitsPerValue > 0)
        {
            final DirectWriterAdapter writer = LuceneCompat.directWriterGetInstance(output.order(), output, values.size(), bitsPerValue);
            for (int i = 0; i < values.size(); ++i)
            {
                writer.add(values.getLong(i));
            }
            writer.finish();
        }
    }
}
