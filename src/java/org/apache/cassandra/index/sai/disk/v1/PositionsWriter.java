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

import java.io.Closeable;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import javax.annotation.concurrent.NotThreadSafe;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.agrona.collections.LongArrayList;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.PostingListWithPositions;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.utils.NamedMemoryLimiter;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.io.IndexOutputWriter;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;

/**
 * Writes the per-index {@link IndexComponentType#POSITIONS} component: for each (term, rowId) posting of an
 * analyzed index, the ordered token positions of the term within the row's analyzed value (the {@code
 * 'index_positions'} index option, Version {@code GA}+ / {@link org.apache.cassandra.index.sai.disk.format.Version#PHRASE_EARLIEST}).
 * <p>
 * On-disk layout, appended to the shared per-index {@code POSITIONS} file once per segment (like all other
 * per-index components):
 * <ol>
 *     <li>the standard SAI codec header;</li>
 *     <li>for each term, in term (dictionary) order, and within a term for each posting in rowId order, one
 *         position list: {@code vint positionCount} followed by {@code positionCount} delta-encoded
 *         {@code vint}s (first position absolute, subsequent ones as deltas from the previous position). The
 *         count is the <b>true</b> number of occurrences of the term in the row, unlike the posting frequency,
 *         which {@link org.apache.cassandra.index.sai.disk.v1.postings.PostingsWriter} caps at 255;</li>
 *     <li>a fixed-width term index: for each term, in the same term order, the {@code long} file offset of the
 *         term's postings summary block in the {@code POSTING_LISTS} file (the value the terms dictionary trie
 *         stores for the term - strictly increasing in term order) followed by the {@code long} file offset of
 *         the term's first position list in this file. {@link PositionsReader} binary-searches this index by
 *         postings offset and then consumes the term's position lists sequentially, one per posting, in
 *         posting order;</li>
 *     <li>the standard SAI codec footer (so whole-file checksum validation keeps working).</li>
 * </ol>
 * The term count, the term-index offset and whether the segment actually stores positions
 * ({@link #HAS_POSITIONS}, mirroring
 * {@link org.apache.cassandra.index.sai.disk.v1.trie.InvertedIndexWriter#HAS_TERM_FREQUENCIES}) are recorded as
 * attributes of the {@code POSITIONS} entry of the segment's {@link SegmentMetadata.ComponentMetadataMap}.
 * <p>
 * Memtable-flush segments do not have positions available (values are not retained for re-analysis at flush
 * time), so they append an <b>empty</b> region (header + empty term index + footer) with
 * {@code HAS_POSITIONS=false}: component discovery and validation see a well-formed component, while readers
 * treat the segment as position-less (a future phrase-verify step degrades to
 * {@code FeatureNeedsIndexRebuildException}-style handling, exactly like a missing {@code DOC_LENGTHS}).
 * Compaction and full index builds (the {@link SegmentBuilder.RAMStringSegmentBuilder} path) write real
 * positions.
 */
@NotThreadSafe
public class PositionsWriter implements Closeable
{
    /**
     * Attribute of the {@code POSITIONS} entry in the segment {@link SegmentMetadata.ComponentMetadataMap}
     * recording whether this segment actually stores per-posting positions. {@code false} for segments written
     * by memtable flush, where the analyzed values are no longer available; such segments need a rebuild
     * (compaction) before a positions consumer can use them.
     */
    public static final String HAS_POSITIONS = "HAS_POSITIONS";
    /** Number of terms recorded in the term index */
    public static final String ATTR_TERM_COUNT = "termCount";
    /** Absolute file offset of the fixed-width term index */
    public static final String ATTR_TERM_INDEX_OFFSET = "termIndexOffset";

    /** Bytes per term-index entry: postings summary offset + positions offset */
    static final int TERM_INDEX_ENTRY_BYTES = 2 * Long.BYTES;

    private final IndexOutputWriter output;
    private final long startOffset;
    private final boolean hasPositions;

    private final LongArrayList termPostingsOffsets = new LongArrayList();
    private final LongArrayList termPositionsOffsets = new LongArrayList();
    private long pendingTermStart = -1;
    private boolean completed = false;

    /**
     * The segment build memory limiter the on-heap term index (two longs per distinct term, accumulated from the
     * first {@link #finishTerm} until {@link #close()}) is charged to, so a high-cardinality segment cannot grow
     * unaccounted heap. {@code null} on paths without a limiter (memtable flush, which accumulates no term index
     * anyway since it writes no positions, and tests).
     */
    @Nullable
    private final NamedMemoryLimiter limiter;
    /** Bytes currently charged to {@link #limiter} (tracked even without a limiter, for tests). */
    private long chargedBytes = 0;

    public PositionsWriter(IndexComponents.ForWrite components, boolean hasPositions) throws IOException
    {
        this(components, hasPositions, null);
    }

    public PositionsWriter(IndexComponents.ForWrite components, boolean hasPositions, @Nullable NamedMemoryLimiter limiter) throws IOException
    {
        this.output = components.addOrGet(IndexComponentType.POSITIONS).openOutput(true);
        this.startOffset = output.getFilePointer();
        this.hasPositions = hasPositions;
        this.limiter = limiter;
        SAICodecUtils.writeHeader(output);
    }

    /**
     * @return whether this writer records per-posting positions ({@code true} for the compaction/full-build
     * path, {@code false} for the flush path, which appends an empty region).
     */
    public boolean writesPositions()
    {
        return hasPositions;
    }

    /**
     * Marks the start of a term: the next intercepted postings belong to this term. Must be called before
     * {@link org.apache.cassandra.index.sai.disk.v1.postings.PostingsWriter#write} consumes the (intercepted)
     * posting list of the term.
     */
    public void startTerm()
    {
        pendingTermStart = output.getFilePointer();
    }

    /**
     * Associates the term started by the last {@link #startTerm()} call with the offset of its postings summary
     * block in the {@code POSTING_LISTS} file, adding it to the term index. Call after
     * {@link org.apache.cassandra.index.sai.disk.v1.postings.PostingsWriter#write} returned a valid offset.
     */
    public void finishTerm(long postingsSummaryOffset)
    {
        assert pendingTermStart >= 0 : "startTerm() must be called before finishTerm()";
        assert termPostingsOffsets.isEmpty() || postingsSummaryOffset > termPostingsOffsets.getLong(termPostingsOffsets.size() - 1)
                : "postings summary offsets must be strictly increasing in term order";
        termPostingsOffsets.add(postingsSummaryOffset);
        termPositionsOffsets.add(pendingTermStart);
        pendingTermStart = -1;
        // Charge the term index growth (two longs per term; list capacity slack is bounded by 2x and released
        // with the same total on close)
        chargedBytes += TERM_INDEX_ENTRY_BYTES;
        if (limiter != null)
            limiter.increment(TERM_INDEX_ENTRY_BYTES);
    }

    /**
     * Wraps the provided posting list (which must implement {@link PostingListWithPositions}) so that the
     * positions of every posting consumed from it are written to this writer, in consumption order. This lets
     * the positions be persisted while {@link org.apache.cassandra.index.sai.disk.v1.postings.PostingsWriter}
     * iterates the postings, without changing the {@code POSTING_LISTS} layout.
     */
    public PostingList intercept(PostingList postings)
    {
        if (!(postings instanceof PostingListWithPositions))
            throw new IllegalStateException("Cannot write positions: posting list does not carry positions: " + postings.getClass().getName());

        PostingListWithPositions source = (PostingListWithPositions) postings;
        return new PostingList()
        {
            @Override
            public int nextPosting() throws IOException
            {
                int rowId = source.nextPosting();
                if (rowId != PostingList.END_OF_STREAM)
                {
                    int[] positions = source.positions();
                    if (positions == null)
                        throw new IllegalStateException("Cannot write positions: posting list did not track positions");
                    writePositions(positions);
                }
                return rowId;
            }

            @Override
            public int frequency()
            {
                return source.frequency();
            }

            @Override
            public int size()
            {
                return source.size();
            }

            @Override
            public int advance(int targetRowID)
            {
                throw new UnsupportedOperationException();
            }
        };
    }

    /**
     * Writes one position list: {@code vint count} followed by delta-encoded {@code vint} positions.
     */
    public void writePositions(int[] positions) throws IOException
    {
        output.writeVInt(positions.length);
        int previous = 0;
        for (int position : positions)
        {
            assert position >= previous : "positions must be ascending: " + position + " after " + previous;
            output.writeVInt(position - previous);
            previous = position;
        }
    }

    /**
     * Writes the term index and the codec footer, and records the segment's {@code POSITIONS} metadata in the
     * provided map. Must be called exactly once, after all terms have been written.
     */
    public void complete(SegmentMetadata.ComponentMetadataMap componentsMetadata) throws IOException
    {
        assert !completed : "PositionsWriter already completed";
        completed = true;

        long termIndexOffset = output.getFilePointer();
        for (int i = 0; i < termPostingsOffsets.size(); i++)
        {
            output.writeLong(termPostingsOffsets.getLong(i));
            output.writeLong(termPositionsOffsets.getLong(i));
        }

        SAICodecUtils.writeFooter(output);

        Map<String, String> attributes = new HashMap<>(3);
        attributes.put(HAS_POSITIONS, Boolean.toString(hasPositions));
        attributes.put(ATTR_TERM_COUNT, Integer.toString(termPostingsOffsets.size()));
        attributes.put(ATTR_TERM_INDEX_OFFSET, Long.toString(termIndexOffset));

        long length = output.getFilePointer() - startOffset;
        componentsMetadata.put(IndexComponentType.POSITIONS, -1, startOffset, length, attributes);
    }

    @Override
    public void close() throws IOException
    {
        try
        {
            output.close();
        }
        finally
        {
            if (limiter != null && chargedBytes > 0)
                limiter.decrement(chargedBytes);
            chargedBytes = 0;
        }
    }

    @VisibleForTesting
    long chargedBytes()
    {
        return chargedBytes;
    }
}
