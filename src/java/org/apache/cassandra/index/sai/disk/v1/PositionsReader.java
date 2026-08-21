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
package org.apache.cassandra.index.sai.disk.v1;

import java.io.Closeable;
import java.io.IOException;
import java.util.Map;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.io.IndexFileUtils;
import org.apache.cassandra.index.sai.disk.io.IndexInputReader;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;

/**
 * Reads the per-segment {@link IndexComponentType#POSITIONS} component written by {@link PositionsWriter}: for
 * each (term, rowId) posting of an analyzed index, the ordered token positions of the term within the row's
 * analyzed value.
 * <p>
 * Intended consumption pattern (the future phrase-verify step): locate a term in the terms dictionary
 * ({@link org.apache.cassandra.index.sai.disk.v1.TermsReader} / the trie payload, which is the offset of the
 * term's postings summary block in the {@code POSTING_LISTS} file), call {@link #positionsForTerm(long)} with
 * that offset, then, while iterating the term's postings <b>in posting order</b>, call
 * {@link TermPositions#nextPositions()} once per posting. Positions are consumed strictly sequentially per
 * term; there is no random access within a term's postings.
 * <p>
 * The reader is opened from the per-index components of a segment via {@link #open(PerIndexFiles, SegmentMetadata)},
 * and takes ownership of the provided {@link FileHandle}.
 */
@NotThreadSafe
public class PositionsReader implements Closeable
{
    private final FileHandle file;
    private final IndexInputReader input;
    private final long termIndexOffset;
    private final int termCount;

    /**
     * @param file the {@code POSITIONS} file handle; the reader takes ownership and closes it with the reader.
     * @param componentMetadata the segment's {@code POSITIONS} component metadata, as written by
     *                          {@link PositionsWriter#complete}.
     */
    public PositionsReader(FileHandle file, SegmentMetadata.ComponentMetadata componentMetadata)
    {
        this.file = file;
        Map<String, String> attributes = componentMetadata.attributes;
        this.termCount = Integer.parseInt(attributes.get(PositionsWriter.ATTR_TERM_COUNT));
        this.termIndexOffset = Long.parseLong(attributes.get(PositionsWriter.ATTR_TERM_INDEX_OFFSET));
        this.input = IndexFileUtils.instance().openInput(file);
    }

    /**
     * @return whether the provided segment stores per-posting positions, i.e. it has a {@code POSITIONS}
     * component whose {@link PositionsWriter#HAS_POSITIONS} attribute is {@code true}. Memtable-flush segments
     * of a positions-enabled index have the component but no positions (they must be rebuilt/compacted before a
     * positions consumer can use them); segments of non-positions indexes or from earlier format versions don't
     * have the component at all.
     */
    public static boolean hasPositions(SegmentMetadata metadata)
    {
        SegmentMetadata.ComponentMetadata componentMetadata = metadata.componentMetadatas.getOptional(IndexComponentType.POSITIONS);
        return componentMetadata != null && Boolean.parseBoolean(componentMetadata.attributes.get(PositionsWriter.HAS_POSITIONS));
    }

    /**
     * Opens a reader over the {@code POSITIONS} component of the provided segment.
     *
     * @return the reader, or {@code null} if the segment does not store positions (see {@link #hasPositions}).
     */
    public static @Nullable PositionsReader open(PerIndexFiles indexFiles, SegmentMetadata metadata)
    {
        if (!hasPositions(metadata))
            return null;

        FileHandle file = indexFiles.positions();
        try
        {
            return new PositionsReader(file, metadata.componentMetadatas.get(IndexComponentType.POSITIONS));
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(file);
            throw t;
        }
    }

    /**
     * @return the number of terms in this segment's positions term index
     */
    public int termCount()
    {
        return termCount;
    }

    /**
     * Returns a sequential positions cursor for the term whose postings summary block lives at the provided
     * offset of the {@code POSTING_LISTS} file (i.e. the value stored for the term in the terms dictionary
     * trie).
     *
     * @throws IllegalArgumentException if the offset does not belong to any term of this segment
     */
    public TermPositions positionsForTerm(long postingsSummaryOffset) throws IOException
    {
        // Binary search the fixed-width on-disk term index; postings summary offsets are strictly increasing
        // in term order.
        int lo = 0;
        int hi = termCount - 1;
        while (lo <= hi)
        {
            int mid = (lo + hi) >>> 1;
            input.seek(termIndexOffset + (long) mid * PositionsWriter.TERM_INDEX_ENTRY_BYTES);
            long midPostingsOffset = input.readLong();
            if (midPostingsOffset == postingsSummaryOffset)
            {
                long positionsOffset = input.readLong();
                // The term's positions region ends where the next term's begins (position lists are written in
                // term order); the last term's region ends at the term index itself. The bound turns a cursor
                // over-consumption (a caller violating the one-call-per-posting contract) into an exception
                // instead of silently decoding the next term's data as positions.
                long endOffset;
                if (mid < termCount - 1)
                {
                    input.seek(termIndexOffset + (long) (mid + 1) * PositionsWriter.TERM_INDEX_ENTRY_BYTES + Long.BYTES);
                    endOffset = input.readLong();
                }
                else
                {
                    endOffset = termIndexOffset;
                }
                return new TermPositions(positionsOffset, endOffset);
            }
            else if (midPostingsOffset < postingsSummaryOffset)
                lo = mid + 1;
            else
                hi = mid - 1;
        }
        throw new IllegalArgumentException("No positions recorded for postings offset " + postingsSummaryOffset);
    }

    /**
     * Sequential cursor over the position lists of a single term, one list per posting, in posting order. Call
     * {@link #nextPositions()} exactly once per posting while iterating the term's postings.
     */
    public class TermPositions
    {
        private long filePointer;
        private final long endOffset;

        private TermPositions(long positionsOffset, long endOffset)
        {
            this.filePointer = positionsOffset;
            this.endOffset = endOffset;
        }

        /**
         * @return the ordered token positions of the term in the next posting's row. The length of the returned
         * array is the true occurrence count of the term in the row (not capped at 255 like the posting
         * frequency).
         */
        public int[] nextPositions() throws IOException
        {
            checkBounds();
            input.seek(filePointer);
            int count = input.readVInt();
            int[] positions = new int[count];
            int previous = 0;
            for (int i = 0; i < count; i++)
            {
                previous += input.readVInt();
                positions[i] = previous;
            }
            filePointer = input.getFilePointer();
            return positions;
        }

        /**
         * Skips over the next posting's position list without materializing it. Used by the leapfrog phrase
         * intersection for catch-up postings whose row is not common to all terms: their positions would be
         * discarded, so decoding the delta vints without building the array avoids one short-lived {@code int[]}
         * per skipped posting (which for a frequent term can be millions per segment).
         */
        public void skipPositions() throws IOException
        {
            checkBounds();
            input.seek(filePointer);
            int count = input.readVInt();
            for (int i = 0; i < count; i++)
                input.readVInt();
            filePointer = input.getFilePointer();
        }

        private void checkBounds() throws IOException
        {
            if (filePointer >= endOffset)
                throw new java.io.EOFException("Position lists over-consumed: cursor at " + filePointer +
                                               " but the term's positions region ends at " + endOffset +
                                               " (one nextPositions()/skipPositions() call per posting)");
        }
    }

    @Override
    public void close()
    {
        try
        {
            FileUtils.closeQuietly(input);
        }
        finally
        {
            FileUtils.closeQuietly(file);
        }
    }
}
