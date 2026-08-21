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

import java.io.IOException;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.utils.PhraseQueries;
import org.apache.cassandra.io.util.FileUtils;

/**
 * The positions-verified phrase intersection over one index segment (opensearch-catchup W3-phrase, text-queries
 * Area 2): produces exactly the rowIds in which the phrase's tokens occur at consecutive analyzed positions
 * (respecting the position increments of the query analysis, see
 * {@link PhraseQueries#adjacencyExists}).
 * <p>
 * The intersection of the distinct terms' posting lists is a leapfrog walk driven exclusively by
 * {@link PostingList#nextPosting()} — never {@link PostingList#advance(int)} — because each term's
 * {@link PositionsReader.TermPositions} cursor is strictly sequential and must be consumed exactly once per
 * posting in posting order: every single-posting step reads the posting's positions in lockstep, and the
 * positions of postings whose rowId turns out not to be common to all terms are simply discarded (decoding them
 * is the only way to skip over them anyway, as position lists are delta-encoded vints).
 */
@NotThreadSafe
class PhrasePostingList implements PostingList
{
    /** A distinct phrase term: its posting list and its positions cursor, kept in lockstep. */
    static class TermCursor
    {
        private final PostingList postings;
        private final PositionsReader.TermPositions positions;
        private int currentRowId = -1;
        private int[] currentPositions;

        TermCursor(PostingList postings, PositionsReader.TermPositions positions)
        {
            this.postings = postings;
            this.positions = positions;
        }

        /**
         * Moves to the next posting and reads its positions (the once-per-posting lockstep consumption of the
         * sequential positions cursor).
         *
         * @return false when the posting list is exhausted
         */
        boolean advanceOne() throws IOException
        {
            int rowId = postings.nextPosting();
            if (rowId == END_OF_STREAM)
            {
                currentRowId = END_OF_STREAM;
                return false;
            }
            currentPositions = positions.nextPositions();
            currentRowId = rowId;
            return true;
        }

        /**
         * Like {@link #advanceOne()}, but skips the positions decode (no {@code int[]} materialized) when the
         * landed row is still below {@code bound}: such catch-up postings can never be the current leapfrog
         * candidate and their positions would be discarded — for a frequent term (e.g. a stopword-like token)
         * that is millions of throwaway arrays per segment. Positions are materialized as soon as the cursor
         * lands on or beyond the bound, so adjacency verification always sees them.
         */
        boolean advanceOneSkippingBelow(int bound) throws IOException
        {
            int rowId = postings.nextPosting();
            if (rowId == END_OF_STREAM)
            {
                currentRowId = END_OF_STREAM;
                return false;
            }
            if (rowId < bound)
            {
                positions.skipPositions();
                currentPositions = null;
            }
            else
            {
                currentPositions = positions.nextPositions();
            }
            currentRowId = rowId;
            return true;
        }
    }

    private final PositionsReader positionsReader;
    private final TermCursor[] terms;
    private final int[] tokenTermOrdinals;
    private final int[] offsets;
    private final int[][] positionsPerQueryToken;
    private final int size;

    private boolean exhausted;

    /**
     * @param positionsReader the segment's positions reader; ownership is taken, it is closed with this list
     * @param terms one cursor per <b>distinct</b> phrase term
     * @param tokenTermOrdinals for each query token (in phrase order), the ordinal of its term in {@code terms}
     *                          (repeated tokens map to the same ordinal)
     * @param offsets the normalized position offset of each query token within the analyzed phrase
     *                ({@code offsets[0] == 0}), parallel to {@code tokenTermOrdinals}
     */
    PhrasePostingList(PositionsReader positionsReader, TermCursor[] terms, int[] tokenTermOrdinals, int[] offsets)
    {
        assert terms.length > 0 && tokenTermOrdinals.length == offsets.length;
        this.positionsReader = positionsReader;
        this.terms = terms;
        this.tokenTermOrdinals = tokenTermOrdinals;
        this.offsets = offsets;
        this.positionsPerQueryToken = new int[tokenTermOrdinals.length][];
        int size = Integer.MAX_VALUE;
        for (TermCursor term : terms)
            size = Math.min(size, term.postings.size());
        this.size = size;
    }

    @Override
    public int nextPosting() throws IOException
    {
        if (exhausted)
            return END_OF_STREAM;

        // step every cursor one posting: off the previous match on subsequent calls, onto the first posting on
        // the first call
        for (TermCursor term : terms)
        {
            if (!term.advanceOne())
                return exhaust();
        }

        while (true)
        {
            // leapfrog: find the maximum current rowId and whether all cursors agree on it
            int max = -1;
            boolean allEqual = true;
            for (TermCursor term : terms)
            {
                if (max == -1)
                    max = term.currentRowId;
                else if (term.currentRowId != max)
                {
                    allEqual = false;
                    max = Math.max(max, term.currentRowId);
                }
            }

            if (allEqual)
            {
                if (verifyAdjacency())
                    return max;
                // common rowId without phrase adjacency: step everything one posting and keep going
                for (TermCursor term : terms)
                {
                    if (!term.advanceOne())
                        return exhaust();
                }
                continue;
            }

            // catch the lagging cursors up to the current maximum, one posting at a time (positions lockstep;
            // positions of rows still below the maximum are skipped, not materialized)
            for (TermCursor term : terms)
            {
                while (term.currentRowId < max)
                {
                    if (!term.advanceOneSkippingBelow(max))
                        return exhaust();
                }
            }
        }
    }

    private boolean verifyAdjacency()
    {
        for (int i = 0; i < tokenTermOrdinals.length; i++)
            positionsPerQueryToken[i] = terms[tokenTermOrdinals[i]].currentPositions;
        return PhraseQueries.adjacencyExists(positionsPerQueryToken, offsets);
    }

    private int exhaust()
    {
        exhausted = true;
        return END_OF_STREAM;
    }

    @Override
    public int advance(int targetRowID) throws IOException
    {
        // Sequential by nature: the positions cursors cannot skip postings, so advancing is just consuming
        // matches until the target is reached (END_OF_STREAM is Integer.MAX_VALUE, terminating the loop).
        int rowId;
        do
        {
            rowId = nextPosting();
        }
        while (rowId < targetRowID);
        return rowId;
    }

    @Override
    public int size()
    {
        // upper bound: the phrase matches are a subset of the smallest term posting list
        return size;
    }

    @Override
    public void close()
    {
        try
        {
            for (TermCursor term : terms)
                FileUtils.closeQuietly(term.postings);
        }
        finally
        {
            FileUtils.closeQuietly(positionsReader);
        }
    }
}
