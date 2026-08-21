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
package org.apache.cassandra.index.sai.iterators;

import java.io.IOException;
import java.util.List;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.PostingListWithOrdinals;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.Throwables;

/**
 * Per-sstable, per-element intersection of the sub-predicates of a {@code CONTAINS ELEMENT} group
 * (nested-data stage N3.2, opensearch-catchup W2-N3b) — the SAI analog of the OpenSearch/Lucene nested block
 * join, adapted to Cassandra's mutable rows via stable element ordinals (see
 * {@link org.apache.cassandra.index.sai.utils.ElementOrdinals}).
 * <p>
 * Each sub-predicate contributes an ordinal-bearing posting list over the SAME sstable (segments concatenated
 * into sstable row-id space via {@link SegmentOrdinalPostings}): a stream of {@code (rowId, elementOrdinal)}
 * pairs, lexicographically sorted (row ids non-decreasing, ascending ordinals within a row). The iterator
 * k-way intersects the streams on the full pair — a row qualifies only if ONE element (one ordinal) matches ALL
 * sub-predicates within this sstable — and emits each qualifying row id once, mapped to a {@link PrimaryKey}
 * through the sstable's {@link PrimaryKeyMap}.
 * <p>
 * Correctness: an element of a non-frozen collection of frozen UDTs is one cell, so a truly matching element
 * always produces the same ordinal in every involved per-path index of the sstable holding its newest version —
 * the intersection can never lose a true match. Ordinal hash collisions and cross-sstable staleness only produce
 * false positives, which the unconditional per-element row post-filter
 * ({@link org.apache.cassandra.db.filter.RowFilter.NestedExpression#isSatisfiedBy}) removes.
 */
public class NestedIntersectionIterator extends KeyRangeIterator
{
    private final Cursor[] cursors;
    private final PrimaryKeyMap primaryKeyMap;
    private final QueryContext queryContext;

    private boolean needsSkipping = false;
    private PrimaryKey skipToKey = null;
    private long lastRowId = -1;

    private NestedIntersectionIterator(Cursor[] cursors,
                                       PrimaryKeyMap primaryKeyMap,
                                       PrimaryKey minimumKey,
                                       PrimaryKey maximumKey,
                                       long count,
                                       QueryContext queryContext)
    {
        super(minimumKey, maximumKey, count);
        this.cursors = cursors;
        this.primaryKeyMap = primaryKeyMap;
        this.queryContext = queryContext;
    }

    /**
     * Builds the per-element intersection over one sstable.
     *
     * @param subPostings one ordinal-bearing, sstable-scoped posting list per indexed sub-predicate of the
     *                    group (see {@link SegmentOrdinalPostings#concat}); the postings are owned (and closed)
     *                    by the returned iterator
     * @param primaryKeyMap the sstable's primary key map, owned (and closed) by the returned iterator
     * @return the iterator, or an empty iterator when any sub-predicate has no postings in this sstable
     */
    @SuppressWarnings("resource")
    public static KeyRangeIterator build(List<PostingList> subPostings,
                                         PrimaryKeyMap primaryKeyMap,
                                         PrimaryKey minimumKey,
                                         PrimaryKey maximumKey,
                                         QueryContext queryContext)
    {
        return build(subPostings, primaryKeyMap, minimumKey, maximumKey, Long.MAX_VALUE, queryContext);
    }

    /**
     * @param rowCountCap upper bound on the DISTINCT rows the intersection can emit (e.g. the smallest
     * involved index's indexed-row count): ordinal-bearing posting sizes count (rowId, ordinal) pairs, which
     * over-report the row estimate by the per-row element multiplicity and could otherwise skew plan costing.
     */
    public static KeyRangeIterator build(List<PostingList> subPostings,
                                         PrimaryKeyMap primaryKeyMap,
                                         PrimaryKey minimumKey,
                                         PrimaryKey maximumKey,
                                         long rowCountCap,
                                         QueryContext queryContext)
    {
        assert subPostings.size() >= 2 : "a nested intersection needs at least two sub-predicates";

        long count = rowCountCap;
        for (PostingList postings : subPostings)
        {
            if (postings.size() == 0)
            {
                // one empty sub-predicate empties the intersection for the whole sstable
                FileUtils.closeQuietly(subPostings);
                FileUtils.closeQuietly(primaryKeyMap);
                return KeyRangeIterator.empty();
            }
            // The intersection emits DISTINCT rows, and ordinal-bearing lists count (rowId, ordinal) pairs in
            // size(): use the exact distinct-row count carried by the posting summaries (review round 2, m25)
            // so the estimate does not inflate by the per-row element multiplicity.
            count = Math.min(count, postings instanceof PostingListWithOrdinals
                                    ? ((PostingListWithOrdinals) postings).distinctRowCount()
                                    : postings.size());
        }

        Cursor[] cursors = new Cursor[subPostings.size()];
        for (int i = 0; i < cursors.length; i++)
            cursors[i] = new Cursor(subPostings.get(i));

        return new NestedIntersectionIterator(cursors, primaryKeyMap, minimumKey, maximumKey, count, queryContext);
    }

    @Override
    protected void performSkipTo(PrimaryKey nextKey)
    {
        if (skipToKey != null && skipToKey.compareTo(nextKey) > 0)
            return;

        skipToKey = nextKey;
        needsSkipping = true;
    }

    @Override
    protected PrimaryKey computeNext()
    {
        try
        {
            queryContext.checkpoint();

            if (needsSkipping)
            {
                if (skipToKey.compareTo(getMaximum()) > 0)
                    return endOfData();

                long targetRowId = primaryKeyMap.ceiling(skipToKey);
                needsSkipping = false;
                if (targetRowId < 0)
                    return endOfData();

                for (Cursor cursor : cursors)
                    if (!cursor.advanceToRow(Math.max(targetRowId, lastRowId + 1)))
                        return endOfData();
            }
            else
            {
                // move every cursor past the last emitted row
                for (Cursor cursor : cursors)
                    if (!cursor.advanceToRow(lastRowId + 1))
                        return endOfData();
            }

            long rowId = intersect();
            if (rowId < 0)
                return endOfData();

            lastRowId = rowId;
            return primaryKeyMap.primaryKeyFromRowId(rowId, getMinimum(), getMaximum());
        }
        catch (Throwable t)
        {
            throw Throwables.cleaned(t);
        }
    }

    /**
     * K-way intersection on the (rowId, ordinal) pairs from the cursors' current positions.
     *
     * @return the smallest row id with an ordinal present in every cursor, or -1 when exhausted. On return the
     * cursors are still positioned at the matching pair; the caller advances them past the emitted row.
     */
    private long intersect() throws IOException
    {
        // candidate: the largest (rowId, ordinal) pair across cursors; advance the others up to it
        long candidateRowId = -1;
        int candidateOrdinal = -1;
        for (Cursor cursor : cursors)
        {
            if (compare(cursor.rowId, cursor.ordinal, candidateRowId, candidateOrdinal) > 0)
            {
                candidateRowId = cursor.rowId;
                candidateOrdinal = cursor.ordinal;
            }
        }

        outer:
        while (true)
        {
            // Timeout check per intersection round, not only per emitted key: exactly this feature's target
            // workload (the cross-element trap, two frequent sub-terms that never share an element) can
            // consume entire posting lists between emissions, and without a checkpoint inside the loop such a
            // zero-match scan could not be aborted (sibling posting iterators checkpoint per posting).
            queryContext.checkpoint();
            for (Cursor cursor : cursors)
            {
                while (compare(cursor.rowId, cursor.ordinal, candidateRowId, candidateOrdinal) < 0)
                {
                    boolean alive = cursor.rowId < candidateRowId
                                    ? cursor.advanceToRow(candidateRowId) // skip-table jump across rows
                                    : cursor.next();                      // same row, smaller ordinal: step
                    if (!alive)
                        return -1;
                }
                if (compare(cursor.rowId, cursor.ordinal, candidateRowId, candidateOrdinal) > 0)
                {
                    // the candidate was overshot; restart the round with the new maximum
                    candidateRowId = cursor.rowId;
                    candidateOrdinal = cursor.ordinal;
                    continue outer;
                }
            }
            // every cursor sits on the candidate pair: one element matches all sub-predicates
            return candidateRowId;
        }
    }

    private static int compare(long rowIdA, int ordinalA, long rowIdB, int ordinalB)
    {
        int cmp = Long.compare(rowIdA, rowIdB);
        return cmp != 0 ? cmp : Integer.compare(ordinalA, ordinalB);
    }

    @Override
    public void close() throws IOException
    {
        for (Cursor cursor : cursors)
            FileUtils.closeQuietly(cursor.postings);
        FileUtils.closeQuietly(primaryKeyMap);
    }

    /**
     * A buffered (rowId, ordinal) cursor over one sub-predicate's sstable-scoped ordinal-bearing postings.
     */
    private static class Cursor
    {
        final PostingList postings;
        long rowId = -1;
        int ordinal = -1;
        private boolean exhausted;

        Cursor(PostingList postings)
        {
            this.postings = postings;
        }

        /** advances one posting; @return false when the postings are exhausted */
        boolean next() throws IOException
        {
            if (exhausted)
                return false;
            long next = postings instanceof SegmentOrdinalPostings
                        ? ((SegmentOrdinalPostings) postings).nextSSTablePosting()
                        : postings.nextPosting();
            return update(next);
        }

        /** advances to the first pair with {@code rowId >= target}; @return false when exhausted */
        boolean advanceToRow(long target) throws IOException
        {
            if (exhausted)
                return false;
            if (rowId >= target)
                return true;
            long next = postings instanceof SegmentOrdinalPostings
                        ? ((SegmentOrdinalPostings) postings).advanceSSTable(target)
                        : postings.advance(Math.toIntExact(target));
            return update(next);
        }

        private boolean update(long next)
        {
            if (next == PostingList.END_OF_STREAM)
            {
                exhausted = true;
                rowId = Long.MAX_VALUE;
                return false;
            }
            rowId = next;
            ordinal = ordinalOf(postings);
            return true;
        }

        private static int ordinalOf(PostingList postings)
        {
            return postings instanceof PostingListWithOrdinals
                   ? ((PostingListWithOrdinals) postings).elementOrdinal()
                   : 0;
        }
    }

    /**
     * Concatenation of the ordinal-bearing posting lists of one sub-predicate across the segments of one index
     * on one sstable, translating segment-local row ids into sstable row-id space. Segments are given in
     * ascending row-id-range order (the order of {@code V1SearchableIndex#getSegments()}); their row-id ranges
     * do not overlap.
     */
    public static class SegmentOrdinalPostings implements PostingListWithOrdinals
    {
        private final PostingList[] segmentPostings;
        private final long[] segmentRowIdOffsets;
        private final int size;
        private final int distinctRowCount;
        private int idx;

        private SegmentOrdinalPostings(PostingList[] segmentPostings, long[] segmentRowIdOffsets, int size, int distinctRowCount)
        {
            this.segmentPostings = segmentPostings;
            this.segmentRowIdOffsets = segmentRowIdOffsets;
            this.size = size;
            this.distinctRowCount = distinctRowCount;
        }

        /**
         * @param postings the per-segment posting lists (each implementing {@link PostingListWithOrdinals}),
         *                 ordered by segment row-id offset
         * @param rowIdOffsets the segment row-id offsets, parallel to {@code postings}
         */
        public static SegmentOrdinalPostings concat(List<PostingList> postings, List<Long> rowIdOffsets)
        {
            assert postings.size() == rowIdOffsets.size() && !postings.isEmpty();
            PostingList[] lists = new PostingList[postings.size()];
            long[] offsets = new long[postings.size()];
            long size = 0;
            long distinctRows = 0;
            for (int i = 0; i < lists.length; i++)
            {
                lists[i] = postings.get(i);
                offsets[i] = rowIdOffsets.get(i);
                size += lists[i].size();
                // segments cover disjoint row id ranges, so per-segment distinct counts sum exactly
                distinctRows += lists[i] instanceof PostingListWithOrdinals
                                ? ((PostingListWithOrdinals) lists[i]).distinctRowCount()
                                : lists[i].size();
            }
            return new SegmentOrdinalPostings(lists, offsets,
                                              (int) Math.min(Integer.MAX_VALUE, size),
                                              (int) Math.min(Integer.MAX_VALUE, distinctRows));
        }

        @Override
        public int distinctRowCount()
        {
            return distinctRowCount;
        }

        /** sstable-scoped variant of {@link #nextPosting()} (sstable row ids may exceed the int range) */
        public long nextSSTablePosting() throws IOException
        {
            while (idx < segmentPostings.length)
            {
                int segmentRowId = segmentPostings[idx].nextPosting();
                if (segmentRowId != END_OF_STREAM)
                    return segmentRowId + segmentRowIdOffsets[idx];
                idx++;
            }
            return END_OF_STREAM;
        }

        /** sstable-scoped variant of {@link #advance(int)} */
        public long advanceSSTable(long targetSSTableRowId) throws IOException
        {
            while (idx < segmentPostings.length)
            {
                long localTarget = Math.max(0, targetSSTableRowId - segmentRowIdOffsets[idx]);
                int segmentRowId = segmentPostings[idx].advance(Math.toIntExact(Math.min(Integer.MAX_VALUE - 1L, localTarget)));
                if (segmentRowId != END_OF_STREAM)
                    return segmentRowId + segmentRowIdOffsets[idx];
                idx++;
            }
            return END_OF_STREAM;
        }

        @Override
        public int nextPosting() throws IOException
        {
            return Math.toIntExact(nextSSTablePosting());
        }

        @Override
        public int advance(int targetRowID) throws IOException
        {
            return Math.toIntExact(advanceSSTable(targetRowID));
        }

        @Override
        public int elementOrdinal()
        {
            return idx < segmentPostings.length && segmentPostings[idx] instanceof PostingListWithOrdinals
                   ? ((PostingListWithOrdinals) segmentPostings[idx]).elementOrdinal()
                   : 0;
        }

        @Override
        public int size()
        {
            return size;
        }

        @Override
        public void close() throws IOException
        {
            for (PostingList postings : segmentPostings)
                FileUtils.closeQuietly(postings);
        }

        @VisibleForTesting
        public int segmentCount()
        {
            return segmentPostings.length;
        }
    }
}
