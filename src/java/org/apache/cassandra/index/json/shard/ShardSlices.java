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

package org.apache.cassandra.index.json.shard;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import javax.annotation.Nullable;

import org.apache.cassandra.db.DiskBoundaries;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Splitter;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.engine.TokenIntervals;

/**
 * The slices of the token ring that the shards of a generation take.
 * <p>
 * The slices of a generation partition the whole ring, also the ranges that the node does not own, so that every
 * token has a shard: in increasing order, the first starts after the minimum token, each starts where the one before
 * ends, and the last ends at the minimum token, which stands for the end of the ring. One slice that starts and ends at
 * the minimum token is the whole ring.
 */
public final class ShardSlices
{
    /** The most initial shards of a table on a node. */
    public static final int MAX_INITIAL_SHARDS = 8;

    private ShardSlices()
    {
    }

    /**
     * @return the tokens of a slice: two intervals when it wraps around the ring
     */
    public static TokenIntervals tokens(Range<Token> slice)
    {
        List<TokenIntervals.Interval> parts = new ArrayList<>(2);
        for (Range<Token> range : slice.unwrap())
        {
            // the slice excludes its left token
            long first = range.left.isMinimum() ? Long.MIN_VALUE : range.left.getLongValue();
            if (!range.left.isMinimum() && first == Long.MAX_VALUE)
                continue;
            if (!range.left.isMinimum())
                first++;
            long last = range.right.isMinimum() ? Long.MAX_VALUE : range.right.getLongValue();
            if (first <= last)
                parts.add(new TokenIntervals.Interval(first, last));
        }
        return TokenIntervals.of(parts);
    }

    /**
     * @return the number of shards in each data directory of a new, empty generation: up to {@link #MAX_INITIAL_SHARDS}
     * on the node, so that each indexer thread can have one, and at least one per directory
     */
    public static int initialCountPerDirectory(int indexerThreads, int directories)
    {
        if (indexerThreads <= 0 || directories <= 0)
            throw new IllegalArgumentException(indexerThreads + " indexer threads, " + directories + " directories");
        return Math.max(1, Math.min(MAX_INITIAL_SHARDS, indexerThreads) / directories);
    }

    /** A shard to create: its slice and the index of its data directory in {@link DiskBoundaries#directories}. */
    public static final class Planned
    {
        private final Range<Token> slice;
        private final int directory;

        Planned(Range<Token> slice, int directory)
        {
            this.slice = slice;
            this.directory = directory;
        }

        public Range<Token> slice()
        {
            return slice;
        }

        public int directory()
        {
            return directory;
        }

        @Override
        public boolean equals(Object other)
        {
            return other instanceof Planned
                   && slice.equals(((Planned) other).slice)
                   && directory == ((Planned) other).directory;
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(slice, directory);
        }

        @Override
        public String toString()
        {
            return slice + " in directory " + directory;
        }
    }

    /**
     * The shards of a new generation, placed by the boundaries of the data directories. Each directory gets the part
     * of the ring that its boundaries give it, cut into {@code perDirectory} slices at tokens that share the ranges
     * that the node owns in that part evenly; the slices at the cuts extend to the ranges that it does not own. A node
     * that owns no range yet, before it first joins, has no boundaries: the ring is then cut evenly over the
     * directories and their shards.
     *
     * The ranges that the node owns are those of {@link DiskBoundaries#localRanges}: all those it replicates, where its
     * sstables are. The partitioner must split ranges: the index is refused on a table whose partitioner is not
     * {@code Murmur3Partitioner}.
     *
     * @param perDirectory the number of shards of each directory. A directory whose part of the ring has fewer owned
     * tokens than shards gets fewer
     * @return in the order of the ring
     */
    public static List<Planned> plan(DiskBoundaries boundaries, IPartitioner partitioner, int perDirectory)
    {
        if (boundaries.directories == null || boundaries.directories.isEmpty())
            throw new IllegalArgumentException("No data directory");
        List<Splitter.WeightedRange> owned = boundaries.localRanges == null
                                             ? Collections.emptyList()
                                             : boundaries.localRanges.getRanges();
        return plan(partitioner, boundaries.directories.size(), boundaries.getPositions(), owned, perDirectory);
    }

    /**
     * @param positions the last token of the part of each directory, increasing, the last one being the maximum
     * token, as {@link DiskBoundaries} has them; {@code null} when the node has no boundaries
     * @param owned the ranges that the node owns
     * @see #plan(DiskBoundaries, IPartitioner, int)
     */
    static List<Planned> plan(IPartitioner partitioner,
                              int directories,
                              @Nullable List<Token> positions,
                              List<Splitter.WeightedRange> owned,
                              int perDirectory)
    {
        if (perDirectory <= 0)
            throw new IllegalArgumentException("Not a number of shards: " + perDirectory);
        Splitter splitter = partitioner.splitter().orElseThrow(() -> new IllegalArgumentException(
            "The partitioner " + partitioner.getClass().getSimpleName() + " cannot split the ring"));
        Token minimum = partitioner.getMinimumToken();
        Token maximum = partitioner.getMaximumToken();
        List<Planned> shards = new ArrayList<>();

        if (positions == null)
        {
            Range<Token> ring = new Range<>(minimum, maximum);
            List<Splitter.WeightedRange> whole = List.of(new Splitter.WeightedRange(1.0, ring));
            List<Token> cuts = cuts(splitter, directories * perDirectory, whole, ring);
            Token left = minimum;
            for (int i = 0; i <= cuts.size(); i++)
            {
                Token right = i < cuts.size() ? cuts.get(i) : minimum;
                // the cuts are even, so each directory gets perDirectory of them
                shards.add(new Planned(new Range<>(left, right), Math.min(i / perDirectory, directories - 1)));
                left = right;
            }
            return shards;
        }

        if (positions.size() != directories)
            throw new IllegalArgumentException(positions.size() + " boundaries for " + directories + " directories");
        if (!positions.get(directories - 1).equals(maximum))
            throw new IllegalArgumentException("The last boundary is not the maximum token: " + positions);
        Token left = minimum;
        for (int directory = 0; directory < directories; directory++)
        {
            Token end = positions.get(directory);
            if (end.compareTo(left) <= 0)
                throw new IllegalArgumentException("The boundaries do not increase: " + positions);
            boolean isLast = directory == directories - 1;

            Range<Token> part = new Range<>(left, end);
            List<Splitter.WeightedRange> ownedInPart = intersection(owned, part);
            List<Token> cuts = ownedInPart.isEmpty() ? List.of() : cuts(splitter, perDirectory, ownedInPart, part);
            for (int i = 0; i <= cuts.size(); i++)
            {
                Token right = i < cuts.size() ? cuts.get(i) : (isLast ? minimum : end);
                shards.add(new Planned(new Range<>(left, right), directory));
                left = right;
            }
        }
        return shards;
    }

    /**
     * @return at most {@code parts - 1} increasing tokens strictly inside {@code part}, which share the tokens of
     * {@code ranges} evenly
     */
    private static List<Token> cuts(Splitter splitter,
                                    int parts,
                                    List<Splitter.WeightedRange> ranges,
                                    Range<Token> part)
    {
        List<Token> cuts = new ArrayList<>(parts);
        if (parts <= 1)
            return cuts;
        List<Token> boundaries = splitter.splitOwnedRanges(parts, ranges, Splitter.SplitType.ALWAYS_SPLIT).boundaries;
        Token previous = part.left;
        // the last boundary is the maximum token
        for (int i = 0; i < boundaries.size() - 1; i++)
        {
            Token cut = boundaries.get(i);
            if (cut.compareTo(previous) > 0 && cut.compareTo(part.right) < 0)
            {
                cuts.add(cut);
                previous = cut;
            }
        }
        return cuts;
    }

    /**
     * @param part does not wrap
     * @return the parts of the ranges that are in {@code part}, in the order of the ring
     */
    private static List<Splitter.WeightedRange> intersection(List<Splitter.WeightedRange> ranges, Range<Token> part)
    {
        List<Splitter.WeightedRange> inPart = new ArrayList<>();
        for (Splitter.WeightedRange range : ranges)
        {
            for (Range<Token> unwrapped : range.range().unwrap())
            {
                for (Range<Token> common : unwrapped.intersectionWith(part))
                    inPart.add(new Splitter.WeightedRange(range.weight(), common));
            }
        }
        inPart.sort(Comparator.comparing(Splitter.WeightedRange::left));
        return inPart;
    }

    /**
     * Checks that the slices partition the whole ring as described above.
     *
     * @param slices in the order of the ring
     * @throws IllegalArgumentException with the first fault found
     */
    public static void checkCoversRing(List<Range<Token>> slices, IPartitioner partitioner)
    {
        if (slices.isEmpty())
            throw new IllegalArgumentException("No slice covers the ring");
        Token minimum = partitioner.getMinimumToken();
        Token expectedLeft = minimum;
        for (int i = 0; i < slices.size(); i++)
        {
            Range<Token> slice = slices.get(i);
            if (!slice.left.equals(expectedLeft))
                throw new IllegalArgumentException("The slice " + slice + " should start at " + expectedLeft +
                                                   " in " + slices);
            boolean isLast = i == slices.size() - 1;
            if (isLast && !slice.right.equals(minimum))
                throw new IllegalArgumentException("The slice " + slice + " should end at the end of the ring in " +
                                                   slices);
            // the last slice is empty when it starts at the maximum token
            boolean isEmpty = isLast ? slice.left.equals(partitioner.getMaximumToken())
                                     : slice.right.compareTo(slice.left) <= 0;
            if (isEmpty)
                throw new IllegalArgumentException("The slice " + slice + " is empty or wraps in " + slices);
            expectedLeft = slice.right;
        }
    }
}
