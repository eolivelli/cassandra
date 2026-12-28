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


package org.apache.cassandra.index.json.lifecycle;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Splitter;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.journal.CodedValue;
import org.apache.cassandra.index.json.journal.PendingEntry;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.streaming.StreamOperation;

/**
 * What is pending of an sstable that the table gets other than by a flush: the token ranges where it has keys, why, and
 * how they are reported until they are built.
 */
final class ReceivedSSTables
{
    /** What brings sstables to a table: the cause of their entries and how these are reported. */
    enum Kind
    {
        BOOTSTRAP(PendingEntry.Cause.BOOTSTRAP, false),
        OWNERSHIP_CHANGE(PendingEntry.Cause.OWNERSHIP_CHANGE, false),
        REPAIR(PendingEntry.Cause.REPAIR, true),
        IMPORT(PendingEntry.Cause.IMPORT, true);

        final PendingEntry.Cause cause;
        /** Whether the ranges are only incomplete while few keys come this way; else they are not indexed. */
        final boolean isBySize;

        /** @return whether the queries find the ranges of the entries of this cause in the reports of the index */
        static boolean isReported(CodedValue<PendingEntry.Cause> cause)
        {
            for (Kind kind : values())
            {
                if (cause.is(kind.cause))
                    return kind.isReported();
            }
            return false;
        }

        /**
         * @return as {@link #isReported(CodedValue)}; a node that bootstraps lacks nearly all its ranges, and refuses
         * every query until it has built them
         */
        boolean isReported()
        {
            return this != BOOTSTRAP;
        }

        Kind(PendingEntry.Cause cause, boolean isBySize)
        {
            this.cause = cause;
            this.isBySize = isBySize;
        }

        /** @return the percentage of the keys of a range above which it is not indexed; for a kind by size */
        int limitPercent(JsonIndexOptions options)
        {
            return this == REPAIR ? options.large_repair_percent : options.large_import_percent;
        }
    }

    /** A pending sstable and how much of the ring its keys are spread over. */
    static final class Pending
    {
        private final SSTableReader sstable;
        private final double tokens;

        /**
         * @param ranges those where it has keys and that are still to build
         */
        Pending(SSTableReader sstable, Collection<Range<Token>> ranges)
        {
            this.sstable = sstable;
            double sum = 0;
            for (Range<Token> range : ranges)
                sum += range.left.size(range.right);
            tokens = sum;
        }

        /**
         * The higher of two estimates. The one by bytes is far too low, with BTI sstables, where the partitions are
         * much smaller than elsewhere. The one by tokens does not depend on their size, but is too low where the keys
         * are denser than in the other ranges.
         *
         * @return an estimate, 0 only without a key in the piece, and exact when all the keys are there
         */
        private long keysIn(Range<Token> piece)
        {
            long byBytes = ReceivedSSTables.keysIn(sstable, piece);
            if (byBytes == 0)
                return 0;
            Token beforeFirst = sstable.getFirst().getToken().prevValidToken();
            Token last = sstable.getLast().getToken();
            Token left = piece.left.compareTo(beforeFirst) < 0 ? beforeFirst : piece.left;
            Token right = piece.right.isMinimum() || piece.right.compareTo(last) > 0 ? last : piece.right;
            long keys = sstable.getEstimatedPartitionSize().count();
            // some of the ranges may have been built
            long byTokens = Math.round(keys * Math.min(1, left.size(right) / tokens));
            return Math.max(byBytes, byTokens);
        }
    }

    /** The keys in a piece, at most, that are few whatever the percentage. */
    @VisibleForTesting
    static final long FEW_KEYS = 1024;

    @VisibleForTesting
    static final Map<StreamOperation, Kind> STREAMS = new EnumMap<>(StreamOperation.class);

    static
    {
        STREAMS.put(StreamOperation.BOOTSTRAP, Kind.BOOTSTRAP);
        STREAMS.put(StreamOperation.DECOMMISSION, Kind.OWNERSHIP_CHANGE);
        STREAMS.put(StreamOperation.REGION_DECOMMISSION, Kind.OWNERSHIP_CHANGE);
        STREAMS.put(StreamOperation.RELOCATION, Kind.OWNERSHIP_CHANGE);
        STREAMS.put(StreamOperation.RESTORE_REPLICA_COUNT, Kind.OWNERSHIP_CHANGE);
        STREAMS.put(StreamOperation.REBUILD, Kind.OWNERSHIP_CHANGE);
        STREAMS.put(StreamOperation.REPAIR, Kind.REPAIR);
        STREAMS.put(StreamOperation.REGION_REPAIR, Kind.REPAIR);
        STREAMS.put(StreamOperation.BULK_LOAD, Kind.IMPORT);
        STREAMS.put(StreamOperation.OTHER, Kind.IMPORT);
    }

    private ReceivedSSTables()
    {
    }

    /**
     * @param stream {@code null} for an import
     */
    static Kind kindOf(@Nullable StreamOperation stream)
    {
        // an operation that is not listed may give the node a range
        return stream == null ? Kind.IMPORT : STREAMS.getOrDefault(stream, Kind.OWNERSHIP_CHANGE);
    }

    /**
     * @param localRanges those of the node, empty when it has none yet
     * @return the pieces, local and not, that their bounds cut the ring into, in ring order
     */
    static List<Range<Token>> pieces(List<Splitter.WeightedRange> localRanges, Token minimum)
    {
        TreeSet<Token> bounds = new TreeSet<>();
        for (Splitter.WeightedRange range : localRanges)
        {
            bounds.add(range.left());
            bounds.add(range.right());
        }
        bounds.remove(minimum);
        List<Range<Token>> pieces = new ArrayList<>(bounds.size() + 1);
        Token left = minimum;
        for (Token bound : bounds)
        {
            pieces.add(new Range<>(left, bound));
            left = bound;
        }
        pieces.add(new Range<>(left, minimum));
        return pieces;
    }

    /**
     * Seeks once in the index of the sstable for each piece where it has a key.
     *
     * @param pieces of the whole ring, in ring order
     * @return those where the sstable has a key, null when the time was over before the last one
     */
    @Nullable
    static List<Range<Token>> piecesWithKeys(SSTableReader sstable, List<Range<Token>> pieces,
                                             BooleanSupplier isExpired)
    {
        List<Range<Token>> found = new ArrayList<>();
        int next = 0;
        DecoratedKey key = sstable.getFirst();
        while (key != null)
        {
            if (isExpired.getAsBoolean())
                return null;
            while (!pieces.get(next).contains(key.getToken()))
                next++;
            Range<Token> piece = pieces.get(next++);
            found.add(piece);
            key = next == pieces.size() ? null : sstable.firstKeyBeyond(piece.right.maxKeyBound());
        }
        return found;
    }

    /**
     * @param pieces those where the sstable has a key, in ring order
     * @return the pieces, cut to the first and the last token of the sstable
     */
    static List<Range<Token>> cut(SSTableReader sstable, List<Range<Token>> pieces)
    {
        List<Range<Token>> cut = new ArrayList<>(pieces);
        cut.set(0, new Range<>(sstable.getFirst().getToken().prevValidToken(), cut.get(0).right));
        int last = cut.size() - 1;
        cut.set(last, new Range<>(cut.get(last).left, sstable.getLast().getToken()));
        return cut;
    }

    /**
     * Counts the keys of the pending sstables in each piece. They are many there when they are more than the percentage
     * of those of the table in the piece, and more than {@link #FEW_KEYS} or more than the percentage in the whole
     * table: with many local ranges a piece has so few keys that a single one can pass the percentage, while a small
     * table that has lost everything has few keys in every piece. The other sstables, the ones with the most keys
     * first, are read only until they show that a piece is below it. The pieces that are left when the time is over are
     * in the answer: a report that is too high only costs answers.
     *
     * @param pending those of one kind, the new ones included
     * @param others the other sstables of the table
     * @return the pieces where the pending sstables have many keys, in the order given
     */
    static List<Range<Token>> large(List<Range<Token>> pieces, Collection<Pending> pending,
                                    Collection<SSTableReader> others, int percent, BooleanSupplier isExpired)
    {
        return large(pieces, pending, others, percent, isExpired, true);
    }

    /**
     * Counts again pieces where the new sstables have no key. They are only looked at when the pending keys pass the
     * percentage in the whole table: the few that are pending there are no longer few. When the time is over, those
     * left are in the answer only if the new sstables made the table pass it: otherwise they were counted before.
     *
     * @param earlier the pending sstables without the new ones
     * @param pending all of them
     * @return as {@link #large(List, Collection, Collection, int, BooleanSupplier)}
     */
    static List<Range<Token>> largeWithoutNewKeys(List<Range<Token>> pieces, Collection<Pending> earlier,
                                                  Collection<Pending> pending, Collection<SSTableReader> others,
                                                  int percent, BooleanSupplier isExpired)
    {
        if (!isLargeInTable(pending, others, percent))
            return List.of();
        return large(pieces, pending, others, percent, isExpired, !isLargeInTable(earlier, others, percent));
    }

    private static List<Range<Token>> large(List<Range<Token>> pieces, Collection<Pending> pending,
                                            Collection<SSTableReader> others, int percent, BooleanSupplier isExpired,
                                            boolean isLargeWhenExpired)
    {
        List<SSTableReader> largestFirst = new ArrayList<>(others);
        largestFirst.sort((a, b) -> Long.compare(b.estimatedKeys(), a.estimatedKeys()));
        boolean isTableLarge = isLargeInTable(pending, others, percent);
        List<Range<Token>> large = new ArrayList<>();
        for (Range<Token> piece : pieces)
        {
            if (isLarge(piece, pending, largestFirst, percent, isExpired)
                && (isTableLarge || !hasFewKeys(piece, pending, isExpired))
                && (isLargeWhenExpired || !isExpired.getAsBoolean()))
                large.add(piece);
        }
        return large;
    }

    /** @return whether the pending sstables hold more than the percentage of all the keys */
    private static boolean isLargeInTable(Collection<Pending> pending, Collection<SSTableReader> others, int percent)
    {
        long pendingKeys = 0;
        for (Pending each : pending)
            pendingKeys += each.sstable.getEstimatedPartitionSize().count();
        return isAbove(pendingKeys, pendingKeys + keysOf(others), percent);
    }

    /** @return whether they pass the percentage, also true when the time was over before the answer */
    private static boolean isLarge(Range<Token> piece, Collection<Pending> pending,
                                   List<SSTableReader> largestFirst, int percent, BooleanSupplier isExpired)
    {
        long pendingKeys = 0;
        for (Pending each : pending)
        {
            if (isExpired.getAsBoolean())
                return true;
            pendingKeys += each.keysIn(piece);
        }
        long keys = pendingKeys;
        for (int i = 0; i < largestFirst.size() && isAbove(pendingKeys, keys, percent); i++)
        {
            if (isExpired.getAsBoolean())
                return true;
            keys += keysIn(largestFirst.get(i), piece);
        }
        return isAbove(pendingKeys, keys, percent);
    }

    /**
     * Not by the estimates, which can be too low: this reads the keys of the larger sstables one by one, up to the
     * limit. Those of a BTI sstable are in its data file: with large partitions that is a read of the disk for each key
     * that is not cached.
     *
     * @return whether the pending sstables have at most {@link #FEW_KEYS} in the piece, false when the time was over
     * before the answer
     */
    private static boolean hasFewKeys(Range<Token> piece, Collection<Pending> pending, BooleanSupplier isExpired)
    {
        List<SSTableReader> withKeys = new ArrayList<>();
        for (Pending each : pending)
        {
            if (isExpired.getAsBoolean())
                return false;
            if (firstKeyIn(each.sstable, piece) != null)
                withKeys.add(each.sstable);
        }
        if (keysOf(withKeys) <= FEW_KEYS)
            return true;
        long keys = 0;
        for (SSTableReader sstable : withKeys)
        {
            for (DecoratedKey key = firstKeyIn(sstable, piece);
                 key != null && piece.contains(key.getToken());
                 key = sstable.firstKeyBeyond(key))
            {
                if (++keys > FEW_KEYS || isExpired.getAsBoolean())
                    return false;
            }
        }
        return true;
    }

    /** @return the partitions of the sstables, by their statistics: one of several sstables counts once for each */
    private static long keysOf(Collection<SSTableReader> sstables)
    {
        long keys = 0;
        for (SSTableReader sstable : sstables)
            keys += sstable.getEstimatedPartitionSize().count();
        return keys;
    }

    private static boolean isAbove(long pendingKeys, long keys, int percent)
    {
        return pendingKeys > keys * (percent / 100.0);
    }

    /** @return an estimate by the bytes of the piece, 0 only for an sstable without a key there */
    private static long keysIn(SSTableReader sstable, Range<Token> piece)
    {
        if (firstKeyIn(sstable, piece) == null)
            return 0;
        // the estimate counts whole intervals of the partition index, the histogram has every partition
        long estimate = Math.min(sstable.estimatedKeysForRanges(Collections.singleton(piece)),
                                 sstable.getEstimatedPartitionSize().count());
        return Math.max(1, estimate);
    }

    @Nullable
    private static DecoratedKey firstKeyIn(SSTableReader sstable, Range<Token> piece)
    {
        if (!piece.intersects(sstable.getBounds()))
            return null;
        DecoratedKey first = sstable.firstKeyBeyond(piece.left.maxKeyBound());
        return first != null && piece.contains(first.getToken()) ? first : null;
    }
}
