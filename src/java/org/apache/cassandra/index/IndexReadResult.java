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

package org.apache.cassandra.index;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import javax.annotation.Nullable;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.TrackedDataInputPlus;

import static org.apache.cassandra.db.TypeSizes.sizeof;
import static org.apache.cassandra.db.TypeSizes.sizeofUnsignedVInt;

/**
 * What a replica reports about its answer to a read with an {@link IndexReadRequest}. Its tokens are those of
 * {@link org.apache.cassandra.dht.Murmur3Partitioner}.
 */
public final class IndexReadResult
{
    /**
     * The most bytes of the serialized value. A message header must be whole in the first frame of the message, and the
     * large-message connection guarantees 32 KiB for it; the other half is left to the other parameters.
     */
    public static final int MAX_SERIALIZED_SIZE = 16 * 1024;

    /** The bytes of a sub-range: its two tokens. */
    public static final int RANGE_SIZE = 2 * Long.BYTES;

    /** The most bytes of a value other than its sub-ranges: version, length, stop token, list sizes, queued time. */
    private static final int MAX_FIXED_SIZE = sizeof(IndexReadParamSerializer.VERSION)
                                              + sizeofUnsignedVInt(MAX_SERIALIZED_SIZE)
                                              + sizeof(true) + Long.BYTES
                                              + 2 * sizeofUnsignedVInt(MAX_SERIALIZED_SIZE)
                                              + sizeofUnsignedVInt(Long.MAX_VALUE);

    /** The most sub-ranges in the two lists together, so that the value takes at most {@link #MAX_SERIALIZED_SIZE}. */
    public static final int MAX_RANGES = (MAX_SERIALIZED_SIZE - MAX_FIXED_SIZE) / RANGE_SIZE;

    private static final Range<Token> WHOLE_RING = new Range<>(Murmur3Partitioner.MINIMUM,
                                                                       Murmur3Partitioner.MINIMUM);

    /**
     * Serializes the value of the message parameter: 0 if the ranges are complete, or 1 and the stop token; the
     * sub-ranges not indexed, then those incomplete, each list as its size, an unsigned vint, and the two tokens of
     * each sub-range; the queued time, an unsigned vint. A token is its long value, in 8 bytes. A reader accepts more
     * sub-ranges than {@link #MAX_RANGES}, as many as the length holds, and joins them down.
     */
    public static final IVersionedSerializer<IndexReadResult> serializer = new IndexReadParamSerializer<>()
    {
        @Override
        long fieldsSize(IndexReadResult result, int version)
        {
            long size = sizeof(true);
            if (result.stopPosition != null)
                size += Long.BYTES;
            size += sizeofUnsignedVInt(result.notIndexed.size()) + (long) RANGE_SIZE * result.notIndexed.size();
            size += sizeofUnsignedVInt(result.incomplete.size()) + (long) RANGE_SIZE * result.incomplete.size();
            return size + sizeofUnsignedVInt(result.queuedMillis);
        }

        @Override
        void serializeFields(IndexReadResult result, DataOutputPlus out, int version) throws IOException
        {
            out.writeBoolean(result.stopPosition != null);
            if (result.stopPosition != null)
                out.writeLong(longValue(result.stopPosition));
            serializeRanges(result.notIndexed, out);
            serializeRanges(result.incomplete, out);
            out.writeUnsignedVInt(result.queuedMillis);
        }

        @Override
        IndexReadResult deserializeFields(TrackedDataInputPlus in, long length, int version)
        throws IOException, MalformedException
        {
            Token stopPosition = in.readBoolean() ? new LongToken(in.readLong()) : null;
            List<Range<Token>> notIndexed = deserializeRanges(in, length);
            List<Range<Token>> incomplete = deserializeRanges(in, length);
            long queuedMillis = in.readUnsignedVInt();
            if (queuedMillis < 0)
                throw new MalformedException("Queued time of an index read above " + Long.MAX_VALUE);
            return new IndexReadResult(stopPosition, notIndexed, incomplete, queuedMillis);
        }

        @Override
        IndexReadResult malformed(String reason)
        {
            return new IndexReadResult(reason);
        }

        @Override
        boolean isMalformed(IndexReadResult result)
        {
            return result.malformedReason != null;
        }

        private void serializeRanges(List<Range<Token>> ranges, DataOutputPlus out) throws IOException
        {
            out.writeUnsignedVInt32(ranges.size());
            for (Range<Token> range : ranges)
            {
                out.writeLong(longValue(range.left));
                out.writeLong(longValue(range.right));
            }
        }

        private List<Range<Token>> deserializeRanges(TrackedDataInputPlus in, long length)
        throws IOException, MalformedException
        {
            long size = in.readUnsignedVInt();
            long remaining = length - in.getBytesRead();
            if (size < 0 || size > remaining / RANGE_SIZE)
                throw new MalformedException(Long.toUnsignedString(size) + " sub-ranges in the " + remaining +
                                             " bytes left of an index read result");
            List<Range<Token>> ranges = new ArrayList<>((int) size);
            for (int i = 0; i < size; i++)
                ranges.add(new Range<>(new LongToken(in.readLong()), new LongToken(in.readLong())));
            return ranges;
        }
    };

    /**
     * The token up to which, inclusive, the answer has all the matching rows, or {@code null} if the replica completed
     * its ranges.
     */
    @Nullable
    public final Token stopPosition;

    /** The parts of the ranges that the index of the replica does not cover, normalized and bounded. */
    public final List<Range<Token>> notIndexed;

    /**
     * The parts of the ranges for which the index of the replica may lack rows, normalized and bounded, without those
     * that a sub-range not indexed contains. A sub-range can still overlap one not indexed: a token in both lists
     * counts as not indexed.
     */
    public final List<Range<Token>> incomplete;

    /** The time that the request waited on the replica before it ran, in milliseconds. */
    public final long queuedMillis;

    /** Why the value received could not be read, or {@code null} for a result that can be used. */
    @Nullable
    private final String malformedReason;

    /**
     * The sub-ranges of each list are unwrapped, sorted, without overlap, and adjacent ones are joined; an incomplete
     * sub-range that a sub-range not indexed contains is dropped. Beyond {@link #MAX_RANGES} in the two lists together,
     * the nearest sub-ranges of a list are joined, the incomplete ones first, which covers more than the given
     * sub-ranges, never less.
     *
     * @throws IllegalArgumentException if a token is not a {@link LongToken}, or the queued time is negative
     */
    public IndexReadResult(@Nullable Token stopPosition,
                           List<Range<Token>> notIndexed,
                           List<Range<Token>> incomplete,
                           long queuedMillis)
    {
        this(stopPosition, notIndexed, incomplete, queuedMillis, MAX_RANGES);
    }

    private IndexReadResult(@Nullable Token stopPosition,
                            List<Range<Token>> notIndexed,
                            List<Range<Token>> incomplete,
                            long queuedMillis,
                            int maxRanges)
    {
        Preconditions.checkArgument(queuedMillis >= 0, "Negative queued time of an index read: %s", queuedMillis);
        if (stopPosition != null)
            longValue(stopPosition);
        List<Range<Token>> normalizedNotIndexed = normalized(notIndexed);
        List<Range<Token>> normalizedIncomplete = withoutContained(normalized(incomplete), normalizedNotIndexed);

        int toJoin = normalizedNotIndexed.size() + normalizedIncomplete.size() - maxRanges;
        int incompleteGaps = Math.max(0, normalizedIncomplete.size() - 1);
        this.stopPosition = stopPosition;
        this.incomplete = joined(normalizedIncomplete, Math.min(toJoin, incompleteGaps));
        this.notIndexed = joined(normalizedNotIndexed, toJoin - incompleteGaps);
        this.queuedMillis = queuedMillis;
        this.malformedReason = null;
    }

    private IndexReadResult(String malformedReason)
    {
        this.stopPosition = null;
        this.notIndexed = Collections.emptyList();
        this.incomplete = Collections.emptyList();
        this.queuedMillis = 0;
        this.malformedReason = malformedReason;
    }

    /**
     * @param maxRanges the most sub-ranges in the two lists together, at least one for each list that is not empty
     * @return this result with its nearest sub-ranges joined, as the constructor does, down to {@code maxRanges}
     */
    public IndexReadResult boundedTo(int maxRanges)
    {
        Preconditions.checkState(!isMalformed(), "Malformed index read result");
        int lists = (notIndexed.isEmpty() ? 0 : 1) + (incomplete.isEmpty() ? 0 : 1);
        Preconditions.checkArgument(maxRanges >= lists, "%s sub-ranges for %s lists", maxRanges, lists);
        return new IndexReadResult(stopPosition, notIndexed, incomplete, queuedMillis, maxRanges);
    }

    /**
     * @return this result with the whole ring not indexed and nothing incomplete: the smallest value that reports no
     * part of the ring as better than this result does
     */
    public IndexReadResult everythingNotIndexed()
    {
        Preconditions.checkState(!isMalformed(), "Malformed index read result");
        return new IndexReadResult(stopPosition, Collections.singletonList(WHOLE_RING), Collections.emptyList(),
                                   queuedMillis);
    }

    /**
     * @return true if the value received could not be read: the answer that carries it fails
     */
    public boolean isMalformed()
    {
        return malformedReason != null;
    }

    /**
     * @return why the value received could not be read, or {@code null} if it was read
     */
    @Nullable
    public String malformedReason()
    {
        return malformedReason;
    }

    private static List<Range<Token>> normalized(List<Range<Token>> ranges)
    {
        for (Range<Token> range : ranges)
        {
            longValue(range.left);
            longValue(range.right);
        }
        return Range.normalize(ranges);
    }

    /**
     * @param ranges normalized sub-ranges
     * @param containers normalized sub-ranges
     * @return the sub-ranges that no container contains
     */
    private static List<Range<Token>> withoutContained(List<Range<Token>> ranges, List<Range<Token>> containers)
    {
        if (containers.isEmpty())
            return ranges;
        List<Range<Token>> kept = new ArrayList<>(ranges.size());
        int container = 0;
        for (Range<Token> range : ranges)
        {
            // the only container that can hold the range is the first that does not end before it
            while (container < containers.size() && compareEnds(containers.get(container).right, range.right) < 0)
                container++;
            if (container == containers.size() || !containers.get(container).contains(range))
                kept.add(range);
        }
        return kept;
    }

    /**
     * Compares the right bounds of two normalized sub-ranges, where the minimum token is the end of the ring.
     */
    private static int compareEnds(Token a, Token b)
    {
        if (a.equals(b))
            return 0;
        if (a.isMinimum())
            return 1;
        if (b.isMinimum())
            return -1;
        return a.compareTo(b);
    }

    /**
     * @param ranges normalized sub-ranges
     * @param toJoin the number of gaps between consecutive sub-ranges to close, the smallest first and, among equal
     * gaps, the first
     * @return the sub-ranges with those separated by a closed gap made into one
     */
    private static List<Range<Token>> joined(List<Range<Token>> ranges, int toJoin)
    {
        if (ranges.isEmpty())
            return ImmutableList.of();
        boolean[] joinedGaps = smallestGaps(ranges, toJoin);
        ImmutableList.Builder<Range<Token>> builder =
            ImmutableList.builderWithExpectedSize(Math.max(1, ranges.size() - toJoin));
        Token left = ranges.get(0).left;
        for (int i = 0; i < ranges.size(); i++)
        {
            if (i < joinedGaps.length && joinedGaps[i])
                continue;
            builder.add(new Range<>(left, ranges.get(i).right));
            if (i < joinedGaps.length)
                left = ranges.get(i + 1).left;
        }
        return builder.build();
    }

    private static boolean[] smallestGaps(List<Range<Token>> ranges, int toJoin)
    {
        int gaps = ranges.size() - 1;
        boolean[] joined = new boolean[gaps];
        if (toJoin <= 0)
            return joined;
        if (toJoin >= gaps)
        {
            Arrays.fill(joined, true);
            return joined;
        }
        // the unsigned distance between consecutive sub-ranges, with the sign bit flipped to sort it as a signed long
        long[] keys = new long[gaps];
        for (int i = 0; i < gaps; i++)
            keys[i] = (ranges.get(i + 1).left.getLongValue() - ranges.get(i).right.getLongValue()) ^ Long.MIN_VALUE;
        long[] sorted = keys.clone();
        Arrays.sort(sorted);
        long largestJoined = sorted[toJoin - 1];
        int equalToJoin = toJoin;
        for (long key : keys)
        {
            if (key < largestJoined)
                equalToJoin--;
        }
        for (int i = 0; i < gaps; i++)
        {
            if (keys[i] < largestJoined)
            {
                joined[i] = true;
            }
            else if (keys[i] == largestJoined && equalToJoin > 0)
            {
                joined[i] = true;
                equalToJoin--;
            }
        }
        return joined;
    }

    private static long longValue(Token token)
    {
        Preconditions.checkArgument(token instanceof LongToken,
                                    "Index read results carry Murmur3 tokens only, not %s", token.getClass());
        return token.getLongValue();
    }
}
