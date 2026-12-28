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

package org.apache.cassandra.index.json.journal;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.function.LongBinaryOperator;
import javax.annotation.Nullable;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;

/**
 * Token ranges of the ring, each with a sequence, as the pending set holds them: disjoint pieces in ring order, the
 * adjacent ones of the same sequence joined. Immutable.
 * <p>
 * A piece covers the tokens above its left bound up to its right bound. The minimum token is the start of the ring as a
 * left bound and its end as a right bound, as in {@link Range#unwrap()}, and holds no key.
 */
final class TokenRanges
{
    static final TokenRanges EMPTY = new TokenRanges(new Token[0], new Token[0], new long[0]);

    private final Token[] lefts;
    /** {@code null} for the end of the ring. */
    private final Token[] rights;
    /** Above 0. */
    private final long[] sequences;

    private TokenRanges(Token[] lefts, Token[] rights, long[] sequences)
    {
        this.lefts = lefts;
        this.rights = rights;
        this.sequences = sequences;
    }

    /**
     * @param sequence above 0
     */
    static TokenRanges of(List<Range<Token>> ranges, long sequence)
    {
        List<TokenRanges> pieces = new ArrayList<>(ranges.size());
        for (Range<Token> range : ranges)
            addPieces(range, sequence, pieces);
        return unionAll(pieces);
    }

    /**
     * @param ranges of a checkpoint entry
     * @param sequences one per range
     */
    static TokenRanges of(List<Range<Token>> ranges, List<Long> sequences)
    {
        if (ranges.size() != sequences.size())
            throw new IllegalArgumentException(sequences.size() + " sequences for " + ranges.size() + " ranges");
        List<TokenRanges> pieces = new ArrayList<>(ranges.size());
        for (int i = 0; i < ranges.size(); i++)
            addPieces(ranges.get(i), sequences.get(i), pieces);
        return unionAll(pieces);
    }

    private static void addPieces(Range<Token> range, long sequence, List<TokenRanges> pieces)
    {
        if (sequence <= 0)
            throw new IllegalArgumentException("A sequence of a range must be above 0: " + sequence);
        for (Range<Token> piece : range.unwrap())
        {
            Token right = piece.right.isMinimum() ? null : piece.right;
            pieces.add(new TokenRanges(new Token[]{ piece.left }, new Token[]{ right }, new long[]{ sequence }));
        }
    }

    /**
     * Joins the sets two by two, so that n pieces take n log n steps.
     */
    private static TokenRanges unionAll(List<TokenRanges> sets)
    {
        if (sets.isEmpty())
            return EMPTY;
        List<TokenRanges> level = sets;
        while (level.size() > 1)
        {
            List<TokenRanges> next = new ArrayList<>((level.size() + 1) / 2);
            for (int i = 0; i < level.size(); i += 2)
                next.add(i + 1 < level.size() ? level.get(i).union(level.get(i + 1)) : level.get(i));
            level = next;
        }
        return level.get(0);
    }

    boolean isEmpty()
    {
        return sequences.length == 0;
    }

    /**
     * @return the pieces of both, with the higher sequence where they overlap
     */
    TokenRanges union(TokenRanges other)
    {
        if (other.isEmpty())
            return this;
        if (isEmpty())
            return other;
        return combine(other, Math::max);
    }

    /**
     * @return the pieces outside the other's ranges
     */
    TokenRanges minus(TokenRanges other)
    {
        if (isEmpty() || other.isEmpty())
            return this;
        return combine(other, (mine, theirs) -> theirs == 0 ? mine : 0);
    }

    /**
     * @return the pieces inside the other's ranges
     */
    TokenRanges intersection(TokenRanges other)
    {
        if (isEmpty() || other.isEmpty())
            return EMPTY;
        return combine(other, (mine, theirs) -> theirs == 0 ? 0 : mine);
    }

    /**
     * @return without the parts inside the other's ranges whose sequence is below {@code sequence}
     */
    TokenRanges minusBelow(TokenRanges other, long sequence)
    {
        if (isEmpty() || other.isEmpty())
            return this;
        return combine(other, (mine, theirs) -> theirs != 0 && mine < sequence ? 0 : mine);
    }

    /**
     * @return the same ranges, all with this sequence
     */
    TokenRanges withSequence(long sequence)
    {
        if (sequence <= 0)
            throw new IllegalArgumentException("A sequence of a range must be above 0: " + sequence);
        long[] all = new long[sequences.length];
        Arrays.fill(all, sequence);
        return new TokenRanges(lefts, rights, all).joined();
    }

    /** @return whether one of the ranges has this sequence or a higher one */
    boolean anyFrom(long sequence)
    {
        for (long present : sequences)
        {
            if (present >= sequence)
                return true;
        }
        return false;
    }

    int size()
    {
        return sequences.length;
    }

    List<Range<Token>> ranges()
    {
        List<Range<Token>> ranges = new ArrayList<>(sequences.length);
        for (int i = 0; i < sequences.length; i++)
            ranges.add(range(i));
        return ranges;
    }

    Range<Token> range(int i)
    {
        Token right = rights[i] == null ? lefts[i].minValue() : rights[i];
        return new Range<>(lefts[i], right);
    }

    long sequence(int i)
    {
        return sequences[i];
    }

    List<Long> sequences()
    {
        List<Long> all = new ArrayList<>(sequences.length);
        for (long sequence : sequences)
            all.add(sequence);
        return Collections.unmodifiableList(all);
    }

    private TokenRanges joined()
    {
        int count = 0;
        Token[] newLefts = new Token[lefts.length];
        Token[] newRights = new Token[lefts.length];
        long[] newSequences = new long[lefts.length];
        for (int i = 0; i < lefts.length; i++)
        {
            if (count > 0 && newSequences[count - 1] == sequences[i] && compare(newRights[count - 1], lefts[i]) == 0)
            {
                newRights[count - 1] = rights[i];
                continue;
            }
            newLefts[count] = lefts[i];
            newRights[count] = rights[i];
            newSequences[count] = sequences[i];
            count++;
        }
        return count == lefts.length ? this : new TokenRanges(Arrays.copyOf(newLefts, count),
                                                              Arrays.copyOf(newRights, count),
                                                              Arrays.copyOf(newSequences, count));
    }

    /**
     * Sweeps the bounds of both: each stretch between two consecutive bounds takes what the operator gives for the
     * sequences of the two there, 0 where one has none; 0 leaves it out.
     */
    private TokenRanges combine(TokenRanges other, LongBinaryOperator operator)
    {
        List<Token> bounds = new ArrayList<>(2 * (size() + other.size()));
        addBounds(bounds);
        other.addBounds(bounds);
        bounds.sort(TokenRanges::compare);
        List<Token> newLefts = new ArrayList<>();
        List<Token> newRights = new ArrayList<>();
        List<Long> newSequences = new ArrayList<>();
        int mine = 0;
        int theirs = 0;
        for (int i = 0; i + 1 < bounds.size(); i++)
        {
            Token from = bounds.get(i);
            Token to = bounds.get(i + 1);
            if (compare(from, to) == 0)
                continue;
            mine = skipBefore(mine, from);
            theirs = other.skipBefore(theirs, from);
            long sequence = operator.applyAsLong(sequenceAt(mine, from), other.sequenceAt(theirs, from));
            if (sequence == 0)
                continue;
            int last = newSequences.size() - 1;
            if (last >= 0 && newSequences.get(last) == sequence && compare(newRights.get(last), from) == 0)
            {
                newRights.set(last, to);
                continue;
            }
            newLefts.add(from);
            newRights.add(to);
            newSequences.add(sequence);
        }
        long[] all = new long[newSequences.size()];
        for (int i = 0; i < all.length; i++)
            all[i] = newSequences.get(i);
        return new TokenRanges(newLefts.toArray(new Token[0]), newRights.toArray(new Token[0]), all);
    }

    private void addBounds(List<Token> bounds)
    {
        for (int i = 0; i < sequences.length; i++)
        {
            bounds.add(lefts[i]);
            bounds.add(rights[i]);
        }
    }

    /**
     * @return the first piece that ends after the bound, from {@code from} on
     */
    private int skipBefore(int from, Token bound)
    {
        int i = from;
        while (i < sequences.length && compare(rights[i], bound) <= 0)
            i++;
        return i;
    }

    /**
     * @return the sequence of the piece {@code i} where it starts at or before the bound, else 0
     */
    private long sequenceAt(int i, Token bound)
    {
        return i < sequences.length && compare(lefts[i], bound) <= 0 ? sequences[i] : 0;
    }

    /**
     * Orders bounds: {@code null}, the end of the ring, after every token.
     */
    private static int compare(@Nullable Token a, @Nullable Token b)
    {
        if (a == null)
            return b == null ? 0 : 1;
        if (b == null)
            return -1;
        return a.compareTo(b);
    }

    @Override
    public boolean equals(Object other)
    {
        if (!(other instanceof TokenRanges))
            return false;
        TokenRanges that = (TokenRanges) other;
        return Arrays.equals(lefts, that.lefts) && Arrays.equals(rights, that.rights)
               && Arrays.equals(sequences, that.sequences);
    }

    @Override
    public int hashCode()
    {
        return 31 * (31 * Arrays.hashCode(lefts) + Arrays.hashCode(rights)) + Arrays.hashCode(sequences);
    }

    @Override
    public String toString()
    {
        StringBuilder text = new StringBuilder("[");
        for (int i = 0; i < sequences.length; i++)
            text.append(i == 0 ? "" : ", ").append(range(i)).append('@').append(sequences[i]);
        return text.append(']').toString();
    }
}
