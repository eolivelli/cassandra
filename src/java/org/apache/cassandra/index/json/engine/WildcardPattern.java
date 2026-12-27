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

package org.apache.cassandra.index.json.engine;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.BooleanSupplier;

/**
 * A pattern over the UTF-8 form of whole strings: literal bytes, wildcards for one character, which is one code point,
 * and wildcards for any sequence of characters, the empty one included. Two patterns whose runs of wildcards mean the
 * same are equal.
 * <p>
 * What comes before the first wildcard for a sequence is compared at the start of the string and what comes after the
 * last one at its end; each piece between two of them is found at its first place after the one before it. A string
 * costs as many steps as its length for each literal piece, whatever the length of the piece, and at most the length of
 * the piece times that of the string for a piece with a wildcard for one character.
 */
public final class WildcardPattern
{
    /** The symbols below are literal bytes. */
    private static final short ANY_CHARACTER = 0x100;
    private static final short ANY_STRING = 0x101;
    private static final int NOT_FOUND = -1;

    /** No {@link #ANY_STRING} comes before another wildcard. */
    private final short[] symbols;
    /** What is between the wildcards for a sequence, one more than these; none is empty but the first and the last. */
    private final Piece[] pieces;

    private WildcardPattern(short[] symbols)
    {
        this.symbols = symbols;
        List<Piece> pieces = new ArrayList<>();
        int start = 0;
        for (int i = 0; i <= symbols.length; i++)
        {
            if (i == symbols.length || symbols[i] == ANY_STRING)
            {
                pieces.add(new Piece(Arrays.copyOfRange(symbols, start, i)));
                start = i + 1;
            }
        }
        this.pieces = pieces.toArray(new Piece[0]);
    }

    public static Builder builder()
    {
        return new Builder();
    }

    /**
     * @return the bytes before the first wildcard, with which every string that matches begins
     */
    public Bytes literalStart()
    {
        int length = 0;
        while (length < symbols.length && symbols[length] < ANY_CHARACTER)
            length++;
        byte[] start = new byte[length];
        for (int i = 0; i < length; i++)
            start[i] = (byte) symbols[i];
        return Bytes.wrap(start);
    }

    /**
     * @return whether every string that begins with the {@link #literalStart} matches, and no other one
     */
    public boolean isPrefix()
    {
        return pieces.length == 2 && pieces[1].symbols.length == 0 && !pieces[0].hasAnyCharacter;
    }

    /**
     * @param string holds the whole string, in UTF-8
     * @param steps asks whether to stop
     */
    public boolean matches(byte[] string, int offset, int length, Steps steps)
    {
        int end = offset + length;
        int position = pieces[0].matchAt(string, offset, end, steps);
        if (pieces.length == 1)
            return position == end;
        if (position == NOT_FOUND)
            return false;
        int last = pieces.length - 1;
        end = pieces[last].matchBefore(string, position, end, steps);
        for (int i = 1; i < last && end != NOT_FOUND; i++)
        {
            position = pieces[i].find(string, position, end, steps);
            if (position == NOT_FOUND)
                return false;
        }
        return end != NOT_FOUND;
    }

    /**
     * @param start holds the first bytes of a string, which may end inside a character
     * @return whether a string that begins with these bytes, or that is these bytes, can match
     */
    public boolean canMatchAfter(byte[] start, int offset, int length)
    {
        int end = offset + length;
        int position = offset;
        for (short symbol : symbols)
        {
            if (position == end || symbol == ANY_STRING)
                return true;
            if (symbol == ANY_CHARACTER)
                position = afterCharacter(start, position, end);
            else if (symbol == (start[position] & 0xFF))
                position++;
            else
                return false;
        }
        return position == end;
    }

    /**
     * @param start as for {@link #canMatchAfter}
     * @param steps asks whether to stop
     * @return whether every string that begins with these bytes matches, these bytes included
     */
    public boolean matchesAllAfter(byte[] start, int offset, int length, Steps steps)
    {
        return pieces.length > 1 && pieces[pieces.length - 1].symbols.length == 0
               && matches(start, offset, length, steps);
    }

    private static int afterCharacter(byte[] string, int position, int end)
    {
        int next = position + 1;
        while (next < end && (string[next] & 0xC0) == 0x80)
            next++;
        return next;
    }

    /**
     * Literal bytes, which are whole characters, and wildcards for one character.
     */
    private static final class Piece
    {
        private final short[] symbols;
        private final boolean hasAnyCharacter;
        /**
         * For each number of bytes of a literal piece, the length of the longest part of the piece, shorter than them,
         * that both begins the piece and ends these bytes.
         */
        private final int[] borders;

        private Piece(short[] symbols)
        {
            this.symbols = symbols;
            boolean hasAnyCharacter = false;
            for (short symbol : symbols)
                hasAnyCharacter |= symbol == ANY_CHARACTER;
            this.hasAnyCharacter = hasAnyCharacter;
            this.borders = hasAnyCharacter ? null : borders(symbols);
        }

        private static int[] borders(short[] symbols)
        {
            int[] borders = new int[symbols.length + 1];
            int border = 0;
            for (int i = 1; i < symbols.length; i++)
            {
                while (border > 0 && symbols[i] != symbols[border])
                    border = borders[border];
                if (symbols[i] == symbols[border])
                    border++;
                borders[i + 1] = border;
            }
            return borders;
        }

        /**
         * @return where the string goes on after the piece, when it has the piece at the position
         */
        private int matchAt(byte[] string, int position, int end, Steps steps)
        {
            for (short symbol : symbols)
            {
                steps.next();
                if (position == end)
                    return NOT_FOUND;
                if (symbol == ANY_CHARACTER)
                    position = afterCharacter(string, position, end);
                else if (symbol == (string[position] & 0xFF))
                    position++;
                else
                    return NOT_FOUND;
            }
            return position;
        }

        /**
         * @param start the piece does not begin before it
         * @return where the piece begins, when the string has it just before the end
         */
        private int matchBefore(byte[] string, int start, int end, Steps steps)
        {
            int position = end;
            for (int i = symbols.length - 1; i >= 0; i--)
            {
                steps.next();
                if (position == start)
                    return NOT_FOUND;
                position--;
                if (symbols[i] == ANY_CHARACTER)
                {
                    while (position > start && (string[position] & 0xC0) == 0x80)
                        position--;
                }
                else if (symbols[i] != (string[position] & 0xFF))
                {
                    return NOT_FOUND;
                }
            }
            return position;
        }

        /**
         * @return where the string goes on after the first place of the piece at or after the start
         */
        private int find(byte[] string, int start, int end, Steps steps)
        {
            if (hasAnyCharacter)
            {
                for (int from = start; from < end; from = afterCharacter(string, from, end))
                {
                    int position = matchAt(string, from, end, steps);
                    if (position != NOT_FOUND)
                        return position;
                }
                return NOT_FOUND;
            }
            int matched = 0;
            for (int position = start; position < end; position++)
            {
                steps.next();
                while (matched > 0 && symbols[matched] != (string[position] & 0xFF))
                    matched = borders[matched];
                if (symbols[matched] == (string[position] & 0xFF))
                    matched++;
                if (matched == symbols.length)
                    return position + 1;
            }
            return NOT_FOUND;
        }
    }

    /**
     * Counts the steps of comparisons, over any number of strings, to ask from time to time whether to stop.
     */
    public static final class Steps
    {
        private static final int BETWEEN_CHECKS = 1 << 16;

        private final BooleanSupplier stopped;
        private int left = BETWEEN_CHECKS;

        public Steps(BooleanSupplier stopped)
        {
            this.stopped = stopped;
        }

        /**
         * @throws OperationStoppedException if {@code stopped}, asked every 65,536 steps, says so
         */
        private void next()
        {
            if (--left > 0)
                return;
            left = BETWEEN_CHECKS;
            if (stopped.getAsBoolean())
                throw new OperationStoppedException();
        }
    }

    @Override
    public boolean equals(Object other)
    {
        return other instanceof WildcardPattern && Arrays.equals(symbols, ((WildcardPattern) other).symbols);
    }

    @Override
    public int hashCode()
    {
        return Arrays.hashCode(symbols);
    }

    /**
     * Without the literals, which are user data.
     */
    @Override
    public String toString()
    {
        return "a pattern of " + symbols.length + " symbols";
    }

    /**
     * Takes the parts of a pattern from left to right.
     */
    public static final class Builder
    {
        private short[] symbols = new short[16];
        private int size;
        /** A wildcard for a sequence, written after the wildcards for one character that follow it. */
        private boolean withAnyString;

        private Builder()
        {
        }

        private void add(short symbol)
        {
            if (size == symbols.length)
                symbols = Arrays.copyOf(symbols, 2 * size);
            symbols[size++] = symbol;
        }

        private void endRun()
        {
            if (withAnyString)
                add(ANY_STRING);
            withAnyString = false;
        }

        /**
         * @param utf8 whole characters
         */
        public Builder literal(byte... utf8)
        {
            if (utf8.length > 0)
                endRun();
            for (byte literal : utf8)
                add((short) (literal & 0xFF));
            return this;
        }

        public Builder anyCharacter()
        {
            add(ANY_CHARACTER);
            return this;
        }

        public Builder anyString()
        {
            withAnyString = true;
            return this;
        }

        public WildcardPattern build()
        {
            endRun();
            return new WildcardPattern(Arrays.copyOf(symbols, size));
        }
    }
}
