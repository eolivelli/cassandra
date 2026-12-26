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

import java.util.Arrays;

/**
 * A pattern over the UTF-8 form of whole strings: literal bytes, wildcards for one character, which is one code point,
 * and wildcards for any sequence of characters, the empty one included. Two patterns whose runs of wildcards mean the
 * same are equal.
 * <p>
 * A string costs at most as many steps as the length of the pattern times that of the string.
 */
public final class WildcardPattern
{
    /** The symbols below are literal bytes. */
    private static final short ANY_CHARACTER = 0x100;
    private static final short ANY_STRING = 0x101;

    /** No {@link #ANY_STRING} comes before another wildcard. */
    private final short[] symbols;

    private WildcardPattern(short[] symbols)
    {
        this.symbols = symbols;
    }

    public static Builder builder()
    {
        return new Builder();
    }

    /**
     * @return the bytes before the first wildcard, with which every string that matches begins
     */
    Bytes literalStart()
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
     * @param string holds the whole string, in UTF-8
     */
    public boolean matches(byte[] string, int offset, int length)
    {
        int end = offset + length;
        int position = offset;
        int symbol = 0;
        // after the last wildcard for a sequence that was passed, and where the string goes on after its sequence
        int retrySymbol = -1;
        int retryPosition = -1;
        while (position < end)
        {
            int wanted = symbol < symbols.length ? symbols[symbol] : -1;
            if (wanted == ANY_STRING)
            {
                symbol++;
                if (symbol == symbols.length)
                    return true;
                retrySymbol = symbol;
                retryPosition = position;
            }
            else if (wanted == ANY_CHARACTER)
            {
                symbol++;
                position = afterCharacter(string, position, end);
            }
            else if (wanted == (string[position] & 0xFF))
            {
                symbol++;
                position++;
            }
            else if (retrySymbol >= 0)
            {
                symbol = retrySymbol;
                position = ++retryPosition;
            }
            else
            {
                return false;
            }
        }
        if (symbol < symbols.length && symbols[symbol] == ANY_STRING)
            symbol++;
        return symbol == symbols.length;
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

    private static int afterCharacter(byte[] string, int position, int end)
    {
        int next = position + 1;
        while (next < end && (string[next] & 0xC0) == 0x80)
            next++;
        return next;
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
