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

package org.apache.cassandra.index.json.query;

import java.nio.charset.StandardCharsets;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.engine.WildcardPattern;

/**
 * The operand of {@code $wildcard}: {@code *} is any sequence of characters, {@code ?} one character, and a backslash
 * before one of them, or before another backslash, makes it an ordinary character.
 */
final class WildcardOperand
{
    /** The string that it matches when it has no wildcard, otherwise null. */
    @Nullable
    final String literal;
    /** Null when it has no wildcard. */
    @Nullable
    final WildcardPattern pattern;

    private WildcardOperand(@Nullable String literal, @Nullable WildcardPattern pattern)
    {
        this.literal = literal;
        this.pattern = pattern;
    }

    /**
     * @throws IllegalArgumentException if a backslash comes before another character or at the end
     */
    static WildcardOperand parse(String text)
    {
        WildcardPattern.Builder builder = WildcardPattern.builder();
        StringBuilder literal = new StringBuilder(text.length());
        boolean hasWildcard = false;
        for (int i = 0; i < text.length(); i++)
        {
            char character = text.charAt(i);
            if (character == '*' || character == '?')
            {
                hasWildcard = true;
                builder.literal(utf8(literal));
                literal.setLength(0);
                if (character == '*')
                    builder.anyString();
                else
                    builder.anyCharacter();
                continue;
            }
            if (character == '\\')
            {
                i++;
                if (i == text.length() || "*?\\".indexOf(text.charAt(i)) < 0)
                    throw new IllegalArgumentException("A backslash must be followed by *, ? or a backslash");
                character = text.charAt(i);
            }
            literal.append(character);
        }
        if (!hasWildcard)
            return new WildcardOperand(literal.toString(), null);
        return new WildcardOperand(null, builder.literal(utf8(literal)).build());
    }

    private static byte[] utf8(StringBuilder literal)
    {
        return literal.toString().getBytes(StandardCharsets.UTF_8);
    }
}
