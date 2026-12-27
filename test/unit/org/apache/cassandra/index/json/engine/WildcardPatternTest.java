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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

import com.google.common.base.Strings;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The patterns against regular expressions on the characters. In the text of a pattern of these tests {@code *} and
 * {@code ?} are wildcards and every other character is itself.
 */
public class WildcardPatternTest
{
    private static final int RUNS = 200_000;

    private static WildcardPattern pattern(String text)
    {
        WildcardPattern.Builder pattern = WildcardPattern.builder();
        text.codePoints().forEach(character -> {
            if (character == '*')
                pattern.anyString();
            else if (character == '?')
                pattern.anyCharacter();
            else
                pattern.literal(utf8(Character.toString(character)));
        });
        return pattern.build();
    }

    private static Pattern regex(String text)
    {
        StringBuilder regex = new StringBuilder();
        text.codePoints().forEach(character -> {
            if (character == '*')
                regex.append(".*");
            else if (character == '?')
                regex.append('.');
            else
                regex.append(Pattern.quote(Character.toString(character)));
        });
        return Pattern.compile(regex.toString(), Pattern.DOTALL);
    }

    private static byte[] utf8(String text)
    {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Inside a larger array, with bytes before and after that would change the answer if they were read.
     */
    private static boolean matches(WildcardPattern pattern, byte[] string)
    {
        return pattern.matches(padded(string), 1, string.length, new WildcardPattern.Steps(() -> false));
    }

    private static boolean canMatchAfter(WildcardPattern pattern, byte[] start)
    {
        return pattern.canMatchAfter(padded(start), 1, start.length);
    }

    private static boolean matchesAllAfter(WildcardPattern pattern, byte[] start)
    {
        return pattern.matchesAllAfter(padded(start), 1, start.length, new WildcardPattern.Steps(() -> false));
    }

    /** The strings of a test have only one of the characters that begin with these bytes. */
    private static boolean endsInsideCharacter(byte[] start)
    {
        return new String(start, StandardCharsets.UTF_8).endsWith("\ufffd");
    }

    private static byte[] padded(byte[] bytes)
    {
        byte[] padded = new byte[bytes.length + 2];
        Arrays.fill(padded, (byte) 0x80);
        System.arraycopy(bytes, 0, padded, 1, bytes.length);
        return padded;
    }

    /**
     * @return every text of at most that many of the characters
     */
    private static List<String> texts(List<String> characters, int length)
    {
        List<String> texts = new ArrayList<>(List.of(""));
        int first = 0;
        for (int i = 0; i < length; i++)
        {
            int end = texts.size();
            for (; first < end; first++)
            {
                for (String character : characters)
                    texts.add(texts.get(first) + character);
            }
        }
        return texts;
    }

    /**
     * Every short pattern and every short string: the whole string, and its first 1 to 4 bytes, after which the pattern
     * can match exactly when it matches a string of the test that begins with them, and matches every string exactly
     * when it matches all these. The strings are long enough to hold four bytes and the whole pattern after them.
     */
    @Test
    public void testEveryShortPatternAndString()
    {
        List<String> strings = texts(List.of("a", "b", "\u20ac"), 8);
        List<byte[]> encoded = new ArrayList<>(strings.size());
        for (String string : strings)
            encoded.add(utf8(string));
        for (String text : texts(List.of("a", "b", "\u20ac", "?", "*"), 4))
        {
            Pattern regex = regex(text);
            WildcardPattern pattern = pattern(text);
            Set<Bytes> starts = new HashSet<>();
            Set<Bytes> matching = new HashSet<>();
            Set<Bytes> others = new HashSet<>();
            for (int i = 0; i < encoded.size(); i++)
            {
                boolean expected = regex.matcher(strings.get(i)).matches();
                byte[] string = encoded.get(i);
                if (matches(pattern, string) != expected)
                    throw new AssertionError(text + " on " + strings.get(i) + ", expected " + expected);
                for (int length = 1; length <= Math.min(4, string.length); length++)
                {
                    Bytes start = Bytes.wrap(Arrays.copyOf(string, length));
                    starts.add(start);
                    (expected ? matching : others).add(start);
                }
            }
            for (Bytes start : starts)
            {
                assertThat(canMatchAfter(pattern, start.array())).as("%s after %s", text, start)
                                                                 .isEqualTo(matching.contains(start));
                boolean matchesAll = matchesAllAfter(pattern, start.array());
                if (matchesAll || !endsInsideCharacter(start.array()))
                    assertThat(matchesAll).as("%s after %s", text, start).isEqualTo(!others.contains(start));
            }
        }
    }

    /**
     * Longer patterns and strings, with characters of one to four bytes: most strings are made from the pattern.
     */
    @Test
    public void testRandomPatternsAndStrings()
    {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        List<String> characters = List.of("a", "b", "\u00e9", "\u20ac", "\ud83d\ude00");
        int found = 0;
        for (int run = 0; run < RUNS; run++)
        {
            StringBuilder text = new StringBuilder();
            StringBuilder made = new StringBuilder();
            for (int i = random.nextInt(12); i > 0; i--)
            {
                String character = characters.get(random.nextInt(characters.size()));
                switch (random.nextInt(4))
                {
                    case 0:
                        text.append('?');
                        made.append(character);
                        break;
                    case 1:
                        text.append('*');
                        for (int j = random.nextInt(4); j > 0; j--)
                            made.append(characters.get(random.nextInt(characters.size())));
                        break;
                    default:
                        text.append(character);
                        // sometimes another one, or none
                        if (random.nextInt(8) > 0)
                            made.append(character);
                        else if (random.nextBoolean())
                            made.append(characters.get(random.nextInt(characters.size())));
                }
            }
            String string = made.toString();
            boolean expected = regex(text.toString()).matcher(string).matches();
            WildcardPattern pattern = pattern(text.toString());
            byte[] encoded = utf8(string);
            String context = "seed " + seed + ": " + text + " on " + string;
            assertThat(matches(pattern, encoded)).as(context).isEqualTo(expected);
            if (!expected)
                continue;
            found++;
            assertThat(matchesAllAfter(pattern, encoded)).as(context)
                                                           .isEqualTo(text.toString().matches(".*[*][?*]*"));
            for (int length = 0; length <= encoded.length; length++)
                assertThat(canMatchAfter(pattern, Arrays.copyOf(encoded, length))).as(context).isTrue();
        }
        assertThat(found).isBetween(RUNS / 10, RUNS - RUNS / 10);
    }

    /**
     * Literal pieces and pieces with a wildcard for a character between two wildcards for a sequence, over two letters,
     * so that a piece begins again inside a place where it does not end.
     */
    @Test
    public void testPiecesThatOverlapThemselves()
    {
        List<String> strings = texts(List.of("a", "b"), 10);
        for (String piece : texts(List.of("a", "b"), 5))
        {
            for (String text : List.of('*' + piece + '*', "*a?" + piece + '*', '*' + piece + "*ab*" + piece))
            {
                Pattern regex = regex(text);
                WildcardPattern pattern = pattern(text);
                for (String string : strings)
                {
                    if (matches(pattern, utf8(string)) != regex.matcher(string).matches())
                        throw new AssertionError(text + " on " + string);
                }
            }
        }
    }

    /**
     * A literal piece costs the length of the string, and any other one asks the signal inside the string.
     */
    @Test
    public void testLongStrings()
    {
        byte[] string = new byte[4 << 20];
        Arrays.fill(string, (byte) 'a');
        String piece = Strings.repeat("a", 254);
        for (String text : List.of("*" + piece + "b*", "*" + Strings.repeat("ab", 127) + "*"))
        {
            AtomicLong questions = new AtomicLong();
            boolean matches = pattern(text).matches(string, 0, string.length, new WildcardPattern.Steps(() -> {
                questions.incrementAndGet();
                return false;
            }));
            assertThat(matches).isFalse();
            assertThat(questions).as(text).hasValue(string.length >> 16);
        }
        for (String text : List.of("*?" + piece + "b*", "*" + Strings.repeat("?", 254) + "b*"))
        {
            AtomicLong questions = new AtomicLong();
            WildcardPattern.Steps steps = new WildcardPattern.Steps(() -> questions.incrementAndGet() == 3);
            assertThatThrownBy(() -> pattern(text).matches(string, 0, string.length, steps))
            .isInstanceOf(OperationStoppedException.class);
            assertThat(questions).hasValue(3);
        }
    }

    @Test
    public void testPrefix()
    {
        for (String text : List.of("*", "ab*", "a**"))
            assertThat(pattern(text).isPrefix()).as(text).isTrue();
        for (String text : List.of("", "ab", "a?*", "*b", "a*b", "a*b*", "?"))
            assertThat(pattern(text).isPrefix()).as(text).isFalse();
    }

    @Test
    public void testHeadAndTailDoNotOverlap()
    {
        assertThat(matches(pattern("ab*ba"), utf8("aba"))).isFalse();
        assertThat(matches(pattern("ab*ba"), utf8("abba"))).isTrue();
        assertThat(matches(pattern(""), utf8(""))).isTrue();
        assertThat(matches(pattern(""), utf8("a"))).isFalse();
    }

    /**
     * One form for the runs of wildcards that mean the same.
     */
    @Test
    public void testRunsOfWildcards()
    {
        assertThat(pattern("a*?*?b")).isEqualTo(pattern("a??*b")).hasSameHashCodeAs(pattern("a??*b"))
                                     .isNotEqualTo(pattern("a?*b"));
        assertThat(pattern("**")).isEqualTo(pattern("*")).isNotEqualTo(pattern(""));
        assertThat(pattern("*?")).isEqualTo(pattern("?*"));
        assertThat(WildcardPattern.builder().anyString().literal().anyCharacter().build()).isEqualTo(pattern("?*"));
    }

    @Test
    public void testLiteralStart()
    {
        assertThat(pattern("a\u20ac*b").literalStart()).isEqualTo(Bytes.wrap(utf8("a\u20ac")));
        assertThat(pattern("a?b").literalStart()).isEqualTo(Bytes.wrap(utf8("a")));
        assertThat(pattern("*a").literalStart()).isEqualTo(Bytes.wrap());
        assertThat(pattern("ab").literalStart()).isEqualTo(Bytes.wrap(utf8("ab")));
    }

    /**
     * The text ends in logs.
     */
    @Test
    public void testTextWithoutLiterals()
    {
        assertThat(pattern("ab*")).hasToString("a pattern of 3 symbols");
    }
}
