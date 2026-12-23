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

package org.apache.cassandra.test.microbench.index.json;

import java.util.LinkedHashSet;
import java.util.Set;
import java.util.SplittableRandom;

/**
 * The two reference documents of the JSON index benchmarks. A document is a function of its seed and its index only,
 * so that every run writes the same data. Both are ASCII and have an exact size: the last value is text that fills
 * the document.
 * <p>
 * The words of the texts come from a made-up dictionary. The choice of a word, a status, a country or a city is skewed as
 * in real data: the n-th entry has a frequency of about 1 / n. The documents have no arrays and no nulls.
 */
public enum ReferenceDocument
{
    /** An order of 1 KB: 20 paths of mixed types, with one value each, in nested objects. */
    SMALL(1024, 20)
    {
        @Override
        void write(StringBuilder json, SplittableRandom random)
        {
            json.append("{\"order_id\":\"");
            hex(json, random.nextLong());
            json.append("\",\"created_at\":\"2026-");
            digits(json, 1 + random.nextInt(12), 2).append('-');
            digits(json, 1 + random.nextInt(28), 2).append('T');
            digits(json, random.nextInt(24), 2).append(':');
            digits(json, random.nextInt(60), 2).append(':');
            digits(json, random.nextInt(60), 2).append("Z\",\"status\":\"");
            json.append(STATUSES[skewed(random, STATUSES.length)]);
            json.append("\",\"title\":\"");
            fill(json, random, json.length() + 90);
            json.append("\",\"quantity\":").append(1 + random.nextInt(100));
            json.append(",\"total\":");
            decimal(json, random.nextInt(1_000_000));
            json.append(",\"paid\":").append(random.nextBoolean());

            json.append(",\"customer\":{\"id\":\"c-");
            digits(json, random.nextInt(1_000_000), 7);
            json.append("\",\"name\":\"").append(word(random)).append(' ').append(word(random));
            json.append("\",\"email\":\"").append(word(random)).append('.').append(random.nextInt(100_000)).append("@example.com");
            json.append("\",\"company\":\"");
            fill(json, random, json.length() + 30);
            json.append("\",\"age\":").append(18 + random.nextInt(80));

            json.append("},\"address\":{\"street\":\"").append(1 + random.nextInt(999)).append(' ').append(word(random)).append(" street");
            json.append("\",\"city\":\"").append(DICTIONARY[WORDS - 1 - skewed(random, CITIES)]);
            json.append("\",\"country\":\"").append(COUNTRIES[skewed(random, COUNTRIES.length)]);
            json.append("\",\"notes\":\"");
            fill(json, random, json.length() + 150);

            json.append("\"},\"product\":{\"sku\":\"sku-");
            digits(json, random.nextInt(100_000), 6);
            json.append("\",\"category\":\"").append(word(random));
            json.append("\",\"rating\":");
            decimal(json, 100 + random.nextInt(401));
            json.append("},\"description\":\"");
            fill(json, random, size - 2);
            json.append("\"}");
        }
    },

    /** A wide document of 4 KB: 200 short values of mixed types, each on a path of its own, in 10 objects of 20 fields. */
    WIDE(4096, 200)
    {
        @Override
        void write(StringBuilder json, SplittableRandom random)
        {
            for (int group = 0; group < 10; group++)
            {
                json.append(group == 0 ? "{\"" : ",\"").append((char) ('a' + group)).append("\":{");
                for (int field = 0; field < 20; field++)
                {
                    json.append(field == 0 ? "\"f" : ",\"f");
                    digits(json, field, 2).append("\":");
                    if (group == 9 && field == 19)
                    {
                        json.append('"');
                        fill(json, random, size - 3);
                        json.append('"');
                    }
                    else
                    {
                        shortValue(json, random, field % 5);
                    }
                }
                json.append('}');
            }
            json.append('}');
        }
    };

    private static final String[] STATUSES = { "delivered", "shipped", "paid", "new", "packed", "returned", "cancelled", "refunded" };
    private static final String[] COUNTRIES = { "US", "DE", "GB", "FR", "IT", "ES", "JP", "BR", "IN", "CA", "AU", "PL" };
    private static final int CITIES = 1000;
    private static final int WORDS = 5000;
    private static final String[] DICTIONARY = dictionary();

    /** Size of every document, in bytes. */
    public final int size;

    /** Number of paths of every document, which is also its number of values. */
    public final int paths;

    ReferenceDocument(int size, int paths)
    {
        this.size = size;
        this.paths = paths;
    }

    abstract void write(StringBuilder json, SplittableRandom random);

    public String generate(long seed, long index)
    {
        StringBuilder json = new StringBuilder(size);
        write(json, random(seed, index));
        if (json.length() != size)
            throw new IllegalStateException(this + " has " + json.length() + " characters");
        return json.toString();
    }

    /** The random numbers that belong to one index of a sequence. */
    static SplittableRandom random(long seed, long index)
    {
        // The seeds of the documents are mixed, so that sequences with nearby seeds share no documents.
        return new SplittableRandom(new SplittableRandom(seed).nextLong() + index);
    }

    /** Distinct words of 3 to 12 letters, always the same. */
    private static String[] dictionary()
    {
        String consonants = "bcdfglmnprstvz";
        String vowels = "aeiou";
        SplittableRandom random = new SplittableRandom(1);
        Set<String> words = new LinkedHashSet<>();
        while (words.size() < WORDS)
        {
            StringBuilder word = new StringBuilder();
            for (int syllables = 1 + random.nextInt(4); syllables > 0; syllables--)
            {
                word.append(consonants.charAt(random.nextInt(consonants.length())));
                word.append(vowels.charAt(random.nextInt(vowels.length())));
                if (word.length() == 2 || random.nextInt(3) == 0)
                    word.append(consonants.charAt(random.nextInt(consonants.length())));
            }
            words.add(word.toString());
        }
        return words.toArray(new String[0]);
    }

    /** A number below the bound; the logarithm of the number is uniform, so the frequency of n is about 1 / n. */
    private static int skewed(SplittableRandom random, int bound)
    {
        return (int) StrictMath.pow(bound + 1, random.nextDouble()) - 1;
    }

    private static void shortValue(StringBuilder json, SplittableRandom random, int type)
    {
        switch (type)
        {
            case 0:
                json.append(random.nextInt(1_000_000_000));
                break;
            case 1:
                json.append('"').append(word(random)).append(' ').append(word(random)).append(' ').append(random.nextInt(100)).append('"');
                break;
            case 2:
                decimal(json, random.nextInt(100_000_000));
                break;
            case 3:
                json.append(random.nextBoolean());
                break;
            default:
                json.append('"');
                hex(json, random.nextLong());
                json.append('"');
        }
    }

    private static String word(SplittableRandom random)
    {
        return DICTIONARY[skewed(random, WORDS)];
    }

    private static StringBuilder digits(StringBuilder json, int value, int width)
    {
        String digits = Integer.toString(value);
        for (int i = digits.length(); i < width; i++)
            json.append('0');
        return json.append(digits);
    }

    private static void decimal(StringBuilder json, int hundredths)
    {
        json.append(hundredths / 100).append('.');
        digits(json, hundredths % 100, 2);
    }

    private static void hex(StringBuilder json, long value)
    {
        String hex = Long.toHexString(value);
        for (int i = hex.length(); i < 16; i++)
            json.append('0');
        json.append(hex);
    }

    private static void fill(StringBuilder json, SplittableRandom random, int end)
    {
        if (json.length() >= end)
            throw new IllegalStateException("No room for text at " + json.length());
        json.append(word(random));
        while (json.length() < end)
            json.append(' ').append(word(random));
        json.setLength(end);
    }
}
