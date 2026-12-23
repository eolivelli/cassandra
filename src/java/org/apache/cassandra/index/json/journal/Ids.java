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

import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * Checks of the values that the records hold.
 */
final class Ids
{
    private Ids()
    {
    }

    /**
     * @return the id of a generation or a shard, a sequence, an epoch or a count: never negative
     */
    static long check(long id)
    {
        if (id < 0)
            throw new IllegalArgumentException("A negative id: " + id);
        return id;
    }

    static int check(int count)
    {
        if (count < 0)
            throw new IllegalArgumentException("A negative count: " + count);
        return count;
    }

    static <T> List<T> list(List<T> values)
    {
        return List.copyOf(values);
    }

    /** The longest reason of a failure, in bytes of UTF-8. */
    static final int MAX_REASON_BYTES = 1024;

    /**
     * @return the reason, cut to {@link #MAX_REASON_BYTES} in UTF-8 between two code points
     */
    static String reason(String reason)
    {
        int bytes = 0;
        for (int i = 0; i < reason.length(); )
        {
            int codePoint = reason.codePointAt(i);
            bytes += codePoint < 0x80 ? 1 : codePoint < 0x800 ? 2 : codePoint < 0x10000 ? 3 : 4;
            if (bytes > MAX_REASON_BYTES)
                return reason.substring(0, i);
            i += Character.charCount(codePoint);
        }
        return reason;
    }

    /** The order of the bytes of strings in UTF-8, unsigned, which is that of their code points. */
    static final Comparator<String> UTF8_ORDER = (a, b) -> {
        int i = 0;
        int j = 0;
        while (i < a.length() && j < b.length())
        {
            int x = a.codePointAt(i);
            int y = b.codePointAt(j);
            if (x != y)
                return Integer.compare(x, y);
            i += Character.charCount(x);
            j += Character.charCount(y);
        }
        return Integer.compare(a.length() - i, b.length() - j);
    };

    /**
     * @return the entries in the order of the UTF-8 bytes of their keys, so that their bytes do not depend on the map
     * given
     */
    static SortedMap<String, String> map(Map<String, String> values)
    {
        TreeMap<String, String> copy;
        if (values instanceof SortedMap && ((SortedMap<String, String>) values).comparator() == UTF8_ORDER)
        {
            // built in linear time from the sorted entries
            copy = new TreeMap<>((SortedMap<String, String>) values);
        }
        else
        {
            copy = new TreeMap<>(UTF8_ORDER);
            copy.putAll(values);
        }
        return Collections.unmodifiableSortedMap(copy);
    }

    /**
     * @return the hexadecimal digits in lower case, checked to stand for {@code bytes} bytes
     */
    static String hex(String hex, int bytes)
    {
        if (hex.length() != 2 * bytes || !hex.matches("[0-9a-f]*"))
            throw new IllegalArgumentException("Not " + bytes + " bytes in lower-case hexadecimal: " + hex);
        return hex;
    }
}
