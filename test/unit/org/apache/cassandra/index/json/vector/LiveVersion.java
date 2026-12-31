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

package org.apache.cassandra.index.json.vector;

import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

import io.github.jbellis.jvector.util.Bits;

/**
 * One version of the live set of a vector store: a bitmap for each segment, in pages of 512 bytes. It never changes. The
 * next version shares the pages, and the tables of pages, in which no bit changed.
 */
final class LiveVersion
{
    private static final int WORDS_SHIFT = 6;
    /** 64 words of 64 bits: 4,096 vectors. */
    private static final int PAGE_SHIFT = 12;
    private static final int PAGE_WORDS = 1 << (PAGE_SHIFT - WORDS_SHIFT);
    /** Of an array, with compressed references. */
    private static final int ARRAY_HEADER_BYTES = 16;

    /** By segment, page and word. */
    private final long[][][] segments;

    private LiveVersion(long[][][] segments)
    {
        this.segments = segments;
    }

    /**
     * @param sizes the vectors of each segment
     */
    static LiveVersion empty(int... sizes)
    {
        long[][][] segments = new long[sizes.length][][];
        for (int s = 0; s < sizes.length; s++)
        {
            segments[s] = new long[(sizes[s] + (1 << PAGE_SHIFT) - 1) >>> PAGE_SHIFT][];
            for (int p = 0; p < segments[s].length; p++)
                segments[s][p] = new long[PAGE_WORDS];
        }
        return new LiveVersion(segments);
    }

    static long position(int segment, int ordinal)
    {
        return (long) segment << Integer.SIZE | ordinal;
    }

    /**
     * @param cleared the positions whose bit goes away, applied first
     * @param set the positions that get a bit
     * @return the next version
     */
    LiveVersion with(long[] cleared, long[] set)
    {
        long[][][] next = segments.clone();
        for (long position : cleared)
            writableWord(next, position)[word(position)] &= ~(1L << position);
        for (long position : set)
            writableWord(next, position)[word(position)] |= 1L << position;
        return new LiveVersion(next);
    }

    private static int word(long position)
    {
        return (int) position >>> WORDS_SHIFT & PAGE_WORDS - 1;
    }

    /** @return the page of the position in the next version, which is a copy */
    private long[] writableWord(long[][][] next, long position)
    {
        int segment = (int) (position >>> Integer.SIZE);
        int page = (int) position >>> PAGE_SHIFT;
        if (next[segment] == segments[segment])
            next[segment] = segments[segment].clone();
        if (next[segment][page] == segments[segment][page])
            next[segment][page] = segments[segment][page].clone();
        return next[segment][page];
    }

    /** The live ordinals of a segment, for a search. */
    Bits bits(int segment)
    {
        long[][] pages = segments[segment];
        return ordinal -> (pages[ordinal >>> PAGE_SHIFT][ordinal >>> WORDS_SHIFT & PAGE_WORDS - 1] >>> ordinal & 1) != 0;
    }

    /** @return the heap of the versions, what they share counted once */
    static long bytes(Collection<LiveVersion> versions)
    {
        Set<Object> counted = Collections.newSetFromMap(new IdentityHashMap<>());
        long bytes = 0;
        for (LiveVersion version : versions)
        {
            if (!counted.add(version.segments))
                continue;
            bytes += referenceBytes(version.segments.length);
            for (long[][] pages : version.segments)
            {
                if (!counted.add(pages))
                    continue;
                bytes += referenceBytes(pages.length);
                for (long[] page : pages)
                {
                    if (counted.add(page))
                        bytes += ARRAY_HEADER_BYTES + PAGE_WORDS * Long.BYTES;
                }
            }
        }
        return bytes;
    }

    private static long referenceBytes(int length)
    {
        return ARRAY_HEADER_BYTES + (length * (long) Integer.BYTES + 7 & ~7L);
    }
}
