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

import java.util.Arrays;
import java.util.function.IntConsumer;

import io.github.jbellis.jvector.util.Bits;

/**
 * Which of the vectors of a segment or of a recent graph are live, by position. It never changes: the next version
 * shares the pages of 512 bytes in which no bit changed. A page without a bit is not made.
 */
public final class LiveBits implements Bits
{
    public static final LiveBits NONE = new LiveBits(new long[0][], 0);

    private static final int WORD_SHIFT = 6;
    /** 64 words of 64 bits: 4,096 vectors. */
    private static final int PAGE_SHIFT = 12;
    private static final int PAGE_WORDS = 1 << PAGE_SHIFT - WORD_SHIFT;
    /** Of an array, with compressed references. */
    private static final int ARRAY_HEADER_BYTES = 16;
    private static final int PAGE_BYTES = ARRAY_HEADER_BYTES + PAGE_WORDS * Long.BYTES;

    private final long[][] pages;
    private final int count;

    private LiveBits(long[][] pages, int count)
    {
        this.pages = pages;
        this.count = count;
    }

    /** @return the bits of a segment whose vectors are all live */
    static LiveBits all(int size)
    {
        Change change = NONE.change();
        for (int i = 0; i < size; i++)
            change.set(i);
        return change.done();
    }

    /** @return {@code false} also for a position that came after this version */
    @Override
    public boolean get(int position)
    {
        int page = position >>> PAGE_SHIFT;
        return page < pages.length && pages[page] != null && (pages[page][word(position)] >>> position & 1) != 0;
    }

    /** @return how many vectors are live */
    public int count()
    {
        return count;
    }

    private static int word(int position)
    {
        return position >>> WORD_SHIFT & PAGE_WORDS - 1;
    }

    /** Calls the consumer with the live positions, in ascending order. */
    public void forEach(IntConsumer consumer)
    {
        forEachChange(NONE, consumer);
    }

    /** Calls the consumer with the positions whose bits differ, in ascending order. Pages that both share cost nothing. */
    void forEachChange(LiveBits other, IntConsumer consumer)
    {
        for (int p = 0; p < Math.max(pages.length, other.pages.length); p++)
        {
            long[] mine = p < pages.length ? pages[p] : null;
            long[] others = p < other.pages.length ? other.pages[p] : null;
            if (mine == others)
                continue;
            for (int w = 0; w < PAGE_WORDS; w++)
            {
                long changed = (mine == null ? 0 : mine[w]) ^ (others == null ? 0 : others[w]);
                while (changed != 0)
                {
                    consumer.accept((p << PAGE_SHIFT) + (w << WORD_SHIFT) + Long.numberOfTrailingZeros(changed));
                    changed &= changed - 1;
                }
            }
        }
    }

    /** @return the heap of this version, whatever it shares with others */
    public long bytes()
    {
        long bytes = ARRAY_HEADER_BYTES + pages.length * (long) Integer.BYTES;
        for (long[] page : pages)
        {
            if (page != null)
                bytes += PAGE_BYTES;
        }
        return bytes;
    }

    Change change()
    {
        return new Change();
    }

    /** Makes the next version, by one thread. */
    final class Change
    {
        private long[][] next = pages;
        private int nextCount = count;

        void set(int position)
        {
            if (get(position))
                return;
            writablePage(position)[word(position)] |= 1L << position;
            nextCount++;
        }

        void clear(int position)
        {
            if (!get(position))
                return;
            writablePage(position)[word(position)] &= ~(1L << position);
            nextCount--;
        }

        private boolean get(int position)
        {
            int page = position >>> PAGE_SHIFT;
            return page < next.length && next[page] != null && (next[page][word(position)] >>> position & 1) != 0;
        }

        private long[] writablePage(int position)
        {
            int page = position >>> PAGE_SHIFT;
            if (page >= next.length)
                next = Arrays.copyOf(next, page + 1);
            else if (next == pages)
                next = pages.clone();
            long[] shared = page < pages.length ? pages[page] : null;
            if (next[page] == null)
                next[page] = new long[PAGE_WORDS];
            else if (next[page] == shared)
                next[page] = shared.clone();
            return next[page];
        }

        LiveBits done()
        {
            return next == pages ? LiveBits.this : new LiveBits(next, nextCount);
        }
    }
}
