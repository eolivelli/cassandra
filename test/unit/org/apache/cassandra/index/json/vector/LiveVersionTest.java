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

import java.util.BitSet;
import java.util.List;
import java.util.Random;

import org.junit.Test;

import io.github.jbellis.jvector.util.Bits;

import static org.apache.cassandra.index.json.vector.LiveVersion.position;
import static org.assertj.core.api.Assertions.assertThat;

public class LiveVersionTest
{
    private static final long[] NONE = {};
    private static final long PAGE_BYTES = 16 + 512;

    @Test
    public void testVersionsAreThoseOfTheirChanges()
    {
        int[] sizes = { 1, 4096, 4097, 20_000 };
        Random random = new Random(3);
        BitSet[] expected = new BitSet[sizes.length];
        for (int s = 0; s < sizes.length; s++)
            expected[s] = new BitSet();
        LiveVersion version = LiveVersion.empty(sizes);
        for (int step = 0; step < 50; step++)
        {
            LiveVersion previous = version;
            BitSet[] before = new BitSet[sizes.length];
            for (int s = 0; s < sizes.length; s++)
                before[s] = (BitSet) expected[s].clone();

            long[] cleared = new long[random.nextInt(100)];
            long[] set = new long[random.nextInt(200)];
            for (int i = 0; i < cleared.length; i++)
                cleared[i] = randomPosition(random, sizes);
            for (int i = 0; i < set.length; i++)
                set[i] = randomPosition(random, sizes);
            for (long position : cleared)
                expected[(int) (position >>> 32)].clear((int) position);
            for (long position : set)
                expected[(int) (position >>> 32)].set((int) position);

            version = version.with(cleared, set);
            assertBits(version, sizes, expected);
            assertBits(previous, sizes, before);
        }
    }

    private static long randomPosition(Random random, int[] sizes)
    {
        int segment = random.nextInt(sizes.length);
        return position(segment, random.nextInt(sizes[segment]));
    }

    private static void assertBits(LiveVersion version, int[] sizes, BitSet[] expected)
    {
        for (int s = 0; s < sizes.length; s++)
        {
            Bits bits = version.bits(s);
            BitSet actual = new BitSet();
            for (int i = 0; i < sizes[s]; i++)
                actual.set(i, bits.get(i));
            assertThat(actual).isEqualTo(expected[s]);
        }
    }

    @Test
    public void testNextVersionSharesWhatDidNotChange()
    {
        // 25 pages and 3 pages
        LiveVersion first = LiveVersion.empty(100_000, 10_000);
        long tables = 16 + 8 + (16 + 25 * 4 + 4) + (16 + 3 * 4 + 4);
        assertThat(LiveVersion.bytes(List.of(first))).isEqualTo(tables + 28 * PAGE_BYTES);
        // two bits of one page, and one of another of the same segment
        LiveVersion second = first.with(NONE, new long[]{ position(0, 5), position(0, 4095), position(0, 4096) });
        assertThat(LiveVersion.bytes(List.of(first, second)) - LiveVersion.bytes(List.of(first)))
        .isEqualTo(2 * PAGE_BYTES + (16 + 25 * 4 + 4) + 16 + 8);
        // no change
        assertThat(LiveVersion.bytes(List.of(first, first.with(NONE, NONE))) - LiveVersion.bytes(List.of(first)))
        .isEqualTo(16 + 8);
    }
}
