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

import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.Random;

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class LiveBitsTest
{
    private static final int PAGE = 4096;

    private static void assertIs(LiveBits bits, BitSet expected)
    {
        BitSet found = new BitSet();
        bits.forEach(found::set);
        assertThat(found).isEqualTo(expected);
        assertThat(bits.count()).isEqualTo(expected.cardinality());
    }

    @Test
    public void testVersionsStayAsTheyWere()
    {
        Random random = new Random(1);
        int size = 3 * PAGE + 17;
        LiveBits bits = LiveBits.NONE;
        BitSet expected = new BitSet();
        List<LiveBits> versions = new ArrayList<>();
        List<BitSet> expectations = new ArrayList<>();
        for (int version = 0; version < 50; version++)
        {
            versions.add(bits);
            expectations.add((BitSet) expected.clone());
            LiveBits.Change change = bits.change();
            for (int i = 0; i < 200; i++)
            {
                int position = random.nextInt(size);
                boolean isSet = random.nextBoolean();
                expected.set(position, isSet);
                if (isSet)
                    change.set(position);
                else
                    change.clear(position);
            }
            bits = change.done();
        }
        for (int i = 0; i < versions.size(); i++)
        {
            assertIs(versions.get(i), expectations.get(i));
            BitSet difference = (BitSet) expectations.get(i).clone();
            difference.xor(expected);
            BitSet found = new BitSet();
            bits.forEachChange(versions.get(i), found::set);
            assertThat(found).isEqualTo(difference);
        }
    }

    @Test
    public void testNothingIsCopiedWithoutAChange()
    {
        LiveBits bits = LiveBits.all(2 * PAGE);
        assertThat(bits.count()).isEqualTo(2 * PAGE);
        LiveBits.Change change = bits.change();
        change.set(5);
        change.clear(2 * PAGE);
        assertThat(change.done()).isSameAs(bits);
        assertThat(bits.get(2 * PAGE - 1)).isTrue();
        assertThat(bits.get(2 * PAGE)).isFalse();
        assertThat(bits.get(Integer.MAX_VALUE)).isFalse();
    }

    @Test
    public void testPagesWithoutABitTakeNoHeap()
    {
        LiveBits.Change change = LiveBits.NONE.change();
        change.set(1000 * PAGE);
        assertThat(change.done().bytes()).isLessThan(10_000);
    }
}
