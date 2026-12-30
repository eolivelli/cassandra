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

package org.apache.cassandra.index.json.space;

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class ParseBoundsTest
{
    @Test
    public void testTree()
    {
        ParseBounds small = ParseBounds.smallReferences();
        // a short text: bounded by its bytes
        assertThat(small.tree(1_000, 100_000)).isEqualTo(32 * 1_000);
        // a long one: by its bytes and the values it can have
        assertThat(small.tree(4_000_000, 100_000)).isEqualTo(6 * 4_000_000L + 200 * 100_000L);

        ParseBounds large = ParseBounds.largeReferences();
        assertThat(large.tree(1_000, 100_000)).isEqualTo(38 * 1_000);
        assertThat(large.tree(4_000_000, 100_000)).isEqualTo(6 * 4_000_000L + 280 * 100_000L);

        assertThat(ParseBounds.NODE.tree(1_000, 100_000)).isIn(32_000L, 38_000L);
    }

    @Test
    public void testDescription()
    {
        ParseBounds small = ParseBounds.smallReferences();
        // the values are bounded by half the text
        assertThat(small.description(1_000, 10_000, 100_000, 64))
        .isEqualTo(3 * 1_000 + 780 * 500 + 280 * 500 + 12_000 + 200 * 64);
        // and by the limits
        assertThat(small.description(4_000_000, 10_000, 100_000, 64))
        .isEqualTo(3 * 4_000_000L + 780 * 10_000L + 280 * 100_000L + 12_000 + 200 * 64);
        assertThat(small.description(4_000_000, 10_000, 100_000, 2))
        .isEqualTo(3 * 4_000_000L + 780 * 10_000L + 280 * 20_000L + 12_000 + 200 * 2);

        ParseBounds large = ParseBounds.largeReferences();
        assertThat(large.description(4_000_000, 10_000, 100_000, 0))
        .isEqualTo(3 * 4_000_000L + 1_050 * 10_000L + 14_000);
    }

    @Test
    public void testAnalyzedText()
    {
        ParseBounds small = ParseBounds.smallReferences();
        assertThat(small.analysisBuffers(1_000)).isEqualTo(10 * 1_000);
        // a short text: bounded by its bytes
        assertThat(small.tokens(1_000, 2, 10_000, false)).isEqualTo(75 * 2_000 + 2_000);
        // a long one: by the tokens that are indexed
        assertThat(small.tokens(1_000_000, 2, 10_000, false)).isEqualTo(75 * 10_000 + 2_000_000);
        assertThat(small.tokens(1_000_000, 2, 10_000, true)).isEqualTo(2 * (75 * 10_000 + 2_000_000));
        // without a bound of what the analyzer adds, by the longest tokens
        for (long expansion : new long[]{ Long.MAX_VALUE, Long.MAX_VALUE / 2 })
            assertThat(small.tokens(1_000, expansion, 10_000, false)).isEqualTo((75 + 8_192) * 10_000L);
        assertThat(small.tokens(0, 2, 10_000, false)).isZero();
        assertThat(ParseBounds.largeReferences().tokens(1_000, 2, 10_000, false)).isEqualTo(110 * 2_000 + 2_000);
    }
}
