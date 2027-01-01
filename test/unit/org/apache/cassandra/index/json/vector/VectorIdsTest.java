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

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class VectorIdsTest
{
    @Test
    public void testIdsOfALaterStartAreHigher()
    {
        VectorIds first = new VectorIds(7);
        assertThat(first.highest()).isEqualTo(7L << 40);
        assertThat(first.next()).isEqualTo((7L << 40) + 1);
        assertThat(first.next()).isEqualTo((7L << 40) + 2);
        assertThat(first.highest()).isEqualTo((7L << 40) + 2);
        assertThat(new VectorIds(8).next()).isGreaterThan((7L << 40) + (1L << 40) - 1);
    }

    @Test
    public void testBootCounters()
    {
        assertThat(new VectorIds((1 << 23) - 1).next()).isPositive();
        assertThatThrownBy(() -> new VectorIds(1 << 23)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new VectorIds(-1)).isInstanceOf(IllegalArgumentException.class);
    }
}
