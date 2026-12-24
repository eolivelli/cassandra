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

package org.apache.cassandra.index.json.write;

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class EpochCountsTest
{
    @Test
    public void testCountsByEpoch()
    {
        EpochCounts counts = new EpochCounts();
        assertThat(counts.anyUpTo(Long.MAX_VALUE)).isFalse();
        // more epochs than the first array holds
        for (long epoch = 1; epoch <= 10; epoch++)
        {
            counts.add(epoch);
            counts.add(epoch);
        }
        counts.add(0);
        assertThat(counts.count(0)).isZero();
        assertThat(counts.count(7)).isEqualTo(2);
        assertThat(counts.anyUpTo(1)).isTrue();

        assertThat(counts.remove(1)).isTrue();
        assertThat(counts.anyUpTo(1)).isTrue();
        assertThat(counts.remove(1)).isTrue();
        assertThat(counts.anyUpTo(1)).isFalse();
        assertThat(counts.anyUpTo(2)).isTrue();
        assertThat(counts.count(10)).isEqualTo(2);
        assertThat(counts.remove(0)).isTrue();

        for (long epoch = 2; epoch <= 10; epoch++)
        {
            counts.remove(epoch);
            counts.remove(epoch);
        }
        assertThat(counts.anyUpTo(Long.MAX_VALUE)).isFalse();
        assertThat(counts.remove(3)).isFalse();
        assertThat(counts.anyUpTo(Long.MAX_VALUE)).isFalse();
    }
}
