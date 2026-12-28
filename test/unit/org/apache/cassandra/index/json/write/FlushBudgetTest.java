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

import java.util.concurrent.TimeUnit;

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class FlushBudgetTest
{
    private static final long START = -100;

    private static long seconds(long seconds)
    {
        return TimeUnit.SECONDS.toNanos(seconds);
    }

    @Test
    public void testShardsLeaveTheRecordItsPart()
    {
        // the default: 25 s for a long wait, a third of 30 s plus 10 s for the others
        assertThat(new FlushBudget(START, seconds(30), true).shardsDeadline()).isEqualTo(START + seconds(25));
        assertThat(new FlushBudget(START, seconds(30), false).shardsDeadline()).isEqualTo(START + seconds(20));
        // the smallest setting: the record keeps its part from both
        assertThat(new FlushBudget(START, seconds(15), true).shardsDeadline()).isEqualTo(START + seconds(10));
        assertThat(new FlushBudget(START, seconds(15), false).shardsDeadline()).isEqualTo(START + seconds(10));
        // a long total: the short wait stays at a third plus 10 s
        assertThat(new FlushBudget(START, seconds(90), false).shardsDeadline()).isEqualTo(START + seconds(40));
        // the longest wait of any flush
        assertThat(FlushBudget.longestShardsNanos(seconds(30))).isEqualTo(seconds(25));
        assertThat(new FlushBudget(START, seconds(30), true).isLongWait()).isTrue();
        assertThat(new FlushBudget(START, seconds(30), false).isLongWait()).isFalse();
    }

    @Test
    public void testRecordHasItsPartOrOneSecondAfterAParkedWrite()
    {
        long start = START + seconds(3);
        assertThat(FlushBudget.recordDeadline(start, Long.MAX_VALUE)).isEqualTo(start + seconds(5));
        assertThat(FlushBudget.recordDeadline(start, start)).isEqualTo(start + seconds(1));
        assertThat(FlushBudget.recordDeadline(start, start + seconds(2))).isEqualTo(start + seconds(3));
        assertThat(FlushBudget.recordDeadline(start, start + seconds(4) + 1)).isEqualTo(start + seconds(5));
    }
}
