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

import java.util.function.IntToLongFunction;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class CompactionBacklogTest
{
    private static final int SECONDS = 1000;
    private static final long WRITTEN = 1_000_000;

    private static CompactionBacklog backlog(int until, IntToLongFunction pendingBytes)
    {
        CompactionBacklog backlog = new CompactionBacklog(SECONDS, WRITTEN);
        for (int second = 1; second <= until; second++)
            backlog.add(new CompactionBacklog.Sample(second, pendingBytes.applyAsLong(second), 1, 1));
        return backlog;
    }

    @Test
    public void testNodeKeepsUp()
    {
        assertFalse(backlog(SECONDS, second -> 0).grows());
        assertFalse("start on an empty table", backlog(SECONDS, second -> Math.min(second, 300) * WRITTEN).grows());
        assertFalse("compactions that start and end", backlog(SECONDS, second -> second % 50 * WRITTEN).grows());
        assertFalse("falling", backlog(SECONDS, second -> (SECONDS - second) * WRITTEN).grows());
        assertFalse("growth below the limit", backlog(SECONDS, second -> (long) (0.09 * second * WRITTEN)).grows());
    }

    /** One pending compaction all the time, that has more and more to read. */
    @Test
    public void testNodeFallsBehind()
    {
        assertTrue(backlog(SECONDS, second -> (long) (0.11 * second * WRITTEN)).grows());
        assertTrue("after a quiet start", backlog(SECONDS, second -> Math.max(0, second - 600) * WRITTEN).grows());
        assertEquals(WRITTEN, backlog(SECONDS, second -> second * WRITTEN).growthPerSecond(0, SECONDS), 0.001);
    }

    @Test
    public void testLoadEndsEarlyOnlyWhenClearlyBehind()
    {
        IntToLongFunction behind = second -> (long) second * second * WRITTEN / 100;
        assertFalse("first half", backlog(500, behind).isClearlyBehind());
        assertTrue(backlog(800, behind).isClearlyBehind());

        assertFalse("one compaction", backlog(800, second -> second > 740 ? 1000 * WRITTEN : 0).isClearlyBehind());
        assertFalse("steady", backlog(800, second -> 1000 * WRITTEN).isClearlyBehind());
        assertFalse("small", backlog(800, second -> second > 500 ? 100 * WRITTEN : 0).isClearlyBehind());
    }
}
