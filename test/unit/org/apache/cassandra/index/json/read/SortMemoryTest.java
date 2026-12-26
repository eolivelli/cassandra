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

package org.apache.cassandra.index.json.read;

import org.junit.Test;

import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexOverloadedException;
import org.apache.cassandra.index.IndexResultTooLargeException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class SortMemoryTest
{
    private static final long KIB = 1024;

    /** A space without waiting. */
    static final class Space implements Index.RowSpace
    {
        private final long capacity;
        private final long maxPerStatement;
        long reserved;

        Space(long capacity, long maxPerStatement)
        {
            this.capacity = capacity;
            this.maxPerStatement = maxPerStatement;
        }

        @Override
        public long reserveUpTo(long min, long wanted)
        {
            long free = capacity - reserved;
            if (free < min)
                return 0;
            long amount = Math.min(free, wanted);
            reserved += amount;
            return amount;
        }

        @Override
        public void reserveAnyway(long bytes)
        {
            reserved += bytes;
        }

        @Override
        public void release(long bytes)
        {
            reserved -= bytes;
        }

        @Override
        public long maxPerStatement()
        {
            return maxPerStatement;
        }

        @Override
        public long maxWaitNanos()
        {
            return 0;
        }

        @Override
        public String name()
        {
            return "search_space";
        }
    }

    @Test
    public void testLimitOfAStatement()
    {
        Space space = new Space(10_000 * KIB, 1000 * KIB);
        try (SortMemory memory = new SortMemory(space))
        {
            memory.add(999 * KIB);
            memory.add(KIB);
            assertThat(memory.free()).isZero();
            assertThatThrownBy(() -> memory.add(1)).isInstanceOf(IndexResultTooLargeException.class)
                                                   .hasMessageContaining("search_merge_space");
            memory.remove(KIB);
            memory.add(1);
            assertThat(space.reserved).isBetween(999 * KIB + 1, 1500 * KIB);
        }
        assertThat(space.reserved).isZero();
    }

    @Test
    public void testLimitOfTheNode()
    {
        Space space = new Space(1000 * KIB, 800 * KIB);
        try (SortMemory first = new SortMemory(space); SortMemory second = new SortMemory(space))
        {
            first.add(700 * KIB);
            assertThatThrownBy(() -> second.add(400 * KIB)).isInstanceOf(IndexOverloadedException.class);
            assertThatThrownBy(() -> new SortMemory(space)).isInstanceOf(OverloadedException.class)
                                                           .hasMessageContaining("json_index.search_space");
        }
        assertThat(space.reserved).isZero();
        new SortMemory(space).close();
    }
}
