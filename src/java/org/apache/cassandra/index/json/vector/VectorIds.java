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

import java.util.concurrent.atomic.AtomicLong;

/**
 * Gives the ids of the vectors of one vector index, in all its stores. An id is the boot counter of the index, which no
 * two processes share, above a sequence of this process: it is never used twice, and nothing else is recorded of it.
 * There is one object for the life of the process, also when the stores are closed and opened again.
 */
public final class VectorIds
{
    private static final int SEQUENCE_BITS = 40;
    private static final long MAX_SEQUENCE = (1L << SEQUENCE_BITS) - 1;
    /** An id is positive, as a document has -1 for no vector. */
    private static final long MAX_BOOT_COUNTER = (1L << Long.SIZE - 1 - SEQUENCE_BITS) - 1;

    private final long first;
    private final AtomicLong last;

    public VectorIds(long bootCounter)
    {
        if (bootCounter < 0 || bootCounter > MAX_BOOT_COUNTER)
            throw new IllegalArgumentException("No vector ids for the boot counter " + bootCounter);
        first = bootCounter << SEQUENCE_BITS;
        last = new AtomicLong(first);
    }

    public long next()
    {
        long id = last.incrementAndGet();
        if (id - first > MAX_SEQUENCE)
        {
            last.decrementAndGet();
            throw new IllegalStateException("No vector id is left for this start of the node");
        }
        return id;
    }

    /** @return an id that every id given so far is at most */
    public long highest()
    {
        return last.get();
    }
}
