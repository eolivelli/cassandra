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

/**
 * What is measured, on tables without a JSON index.
 */
public enum BenchmarkWorkload
{
    /** Writes at the highest rate, without compactions: the write path. */
    SATURATED_WRITE(true, 64, 60, 90),
    /** Writes at a given rate, with compactions: the CPU time of the node per write. */
    FIXED_RATE_WRITE(true, 64, 60, 600),
    /** The highest rate of writes that the compactions follow: an absolute figure. */
    HELD_RATE(true, 0, 60, 3600),
    /** {@code n = ? LIMIT 100} on a SAI index. */
    SAI_QUERY(false, 32, 45, 75),
    /** {@code token(id) > ? LIMIT 100}. */
    RANGE_READ(false, 32, 45, 75),
    /** Major compaction of a kept set of sstables, without a throughput limit. */
    MAJOR_COMPACTION(false, 0, 0, 0);

    final boolean writes;
    final int threads;
    final int warmup;
    final int duration;

    BenchmarkWorkload(boolean writes, int threads, int warmup, int duration)
    {
        this.writes = writes;
        this.threads = threads;
        this.warmup = warmup;
        this.duration = duration;
    }

    boolean reads()
    {
        return this == SAI_QUERY || this == RANGE_READ;
    }
}
