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

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import org.apache.cassandra.index.json.write.QueueSpace;

/**
 * The reservation that every write of an indexed table makes in the space of the queues of the node, and its release
 * by an indexer thread, under the lock of the space: with the threads of the writes in one table, or each in a table
 * of its own. Run with {@code -t} for the threads.
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 2, time = 2)
@Measurement(iterations = 3, time = 3)
@Fork(value = 1, jvmArgsAppend = "-Xmx256M")
@State(Scope.Benchmark)
public class QueueSpaceBench
{
    /** The heap of a small entry. */
    private static final long ENTRY_BYTES = 256;

    @Param({ "one", "each" })
    public String tables;

    private QueueSpace space;
    private QueueSpace.Share shared;
    private final AtomicInteger registered = new AtomicInteger();

    @Setup(Level.Trial)
    public void setUp()
    {
        space = new QueueSpace(1L << 30);
        shared = space.register("shared", 1 << 20);
    }

    @State(Scope.Thread)
    public static class Writer
    {
        QueueSpace.Share share;

        @Setup(Level.Trial)
        public void setUp(QueueSpaceBench bench)
        {
            if (bench.tables.equals("one"))
                share = bench.shared;
            else
                share = bench.space.register("t" + bench.registered.incrementAndGet(), 1 << 20);
        }
    }

    @Benchmark
    public boolean reserveAndRelease(Writer writer)
    {
        boolean reserved = writer.share.tryReserve(ENTRY_BYTES);
        if (reserved)
            writer.share.release(ENTRY_BYTES);
        return reserved;
    }
}
