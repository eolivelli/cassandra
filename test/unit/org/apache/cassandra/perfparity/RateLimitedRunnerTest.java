/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.perfparity;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.Test;

import org.apache.cassandra.perfparity.datagen.DataGenerator;
import org.apache.cassandra.perfparity.engine.EngineClient;
import org.apache.cassandra.perfparity.run.LoadRunner;
import org.apache.cassandra.perfparity.run.MixScheduler;
import org.apache.cassandra.perfparity.run.MixedRunner;
import org.apache.cassandra.perfparity.run.OpType;
import org.apache.cassandra.perfparity.run.RunResult;
import org.apache.cassandra.perfparity.workload.Workload;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class RateLimitedRunnerTest
{
    /** in-memory engine: counts ops, remembers written ids */
    private static final class FakeClient implements EngineClient
    {
        final Set<Long> written = ConcurrentHashMap.newKeySet();
        final AtomicLong writes = new AtomicLong();
        final AtomicLong reads = new AtomicLong();
        final AtomicLong searches = new AtomicLong();

        public String engineName()
        {
            return "fake";
        }

        public void setupSchema()
        {
        }

        public void truncate()
        {
            written.clear();
        }

        public void write(long id)
        {
            writes.incrementAndGet();
            written.add(id);
        }

        public boolean readById(long id)
        {
            reads.incrementAndGet();
            return written.contains(id);
        }

        public void search(int queryIndex, SplittableRandom rnd)
        {
            searches.incrementAndGet();
        }

        public void finishLoad()
        {
        }

        public void close()
        {
        }
    }

    private static PrintStream sink()
    {
        return new PrintStream(new ByteArrayOutputStream());
    }

    @Test
    public void testLoadIsRateLimited() throws Exception
    {
        FakeClient client = new FakeClient();
        long start = System.nanoTime();
        RunResult result = LoadRunner.run(client, 500, 1000.0, 4, sink());
        double elapsed = (System.nanoTime() - start) / 1e9;

        // 500 no-op writes at 1000 ops/s must take at least ~0.5s (pacing), and every id must land exactly once
        assertTrue("500 ops at rate 1000 finished in " + elapsed + "s — rate limiter not engaged", elapsed >= 0.4);
        assertEquals(500, client.writes.get());
        assertEquals(500, client.written.size());
        assertEquals(500L, (long) result.counts.get(OpType.WRITE));
        assertEquals(0, result.totalErrors());
        assertTrue(result.measuredSeconds >= 0.4);
    }

    @Test
    public void testMixedRunExecutesAllOpTypesAndStopsAtOps() throws Exception
    {
        FakeClient client = new FakeClient();
        for (long id = 0; id < 100; id++)
            client.write(id);
        client.writes.set(0);

        Workload workload = Workload.create("text", new DataGenerator(42), false);
        MixScheduler mix = MixScheduler.parse("writes=20,reads=40,searches=40");
        RunResult result = MixedRunner.run(client, workload, 100, mix, 5000.0, 4,
                                           0 /* duration unused */, 2000 /* ops */, 0 /* no warmup */, 42, sink());

        long total = result.totalOps();
        assertTrue("expected ~2000 measured ops, got " + total, total >= 2000 && total < 2000 + 64);
        assertTrue(result.counts.get(OpType.WRITE) > 0);
        assertTrue(result.counts.get(OpType.READ) > 0);
        assertTrue(result.counts.get(OpType.SEARCH) > 0);
        assertEquals(0, result.totalErrors());
        // measured mix within 2% of requested
        assertEquals(0.20, result.counts.get(OpType.WRITE) / (double) total, 0.02);
        assertEquals(0.40, result.counts.get(OpType.READ) / (double) total, 0.02);
        assertEquals(0.40, result.counts.get(OpType.SEARCH) / (double) total, 0.02);
    }

    @Test
    public void testWarmupOpsExcludedFromHistograms() throws Exception
    {
        FakeClient client = new FakeClient();
        client.write(0);
        Workload workload = Workload.create("text", new DataGenerator(42), false);
        // 1s warmup then stop after 50 measured ops at a rate high enough that warmup sees traffic
        RunResult result = MixedRunner.run(client, workload, 1, MixScheduler.parse("reads=1"), 500.0, 2,
                                           0, 50, 1, 42, sink());
        assertTrue("expected warmup ops to be counted separately", result.warmupOps > 0);
        long measured = result.counts.get(OpType.READ);
        assertTrue(measured >= 50);
        assertEquals(measured, result.histograms.get(OpType.READ).getTotalCount());
    }
}
