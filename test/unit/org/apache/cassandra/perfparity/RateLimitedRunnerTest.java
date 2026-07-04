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
import static org.junit.Assert.fail;

public class RateLimitedRunnerTest
{
    /** in-memory engine: counts ops, remembers written ids */
    private static class FakeClient implements EngineClient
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
        // measured mix within 3% of requested (~4 sigma at n=2000 — tolerance chosen to keep flake rate negligible)
        assertEquals(0.20, result.counts.get(OpType.WRITE) / (double) total, 0.03);
        assertEquals(0.40, result.counts.get(OpType.READ) / (double) total, 0.03);
        assertEquals(0.40, result.counts.get(OpType.SEARCH) / (double) total, 0.03);

        // per-shape SEARCH breakdown: every shape of the workload saw traffic (round-robin), and the shape
        // counts partition the aggregate SEARCH count
        assertEquals(workload.searchCount(), result.searchShapeCounts.size());
        long shapeSum = 0;
        for (String shape : result.searchShapeCounts.keySet())
        {
            long c = result.searchShapeCounts.get(shape);
            assertTrue("no traffic for shape " + shape, c > 0);
            assertEquals(c, result.searchShapeHistograms.get(shape).getTotalCount());
            shapeSum += c;
        }
        assertEquals((long) result.counts.get(OpType.SEARCH), shapeSum);
    }

    @Test
    public void testLoadAbortsAfterConsecutiveFailures() throws Exception
    {
        EngineClient broken = new FakeClient()
        {
            @Override
            public void write(long id)
            {
                throw new IllegalStateException("connection refused (simulated)");
            }
        };
        long start = System.nanoTime();
        try
        {
            LoadRunner.run(broken, 10_000_000, 1_000_000.0, 4, sink());
            fail("expected the load to abort fail-fast against a dead engine");
        }
        catch (RuntimeException e)
        {
            assertTrue("unexpected failure: " + e.getCause(),
                       e.getCause().getMessage().contains("consecutive write failures"));
        }
        // fail-fast: nowhere near the 10M rows were attempted
        assertTrue("load did not abort promptly", (System.nanoTime() - start) / 1e9 < 30);
    }

    @Test
    public void testWarmupOpsExcludedFromHistograms() throws Exception
    {
        FakeClient client = new FakeClient();
        client.write(0);
        Workload workload = Workload.create("text", new DataGenerator(42), false);
        // 1s warmup then stop after 50 measured ops at a rate high enough that warmup sees traffic
        long wallStart = System.nanoTime();
        RunResult result = MixedRunner.run(client, workload, 1, MixScheduler.parse("reads=1"), 500.0, 2,
                                           0, 50, 1, 42, sink());
        double wallSeconds = (System.nanoTime() - wallStart) / 1e9;
        assertTrue("expected warmup ops to be counted separately", result.warmupOps > 0);
        long measured = result.counts.get(OpType.READ);
        assertTrue(measured >= 50);
        assertEquals(measured, result.histograms.get(OpType.READ).getTotalCount());
        // the throughput window (measuredSeconds) starts AFTER warmup: the run took >= 1s of warmup plus
        // the measured window, so measuredSeconds must be at least ~1s shorter than the wall time
        assertTrue("measuredSeconds " + result.measuredSeconds + " should exclude the 1s warmup (wall " +
                   wallSeconds + "s)", result.measuredSeconds <= wallSeconds - 0.9);
        assertTrue(result.measuredSeconds > 0);
    }
}
