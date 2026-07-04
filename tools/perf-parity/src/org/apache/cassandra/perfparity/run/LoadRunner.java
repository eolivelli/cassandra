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

package org.apache.cassandra.perfparity.run;

import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import com.google.common.util.concurrent.RateLimiter;

import org.apache.cassandra.perfparity.engine.EngineClient;

/**
 * Populates rows [0, rows) at a bounded rate: a Guava {@link RateLimiter} is shared by all worker threads,
 * and acquired OUTSIDE the timed section (see {@link Metrics} for the coordinated-omission caveat).
 */
public final class LoadRunner
{
    private LoadRunner()
    {
    }

    public static RunResult run(EngineClient client, long rows, double rate, int threads, PrintStream out)
        throws Exception
    {
        Metrics metrics = new Metrics();
        RateLimiter limiter = RateLimiter.create(rate);
        AtomicLong next = new AtomicLong();
        AtomicReference<Throwable> fatal = new AtomicReference<>();

        long startNanos = System.nanoTime();
        ProgressPrinter progress = new ProgressPrinter(out, "load", metrics, startNanos);
        List<Thread> workers = new ArrayList<>();
        for (int w = 0; w < threads; w++)
        {
            Thread t = new Thread(() -> {
                while (fatal.get() == null)
                {
                    long id = next.getAndIncrement();
                    if (id >= rows)
                        break;
                    limiter.acquire();
                    long t0 = System.nanoTime();
                    try
                    {
                        client.write(id);
                        metrics.record(OpType.WRITE, System.nanoTime() - t0);
                    }
                    catch (Throwable e)
                    {
                        metrics.error(OpType.WRITE, e);
                    }
                }
            }, "perf-parity-load-" + w);
            t.setDaemon(true);
            workers.add(t);
            t.start();
        }
        for (Thread t : workers)
            t.join();
        progress.stop();
        if (fatal.get() != null)
            throw new RuntimeException(fatal.get());

        client.finishLoad();
        double seconds = (System.nanoTime() - startNanos) / 1e9;
        return new RunResult(metrics, seconds, 0);
    }
}
