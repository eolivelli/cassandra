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
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

import com.google.common.util.concurrent.RateLimiter;

import org.apache.cassandra.perfparity.engine.EngineClient;
import org.apache.cassandra.perfparity.workload.Workload;

/**
 * Mixed phase: writes (50% overwrite of a random existing id, 50% append of a new id), point reads by random
 * id, and searches drawn round-robin from the workload's query set — proportions from a {@link MixScheduler},
 * globally paced by one shared Guava {@link RateLimiter} (acquired outside the timed section).
 *
 * <p>Ops executed during the first {@code warmupSeconds} are counted separately and EXCLUDED from histograms
 * and throughput (JVM/driver/page-cache warmup). The run then lasts {@code durationSeconds} or, if
 * {@code targetOps > 0}, until that many measured ops completed.
 */
public final class MixedRunner
{
    private MixedRunner()
    {
    }

    public static RunResult run(EngineClient client,
                                Workload workload,
                                long rows,
                                MixScheduler mix,
                                double rate,
                                int threads,
                                long durationSeconds,
                                long targetOps,
                                long warmupSeconds,
                                long seed,
                                PrintStream out)
        throws Exception
    {
        if (rows <= 0)
            throw new IllegalArgumentException("--rows must be > 0 (the id space loaded by the load phase)");

        Metrics metrics = new Metrics();
        LongAdder warmupOps = new LongAdder();
        RateLimiter limiter = RateLimiter.create(rate);
        AtomicLong nextNewId = new AtomicLong(rows);
        AtomicLong searchRoundRobin = new AtomicLong();
        AtomicLong measured = new AtomicLong();

        long startNanos = System.nanoTime();
        long warmupEndNanos = startNanos + TimeUnit.SECONDS.toNanos(warmupSeconds);
        long deadlineNanos = targetOps > 0 ? Long.MAX_VALUE
                                           : warmupEndNanos + TimeUnit.SECONDS.toNanos(durationSeconds);

        ProgressPrinter progress = new ProgressPrinter(out, "run", metrics, startNanos);
        List<Thread> workers = new ArrayList<>();
        for (int w = 0; w < threads; w++)
        {
            SplittableRandom rnd = new SplittableRandom(seed * 31 + w);
            Thread t = new Thread(() -> {
                while (true)
                {
                    long now = System.nanoTime();
                    if (now >= deadlineNanos)
                        break;
                    if (targetOps > 0 && measured.get() >= targetOps)
                        break;
                    limiter.acquire();

                    OpType op = mix.pick(rnd);
                    int queryIndex = op == OpType.SEARCH
                                     ? (int) (searchRoundRobin.getAndIncrement() % workload.searchCount())
                                     : -1;
                    String shape = queryIndex >= 0 ? workload.searchName(queryIndex) : null;
                    boolean warm = System.nanoTime() < warmupEndNanos;
                    long t0 = System.nanoTime();
                    try
                    {
                        execute(client, op, rnd, rows, nextNewId, queryIndex);
                        long latency = System.nanoTime() - t0;
                        if (warm)
                        {
                            warmupOps.increment();
                        }
                        else
                        {
                            metrics.record(op, shape, latency);
                            measured.incrementAndGet();
                        }
                    }
                    catch (Throwable e)
                    {
                        if (warm)
                        {
                            warmupOps.increment();
                        }
                        else
                        {
                            metrics.error(op, shape, e);
                            measured.incrementAndGet(); // failed attempts count towards --ops so errors can't hang the run
                        }
                    }
                }
            }, "perf-parity-run-" + w);
            t.setDaemon(true);
            workers.add(t);
            t.start();
        }
        for (Thread t : workers)
            t.join();
        progress.stop();

        long endNanos = System.nanoTime();
        double measuredSeconds = (endNanos - Math.min(Math.max(startNanos, warmupEndNanos), endNanos)) / 1e9;
        return new RunResult(metrics, measuredSeconds, warmupOps.sum());
    }

    private static void execute(EngineClient client,
                                OpType op,
                                SplittableRandom rnd,
                                long rows,
                                AtomicLong nextNewId,
                                int queryIndex)
        throws Exception
    {
        switch (op)
        {
            case WRITE:
            {
                long id = rnd.nextBoolean() ? rnd.nextLong(rows) : nextNewId.getAndIncrement();
                client.write(id);
                break;
            }
            case READ:
            {
                client.readById(rnd.nextLong(nextNewId.get()));
                break;
            }
            case SEARCH:
            {
                client.search(queryIndex, rnd);
                break;
            }
            default:
                throw new AssertionError();
        }
    }
}
