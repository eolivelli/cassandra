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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** Prints an interval progress line every 10 s: cumulative measured counts, errors and the interval rate. */
final class ProgressPrinter
{
    static final long INTERVAL_MS = 10_000;

    private final Thread thread;
    private final CountDownLatch stop = new CountDownLatch(1);

    ProgressPrinter(PrintStream out, String phase, Metrics metrics, long startNanos)
    {
        thread = new Thread(() -> {
            long previousTotal = 0;
            long previousNanos = System.nanoTime();
            try
            {
                while (!stop.await(INTERVAL_MS, TimeUnit.MILLISECONDS))
                {
                    long now = System.nanoTime();
                    long total = metrics.totalCount();
                    double intervalRate = (total - previousTotal) / ((now - previousNanos) / 1e9);
                    out.printf("%s %5ds: write=%d read=%d search=%d errors=%d (%.1f measured ops/s)%n",
                               phase,
                               TimeUnit.NANOSECONDS.toSeconds(now - startNanos),
                               metrics.of(OpType.WRITE).count(),
                               metrics.of(OpType.READ).count(),
                               metrics.of(OpType.SEARCH).count(),
                               metrics.totalErrors(),
                               intervalRate);
                    previousTotal = total;
                    previousNanos = now;
                }
            }
            catch (InterruptedException e)
            {
                Thread.currentThread().interrupt();
            }
        }, "perf-parity-progress");
        thread.setDaemon(true);
        thread.start();
    }

    void stop()
    {
        stop.countDown();
        try
        {
            thread.join(1000);
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
        }
    }
}
