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

import java.util.EnumMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

import org.HdrHistogram.Histogram;
import org.HdrHistogram.Recorder;

/**
 * One HdrHistogram {@link Recorder} (up to 60 s, 3 significant digits, microsecond units) plus success/error
 * counters per {@link OpType}.
 *
 * <p>Latencies are SERVICE TIMES measured around the request itself; the rate-limiter acquire happens outside
 * the timed section. This understates latency under coordinated omission (queueing delay when the engine can't
 * keep up with the target rate is not attributed to the ops) — reported as a caveat in every report header.
 */
public final class Metrics
{
    /** 60 s ceiling, values above are clamped */
    public static final long MAX_TRACKABLE_MICROS = 60_000_000L;
    private static final int MAX_LOGGED_ERRORS = 5;

    public static final class PerOp
    {
        final Recorder recorder = new Recorder(1, MAX_TRACKABLE_MICROS, 3);
        final LongAdder count = new LongAdder();
        final LongAdder errors = new LongAdder();

        public long count()
        {
            return count.sum();
        }

        public long errors()
        {
            return errors.sum();
        }
    }

    private final EnumMap<OpType, PerOp> ops = new EnumMap<>(OpType.class);
    private final AtomicInteger loggedErrors = new AtomicInteger();

    public Metrics()
    {
        for (OpType t : OpType.values())
            ops.put(t, new PerOp());
    }

    public PerOp of(OpType type)
    {
        return ops.get(type);
    }

    public void record(OpType type, long latencyNanos)
    {
        PerOp op = ops.get(type);
        long micros = Math.min(Math.max(latencyNanos / 1000L, 1L), MAX_TRACKABLE_MICROS);
        op.recorder.recordValue(micros);
        op.count.increment();
    }

    public void error(OpType type, Throwable t)
    {
        ops.get(type).errors.increment();
        if (loggedErrors.incrementAndGet() <= MAX_LOGGED_ERRORS)
        {
            System.err.println("perf-parity: " + type.label + " operation failed: " + t);
            t.printStackTrace(System.err);
        }
    }

    /** Drains and returns everything recorded for the op type since the last snapshot (microsecond values). */
    public Histogram snapshot(OpType type)
    {
        return ops.get(type).recorder.getIntervalHistogram();
    }

    public long totalCount()
    {
        long sum = 0;
        for (PerOp op : ops.values())
            sum += op.count();
        return sum;
    }

    public long totalErrors()
    {
        long sum = 0;
        for (PerOp op : ops.values())
            sum += op.errors();
        return sum;
    }
}
