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
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

import org.HdrHistogram.Histogram;
import org.HdrHistogram.Recorder;

/**
 * One HdrHistogram {@link Recorder} (up to 60 s, 3 significant digits, microsecond units) plus success/error
 * counters per {@link OpType}. SEARCH ops are additionally recorded per query shape (the workload's
 * {@code searchName}): the aggregate SEARCH histogram mixes shapes with very different cost profiles
 * (e.g. facet-histogram vs facet-terms) and is multimodal — the per-shape histograms are the
 * interpretable ones.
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
    private final ConcurrentHashMap<String, PerOp> searchShapes = new ConcurrentHashMap<>();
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
        record(type, null, latencyNanos);
    }

    /** records the op; for SEARCH also records under the per-shape recorder for {@code searchShape} (if non-null) */
    public void record(OpType type, String searchShape, long latencyNanos)
    {
        long micros = Math.min(Math.max(latencyNanos / 1000L, 1L), MAX_TRACKABLE_MICROS);
        PerOp op = ops.get(type);
        op.recorder.recordValue(micros);
        op.count.increment();
        if (searchShape != null)
        {
            PerOp shape = shapeOf(searchShape);
            shape.recorder.recordValue(micros);
            shape.count.increment();
        }
    }

    public void error(OpType type, Throwable t)
    {
        error(type, null, t);
    }

    public void error(OpType type, String searchShape, Throwable t)
    {
        ops.get(type).errors.increment();
        if (searchShape != null)
            shapeOf(searchShape).errors.increment();
        if (loggedErrors.incrementAndGet() <= MAX_LOGGED_ERRORS)
        {
            System.err.println("perf-parity: " + type.label +
                               (searchShape == null ? "" : " (" + searchShape + ')') + " operation failed: " + t);
            t.printStackTrace(System.err);
        }
    }

    public PerOp shapeOf(String searchShape)
    {
        return searchShapes.computeIfAbsent(searchShape, s -> new PerOp());
    }

    /** the search shapes seen so far, sorted by name (deterministic report order) */
    public Set<String> searchShapeNames()
    {
        return new TreeMap<>(searchShapes).keySet();
    }

    /** Drains and returns everything recorded for the op type since the last snapshot (microsecond values). */
    public Histogram snapshot(OpType type)
    {
        return ops.get(type).recorder.getIntervalHistogram();
    }

    /** Drains and returns everything recorded for the search shape since the last snapshot (microsecond values). */
    public Histogram snapshotShape(String searchShape)
    {
        return shapeOf(searchShape).recorder.getIntervalHistogram();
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
