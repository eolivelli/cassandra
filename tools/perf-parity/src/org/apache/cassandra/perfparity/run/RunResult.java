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
import java.util.LinkedHashMap;
import java.util.Map;

import org.HdrHistogram.Histogram;

/**
 * Outcome of a load or mixed phase: per-op-type counts/errors/histograms over the measured window, plus —
 * for mixed phases — the same triple per SEARCH query shape (keyed by the workload's {@code searchName},
 * sorted; the aggregate SEARCH histogram is multimodal across shapes).
 */
public final class RunResult
{
    public final EnumMap<OpType, Histogram> histograms = new EnumMap<>(OpType.class);
    public final EnumMap<OpType, Long> counts = new EnumMap<>(OpType.class);
    public final EnumMap<OpType, Long> errors = new EnumMap<>(OpType.class);
    public final Map<String, Histogram> searchShapeHistograms = new LinkedHashMap<>();
    public final Map<String, Long> searchShapeCounts = new LinkedHashMap<>();
    public final Map<String, Long> searchShapeErrors = new LinkedHashMap<>();
    public final double measuredSeconds;
    public final long warmupOps;

    RunResult(Metrics metrics, double measuredSeconds, long warmupOps)
    {
        this.measuredSeconds = measuredSeconds;
        this.warmupOps = warmupOps;
        for (OpType t : OpType.values())
        {
            histograms.put(t, metrics.snapshot(t));
            counts.put(t, metrics.of(t).count());
            errors.put(t, metrics.of(t).errors());
        }
        for (String shape : metrics.searchShapeNames())
        {
            searchShapeHistograms.put(shape, metrics.snapshotShape(shape));
            searchShapeCounts.put(shape, metrics.shapeOf(shape).count());
            searchShapeErrors.put(shape, metrics.shapeOf(shape).errors());
        }
    }

    public long totalOps()
    {
        long sum = 0;
        for (long c : counts.values())
            sum += c;
        return sum;
    }

    public long totalErrors()
    {
        long sum = 0;
        for (long e : errors.values())
            sum += e;
        return sum;
    }

    /** measured errors / measured attempts (an attempt is a completed or failed op) */
    public double errorRate()
    {
        long attempts = totalOps() + totalErrors();
        return attempts == 0 ? 0.0 : (double) totalErrors() / attempts;
    }
}
