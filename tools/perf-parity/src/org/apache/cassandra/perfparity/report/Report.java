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

package org.apache.cassandra.perfparity.report;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Map;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.HdrHistogram.Histogram;

import org.apache.cassandra.perfparity.run.OpType;
import org.apache.cassandra.perfparity.run.RunResult;

/**
 * Final report: a human-readable aligned table on stdout, a machine-readable JSON file, and one raw
 * {@code .hgrm} percentile distribution per op type (HdrHistogram's standard format, milliseconds).
 */
public final class Report
{
    public static final String COORDINATED_OMISSION_NOTE =
        "Latencies are service times: the rate-limiter acquire happens outside the timed section, so queueing" +
        " delay near saturation is not attributed to operations (coordinated omission understates high percentiles).";

    private static final double[] PERCENTILES = { 50, 75, 90, 95, 99, 99.9, 99.99, 100 };
    private static final DateTimeFormatter TS =
        DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss").withZone(ZoneOffset.UTC);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final ObjectNode root;
    private final RunResult result;
    private final String engine;
    private final String workload;
    private final String timestamp;

    public Report(String phase, String engine, String workload, Map<String, Object> config, RunResult result)
    {
        this.result = result;
        this.engine = engine;
        this.workload = workload;
        this.timestamp = TS.format(Instant.now());

        root = MAPPER.createObjectNode();
        root.put("tool", "perf-parity");
        root.put("phase", phase);
        root.put("engine", engine);
        root.put("workload", workload);
        root.put("timestampUtc", Instant.now().toString());
        root.put("coordinatedOmissionNote", COORDINATED_OMISSION_NOTE);
        ObjectNode conf = root.putObject("config");
        for (Map.Entry<String, Object> e : config.entrySet())
            conf.put(e.getKey(), String.valueOf(e.getValue()));
        root.put("measuredSeconds", round3(result.measuredSeconds));
        root.put("warmupOps", result.warmupOps);
        root.put("totalOps", result.totalOps());
        root.put("totalErrors", result.totalErrors());
        root.put("errorRate", round6(result.errorRate()));

        ObjectNode ops = root.putObject("ops");
        for (OpType t : OpType.values())
        {
            long count = result.counts.get(t);
            if (count == 0 && result.errors.get(t) == 0)
                continue;
            Histogram h = result.histograms.get(t);
            ObjectNode op = ops.putObject(t.label);
            op.put("count", count);
            op.put("errors", result.errors.get(t));
            op.put("opsPerSec", round3(count / Math.max(result.measuredSeconds, 1e-9)));
            ObjectNode lat = op.putObject("latencyMs");
            lat.put("mean", round3(h.getMean() / 1000.0));
            for (double p : PERCENTILES)
                lat.put(percentileKey(p), round3(h.getValueAtPercentile(p) / 1000.0));
        }
    }

    private static String percentileKey(double p)
    {
        return p == 100 ? "max" : ("p" + (p == Math.floor(p) ? String.valueOf((long) p) : String.valueOf(p).replace(".", "_")));
    }

    private static double round3(double v)
    {
        return Math.round(v * 1000.0) / 1000.0;
    }

    private static double round6(double v)
    {
        return Math.round(v * 1_000_000.0) / 1_000_000.0;
    }

    public ObjectNode json()
    {
        return root;
    }

    public void printText(PrintStream out)
    {
        out.println();
        out.printf("perf-parity %s report — engine=%s workload=%s measured=%.1fs warmupOps=%d%n",
                   root.get("phase").asText(), engine, workload, result.measuredSeconds, result.warmupOps);
        out.println("note: " + COORDINATED_OMISSION_NOTE);
        out.printf("%-8s %10s %10s %8s %9s %9s %9s %9s %9s%n",
                   "op", "count", "ops/s", "errors", "p50ms", "p90ms", "p99ms", "p99.9ms", "maxms");
        for (OpType t : OpType.values())
        {
            long count = result.counts.get(t);
            long errors = result.errors.get(t);
            if (count == 0 && errors == 0)
                continue;
            Histogram h = result.histograms.get(t);
            out.printf("%-8s %10d %10.1f %8d %9.3f %9.3f %9.3f %9.3f %9.3f%n",
                       t.label, count, count / Math.max(result.measuredSeconds, 1e-9), errors,
                       h.getValueAtPercentile(50) / 1000.0,
                       h.getValueAtPercentile(90) / 1000.0,
                       h.getValueAtPercentile(99) / 1000.0,
                       h.getValueAtPercentile(99.9) / 1000.0,
                       h.getMaxValue() / 1000.0);
        }
        out.println();
    }

    /** Writes report JSON + per-op .hgrm files into {@code reportDir}; returns the JSON path. */
    public Path write(Path reportDir) throws IOException
    {
        Files.createDirectories(reportDir);
        String base = String.format("report-%s-%s-%s", engine, workload, timestamp);
        Path json = reportDir.resolve(base + ".json");
        Files.write(json, MAPPER.writerWithDefaultPrettyPrinter().writeValueAsBytes(root));
        for (OpType t : OpType.values())
        {
            if (result.counts.get(t) == 0)
                continue;
            Path hgrm = reportDir.resolve(base + "-" + t.label + ".hgrm");
            try (PrintStream ps = new PrintStream(Files.newOutputStream(hgrm), false, StandardCharsets.UTF_8))
            {
                // scale microseconds recorded values down to milliseconds in the output
                result.histograms.get(t).outputPercentileDistribution(ps, 1000.0);
            }
        }
        return json;
    }
}
