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
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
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
 * {@code .hgrm} percentile distribution per op type — plus, for mixed runs, per SEARCH query shape
 * (HdrHistogram's standard format, milliseconds).
 */
public final class Report
{
    public static final String COORDINATED_OMISSION_NOTE =
        "Latencies are service times: the rate-limiter acquire happens outside the timed section, so queueing" +
        " delay near saturation is not attributed to operations (coordinated omission understates high percentiles).";

    private static final double[] PERCENTILES = { 50, 75, 90, 95, 99, 99.9, 99.99, 100 };
    private static final DateTimeFormatter TS =
        DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss-SSS").withZone(ZoneOffset.UTC);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final ObjectNode root;
    private final RunResult result;
    private final String phase;
    private final String engine;
    private final String workload;
    private final String timestamp;

    public Report(String phase, String engine, String workload, Map<String, Object> config, RunResult result)
    {
        this.result = result;
        this.phase = phase;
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
            ObjectNode op = ops.putObject(t.label);
            fillOpStats(op, count, result.errors.get(t), result.histograms.get(t));
            // per-query-shape breakdown alongside the (multimodal) aggregate SEARCH histogram
            if (t == OpType.SEARCH && !result.searchShapeCounts.isEmpty())
            {
                ObjectNode shapes = op.putObject("shapes");
                for (String shape : result.searchShapeCounts.keySet())
                    fillOpStats(shapes.putObject(shape),
                                result.searchShapeCounts.get(shape),
                                result.searchShapeErrors.get(shape),
                                result.searchShapeHistograms.get(shape));
            }
        }
    }

    private void fillOpStats(ObjectNode op, long count, long errors, Histogram h)
    {
        op.put("count", count);
        op.put("errors", errors);
        op.put("opsPerSec", round3(count / Math.max(result.measuredSeconds, 1e-9)));
        ObjectNode lat = op.putObject("latencyMs");
        lat.put("mean", round3(h.getMean() / 1000.0));
        for (double p : PERCENTILES)
            lat.put(percentileKey(p), round3(h.getValueAtPercentile(p) / 1000.0));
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
        out.printf("%-26s %10s %10s %8s %9s %9s %9s %9s %9s%n",
                   "op", "count", "ops/s", "errors", "p50ms", "p90ms", "p99ms", "p99.9ms", "maxms");
        for (OpType t : OpType.values())
        {
            long count = result.counts.get(t);
            long errors = result.errors.get(t);
            if (count == 0 && errors == 0)
                continue;
            printTextRow(out, t.label, count, errors, result.histograms.get(t));
            // per-shape rows under the (multimodal) aggregate SEARCH row
            if (t == OpType.SEARCH)
                for (String shape : result.searchShapeCounts.keySet())
                    printTextRow(out, "  search/" + shape, result.searchShapeCounts.get(shape),
                                 result.searchShapeErrors.get(shape), result.searchShapeHistograms.get(shape));
        }
        out.println();
    }

    private void printTextRow(PrintStream out, String label, long count, long errors, Histogram h)
    {
        out.printf("%-26s %10d %10.1f %8d %9.3f %9.3f %9.3f %9.3f %9.3f%n",
                   label, count, count / Math.max(result.measuredSeconds, 1e-9), errors,
                   h.getValueAtPercentile(50) / 1000.0,
                   h.getValueAtPercentile(90) / 1000.0,
                   h.getValueAtPercentile(99) / 1000.0,
                   h.getValueAtPercentile(99.9) / 1000.0,
                   h.getMaxValue() / 1000.0);
    }

    /**
     * Writes report JSON + per-op (and per-search-shape) .hgrm files into {@code reportDir}; returns the
     * JSON path. The basename carries phase, engine, workload and a millisecond UTC timestamp; if it still
     * collides with an existing report (CREATE_NEW detects it), a -1/-2/... suffix is appended instead of
     * silently truncating the older report.
     */
    public Path write(Path reportDir) throws IOException
    {
        Files.createDirectories(reportDir);
        String stem = String.format("report-%s-%s-%s-%s", phase, engine, workload, timestamp);
        for (int attempt = 0; ; attempt++)
        {
            String base = attempt == 0 ? stem : stem + '-' + attempt;
            Path json = reportDir.resolve(base + ".json");
            try
            {
                Files.write(json, MAPPER.writerWithDefaultPrettyPrinter().writeValueAsBytes(root),
                            StandardOpenOption.CREATE_NEW);
            }
            catch (FileAlreadyExistsException e)
            {
                continue;
            }
            for (OpType t : OpType.values())
            {
                if (result.counts.get(t) == 0)
                    continue;
                writeHgrm(reportDir.resolve(base + "-" + t.label + ".hgrm"), result.histograms.get(t));
            }
            for (Map.Entry<String, Histogram> shape : result.searchShapeHistograms.entrySet())
            {
                if (result.searchShapeCounts.get(shape.getKey()) == 0)
                    continue;
                writeHgrm(reportDir.resolve(base + "-search-" + shape.getKey() + ".hgrm"), shape.getValue());
            }
            return json;
        }
    }

    private static void writeHgrm(Path file, Histogram histogram) throws IOException
    {
        try (PrintStream ps = new PrintStream(Files.newOutputStream(file), false, StandardCharsets.UTF_8))
        {
            // scale microseconds recorded values down to milliseconds in the output
            histogram.outputPercentileDistribution(ps, 1000.0);
        }
    }
}
