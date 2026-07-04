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

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.cassandra.perfparity.datagen.DataGenerator;
import org.apache.cassandra.perfparity.engine.CassandraClient;
import org.apache.cassandra.perfparity.engine.EngineClient;
import org.apache.cassandra.perfparity.engine.OpenSearchClient;
import org.apache.cassandra.perfparity.launch.CassandraLauncher;
import org.apache.cassandra.perfparity.launch.OpenSearchLauncher;
import org.apache.cassandra.perfparity.report.Report;
import org.apache.cassandra.perfparity.run.LoadRunner;
import org.apache.cassandra.perfparity.run.MixScheduler;
import org.apache.cassandra.perfparity.run.MixedRunner;
import org.apache.cassandra.perfparity.run.RunResult;
import org.apache.cassandra.perfparity.workload.Workload;

/**
 * perf-parity: compare a single-node Cassandra (this branch's build) against a single-node OpenSearch
 * (Docker) under mixed write / point-read / search workloads. See tools/perf-parity/README.md.
 */
public final class PerfParity
{
    static final double DEFAULT_LOAD_RATE = 500;
    static final double DEFAULT_RUN_RATE = 200;
    static final int DEFAULT_THREADS = 4;
    static final long DEFAULT_SEED = 42;
    static final String DEFAULT_MIX = "writes=20,reads=40,searches=40";
    /** fail the process (exit 2) above this measured error rate */
    static final double ERROR_RATE_LIMIT = 0.01;

    private static final String USAGE =
        "usage:\n" +
        "  perf-parity cassandra start [--dir D] [--cassandra-home H] [--heap 4G] [--java-home J] [--wait-seconds 180]\n" +
        "  perf-parity cassandra stop|reset [--dir D] [--cassandra-home H]\n" +
        "  perf-parity opensearch start [--name perf-parity-os] [--image " + OpenSearchLauncher.DEFAULT_IMAGE + "]\n" +
        "                               [--port 9200] [--heap 1g] [--wait-seconds 180]\n" +
        "  perf-parity opensearch stop|reset [--name perf-parity-os] [--port 9200]\n" +
        "  perf-parity load --engine cassandra|opensearch --workload text|nested|aggregation --rows N\n" +
        "                   [--rate 500] [--threads 4] [--seed 42] [--report DIR]\n" +
        "                   [--host 127.0.0.1] [--port 9042] [--os-url http://127.0.0.1:9200] [--keep-data true]\n" +
        "  perf-parity run  --engine cassandra|opensearch --workload text|nested|aggregation --rows N\n" +
        "                   [--mix " + DEFAULT_MIX + "] [--rate 200] [--threads 4]\n" +
        "                   [--duration 60 | --ops N] [--warmup 10] [--seed 42] [--report DIR]\n" +
        "                   [--host 127.0.0.1] [--port 9042] [--os-url http://127.0.0.1:9200]\n" +
        "                   [--cassandra-aggregation-mode rows|index]\n";

    private PerfParity()
    {
    }

    public static void main(String[] args)
    {
        try
        {
            System.exit(run(args));
        }
        catch (IllegalArgumentException e)
        {
            System.err.println("perf-parity: " + e.getMessage());
            System.err.println();
            System.err.println(USAGE);
            System.exit(1);
        }
        catch (Exception e)
        {
            System.err.println("perf-parity: failed:");
            e.printStackTrace(System.err);
            System.exit(1);
        }
    }

    static int run(String[] args) throws Exception
    {
        if (args.length == 0)
            throw new IllegalArgumentException("missing command");
        switch (args[0])
        {
            case "cassandra":
                return cassandra(args);
            case "opensearch":
                return opensearch(args);
            case "load":
                return load(args);
            case "run":
                return mixed(args);
            case "help":
            case "--help":
            case "-h":
                System.out.println(USAGE);
                return 0;
            default:
                throw new IllegalArgumentException("unknown command '" + args[0] + '\'');
        }
    }

    private static String action(String[] args)
    {
        if (args.length < 2 || args[1].startsWith("--"))
            throw new IllegalArgumentException("missing action for '" + args[0] + "' (start|stop|reset)");
        return args[1];
    }

    /** the checkout/tarball root: launcher script passes -Dperfparity.home; fallback CASSANDRA_HOME, then cwd */
    private static Path defaultHome()
    {
        String home = System.getProperty("perfparity.home");
        if (home == null)
            home = System.getenv("CASSANDRA_HOME");
        if (home == null)
            home = System.getProperty("user.dir");
        return Paths.get(home);
    }

    private static int cassandra(String[] args) throws Exception
    {
        String action = action(args);
        Options o = Options.parse(args, 2, "dir", "cassandra-home", "heap", "java-home", "wait-seconds");
        Path home = Paths.get(o.get("cassandra-home", defaultHome().toString()));
        Path dir = Paths.get(o.get("dir", home.resolve("build").resolve("perf-parity").toString()));
        CassandraLauncher launcher = new CassandraLauncher(dir, home);
        switch (action)
        {
            case "start":
                launcher.start(o.get("heap", "4G"),
                               o.get("java-home", System.getProperty("java.home")),
                               o.getLong("wait-seconds", 180));
                return 0;
            case "stop":
                launcher.stop();
                return 0;
            case "reset":
                launcher.reset();
                return 0;
            default:
                throw new IllegalArgumentException("unknown cassandra action '" + action + "' (start|stop|reset)");
        }
    }

    private static int opensearch(String[] args) throws Exception
    {
        String action = action(args);
        Options o = Options.parse(args, 2, "name", "image", "port", "heap", "wait-seconds");
        OpenSearchLauncher launcher = new OpenSearchLauncher(o.get("name", OpenSearchLauncher.DEFAULT_NAME),
                                                             o.get("image", OpenSearchLauncher.DEFAULT_IMAGE),
                                                             o.getInt("port", OpenSearchLauncher.DEFAULT_PORT));
        switch (action)
        {
            case "start":
                launcher.start(o.get("heap", "1g"), o.getLong("wait-seconds", 180));
                return 0;
            case "stop":
                launcher.stop();
                return 0;
            case "reset":
                launcher.reset();
                return 0;
            default:
                throw new IllegalArgumentException("unknown opensearch action '" + action + "' (start|stop|reset)");
        }
    }

    private static EngineClient client(Options o, String engine, Workload workload)
    {
        switch (engine)
        {
            case "cassandra":
                return new CassandraClient(o.get("host", "127.0.0.1"), o.getInt("port", 9042), workload);
            case "opensearch":
                return new OpenSearchClient(o.get("os-url", "http://127.0.0.1:9200"), workload);
            default:
                throw new IllegalArgumentException("unknown engine '" + engine + "' (cassandra|opensearch)");
        }
    }

    private static int load(String[] args) throws Exception
    {
        Options o = Options.parse(args, 1, "engine", "workload", "rows", "rate", "threads", "seed", "report",
                                  "host", "port", "os-url", "keep-data", "cassandra-aggregation-mode");
        String engine = o.require("engine");
        long rows = o.requireLong("rows");
        double rate = o.getDouble("rate", DEFAULT_LOAD_RATE);
        int threads = o.getInt("threads", DEFAULT_THREADS);
        long seed = o.getLong("seed", DEFAULT_SEED);
        if (rows <= 0)
            throw new IllegalArgumentException("--rows must be > 0 (got " + rows + ')');
        if (threads <= 0)
            throw new IllegalArgumentException("--threads must be > 0 (got " + threads + ')');
        if (rate <= 0)
            throw new IllegalArgumentException("--rate must be > 0 (got " + rate + ')');
        Workload workload = workload(o);

        Map<String, Object> config = new LinkedHashMap<>();
        config.put("rows", rows);
        config.put("rate", rate);
        config.put("threads", threads);
        config.put("seed", seed);

        try (EngineClient client = client(o, engine, workload))
        {
            client.setupSchema();
            if (!o.has("keep-data") || !Boolean.parseBoolean(o.get("keep-data", "false")))
                client.truncate();
            System.out.printf("perf-parity: loading %d rows into %s (%s workload) at %.1f ops/s with %d threads%n",
                              rows, engine, workload.name(), rate, threads);
            RunResult result = LoadRunner.run(client, rows, rate, threads, System.out);
            return report("load", engine, workload, config, result, o);
        }
    }

    private static int mixed(String[] args) throws Exception
    {
        Options o = Options.parse(args, 1, "engine", "workload", "rows", "mix", "rate", "threads", "duration",
                                  "ops", "warmup", "seed", "report", "host", "port", "os-url",
                                  "cassandra-aggregation-mode");
        String engine = o.require("engine");
        long rows = o.requireLong("rows");
        MixScheduler mix = MixScheduler.parse(o.get("mix", DEFAULT_MIX));
        double rate = o.getDouble("rate", DEFAULT_RUN_RATE);
        int threads = o.getInt("threads", DEFAULT_THREADS);
        long duration = o.getLong("duration", 60);
        long ops = o.getLong("ops", 0);
        long warmup = o.getLong("warmup", 10);
        long seed = o.getLong("seed", DEFAULT_SEED);
        if (o.has("duration") && o.has("ops"))
            throw new IllegalArgumentException("--duration and --ops are mutually exclusive");
        if (rows <= 0)
            throw new IllegalArgumentException("--rows must be > 0 (got " + rows + ')');
        if (threads <= 0)
            throw new IllegalArgumentException("--threads must be > 0 (got " + threads + ')');
        if (rate <= 0)
            throw new IllegalArgumentException("--rate must be > 0 (got " + rate + ')');
        if (warmup < 0)
            throw new IllegalArgumentException("--warmup must be >= 0 (got " + warmup + ')');
        if (o.has("ops") && ops <= 0)
            throw new IllegalArgumentException("--ops must be > 0 (got " + ops + ')');
        if (!o.has("ops") && duration <= 0)
            throw new IllegalArgumentException("--duration must be > 0 (got " + duration + ')');
        Workload workload = workload(o);

        Map<String, Object> config = new LinkedHashMap<>();
        config.put("rows", rows);
        config.put("mix", o.get("mix", DEFAULT_MIX));
        config.put("rate", rate);
        config.put("threads", threads);
        config.put(ops > 0 ? "ops" : "duration", ops > 0 ? ops : duration);
        config.put("warmup", warmup);
        config.put("seed", seed);
        config.put("cassandraAggregationMode", o.get("cassandra-aggregation-mode", "rows"));

        try (EngineClient client = client(o, engine, workload))
        {
            client.setupSchema();
            // fail loudly before benchmarking an unloaded corpus (reads/searches would report all-empty "successes")
            client.verifyCorpus(rows);
            System.out.printf("perf-parity: mixed run on %s (%s workload): mix=%s rate=%.1f ops/s threads=%d %s warmup=%ds%n",
                              engine, workload.name(), o.get("mix", DEFAULT_MIX), rate, threads,
                              ops > 0 ? ("ops=" + ops) : ("duration=" + duration + 's'), warmup);
            RunResult result = MixedRunner.run(client, workload, rows, mix, rate, threads,
                                               duration, ops, warmup, seed, System.out);
            return report("run", engine, workload, config, result, o);
        }
    }

    private static Workload workload(Options o)
    {
        String mode = o.get("cassandra-aggregation-mode", "rows");
        if (!mode.equals("rows") && !mode.equals("index"))
            throw new IllegalArgumentException("--cassandra-aggregation-mode must be rows|index");
        return Workload.create(o.require("workload"), new DataGenerator(o.getLong("seed", DEFAULT_SEED)),
                               mode.equals("index"));
    }

    private static int report(String phase, String engine, Workload workload, Map<String, Object> config,
                              RunResult result, Options o)
        throws Exception
    {
        Report report = new Report(phase, engine, workload.name(), config, result);
        report.printText(System.out);
        Path dir = Paths.get(o.get("report", "perf-parity-reports"));
        Path json = report.write(dir);
        System.out.println("perf-parity: report written to " + json + " (+ .hgrm percentile files)");
        if (result.errorRate() > ERROR_RATE_LIMIT)
        {
            System.err.printf("perf-parity: error rate %.2f%% exceeds %.0f%% — failing%n",
                              result.errorRate() * 100, ERROR_RATE_LIMIT * 100);
            return 2;
        }
        return 0;
    }
}
