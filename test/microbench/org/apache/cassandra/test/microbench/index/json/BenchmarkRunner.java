/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.test.microbench.index.json;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import com.datastax.driver.core.BoundStatement;
import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.Session;

import org.apache.cassandra.utils.JsonUtils;

import static org.apache.cassandra.test.microbench.index.json.BenchmarkTable.KEYSPACE;

/**
 * Runs a workload on a build, and writes the result files.
 */
class BenchmarkRunner
{
    /** Writes that may fail in a load that is measured. */
    private static final double MAX_ERROR_FRACTION = 0.001;

    /** Nodes, or a client, that use more of their CPUs than this are what limits the load. */
    static final double BUSY = 0.8;

    /** Reads that need more than this part of the data from the disk depend on the page cache. */
    private static final double MAX_DATA_READ = 0.01;

    private static final int SECONDS_BEFORE_COMPACTION = 10;

    /** A build and the place of its results. */
    static class Side
    {
        final Path home;
        final Path results;
        final Map<String, Object> build;
        final Handicap handicap;

        Side(Path home, Path results, Map<String, Object> build, Handicap handicap)
        {
            this.home = home;
            this.results = results;
            this.build = build;
            this.handicap = handicap;
        }
    }

    /** The CPU time and the disk use of the nodes, the client and everything else between two moments. */
    private static class Meter
    {
        private final BenchmarkCluster cluster;
        private final long startNanos = System.nanoTime();
        private final ProcessUsage nodesBefore;
        private final ProcessUsage clientBefore;
        private final long machineBefore;
        private final int machineCpus = ProcessUsage.machineCpus();
        double seconds;
        ProcessUsage nodes;
        ProcessUsage client;
        private long foreignNanos;

        Meter(BenchmarkCluster cluster) throws Exception
        {
            this.cluster = cluster;
            nodesBefore = cluster.usage();
            clientBefore = ProcessUsage.ofThisProcess();
            machineBefore = ProcessUsage.machineCpuNanos();
        }

        Meter stop() throws Exception
        {
            long machine = ProcessUsage.machineCpuNanos() - machineBefore;
            client = ProcessUsage.ofThisProcess().minus(clientBefore);
            nodes = cluster.usage().minus(nodesBefore);
            seconds = (System.nanoTime() - startNanos) / 1e9;
            foreignNanos = Math.max(0, machine - nodes.cpuNanos - client.cpuNanos);
            return this;
        }

        /** The part of all CPUs of the machine that was used by others. */
        double foreignLoad()
        {
            return foreignNanos / 1e9 / seconds / machineCpus;
        }
    }


    private final BenchmarkDriver.Run options;
    private final BenchmarkWorkload workload;
    private final Path directory;
    private final Map<String, Object> machine;
    private final DataSet.FreeSpace space;
    private final int clientCpus;
    private final int nodeCpus;

    /** The groups of the results written, as {@link BenchmarkResults#group} names them. */
    final Set<String> groups = new TreeSet<>();

    /** Whether the results are thrown away. */
    private boolean isRehearsal;

    BenchmarkRunner(BenchmarkDriver.Run options, Path directory, Map<String, Object> machine)
    {
        this.options = options;
        this.workload = options.workload;
        this.directory = directory;
        this.machine = machine;
        this.space = new DataSet.FreeSpace(directory, options.minFreeGb);
        this.clientCpus = BenchmarkEnvironment.count(options.clientCpus);
        this.nodeCpus = BenchmarkEnvironment.count(options.nodeCpus);
    }

    /** One result file. */
    private class Result
    {
        private final Side side;
        private final int run;
        private final Instant started = Instant.now();
        private final Map<String, Object> state = BenchmarkEnvironment.state(directory);
        final Map<String, Object> parameters = new LinkedHashMap<>();
        final Map<String, Object> measurements = new LinkedHashMap<>();
        final Map<String, Object> details = new LinkedHashMap<>();
        final List<String> warnings = new ArrayList<>();
        private Map<String, Object> configuration = Map.of();
        private Map<String, Object> settings = Map.of();
        private final Map<String, Object> metrics = new LinkedHashMap<>();
        private boolean isDisturbed;

        Result(Side side, int run) throws Exception
        {
            this.side = side;
            this.run = run;
        }

        void describe(BenchmarkCluster cluster) throws Exception
        {
            configuration = cluster.configuration();
            settings = cluster.settings;
            parameters.put("maxForeignCpuPercent", options.maxForeignCpu);
            parameters.put("heap", cluster.heap);
            parameters.put("directMemory", cluster.directMemory);
        }

        /** The CPU time of the nodes comes first, and the metrics only when the run is valid. */
        void metric(String name, String unit, double value, boolean higherIsBetter)
        {
            Map<String, Object> metric = new LinkedHashMap<>();
            metric.put("unit", unit);
            metric.put("value", value);
            metric.put("higherIsBetter", higherIsBetter);
            metrics.put(name, metric);
        }

        void add(Meter meter)
        {
            meter.nodes.toMap(nodeCpus, meter.seconds).forEach((name, value) -> measurements.put("node." + name, value));
            meter.client.toMap(clientCpus, meter.seconds).forEach((name, value) -> measurements.put("client." + name, value));
            measurements.put("foreign.cpuLoad", meter.foreignLoad());
            isDisturbed = meter.foreignLoad() * 100 > options.maxForeignCpu;
            if (isDisturbed)
                warnings.add(String.format("other processes used more than %.1f%% of the CPUs", options.maxForeignCpu));
            if (meter.client.load(clientCpus, meter.seconds) > BUSY)
                warnings.add("the client used more than 80% of its CPUs");
        }

        void add(LoadGenerator.Result load)
        {
            measurements.putAll(load.toMap());
            details.put("intervals", load.intervals);
            if (load.drifts())
                warnings.add("the rate changed by more than 2% during the measurement");
        }

        /** A run that is repeated, after the failure of the other build, replaces its earlier result. */
        private void deleteEarlier(String group) throws IOException
        {
            for (Path file : BenchmarkResults.files(side.results))
            {
                Map<String, Object> earlier = JsonUtils.fromJsonMap(Files.readString(file));
                if (earlier.get("status").equals(BenchmarkResults.COMPLETE) &&
                    earlier.get("run").equals(run) &&
                    BenchmarkResults.group(earlier).equals(group))
                {
                    BenchmarkDriver.log("replacing %s", file);
                    Files.delete(file);
                }
            }
        }

        void write() throws Exception
        {
            if (isRehearsal)
                return;
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("status", metrics.isEmpty() ? BenchmarkResults.FAILED : BenchmarkResults.COMPLETE);
            result.put("workload", workload.toString());
            result.put("run", run);
            result.put("started", started.toString());
            result.put("parameters", parameters);
            result.put("environment", machine);
            result.put("build", side.build);
            result.put("settings", settings);
            result.put("metrics", metrics);
            result.put("disturbed", isDisturbed);
            result.put("measurements", measurements);
            result.put("warnings", warnings);
            result.put("stateAtStart", state);
            result.put("configuration", configuration);
            result.put("details", details);

            String level = parameters.containsKey("consistency") ? "-" + parameters.get("consistency") : "";
            String time = started.truncatedTo(ChronoUnit.SECONDS).toString().replace(":", "");
            Path file = side.results.resolve(workload + "-" + parameters.get("table") + level + "-run" + run + '-' + time + ".json");
            String json = JsonUtils.writeAsPrettyJsonString(result);
            if (!metrics.isEmpty())
            {
                String group = BenchmarkResults.group(JsonUtils.fromJsonMap(json));
                groups.add(group);
                deleteEarlier(group);
            }
            Files.writeString(file, json);
            String values = metrics.values().stream()
                                   .map(BenchmarkResults::map)
                                   .map(metric -> String.format("%.2f %s", (Double) metric.get("value"), metric.get("unit")))
                                   .collect(Collectors.joining(", "));
            BenchmarkDriver.log("%s run %d: %s, written to %s", workload, run, metrics.isEmpty() ? "FAILED" : values, file);
            for (String warning : warnings)
                BenchmarkDriver.log("warning: %s", warning);
        }
    }

    /** Runs the workload without a result: the first run finds a cool machine and an idle disk, unlike all later ones. */
    void rehearse(Side side, int run) throws Exception
    {
        BenchmarkDriver.log("a run that does not count");
        isRehearsal = true;
        run(side, run);
        isRehearsal = false;
    }

    void run(Side side, int run) throws Exception
    {
        options.checkOtherNodes();
        switch (workload)
        {
            case SATURATED_WRITE:
            case FIXED_RATE_WRITE:
                write(side, run);
                break;
            case HELD_RATE:
                holdRate(side, run);
                break;
            case SAI_QUERY:
            case RANGE_READ:
                read(side, run);
                break;
            case MAJOR_COMPACTION:
                compact(side, run);
                break;
        }
    }

    // Writes

    private void write(Side side, int run) throws Exception
    {
        boolean saturated = workload == BenchmarkWorkload.SATURATED_WRITE;
        String memtable = BenchmarkCluster.memtable(side.home, options.memtable);
        BenchmarkTable table = new BenchmarkTable(options.table, options.document);
        table.generateDocuments();
        Result result = new Result(side, run);
        result.parameters.put("table", table.name);
        result.parameters.put("document", table.document.toString());
        try (BenchmarkCluster cluster = cluster(side, 1, writeSettings()))
        {
            WriteLoad load = new WriteLoad(cluster, table, saturated ? Map.of("enabled", "false") : Map.of());
            double rate = saturated ? LoadGenerator.UNLIMITED : options.rate;
            load.run(options.threads, rate, options.duration, false);

            result.describe(cluster);
            result.parameters.put("memtable", memtable);
            result.parameters.put("threads", options.threads);
            if (!saturated)
                result.parameters.put("rate", options.rate);
            result.parameters.put("distinctKeys", options.keys == 0 ? "unlimited" : options.keys);
            result.parameters.put("warmupSeconds", options.warmup);
            result.parameters.put("durationSeconds", options.duration);
            result.add(load.last);
            result.add(load.meter);
            result.measurements.putAll(load.table());
            result.details.put("compactions", load.backlog.toMap());

            result.measurements.put("limitedBy", load.limit());
            if (load.last.errorFraction() > MAX_ERROR_FRACTION)
                throw new IllegalStateException(load.last.errors + " writes failed");
            if (!saturated && load.last.rate() < options.rate * 0.99)
                throw new IllegalStateException("The node reached only " + load.last.rate() + " writes per second");
            result.metric("cpu", "µs of CPU per write", load.meter.nodes.cpuNanos / 1000.0 / load.last.operations(), false);
            if (saturated)
                result.metric("speed", "writes/s", load.last.rate(), true);
            cluster.kill();
            cluster.deleteData();
        }
        finally
        {
            result.write();
        }
    }

    private void holdRate(Side side, int run) throws Exception
    {
        String memtable = BenchmarkCluster.memtable(side.home, options.memtable);
        BenchmarkTable table = new BenchmarkTable(options.table, options.document);
        table.generateDocuments();
        Result result = new Result(side, run);
        result.parameters.put("table", table.name);
        result.parameters.put("document", table.document.toString());
        List<Map<String, Object>> steps = new ArrayList<>();
        result.details.put("steps", steps);
        try (BenchmarkCluster cluster = cluster(side, 1, writeSettings()))
        {
            WriteLoad load = new WriteLoad(cluster, table, Map.of());
            WriteLoad[] held = new WriteLoad[1];
            HeldRateSearch search = new HeldRateSearch((threads, rate, seconds, longRun) -> {
                HeldRateSearch.Outcome outcome = load.run(threads, rate, seconds, longRun);
                Map<String, Object> step = new LinkedHashMap<>();
                step.put("threads", threads);
                step.put("targetRate", Double.isInfinite(rate) ? "unlimited" : rate);
                step.put("durationSeconds", seconds);
                step.put("held", outcome.held);
                step.put("limitedBy", load.limit());
                step.putAll(load.last.toMap());
                step.put("node.cpuLoad", load.meter.nodes.load(nodeCpus, load.meter.seconds));
                step.put("client.cpuLoad", load.meter.client.load(clientCpus, load.meter.seconds));
                step.put("foreign.cpuLoad", load.meter.foreignLoad());
                step.putAll(load.table());
                step.put("compactions", load.backlog.toMap());
                steps.add(step);
                return outcome;
            }, options.maxThreads, options.threadProbe, options.probe, options.duration, options.longRuns);
            search.run();

            result.describe(cluster);
            result.parameters.put("memtable", memtable);
            result.parameters.put("distinctKeys", options.keys == 0 ? "unlimited" : options.keys);
            result.parameters.put("warmupSeconds", options.warmup);
            result.parameters.put("durationSeconds", options.duration);
            result.measurements.put("threads", search.threads());
            result.measurements.put("lowestRateNotHeld", search.failed());
            result.metric("speed", "writes/s", search.held(), true);
            cluster.kill();
            cluster.deleteData();
        }
        finally
        {
            result.write();
        }
    }

    /** The compactions are not limited: the limit would decide the rate, and hide the cost of everything else. */
    private static Map<String, Object> writeSettings()
    {
        return Map.of("compaction_throughput", "0MiB/s");
    }

    /** Each load runs on a node with an empty data directory, which is left running after it. */
    private class WriteLoad
    {
        private final BenchmarkCluster cluster;
        private final BenchmarkTable table;
        private final Map<String, String> compaction;

        // Of the last load
        LoadGenerator.Result last;
        Meter meter;
        CompactionBacklog backlog;
        private boolean clearlyBehind;

        WriteLoad(BenchmarkCluster cluster, BenchmarkTable table, Map<String, String> compaction)
        {
            this.cluster = cluster;
            this.table = table;
            this.compaction = compaction;
        }

        HeldRateSearch.Outcome run(int threads, double rate, int seconds, boolean longRun) throws Exception
        {
            cluster.kill();
            cluster.deleteData();
            cluster.start();
            try (Cluster client = cluster.connect(); Session session = client.connect())
            {
                table.create(client, 1, options.memtable, compaction);
                PreparedStatement insert = table.prepareInsert(session, ConsistencyLevel.ONE);
                List<CompactionBacklog.Sample> samples = new ArrayList<>();
                clearlyBehind = false;
                long keys = options.keys == 0 ? Long.MAX_VALUE : options.keys;
                LoadGenerator.Operation write = number -> session.execute(table.bind(insert, number, number % keys));
                last = LoadGenerator.runFor(write, threads, rate, options.warmup, seconds, new LoadGenerator.Monitor()
                {
                    @Override
                    public void start() throws Exception
                    {
                        meter = new Meter(cluster);
                    }

                    @Override
                    public boolean sample(int second)
                    {
                        space.check();
                        samples.add(cluster.compactions(second, KEYSPACE, table.name));
                        // Without the rate of this load the target must do; a load without a target is never a long run.
                        clearlyBehind = longRun && backlog(samples, seconds, rate).isClearlyBehind();
                        return !clearlyBehind;
                    }

                    @Override
                    public void end() throws Exception
                    {
                        meter.stop();
                    }
                });
                backlog = backlog(samples, seconds, last.rate());
                boolean held = !clearlyBehind && !backlog.grows() && last.errorFraction() <= MAX_ERROR_FRACTION;
                BenchmarkDriver.log("%d threads, target %.0f/s: %.0f/s, %d errors, %s, limited by %s", threads, rate, last.rate(), last.errors,
                                   held ? "held" : "not held", limit());
                return new HeldRateSearch.Outcome(last.rate(), held);
            }
        }

        private CompactionBacklog backlog(List<CompactionBacklog.Sample> samples, int seconds, double rate)
        {
            CompactionBacklog backlog = new CompactionBacklog(seconds, rate * table.document.size);
            samples.forEach(backlog::add);
            return backlog;
        }

        /** The table after the load. */
        Map<String, Object> table()
        {
            Map<String, Object> map = new LinkedHashMap<>();
            map.put("sstables", cluster.sstables(0, KEYSPACE, table.name));
            map.put("diskBytes", cluster.diskBytes(0, KEYSPACE, table.name));
            map.put("backlogGrowthBytesPerSecond", backlog.growthPerSecond(0, Integer.MAX_VALUE));
            return map;
        }

        /** What kept the rate from being higher. */
        String limit()
        {
            if (meter.client.load(clientCpus, meter.seconds) > BUSY)
                return "client CPU";
            if (meter.nodes.load(nodeCpus, meter.seconds) > BUSY)
                return "node CPU";
            return clearlyBehind || backlog.grows() ? "compactions" : "neither CPU nor compactions";
        }
    }

    // Reads

    private void read(Side side, int run) throws Exception
    {
        DataSet data = DataSet.open(options.dataSet());
        boolean index = workload == BenchmarkWorkload.SAI_QUERY;
        int matches = BenchmarkTable.matchesOfN(data.rows);
        long[] highestTokens = index ? null : BenchmarkTable.highestTokens(data.rows);
        String query = "SELECT id, doc FROM " + KEYSPACE + '.' + data.table.name +
                       (index ? " WHERE n = ?" : " WHERE token(id) > ?") + " LIMIT " + BenchmarkTable.LIMIT;

        // The second level finds warm nodes, so each comes first in turn.
        List<ConsistencyLevel> levels = options.consistencyLevels();
        if (run % 2 == 0)
            Collections.reverse(levels);

        try (BenchmarkCluster cluster = cluster(side, data.nodes, Map.of()))
        {
            data.restore(cluster);
            cluster.startAgain();
            for (int node = 0; node < data.nodes; node++)
                cluster.probe(node).disableAutoCompaction(KEYSPACE, data.table.name);
            data.checkSSTables(cluster);
            for (ConsistencyLevel level : levels)
            {
                Result result = new Result(side, run);
                try (Cluster client = cluster.connect(); Session session = client.connect())
                {
                    result.describe(cluster);
                    describe(result, data);
                    result.parameters.put("consistency", level.toString());
                    result.parameters.put("threads", options.threads);
                    result.parameters.put("warmupSeconds", options.warmup);
                    result.parameters.put("durationSeconds", options.duration);

                    PreparedStatement select = session.prepare(query).setConsistencyLevel(level);
                    long seed = BenchmarkTable.SEED + run;
                    LoadGenerator.Operation operation = number -> {
                        long random = ReferenceDocument.random(seed, number).nextLong();
                        int n = (int) Long.remainderUnsigned(random, BenchmarkTable.DISTINCT_N);
                        BoundStatement statement = index ? select.bind(n) : select.bind(random);
                        int rows = session.execute(statement).all().size();
                        int expected = index ? matches : BenchmarkTable.matchesAbove(random, highestTokens);
                        if (rows != expected)
                            throw new IllegalStateException(rows + " rows, not " + expected + ", for " + (index ? n : random));
                    };
                    cluster.readFiles(KEYSPACE);
                    Meter[] meter = new Meter[1];
                    LoadGenerator.Result load = LoadGenerator.runFor(operation, options.threads, LoadGenerator.UNLIMITED,
                                                                     options.warmup, options.duration, new LoadGenerator.Monitor()
                    {
                        @Override
                        public void start() throws Exception
                        {
                            meter[0] = new Meter(cluster);
                        }

                        @Override
                        public boolean sample(int second)
                        {
                            return true;
                        }

                        @Override
                        public void end() throws Exception
                        {
                            meter[0].stop();
                        }
                    });
                    result.add(load);
                    result.add(meter[0]);
                    data.checkSSTables(cluster);
                    long bytes = 0;
                    for (int node = 0; node < data.nodes; node++)
                        bytes += cluster.diskBytes(node, KEYSPACE, data.table.name);
                    if (meter[0].nodes.diskBytesRead > MAX_DATA_READ * bytes)
                        result.warnings.add("the nodes read more than 1% of the data from the disk");
                    if (load.errors > 0)
                        throw new IllegalStateException(load.errors + " queries failed");
                    result.metric("cpu", "µs of CPU per query", meter[0].nodes.cpuNanos / 1000.0 / load.operations(), false);
                    result.metric("speed", "queries/s", load.rate(), true);
                }
                finally
                {
                    result.write();
                }
            }
            cluster.kill();
            cluster.deleteData();
        }
    }

    private static void describe(Result result, DataSet data)
    {
        result.parameters.put("table", data.table.name);
        for (String name : List.of("rows", "nodes", "replication", "sstables"))
            result.parameters.put(name, data.description.get(name));
        result.parameters.put("dataSet", data.description.get("id"));
    }

    // Major compaction

    private void compact(Side side, int run) throws Exception
    {
        DataSet data = DataSet.open(options.dataSet());
        Result result = new Result(side, run);
        describe(result, data);
        try (BenchmarkCluster cluster = cluster(side, data.nodes, writeSettings()))
        {
            data.restore(cluster);
            cluster.startAgain();
            result.describe(cluster);
            data.checkSSTables(cluster);
            // The start flushes and compacts system tables.
            cluster.waitForCompactions();
            TimeUnit.SECONDS.sleep(SECONDS_BEFORE_COMPACTION);
            cluster.readFiles(KEYSPACE);
            result.measurements.put("concurrentCompactors", cluster.probe(0).getConcurrentCompactors());
            result.measurements.put("sstablesBefore", cluster.sstables(0, KEYSPACE, data.table.name));
            result.measurements.put("diskBytesBefore", cluster.diskBytes(0, KEYSPACE, data.table.name));

            Meter meter = new Meter(cluster);
            long start = System.nanoTime();
            cluster.probe(0).forceKeyspaceCompaction(false, KEYSPACE, data.table.name);
            double seconds = (System.nanoTime() - start) / 1e9;
            result.add(meter.stop());

            result.measurements.put("sstablesAfter", cluster.sstables(0, KEYSPACE, data.table.name));
            result.measurements.put("diskBytesAfter", cluster.diskBytes(0, KEYSPACE, data.table.name));
            result.metric("cpu", "s of CPU", meter.nodes.cpuNanos / 1e9, false);
            result.metric("speed", "seconds", seconds, false);
            cluster.kill();
            cluster.deleteData();
        }
        finally
        {
            result.write();
        }
    }

    private BenchmarkCluster cluster(Side side, int nodes, Map<String, Object> settings)
    {
        return options.cluster(side.home, directory, nodes, side.handicap, new TreeMap<>(settings));
    }
}
