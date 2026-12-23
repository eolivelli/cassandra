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
import java.nio.file.Paths;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import com.datastax.driver.core.ConsistencyLevel;
import io.airlift.airline.Cli;
import io.airlift.airline.Command;
import io.airlift.airline.Help;
import io.airlift.airline.Option;

/**
 * Measures the performance of tables without a JSON index, on nodes that it starts from one or two builds, and compares
 * two builds. See {@code test/bin/json-index-benchmark}, which runs it.
 */
public class BenchmarkDriver
{
    private static final String BASELINE = "baseline";
    private static final String CANDIDATE = "candidate";

    private static final String LICENSE = "<!--\n" +
                                          "Copyright IBM Corp.\n" +
                                          "\n" +
                                          "Licensed under the Apache License, Version 2.0 (the \"License\");\n" +
                                          "you may not use this file except in compliance with the License.\n" +
                                          "You may obtain a copy of the License at\n" +
                                          "\n" +
                                          "http://www.apache.org/licenses/LICENSE-2.0\n" +
                                          "\n" +
                                          "Unless required by applicable law or agreed to in writing, software\n" +
                                          "distributed under the License is distributed on an \"AS IS\" BASIS,\n" +
                                          "WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.\n" +
                                          "See the License for the specific language governing permissions and\n" +
                                          "limitations under the License.\n" +
                                          "-->\n";

    private static final int STATUS_ERROR = 1;

    /** The JDK of the comparisons. */
    private static final int JDK = 21;

    /** Ends the process with its own status. */
    private interface Action
    {
        int run() throws Exception;
    }

    public static void main(String[] args)
    {
        Cli<Object> cli = Cli.builder("json-index-benchmark")
                             .withDefaultCommand(Help.class)
                             .withCommands(Help.class, Load.class, Run.class, Report.class, Compare.class)
                             .build();
        int status = 0;
        try
        {
            Object command = cli.parse(args);
            if (command instanceof Action)
                status = ((Action) command).run();
            else
                ((Runnable) command).run();
        }
        catch (Throwable t)
        {
            t.printStackTrace();
            status = STATUS_ERROR;
        }
        // Threads of the clients must not keep a finished run alive.
        System.exit(status);
    }

    static void log(String format, Object... arguments)
    {
        System.out.println(Instant.now().truncatedTo(ChronoUnit.SECONDS) + " " + String.format(format, arguments));
    }

    private static BuildComparison compare(Path baseline, Path candidate) throws Exception
    {
        return new BuildComparison(BenchmarkResults.read(baseline), BenchmarkResults.read(candidate));
    }

    @Command(name = "report", description = "Write comparisons to a Markdown file")
    public static class Report implements Action
    {
        @Option(name = "--results", required = true,
                description = "Directory with the directories baseline and candidate; can be given several times")
        public List<String> results = new ArrayList<>();

        @Option(name = "--output", description = "File to write", required = true)
        public String output;

        @Override
        public int run() throws Exception
        {
            StringBuilder report = new StringBuilder(LICENSE);
            for (String directory : results)
                report.append('\n').append(compare(Paths.get(directory, BASELINE), Paths.get(directory, CANDIDATE)).render());
            Files.writeString(Paths.get(output), report);
            return 0;
        }
    }

    @Command(name = "compare", description = "Compare the results of two builds. The exit status is 0 if every workload passes, " +
                                             "2 if one fails, 3 if one cannot be decided, 4 if one needs more pairs, 1 for an error")
    public static class Compare implements Action
    {
        @Option(name = "--baseline", description = "Directory of the results of the old build", required = true)
        public String baseline;

        @Option(name = "--candidate", description = "Directory of the results of the new build", required = true)
        public String candidate;

        @Override
        public int run() throws Exception
        {
            BuildComparison comparison = compare(Paths.get(baseline), Paths.get(candidate));
            System.out.println(comparison.render());
            return comparison.verdict().exitStatus;
        }
    }

    /** What the commands that start nodes have in common. */
    public abstract static class NodeOptions implements Action
    {
        private static final int SECONDS_TO_CALM_DOWN = 600;

        @Option(name = "--workload", required = true,
                description = "What to measure: SATURATED_WRITE, FIXED_RATE_WRITE, HELD_RATE, SAI_QUERY, RANGE_READ or MAJOR_COMPACTION")
        public BenchmarkWorkload workload;

        @Option(name = "--data", required = true,
                description = "Directory of the nodes: must not exist, and is deleted at the end; after a failure it stays, with " +
                              "the logs of the nodes")
        public String data;

        @Option(name = "--data-set", description = "Directory of the kept data of SAI_QUERY, RANGE_READ and MAJOR_COMPACTION, on the " +
                                                   "file system of --data")
        public String dataSet;

        @Option(name = "--heap", description = "Heap of each node (8G for one node, 4G for three)")
        public String heap;

        @Option(name = "--direct-memory", description = "Direct memory of each node (4G for one node, 1G for three)")
        public String directMemory;

        @Option(name = "--node-cpus", description = "CPUs of the nodes, as in 0-9 (the first two thirds of the cores)")
        public String nodeCpus;

        @Option(name = "--client-cpus", description = "CPUs of the client, as in 10-15 (the other cores)")
        public String clientCpus;

        @Option(name = "--min-free-gb", description = "Free space of the disk, in GiB, below which a load is given up (30)")
        public int minFreeGb = 30;

        @Option(name = "--native-port", description = "Native port of every node (9242)")
        public int nativePort = 9242;

        @Option(name = "--storage-port", description = "Storage port of every node (7100)")
        public int storagePort = 7100;

        @Option(name = "--jmx-port", description = "JMX port of the first node; the others use the next ones (7300)")
        public int jmxPort = 7300;

        @Option(name = "--allow-dirty", description = "Run a checkout with changes, or a jar that was not built from its commit")
        public boolean allowDirty;

        @Option(name = "--allow-busy", description = "Run although the load average is above 1, another Cassandra runs or the machine is on battery")
        public boolean allowBusy;

        @Option(name = "--allow-other-jdk", description = "Run with another JDK than 21")
        public boolean allowOtherJdk;

        Path dataSet()
        {
            if (dataSet == null)
                throw new IllegalArgumentException(workload + " needs --data-set");
            return Paths.get(dataSet).toAbsolutePath();
        }

        BenchmarkCluster cluster(Path home, Path directory, int nodes, Handicap handicap, Map<String, Object> settings)
        {
            return new BenchmarkCluster(home, directory, nodes, nativePort, storagePort, jmxPort,
                                        heap(nodes), directMemory(nodes), nodeCpus, handicap, settings);
        }

        // Three nodes must leave room for their data in the page cache.
        private String heap(int nodes)
        {
            return heap != null ? heap : nodes == 1 ? "8G" : "4G";
        }

        private String directMemory(int nodes)
        {
            return directMemory != null ? directMemory : nodes == 1 ? "4G" : "1G";
        }

        /** Creates the directory of the nodes. */
        Path prepare() throws Exception
        {
            Path directory = Paths.get(data).toAbsolutePath();
            if (Files.exists(directory))
                throw new IllegalArgumentException(directory + " exists already");
            String[] cpus = BenchmarkEnvironment.defaultCpus();
            if (nodeCpus == null)
                nodeCpus = cpus[0];
            if (clientCpus == null)
                clientCpus = cpus[1];
            checkArgument(allowOtherJdk || Runtime.version().feature() == JDK, "The JDK is not " + JDK + ", see --allow-other-jdk");
            for (String setting : BenchmarkEnvironment.noisySettings())
                log("warning: %s", setting);
            if (!allowBusy)
                waitForQuietMachine();
            BenchmarkEnvironment.pinThisProcess(clientCpus);
            return Files.createDirectories(directory);
        }

        /** To be called while the nodes of this process are stopped. */
        void checkOtherNodes() throws IOException
        {
            if (!allowBusy && BenchmarkEnvironment.isCassandraRunning())
                throw new IllegalStateException("Another Cassandra is running, see --allow-busy");
        }

        private void waitForQuietMachine() throws Exception
        {
            checkOtherNodes();
            if (BenchmarkEnvironment.isOnBattery())
                throw new IllegalStateException("The machine is on battery, see --allow-busy");
            for (int second = 0; BenchmarkEnvironment.loadAverage() > 1; second++)
            {
                if (second == 0)
                    log("waiting for the load average to fall below 1");
                if (second > SECONDS_TO_CALM_DOWN)
                    throw new IllegalStateException("The load average is " + BenchmarkEnvironment.loadAverage() + ", see --allow-busy");
                TimeUnit.SECONDS.sleep(1);
            }
        }

        static Path checkout(String buildDir) throws IOException
        {
            return Paths.get(buildDir).toRealPath();
        }

        static void checkArgument(boolean valid, String message)
        {
            if (!valid)
                throw new IllegalArgumentException(message);
        }
    }

    @Command(name = "load", description = "Load the kept data of SAI_QUERY, RANGE_READ or MAJOR_COMPACTION, for any number of runs of any build")
    public static class Load extends NodeOptions
    {
        @Option(name = "--build-dir", description = "Checkout whose build loads the data", required = true)
        public String buildDir;

        @Option(name = "--rows", description = "Number of rows (3000000 for MAJOR_COMPACTION, 2000000 for the reads)")
        public Long rows;

        @Option(name = "--table", description = "Table of MAJOR_COMPACTION: kv or sai (kv)")
        public String table;

        @Option(name = "--replication", description = "Replication factor of the reads, on three nodes (3 for SAI_QUERY, 1 for RANGE_READ)")
        public Integer replication;

        @Option(name = "--sstables", description = "Number of sstables of MAJOR_COMPACTION (10)")
        public int sstables = 10;

        @Override
        public int run() throws Exception
        {
            checkArgument(!workload.writes, workload + " has no kept data");
            boolean compaction = workload == BenchmarkWorkload.MAJOR_COMPACTION;
            if (rows == null)
                rows = compaction ? 3_000_000L : 2_000_000L;
            if (replication == null)
                replication = workload == BenchmarkWorkload.SAI_QUERY ? 3 : 1;
            checkArgument(rows > 0 && sstables > 0, "--rows and --sstables must be positive");
            checkArgument(replication >= 1 && replication <= 3, "--replication must be 1 to 3");
            checkArgument(workload != BenchmarkWorkload.SAI_QUERY || rows % BenchmarkTable.DISTINCT_N == 0,
                          "--rows must be a multiple of " + BenchmarkTable.DISTINCT_N + ", so that every query has the same number of rows");
            checkArgument(!workload.reads() || table == null, "--table is for MAJOR_COMPACTION");
            String name = table != null ? table : workload == BenchmarkWorkload.SAI_QUERY ? "sai" : "kv";

            Path image = dataSet();
            Path home = checkout(buildDir);
            Map<String, Object> build = BenchmarkEnvironment.build(home, allowDirty);
            BenchmarkTable loaded = new BenchmarkTable(name, ReferenceDocument.SMALL);
            Path directory = prepare();

            // The compactions are not measured here. A memtable must hold all rows of an sstable.
            Map<String, Object> settings = compaction ? Map.of("memtable_cleanup_threshold", 0.9,
                                                               "memtable_heap_space", "4GiB",
                                                               "memtable_offheap_space", "3GiB")
                                                      : Map.of("compaction_throughput", "0MiB/s");
            try (BenchmarkCluster cluster = cluster(home, directory, compaction ? 1 : 3, Handicap.NONE, settings))
            {
                DataSet.load(cluster, image, workload, loaded, rows, compaction ? 1 : replication, compaction ? sstables : 0, build,
                             new DataSet.FreeSpace(directory, minFreeGb));
                cluster.deleteData();
            }
            Files.delete(directory);
            return 0;
        }
    }

    @Command(name = "run", description = "Run a workload on one build, or on two alternately")
    public static class Run extends NodeOptions
    {
        /** Pairs of one comparison that may be disturbed; with more the machine is not fit for it. */
        private static final int MAX_DISTURBED = 6;

        @Option(name = "--build-dir", required = true,
                description = "Checkout to run. Given twice, for a comparison, the first is the baseline and the second the candidate, " +
                              "and each run is made on both, after one that does not count")
        public List<String> buildDirs = new ArrayList<>();

        @Option(name = "--results", required = true,
                description = "Directory of the result files; with two builds they go to its directories baseline and candidate")
        public String results;

        @Option(name = "--runs", description = "Number of runs of each build (4 for a comparison, 1 for one build)")
        public Integer runs;

        @Option(name = "--until-decided", description = "Make 4 pairs of runs, and more, up to 10, until the comparison is decided. " +
                                                        "The exit status is the one of compare")
        public boolean untilDecided;

        @Option(name = "--first-run", description = "Number of the first run, to add runs to earlier ones or to repeat them (1)")
        public int firstRun = 1;

        @Option(name = "--max-foreign-cpu", description = "Percentage of all CPUs that other processes may use during a run; above it " +
                                                          "the pair does not count (2)")
        public double maxForeignCpu = 2;

        @Option(name = "--handicap", description = "Microseconds of CPU added to each write of the candidate, to check that a " +
                                                   "comparison finds the loss")
        public Integer handicap;

        @Option(name = "--duration", description = "Seconds measured (90 for SATURATED_WRITE, 600 for FIXED_RATE_WRITE, 3600 for a long " +
                                                   "run of HELD_RATE, 75 for the reads)")
        public Integer duration;

        @Option(name = "--warmup", description = "Seconds before the measurement of each load (60 for writes, 45 for reads)")
        public Integer warmup;

        @Option(name = "--threads", description = "Client threads of all but HELD_RATE (64 for writes, 32 for reads)")
        public Integer threads;

        @Option(name = "--table", description = "Table of the writes: kv or sai (kv)")
        public String table;

        @Option(name = "--document", description = "Document of the writes: SMALL (1 KB, 20 paths) or WIDE (4 KB, 200 values) (SMALL)")
        public ReferenceDocument document;

        @Option(name = "--memtable", description = "Memtable of the writes, a configuration of cassandra.yaml such as skiplist or trie " +
                                                   "(the default one)")
        public String memtable;

        @Option(name = "--keys", description = "Distinct keys of the writes, written again and again; 0 makes every write a new row (0)")
        public long keys;

        @Option(name = "--rate", description = "Writes per second of FIXED_RATE_WRITE: less than half of those of SATURATED_WRITE")
        public Integer rate;

        @Option(name = "--consistency", description = "Consistency levels of the reads, separated by commas " +
                                                      "(LOCAL_QUORUM for SAI_QUERY, ONE for RANGE_READ)")
        public String consistency;

        @Option(name = "--max-threads", description = "Most client threads tried by HELD_RATE (1024)")
        public int maxThreads = 1024;

        @Option(name = "--thread-probe", description = "Seconds of each load of HELD_RATE that searches the number of threads (60)")
        public int threadProbe = 60;

        @Option(name = "--probe", description = "Seconds of each load of HELD_RATE that searches the rate (300)")
        public int probe = 300;

        @Option(name = "--long-runs", description = "Most runs of the full duration of HELD_RATE (3)")
        public int longRuns = 3;

        List<ConsistencyLevel> consistencyLevels()
        {
            List<ConsistencyLevel> levels = new ArrayList<>();
            for (String level : consistency.split(","))
                levels.add(ConsistencyLevel.valueOf(level));
            return levels;
        }

        @Override
        public int run() throws Exception
        {
            validate();
            List<Map<String, Object>> builds = new ArrayList<>();
            for (String buildDir : buildDirs)
                builds.add(BenchmarkEnvironment.build(checkout(buildDir), allowDirty));

            Path directory = prepare();
            Path handicapDirectory = directory.resolve("handicap");
            List<BenchmarkRunner.Side> sides = new ArrayList<>();
            for (int i = 0; i < buildDirs.size(); i++)
            {
                Path sideResults = Paths.get(results).toAbsolutePath();
                if (buildDirs.size() == 2)
                    sideResults = sideResults.resolve(i == 0 ? BASELINE : CANDIDATE);
                Handicap slower = Handicap.NONE;
                if (i == 1 && handicap != null)
                {
                    builds.get(i).put("handicapMicros", handicap);
                    slower = Handicap.ofEachWrite(handicap, handicapDirectory);
                }
                sides.add(new BenchmarkRunner.Side(checkout(buildDirs.get(i)), Files.createDirectories(sideResults), builds.get(i), slower));
            }
            new DataSet.FreeSpace(directory, minFreeGb).check();
            Map<String, Object> machine = BenchmarkEnvironment.machine(directory);
            machine.put("nodeCpus", nodeCpus);
            machine.put("clientCpus", clientCpus);
            BenchmarkRunner runner = new BenchmarkRunner(this, directory, machine);
            List<BenchmarkRunner.Side> order = new ArrayList<>(sides);
            if (firstRun % 2 == 0)
                Collections.reverse(order);
            if (sides.size() == 2)
                runner.rehearse(order.get(0), firstRun);
            BuildComparison comparison = null;
            for (int run = firstRun; run < firstRun + runs; run++)
            {
                for (BenchmarkRunner.Side side : order)
                    runner.run(side, run);
                // The next pair starts with the other build, or a steady drift of the machine would favour the second one.
                Collections.reverse(order);
                if (untilDecided)
                {
                    comparison = new BuildComparison(BenchmarkResults.read(sides.get(0).results), BenchmarkResults.read(sides.get(1).results),
                                                     runner.groups::contains);
                    if (comparison.verdict() != BuildComparison.Verdict.MORE_PAIRS)
                        break;
                }
            }
            BenchmarkCluster.delete(handicapDirectory);
            Files.delete(directory);
            if (comparison == null)
                return 0;
            System.out.println(comparison.render());
            return comparison.verdict().exitStatus;
        }

        private void validate() throws Exception
        {
            checkArgument(buildDirs.size() <= 2, "--build-dir can be given twice at most");
            checkArgument(buildDirs.size() == 1 || workload != BenchmarkWorkload.HELD_RATE, "HELD_RATE does not compare builds");
            checkArgument(!untilDecided || buildDirs.size() == 2 && runs == null, "--until-decided needs two builds, and no --runs");
            checkArgument(handicap == null || buildDirs.size() == 2 && workload.writes && handicap > 0,
                          "--handicap must be positive, and is for the writes of two builds");
            checkArgument(maxForeignCpu > 0, "--max-foreign-cpu must be positive");
            if (runs == null)
                runs = untilDecided ? BuildComparison.MAX_PAIRS + MAX_DISTURBED : buildDirs.size() == 2 ? 4 : 1;
            checkArgument(runs > 0 && firstRun > 0, "--runs and --first-run must be positive");
            duration = duration == null ? workload.duration : duration;
            warmup = warmup == null ? workload.warmup : warmup;
            threads = threads == null ? workload.threads : threads;
            boolean loads = workload != BenchmarkWorkload.MAJOR_COMPACTION;
            checkArgument(!loads || duration >= 10, "--duration must be 10 seconds or more");
            checkArgument(warmup >= 0, "--warmup must not be negative");
            checkArgument(!loads || workload == BenchmarkWorkload.HELD_RATE || threads > 0, "--threads must be positive");
            checkArgument(threadProbe >= 5 && probe >= 5, "--thread-probe and --probe must be 5 seconds or more");
            checkArgument(maxThreads > 0 && longRuns > 0, "--max-threads and --long-runs must be positive");
            checkArgument(keys >= 0, "--keys must not be negative");
            checkArgument(workload.writes || table == null && document == null && memtable == null && keys == 0,
                          "--table, --document, --memtable and --keys are for writes; the table of " + workload + " is the one of its data set");
            checkArgument(workload.reads() || consistency == null, "--consistency is for reads");
            if (consistency == null)
                consistency = (workload == BenchmarkWorkload.SAI_QUERY ? ConsistencyLevel.LOCAL_QUORUM : ConsistencyLevel.ONE).toString();
            checkArgument((workload == BenchmarkWorkload.FIXED_RATE_WRITE) == (rate != null), "--rate is for FIXED_RATE_WRITE, which needs it");
            checkArgument(rate == null || rate > 0, "--rate must be positive");
            if (workload.writes)
            {
                checkArgument(dataSet == null, workload + " takes no --data-set");
                table = table == null ? "kv" : table;
                document = document == null ? ReferenceDocument.SMALL : document;
            }
            else
            {
                DataSet kept = DataSet.open(dataSet());
                checkArgument(kept.workload == workload, dataSet + " was loaded for " + kept.workload);
            }
        }
    }
}
