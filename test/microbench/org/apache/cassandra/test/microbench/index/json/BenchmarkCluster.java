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
import java.io.InputStream;
import java.lang.management.ManagementFactory;
import java.lang.management.RuntimeMXBean;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.HostDistance;
import com.datastax.driver.core.PoolingOptions;
import com.datastax.driver.core.SocketOptions;
import org.yaml.snakeyaml.Yaml;

import org.apache.cassandra.db.compaction.CompactionAggregateStatistics;
import org.apache.cassandra.db.compaction.CompactionStrategyStatistics;
import org.apache.cassandra.tools.NodeProbe;

/**
 * Nodes of a build, each a process of its own started by {@code bin/cassandra}, on 127.0.0.1 and the addresses after it.
 * They run with the configuration shipped in the build, except for the settings given and those that place the node. Their
 * tokens are fixed, so that two clusters of the same size distribute the same rows in the same way.
 */
class BenchmarkCluster implements AutoCloseable
{
    private static final long START_TIMEOUT_NANOS = TimeUnit.MINUTES.toNanos(5);
    private static final long STOP_TIMEOUT_MINUTES = 5;
    private static final long COMPACTIONS_TIMEOUT_NANOS = TimeUnit.HOURS.toNanos(3);
    private static final int CONNECTIONS_PER_HOST = 8;
    private static final List<String> COMPONENTS_WRITTEN_AGAIN = List.of("TOC.txt", "Filter.db", "Statistics.db");

    private final Path home;
    private final int nativePort;
    private final int storagePort;
    private final int jmxPort;
    final String heap;
    final String directMemory;
    private final String cpus;
    private final Handicap handicap;
    private final List<Node> nodes = new ArrayList<>();
    private final Thread shutdownHook = new Thread(this::destroy);

    /** Settings of cassandra.yaml that are not the shipped ones, those that place the node excluded. */
    final Map<String, Object> settings;

    private static class Node
    {
        final Path directory;
        final int index;
        volatile Process process;
        NodeProbe probe;

        Node(Path directory, int index)
        {
            this.directory = directory;
            this.index = index;
        }

        String address()
        {
            return "127.0.0." + (index + 1);
        }
    }

    BenchmarkCluster(Path home, Path directory, int size, int nativePort, int storagePort, int jmxPort,
                    String heap, String directMemory, String cpus, Handicap handicap, Map<String, Object> settings)
    {
        this.home = home;
        this.nativePort = nativePort;
        this.storagePort = storagePort;
        this.jmxPort = jmxPort;
        this.heap = heap;
        this.directMemory = directMemory;
        this.cpus = cpus;
        this.handicap = handicap;
        this.settings = settings;
        for (int i = 0; i < size; i++)
            nodes.add(new Node(directory.resolve("node" + (i + 1)), i));
        Runtime.getRuntime().addShutdownHook(shutdownHook);
    }

    /**
     * The class of a memtable configuration of the shipped cassandra.yaml, which can take it from another one.
     *
     * @param name the name of the configuration, or null for the default one
     */
    static String memtable(Path home, String name) throws IOException
    {
        Map<String, Object> yaml = new Yaml().load(Files.readString(home.resolve("conf/cassandra.yaml")));
        return memtable(yaml, name == null ? "default" : name);
    }

    static String memtable(Map<String, Object> yaml, String name)
    {
        Map<String, Object> memtables = BenchmarkResults.map(BenchmarkResults.map(yaml.get("memtable")).get("configurations"));
        Map<String, Object> memtable = BenchmarkResults.map(memtables.get(name));
        while (memtable != null && !memtable.containsKey("class_name"))
            memtable = BenchmarkResults.map(memtables.get(memtable.get("inherits")));
        if (memtable == null)
            throw new IllegalArgumentException("cassandra.yaml has no memtable " + name + ", only " + memtables.keySet());
        return (String) memtable.get("class_name");
    }

    /** Starts new nodes, one after the other, as a bootstrap requires. */
    void start() throws Exception
    {
        for (Node node : nodes)
        {
            launch(node);
            waitUntilReady(node);
        }
        waitForRing();
    }

    /** Starts nodes that know each other: the seed, and then all others at once. */
    void startAgain() throws Exception
    {
        launch(nodes.get(0));
        waitUntilReady(nodes.get(0));
        for (Node node : nodes.subList(1, nodes.size()))
            launch(node);
        for (Node node : nodes.subList(1, nodes.size()))
            waitUntilReady(node);
        waitForRing();
    }

    /** Waits until every node sees all of them. */
    private void waitForRing() throws Exception
    {
        long deadline = System.nanoTime() + START_TIMEOUT_NANOS;
        for (Node node : nodes)
        {
            while (node.probe.getLiveNodes(false).size() < nodes.size())
            {
                if (System.nanoTime() > deadline)
                    throw new IllegalStateException("Node " + node.address() + " sees only " + node.probe.getLiveNodes(false));
                TimeUnit.MILLISECONDS.sleep(200);
            }
        }
    }

    /** A node that somebody else left there would be measured instead of this one. */
    private void checkPorts(Node node)
    {
        checkPort(node.address(), nativePort);
        checkPort(node.address(), storagePort);
        checkPort(nodes.get(0).address(), jmxPort + node.index);
    }

    private static void checkPort(String address, int port)
    {
        try (ServerSocket socket = new ServerSocket())
        {
            socket.setReuseAddress(true);
            socket.bind(new InetSocketAddress(address, port));
        }
        catch (IOException e)
        {
            throw new IllegalStateException("Port " + port + " of " + address + " is in use", e);
        }
    }

    private void configure(Node node) throws IOException
    {
        Path conf = Files.createDirectories(node.directory.resolve("conf"));
        try (DirectoryStream<Path> files = Files.newDirectoryStream(home.resolve("conf"), Files::isRegularFile))
        {
            for (Path file : files)
                Files.copy(file, conf.resolve(file.getFileName()), StandardCopyOption.REPLACE_EXISTING);
        }

        Path file = conf.resolve("cassandra.yaml");
        Map<String, Object> yaml = new Yaml().load(Files.readString(file));
        yaml.put("listen_address", node.address());
        yaml.put("rpc_address", node.address());
        yaml.put("storage_port", storagePort);
        yaml.put("native_transport_port", nativePort);
        yaml.put("seed_provider", List.of(Map.of("class_name", "org.apache.cassandra.locator.SimpleSeedProvider",
                                                 "parameters", List.of(Map.of("seeds", nodes.get(0).address() + ':' + storagePort)))));
        yaml.put("data_file_directories", List.of(node.directory.resolve("data").toString()));
        for (String name : List.of("commitlog", "saved_caches", "hints", "cdc_raw"))
            yaml.put(name + "_directory", node.directory.resolve(name).toString());
        yaml.put("initial_token", tokens(node.index, nodes.size(), (Integer) yaml.get("num_tokens")));
        yaml.putAll(settings);
        Files.writeString(file, new Yaml().dump(yaml));
    }

    /** Tokens at equal distances around the ring, of each node in turn. */
    static String tokens(int node, int nodes, int tokensPerNode)
    {
        BigInteger ring = BigInteger.ONE.shiftLeft(64);
        List<String> tokens = new ArrayList<>();
        for (int i = 0; i < tokensPerNode; i++)
        {
            BigInteger position = ring.multiply(BigInteger.valueOf((long) i * nodes + node + 1))
                                      .divide(BigInteger.valueOf((long) tokensPerNode * nodes));
            tokens.add(position.add(BigInteger.valueOf(Long.MIN_VALUE)).subtract(BigInteger.ONE).toString());
        }
        return String.join(",", tokens);
    }

    private void launch(Node node) throws Exception
    {
        checkPorts(node);
        configure(node);
        Path logs = Files.createDirectories(node.directory.resolve("logs"));
        ProcessBuilder builder = new ProcessBuilder("taskset", "--cpu-list", cpus, home.resolve("bin/cassandra").toString(), "-f");
        Map<String, String> environment = builder.environment();
        environment.keySet().removeIf(name -> name.startsWith("CASSANDRA_") || name.startsWith("JVM_"));
        environment.keySet().removeAll(Set.of("LD_PRELOAD", "HEAP_NEWSIZE", "CLASSPATH", "EXTRA_CLASSPATH",
                                              "JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS"));
        environment.put("CASSANDRA_HOME", home.toString());
        environment.put("CASSANDRA_CONF", node.directory.resolve("conf").toString());
        environment.put("CASSANDRA_LOG_DIR", logs.toString());
        environment.put("MAX_HEAP_SIZE", heap);
        environment.put("MAX_DIRECT_MEMORY_SIZE", directMemory);
        // cassandra-env.sh sets a fixed port; the JVM uses the last value given
        environment.put("JVM_EXTRA_OPTS", "-Dcassandra.jmx.local.port=" + (jmxPort + node.index) + handicap.jvmOptions());
        environment.put("EXTRA_CLASSPATH", handicap.classPath());
        builder.redirectErrorStream(true);
        builder.redirectOutput(ProcessBuilder.Redirect.appendTo(logs.resolve("stdout.log").toFile()));
        // The commands replace themselves with the JVM of the node, so this process is the node.
        node.process = builder.start();
    }

    private void waitUntilReady(Node node) throws Exception
    {
        long deadline = System.nanoTime() + START_TIMEOUT_NANOS;
        while (true)
        {
            if (!node.process.isAlive())
                throw new IllegalStateException("Node " + node.address() + " did not start, see " + node.directory.resolve("logs"));
            try
            {
                if (node.probe == null)
                    node.probe = new NodeProbe(InetAddress.getLoopbackAddress().getHostAddress(), jmxPort + node.index);
                if (node.probe.getStorageService().isNativeTransportRunning())
                    break;
            }
            catch (Exception e)
            {
                // The JMX server, or a bean, is not there yet.
                closeProbe(node);
            }
            if (System.nanoTime() > deadline)
                throw new IllegalStateException("Node " + node.address() + " is not ready, see " + node.directory.resolve("logs"));
            TimeUnit.SECONDS.sleep(1);
        }
        long pid = runtime(node).getPid();
        if (pid != node.process.pid())
            throw new IllegalStateException("The JMX port of " + node.address() + " belongs to process " + pid + ", not to the node");
    }

    private static RuntimeMXBean runtime(Node node) throws IOException
    {
        return ManagementFactory.newPlatformMXBeanProxy(node.probe.getMbeanServerConn(), ManagementFactory.RUNTIME_MXBEAN_NAME, RuntimeMXBean.class);
    }

    Cluster connect()
    {
        PoolingOptions pooling = new PoolingOptions().setConnectionsPerHost(HostDistance.LOCAL, CONNECTIONS_PER_HOST, CONNECTIONS_PER_HOST);
        return Cluster.builder()
                      .addContactPoint(nodes.get(0).address())
                      .withPort(nativePort)
                      .withPoolingOptions(pooling)
                      .withSocketOptions(new SocketOptions().setReadTimeoutMillis((int) TimeUnit.MINUTES.toMillis(2)))
                      .withoutJMXReporting()
                      .build();
    }

    int size()
    {
        return nodes.size();
    }

    NodeProbe probe(int index)
    {
        return nodes.get(index).probe;
    }

    /** The state of the compactions of a table on the first node. */
    @SuppressWarnings("unchecked")
    CompactionBacklog.Sample compactions(int second, String keyspace, String table)
    {
        long pendingBytes = 0;
        int pendingCompactions = 0;
        for (CompactionStrategyStatistics strategy : (List<CompactionStrategyStatistics>) probe(0).getCompactionMetric("AggregateCompactions"))
        {
            if (!strategy.keyspace().equals(keyspace) || !strategy.table().equals(table))
                continue;
            for (CompactionAggregateStatistics aggregate : strategy.aggregates())
            {
                // Both are sizes without compression, of the compactions that wait and of those that run.
                pendingBytes += Math.max(0, aggregate.tot() - aggregate.read());
                pendingCompactions += aggregate.numCompactions();
            }
        }
        return new CompactionBacklog.Sample(second, pendingBytes, pendingCompactions, sstables(0, keyspace, table));
    }

    int sstables(int node, String keyspace, String table)
    {
        return (Integer) probe(node).getColumnFamilyMetric(keyspace, table, "LiveSSTableCount");
    }

    long diskBytes(int node, String keyspace, String table)
    {
        return (Long) probe(node).getColumnFamilyMetric(keyspace, table, "LiveDiskSpaceUsed");
    }

    /** What the nodes used since their start. */
    ProcessUsage usage() throws Exception
    {
        ProcessUsage usage = ProcessUsage.NONE;
        for (Node node : nodes)
            usage = usage.plus(ProcessUsage.of(node.probe.getMbeanServerConn(), node.process.pid()));
        return usage;
    }

    /** The configuration of the first node, as the node reads it, without the directories of this run. */
    Map<String, Object> configuration() throws IOException
    {
        Node node = nodes.get(0);
        Map<String, Object> yaml = new Yaml().load(neutral(node, Files.readString(node.directory.resolve("conf/cassandra.yaml"))));
        List<String> options = new ArrayList<>();
        for (String option : runtime(node).getInputArguments())
        {
            // The name of the heap dump has the time of the start.
            if (!option.startsWith("-XX:HeapDumpPath="))
                options.add(neutral(node, option));
        }
        Map<String, Object> configuration = new TreeMap<>();
        configuration.put("cassandra.yaml", yaml);
        configuration.put("jvmOptions", options);
        return configuration;
    }

    private String neutral(Node node, String text)
    {
        return handicap.neutral(text.replace(node.directory.toString(), "<node>").replace(home.toString(), "<build>"));
    }

    /** Reads the files of a keyspace, so that every measurement starts with them in the page cache. */
    void readFiles(String keyspace) throws IOException
    {
        byte[] buffer = new byte[1 << 20];
        for (Node node : nodes)
        {
            for (Path file : tree(node.directory.resolve("data").resolve(keyspace)))
            {
                if (Files.isDirectory(file))
                    continue;
                try (InputStream in = Files.newInputStream(file))
                {
                    while (in.read(buffer) >= 0);
                }
            }
        }
    }

    void flush(String keyspace, String table) throws Exception
    {
        for (Node node : nodes)
            node.probe.forceKeyspaceFlush(keyspace, table);
    }

    /** Waits until nothing is compacting or waiting to be compacted, twice in a row. */
    void waitForCompactions() throws InterruptedException
    {
        long deadline = System.nanoTime() + COMPACTIONS_TIMEOUT_NANOS;
        int idle = 0;
        while (idle < 2)
        {
            int pending = 0;
            for (Node node : nodes)
                pending += ((Number) node.probe.getCompactionMetric("PendingTasks")).intValue();
            if (pending > 0 && System.nanoTime() > deadline)
                throw new IllegalStateException(pending + " compactions are still pending");
            idle = pending > 0 ? 0 : idle + 1;
            TimeUnit.SECONDS.sleep(1);
        }
    }

    /** Stops the nodes, which flush and close their commit log, and keeps their data. */
    void stop() throws Exception
    {
        for (Node node : nodes)
        {
            closeProbe(node);
            if (node.process != null)
                node.process.destroy();
        }
        for (Node node : nodes)
        {
            if (node.process != null && !node.process.waitFor(STOP_TIMEOUT_MINUTES, TimeUnit.MINUTES))
                throw new IllegalStateException("Node " + node.address() + " does not stop");
            node.process = null;
        }
    }

    /** Ends the nodes at once. */
    void kill() throws InterruptedException
    {
        for (Node node : nodes)
            closeProbe(node);
        destroy();
        for (Node node : nodes)
        {
            if (node.process != null && !node.process.waitFor(STOP_TIMEOUT_MINUTES, TimeUnit.MINUTES))
                throw new IllegalStateException("Node " + node.address() + " cannot be killed");
            node.process = null;
        }
    }

    /** Puts the data of the stopped nodes into an image, which must be on the same file system. */
    void save(Path image) throws IOException
    {
        for (Node node : nodes)
            copy(node.directory.resolve("data"), image.resolve(node.directory.getFileName()));
    }

    /** Gives the stopped nodes the data of an image. */
    void restore(Path image) throws IOException
    {
        deleteData();
        for (Node node : nodes)
            copy(image.resolve(node.directory.getFileName()), node.directory.resolve("data"));
    }

    /** Copies a directory with links, except for the components of an sstable that a node writes again in place. */
    static void copy(Path from, Path to) throws IOException
    {
        for (Path path : tree(from))
        {
            Path target = to.resolve(from.relativize(path).toString());
            if (Files.isDirectory(path))
                Files.createDirectories(target);
            else if (COMPONENTS_WRITTEN_AGAIN.stream().anyMatch(path.toString()::endsWith))
                Files.copy(path, target);
            else
                Files.createLink(target, path);
        }
    }

    /** Deletes the data, logs and configuration of the stopped nodes. */
    void deleteData() throws IOException
    {
        for (Node node : nodes)
            delete(node.directory);
    }

    static void delete(Path directory) throws IOException
    {
        if (!Files.exists(directory))
            return;
        List<Path> paths = tree(directory);
        Collections.reverse(paths);
        for (Path path : paths)
            Files.delete(path);
    }

    /** The directory and everything below it, parents first. */
    static List<Path> tree(Path directory) throws IOException
    {
        try (Stream<Path> paths = Files.walk(directory))
        {
            return paths.collect(Collectors.toList());
        }
    }

    private static void closeProbe(Node node)
    {
        if (node.probe == null)
            return;
        try
        {
            node.probe.close();
        }
        catch (IOException e)
        {
            // The connection is gone already.
        }
        node.probe = null;
    }

    private void destroy()
    {
        for (Node node : nodes)
        {
            Process process = node.process;
            if (process != null)
                process.destroyForcibly();
        }
    }

    /** Leaves no process behind. The files stay: after a failure the logs are needed. */
    @Override
    public void close() throws InterruptedException
    {
        kill();
        try
        {
            Runtime.getRuntime().removeShutdownHook(shutdownHook);
        }
        catch (IllegalStateException e)
        {
            // The JVM is shutting down, and the hook runs.
        }
    }
}
