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
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.jar.JarFile;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.google.common.hash.Hashing;

/**
 * The machine and the builds of a benchmark, as they are recorded in its results.
 */
class BenchmarkEnvironment
{
    private static final String UNKNOWN = "unknown";

    /** Every build changes a line feed of this file. */
    private static final String FILE_CHANGED_BY_BUILD = "tools/bin/analyzecompactionlog";

    private BenchmarkEnvironment()
    {
    }

    /** What must be the same for two results to be compared. */
    static Map<String, Object> machine(Path directory) throws IOException
    {
        RuntimeMXBean runtime = ManagementFactory.getRuntimeMXBean();
        FileStore store = Files.getFileStore(directory);
        Map<String, Object> machine = new LinkedHashMap<>();
        // The script runs the nodes and this process with the same JDK.
        machine.put("jdk", runtime.getVmVendor() + ' ' + runtime.getVmName() + ' ' + runtime.getVmVersion());
        machine.put("cpu", field("/proc/cpuinfo", "model name"));
        machine.put("cpuDriver", firstLine("/sys/devices/system/cpu/cpu0/cpufreq/scaling_driver"));
        machine.put("cpuGovernor", firstLine("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"));
        machine.put("cpuEnergyPreference", firstLine("/sys/devices/system/cpu/cpu0/cpufreq/energy_performance_preference"));
        machine.put("cpuBoost", firstLine("/sys/devices/system/cpu/cpufreq/boost"));
        machine.put("mains", mains());
        machine.put("memory", field("/proc/meminfo", "MemTotal"));
        machine.put("swap", field("/proc/meminfo", "SwapTotal"));
        machine.put("transparentHugePages", firstLine("/sys/kernel/mm/transparent_hugepage/enabled"));
        machine.put("kernel", firstLine("/proc/sys/kernel/osrelease"));
        machine.put("disk", disks(store.name()));
        machine.put("fileSystem", store.type());
        return machine;
    }

    /** What changes from run to run. */
    static Map<String, Object> state(Path directory) throws IOException
    {
        Map<String, Object> state = new LinkedHashMap<>();
        state.put("loadAverage", loadAverage());
        state.put("runningJvms", commandLines().stream().filter(BenchmarkEnvironment::isJvm).count());
        state.put("freeDiskGiB", Files.getFileStore(directory).getUsableSpace() >> 30);
        state.put("freeSwap", field("/proc/meminfo", "SwapFree"));
        return state;
    }

    /** What makes the results vary more than they need to. */
    static List<String> noisySettings() throws IOException
    {
        List<String> settings = new ArrayList<>();
        String preference = firstLine("/sys/devices/system/cpu/cpu0/cpufreq/energy_performance_preference");
        if (!preference.equals("performance") && !preference.equals(UNKNOWN))
            settings.add("the energy preference of the CPU is " + preference + ", not performance");
        if (firstLine("/sys/devices/system/cpu/cpufreq/boost").equals("1"))
            settings.add("the boost of the CPU is on");
        return settings;
    }

    static boolean isOnBattery() throws IOException
    {
        return mains().equals("0");
    }

    private static String mains() throws IOException
    {
        Path supplies = Paths.get("/sys/class/power_supply");
        if (Files.exists(supplies))
        {
            try (DirectoryStream<Path> mains = Files.newDirectoryStream(supplies, "A*"))
            {
                for (Path supply : mains)
                {
                    if (Files.exists(supply.resolve("online")))
                        return firstLine(supply.resolve("online").toString());
                }
            }
        }
        return UNKNOWN;
    }

    static double loadAverage()
    {
        return ManagementFactory.getOperatingSystemMXBean().getSystemLoadAverage();
    }

    static boolean isCassandraRunning() throws IOException
    {
        return commandLines().stream().anyMatch(line -> isJvm(line) && line.contains("org.apache.cassandra.service.CassandraDaemon"));
    }

    private static boolean isJvm(String commandLine)
    {
        String program = commandLine.split("\0", 2)[0];
        return program.equals("java") || program.endsWith("/java");
    }

    private static List<String> commandLines() throws IOException
    {
        List<String> lines = new ArrayList<>();
        try (DirectoryStream<Path> processes = Files.newDirectoryStream(Paths.get("/proc"), "[0-9]*"))
        {
            for (Path process : processes)
            {
                try
                {
                    lines.add(new String(Files.readAllBytes(process.resolve("cmdline")), StandardCharsets.UTF_8));
                }
                catch (IOException e)
                {
                    // The process has ended.
                }
            }
        }
        return lines;
    }

    /**
     * The sources and the jar of a checkout.
     *
     * @throws IllegalStateException if the jar was not built from the commit that is checked out, or something is
     *                               changed, unless that is allowed
     */
    static Map<String, Object> build(Path home, boolean allowDirty) throws Exception
    {
        Path jar = jar(home);
        String builtFrom = commit(jar);
        String commit = run(home, "git", "rev-parse", "HEAD").trim();
        String changes = run(home, "git", "status", "--porcelain", "--", ".", ":(exclude)" + FILE_CHANGED_BY_BUILD);
        List<String> changed = Arrays.stream(changes.split("\n")).filter(line -> !line.isEmpty()).collect(Collectors.toList());
        Map<String, Object> build = new LinkedHashMap<>();
        build.put("commit", commit);
        build.put("changedFiles", changed);
        build.put("builtFrom", builtFrom);
        build.put("jarSha256", Hashing.sha256().hashBytes(Files.readAllBytes(jar)).toString());
        if (!allowDirty && !(changed.isEmpty() && builtFrom.equals(commit)))
            throw new IllegalStateException(home + " is at " + commit + " with the changes " + changed + ", and its jar was built from " + builtFrom +
                                            ". Restore " + FILE_CHANGED_BY_BUILD + ", commit and build it, or use --allow-dirty");
        return build;
    }

    private static Path jar(Path home) throws IOException
    {
        try (Stream<Path> files = Files.list(home.resolve("build")))
        {
            List<Path> jars = files.filter(file -> file.getFileName().toString().matches("dse-db.*\\.jar"))
                                   .filter(file -> !file.toString().endsWith("javadoc.jar") && !file.toString().endsWith("sources.jar"))
                                   .collect(Collectors.toList());
            if (jars.size() != 1)
                throw new IllegalStateException("Not one jar in the build of " + home + ": " + jars);
            return jars.get(0);
        }
    }

    /** The commit that a jar was built from, with a suffix if something was changed. */
    private static String commit(Path jar) throws IOException
    {
        try (JarFile file = new JarFile(jar.toFile());
             InputStream in = file.getInputStream(file.getEntry("org/apache/cassandra/config/version.properties")))
        {
            Properties properties = new Properties();
            properties.load(in);
            return properties.getProperty("GitSHA", UNKNOWN);
        }
    }

    /** The first CPUs of the machine for the nodes, and the last third of its cores for the client. */
    static String[] defaultCpus() throws IOException
    {
        int cpus = Runtime.getRuntime().availableProcessors();
        String siblings = firstLine("/sys/devices/system/cpu/cpu0/topology/thread_siblings_list");
        // The CPUs of a core have either adjacent numbers or numbers half of the CPUs apart.
        boolean adjacent = siblings.equals("0-1") || siblings.equals("0,1");
        boolean apart = siblings.equals("0," + cpus / 2);
        int cores = adjacent || apart ? cpus / 2 : cpus;
        int nodeCores = cores - (cores + 2) / 3;
        if (nodeCores == 0)
            throw new IllegalStateException("Too few cores for the nodes and the client");
        if (adjacent)
            return new String[]{ range(0, 2 * nodeCores), range(2 * nodeCores, cpus) };
        if (apart)
            return new String[]{ range(0, nodeCores) + ',' + range(cores, cores + nodeCores),
                                 range(nodeCores, cores) + ',' + range(cores + nodeCores, cpus) };
        return new String[]{ range(0, nodeCores), range(nodeCores, cpus) };
    }

    private static String range(int from, int to)
    {
        return from + "-" + (to - 1);
    }

    /** The number of CPUs of a list such as {@code 0-3,8}. */
    static int count(String cpus)
    {
        int count = 0;
        for (String part : cpus.split(","))
        {
            String[] range = part.split("-");
            count += range.length == 1 ? 1 : Integer.parseInt(range[1]) - Integer.parseInt(range[0]) + 1;
        }
        return count;
    }

    /** Moves every thread of this process, and with them the later ones, to some CPUs. */
    static void pinThisProcess(String cpus) throws Exception
    {
        run(Paths.get("."), "taskset", "--all-tasks", "--cpu-list", "--pid", cpus, Long.toString(ProcessHandle.current().pid()));
    }

    /** The models of the disks below a device, which can be a logical volume. */
    private static String disks(String device)
    {
        try
        {
            String models = run(Paths.get("."), "lsblk", "--inverse", "--noheadings", "--output", "MODEL", device);
            return Arrays.stream(models.split("\n"))
                         .map(String::trim)
                         .filter(model -> !model.isEmpty())
                         .sorted()
                         .distinct()
                         .collect(Collectors.joining(", "));
        }
        catch (Exception e)
        {
            return UNKNOWN;
        }
    }

    private static String run(Path directory, String... command) throws Exception
    {
        Process process = new ProcessBuilder(command).directory(directory.toFile()).redirectError(ProcessBuilder.Redirect.INHERIT).start();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        int status = process.waitFor();
        if (status != 0)
            throw new IOException(String.join(" ", command) + " ended with status " + status);
        return output;
    }

    private static String field(String file, String name) throws IOException
    {
        if (Files.exists(Paths.get(file)))
        {
            for (String line : Files.readAllLines(Paths.get(file)))
            {
                if (line.startsWith(name))
                    return line.substring(line.indexOf(':') + 1).trim();
            }
        }
        return UNKNOWN;
    }

    private static String firstLine(String file) throws IOException
    {
        return Files.exists(Paths.get(file)) ? Files.readAllLines(Paths.get(file)).get(0).trim() : UNKNOWN;
    }
}
