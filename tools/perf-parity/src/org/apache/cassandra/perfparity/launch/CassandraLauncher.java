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

package org.apache.cassandra.perfparity.launch;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Starts/stops/resets a single-node Cassandra launched from THIS checkout's {@code ant jar} build
 * (or an extracted {@code ant artifacts} tarball via {@code --cassandra-home}).
 *
 * <p>An isolated configuration is generated under the workdir: a copy of the checkout's {@code conf/}
 * with {@code num_tokens: 1} and a patched jamm agent path, plus a generated {@code cassandra.in.sh}
 * (sourced by {@code bin/cassandra} via {@code CASSANDRA_INCLUDE}) that builds the classpath from
 * {@code build/dse-db*.jar} + {@code build/lib/jars} (falling back to {@code lib/*.jar} for a tarball
 * layout) and points {@code cassandra.storagedir} at the workdir, so data/commitlog/hints/saved_caches
 * all live under the workdir. Listens on 127.0.0.1 with the default ports.
 *
 * <p>The server JVM: {@code bin/cassandra.in.sh} accepts Java 11/17/22+, but this branch's classes are
 * compiled for the JDK that ran {@code ant jar} (JDK 22 per the branch docs), so the server must run
 * under JDK 22+. By default the JDK running this tool is reused ({@code java.home}); override with
 * {@code --java-home}.
 */
public final class CassandraLauncher
{
    public static final int CQL_PORT = 9042;
    private static final String PIDFILE = "cassandra.pid";

    private final Path workdir;
    private final Path home;

    public CassandraLauncher(Path workdir, Path home)
    {
        this.workdir = workdir.toAbsolutePath();
        this.home = home.toAbsolutePath();
    }

    // ------------------------------------------------------------------ conf generation (unit-tested)

    /**
     * Copies {@code home/conf} into {@code workdir/conf} (patching {@code num_tokens} and the hard-coded
     * jamm agent path) and generates {@code workdir/cassandra.in.sh}. Returns the include file path.
     */
    public static Path generateConf(Path workdir, Path home) throws IOException
    {
        Path confDir = workdir.resolve("conf");
        Files.createDirectories(confDir);
        Files.createDirectories(workdir.resolve("data"));
        Files.createDirectories(workdir.resolve("logs"));

        Path sourceConf = home.resolve("conf");
        if (!Files.isDirectory(sourceConf))
            throw new IOException("no conf directory under " + home + " — is this a Cassandra checkout/tarball?");
        try (Stream<Path> files = Files.walk(sourceConf))
        {
            for (Path p : files.collect(Collectors.toList()))
            {
                Path target = confDir.resolve(sourceConf.relativize(p).toString());
                if (Files.isDirectory(p))
                    Files.createDirectories(target);
                else
                    Files.copy(p, target, StandardCopyOption.REPLACE_EXISTING);
            }
        }

        // single-token single node, plus server-side request timeouts aligned with the 60s client budget:
        // the stock defaults (write 2s, read 5s, range 10s) would abort slow Cassandra requests server-side,
        // converting its latency tail into error samples while OpenSearch (whose server does not time out
        // within the 60s budget) records the same stalls as successes — a systematic bias exactly where the
        // comparison matters (review round 2, M17). With both engines on the same 60s budget, a stall in the
        // 12-60s range is an error sample on both.
        Path yaml = confDir.resolve("cassandra.yaml");
        List<String> lines = Files.readAllLines(yaml, StandardCharsets.UTF_8);
        Map<String, String> overrides = new LinkedHashMap<>();
        overrides.put("num_tokens", "num_tokens: 1");
        overrides.put("read_request_timeout", "read_request_timeout: 60000ms");
        overrides.put("range_request_timeout", "range_request_timeout: 60000ms");
        overrides.put("write_request_timeout", "write_request_timeout: 60000ms");
        overrides.put("aggregation_request_timeout", "aggregation_request_timeout: 60000ms");
        Set<String> pending = new LinkedHashSet<>(overrides.keySet());
        for (int i = 0; i < lines.size(); i++)
        {
            for (String key : overrides.keySet())
            {
                if (lines.get(i).matches("^" + key + ":.*"))
                {
                    lines.set(i, overrides.get(key));
                    pending.remove(key);
                }
            }
        }
        for (String key : pending)
            lines.add(overrides.get(key));
        Files.write(yaml, lines, StandardCharsets.UTF_8);

        // cassandra-env.sh hard-codes -javaagent:$CASSANDRA_HOME/lib/jamm-0.4.0.jar, which does not exist in
        // a checkout (jamm is resolved into build/lib/jars); point it at the real jar.
        Path envSh = confDir.resolve("cassandra-env.sh");
        if (Files.exists(envSh))
        {
            Optional<Path> jamm = findJar(home.resolve("build").resolve("lib").resolve("jars"), "jamm-");
            if (!jamm.isPresent())
                jamm = findJar(home.resolve("lib"), "jamm-");
            if (jamm.isPresent())
            {
                String env = new String(Files.readAllBytes(envSh), StandardCharsets.UTF_8);
                env = env.replace("-javaagent:$CASSANDRA_HOME/lib/jamm-0.4.0.jar", "-javaagent:" + jamm.get());
                Files.write(envSh, env.getBytes(StandardCharsets.UTF_8));
            }
        }

        Path include = workdir.resolve("cassandra.in.sh");
        Files.write(include, includeScript(workdir, home).getBytes(StandardCharsets.UTF_8));
        return include;
    }

    private static Optional<Path> findJar(Path dir, String prefix) throws IOException
    {
        if (!Files.isDirectory(dir))
            return Optional.empty();
        try (DirectoryStream<Path> jars = Files.newDirectoryStream(dir, prefix + "*.jar"))
        {
            for (Path p : jars)
                return Optional.of(p);
        }
        return Optional.empty();
    }

    /**
     * The CASSANDRA_INCLUDE fragment. The stock {@code bin/cassandra.in.sh} only puts
     * {@code build/dse-db*.jar} and {@code lib/*.jar} on the classpath, but in a checkout the runtime
     * dependencies live in {@code build/lib/jars} — this include adds them and redirects the storage dir.
     * The Java-detection/JVM-options tail mirrors {@code bin/cassandra.in.sh}.
     */
    static String includeScript(Path workdir, Path home)
    {
        return "# Generated by perf-parity; sourced by bin/cassandra via CASSANDRA_INCLUDE.\n" +
               "CASSANDRA_HOME=\"" + home + "\"\n" +
               "CASSANDRA_CONF=\"" + workdir.resolve("conf") + "\"\n" +
               "cassandra_storagedir=\"" + workdir.resolve("data") + "\"\n" +
               "\n" +
               "CLASSPATH=\"$CASSANDRA_CONF\"\n" +
               "for jar in \"$CASSANDRA_HOME\"/build/dse-db*.jar \"$CASSANDRA_HOME\"/build/lib/jars/*.jar \"$CASSANDRA_HOME\"/lib/*.jar; do\n" +
               "    case \"$jar\" in\n" +
               "        *javadoc*|*sources*|*'*'*) ;;\n" + // skip javadoc/sources jars and unexpanded globs
               "        *) CLASSPATH=\"$CLASSPATH:$jar\" ;;\n" +
               "    esac\n" +
               "done\n" +
               "\n" +
               "# ---- Java detection and per-version JVM options (mirrors bin/cassandra.in.sh) ----\n" +
               "if [ -n \"$JAVA_HOME\" ]; then\n" +
               "    for java in \"$JAVA_HOME\"/bin/amd64/java \"$JAVA_HOME\"/bin/java; do\n" +
               "        if [ -x \"$java\" ]; then\n" +
               "            JAVA=\"$java\"\n" +
               "            break\n" +
               "        fi\n" +
               "    done\n" +
               "else\n" +
               "    JAVA=`command -v java 2> /dev/null`\n" +
               "fi\n" +
               "if [ -z \"$JAVA\" ]; then\n" +
               "    echo \"Unable to find java executable. Check JAVA_HOME and PATH.\" >&2\n" +
               "    exit 1\n" +
               "fi\n" +
               "java_ver_output=`\"$JAVA\" -version 2>&1`\n" +
               "jvmver=`echo \"$java_ver_output\" | grep '[openjdk|java] version' | awk -F'\"' 'NR==1 {print $2}' | cut -d- -f1`\n" +
               "JVM_VERSION=${jvmver%_*}\n" +
               "short=$(echo \"${jvmver}\" | cut -c1-2)\n" +
               "JAVA_VERSION=22\n" +
               "if [ \"$short\" = \"11\" ]; then\n" +
               "    JAVA_VERSION=11\n" +
               "elif [ \"$JVM_VERSION\" \\< \"17\" ]; then\n" +
               "    echo \"perf-parity: unsupported Java version $JVM_VERSION\" >&2\n" +
               "    exit 1\n" +
               "elif [ \"$short\" = \"17\" ]; then\n" +
               "    JAVA_VERSION=17\n" +
               "fi\n" +
               "jvm=`echo \"$java_ver_output\" | grep -A 1 '[openjdk|java] version' | awk 'NR==2 {print $1}'`\n" +
               "case \"$jvm\" in\n" +
               "    OpenJDK)\n" +
               "        JVM_VENDOR=OpenJDK\n" +
               "        JVM_ARCH=`echo \"$java_ver_output\" | awk 'NR==3 {print $2}'`\n" +
               "        ;;\n" +
               "    \"Java(TM)\")\n" +
               "        JVM_VENDOR=Oracle\n" +
               "        JVM_ARCH=`echo \"$java_ver_output\" | awk 'NR==3 {print $3}'`\n" +
               "        ;;\n" +
               "    *)\n" +
               "        JVM_VENDOR=other\n" +
               "        JVM_ARCH=unknown\n" +
               "        ;;\n" +
               "esac\n" +
               "JVM_OPTS_FILE=$CASSANDRA_CONF/jvm${jvmoptions_variant:--clients}.options\n" +
               "if [ $JAVA_VERSION -ge 22 ]; then\n" +
               "    JVM_DEP_OPTS_FILE=$CASSANDRA_CONF/jvm22${jvmoptions_variant:--clients}.options\n" +
               "elif [ $JAVA_VERSION -ge 17 ]; then\n" +
               "    JVM_DEP_OPTS_FILE=$CASSANDRA_CONF/jvm17${jvmoptions_variant:--clients}.options\n" +
               "else\n" +
               "    JVM_DEP_OPTS_FILE=$CASSANDRA_CONF/jvm11${jvmoptions_variant:--clients}.options\n" +
               "fi\n" +
               "for opt in `grep \"^-\" $JVM_OPTS_FILE` `grep \"^-\" $JVM_DEP_OPTS_FILE`; do\n" +
               "    JVM_OPTS=\"$JVM_OPTS $opt\"\n" +
               "done\n";
    }

    // ------------------------------------------------------------------ lifecycle

    public void start(String maxHeap, String javaHome, long waitSeconds) throws Exception
    {
        Path cassandraScript = home.resolve("bin").resolve("cassandra");
        if (!Files.isRegularFile(cassandraScript))
            throw new IllegalStateException("no bin/cassandra under " + home);
        if (!hasServerJar())
            throw new IllegalStateException("no build/dse-db*.jar or lib/*.jar under " + home +
                                            " — run 'ant jar' on this branch first (see tools/perf-parity/README.md)");
        Optional<Long> running = runningPid();
        if (running.isPresent())
            throw new IllegalStateException("Cassandra already running with pid " + running.get() +
                                            " (pidfile " + pidfile() + ')');

        Path include = generateConf(workdir, home);
        Path pidfile = pidfile();
        Files.deleteIfExists(pidfile);

        List<String> cmd = new ArrayList<>();
        cmd.add("/bin/sh");
        cmd.add(cassandraScript.toString());
        cmd.add("-p");
        cmd.add(pidfile.toString());
        ProcessBuilder pb = new ProcessBuilder(cmd);
        pb.environment().put("CASSANDRA_INCLUDE", include.toString());
        pb.environment().put("CASSANDRA_LOG_DIR", workdir.resolve("logs").toString());
        pb.environment().put("MAX_HEAP_SIZE", maxHeap);
        pb.environment().remove("HEAP_NEWSIZE"); // must stay unset with G1
        pb.environment().put("JAVA_HOME", javaHome);
        pb.redirectErrorStream(true);
        Path startupLog = workdir.resolve("logs").resolve("startup.log");
        pb.redirectOutput(startupLog.toFile());

        System.out.println("perf-parity: starting Cassandra from " + home + " (workdir " + workdir +
                           ", heap " + maxHeap + ", JAVA_HOME " + javaHome + ')');
        Process p = pb.start();
        int rc = p.waitFor(); // bin/cassandra daemonizes and exits
        if (rc != 0)
            throw new IllegalStateException("bin/cassandra exited with status " + rc +
                                            " before daemonizing — tail of " + startupLog + ":\n" +
                                            tail(startupLog, 30));

        waitForCql(waitSeconds, startupLog);
        System.out.println("perf-parity: Cassandra ready on 127.0.0.1:" + CQL_PORT + " (pid " +
                           runningPid().map(String::valueOf).orElse("?") + ", logs under " + workdir.resolve("logs") + ')');
    }

    /** last {@code lines} lines of a (possibly missing) log file, for error messages */
    private static String tail(Path log, int lines)
    {
        try
        {
            List<String> all = Files.readAllLines(log, StandardCharsets.UTF_8);
            return String.join("\n", all.subList(Math.max(0, all.size() - lines), all.size()));
        }
        catch (IOException e)
        {
            return "(could not read " + log + ": " + e + ')';
        }
    }

    private boolean hasServerJar() throws IOException
    {
        return findJar(home.resolve("build"), "dse-db").isPresent() ||
               findJar(home.resolve("lib"), "").isPresent();
    }

    private void waitForCql(long waitSeconds, Path startupLog) throws Exception
    {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(waitSeconds);
        while (true)
        {
            try (Socket socket = new Socket())
            {
                socket.connect(new InetSocketAddress("127.0.0.1", CQL_PORT), 1000);
                return;
            }
            catch (IOException e)
            {
                if (!runningPid().isPresent() && Files.exists(pidfile()))
                    throw new IllegalStateException("Cassandra process died during startup — see " + startupLog +
                                                    " and " + workdir.resolve("logs").resolve("system.log"));
                if (System.nanoTime() > deadline)
                    throw new IllegalStateException("Cassandra did not open the CQL port within " + waitSeconds +
                                                    "s — see " + workdir.resolve("logs"));
                Thread.sleep(500);
            }
        }
    }

    public void stop() throws Exception
    {
        // PID-reuse hazard: if Cassandra died and the OS recycled its pid, this destroys an unrelated
        // process — accepted for a local benchmark tool (the pidfile lives in our private workdir).
        Optional<Long> pid = runningPid();
        if (!pid.isPresent())
        {
            System.out.println("perf-parity: Cassandra not running (no live pid at " + pidfile() + ')');
            Files.deleteIfExists(pidfile());
            return;
        }
        ProcessHandle handle = ProcessHandle.of(pid.get())
                                            .orElseThrow(() -> new IllegalStateException("pid " + pid.get() + " vanished"));
        System.out.println("perf-parity: stopping Cassandra pid " + pid.get());
        handle.destroy();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (handle.isAlive() && System.nanoTime() < deadline)
            Thread.sleep(200);
        if (handle.isAlive())
        {
            System.out.println("perf-parity: graceful stop timed out, killing");
            handle.destroyForcibly();
            while (handle.isAlive())
                Thread.sleep(100);
        }
        Files.deleteIfExists(pidfile());
        System.out.println("perf-parity: Cassandra stopped");
    }

    /** stop (if running) + delete the whole workdir (conf, data, commitlog, hints, saved caches, logs) */
    public void reset() throws Exception
    {
        try
        {
            stop();
        }
        catch (Exception e)
        {
            System.out.println("perf-parity: ignoring stop failure during reset: " + e);
        }
        if (Files.exists(workdir))
        {
            try (Stream<Path> tree = Files.walk(workdir))
            {
                tree.sorted(Comparator.reverseOrder()).forEach(p -> {
                    try
                    {
                        Files.delete(p);
                    }
                    catch (IOException e)
                    {
                        throw new UncheckedIOException(e);
                    }
                });
            }
        }
        System.out.println("perf-parity: removed " + workdir);
    }

    public Path pidfile()
    {
        return workdir.resolve(PIDFILE);
    }

    public Optional<Long> runningPid()
    {
        try
        {
            Path pidfile = pidfile();
            if (!Files.exists(pidfile))
                return Optional.empty();
            long pid = Long.parseLong(new String(Files.readAllBytes(pidfile), StandardCharsets.UTF_8).trim());
            return ProcessHandle.of(pid).filter(ProcessHandle::isAlive).isPresent()
                   ? Optional.of(pid)
                   : Optional.empty();
        }
        catch (IOException | NumberFormatException e)
        {
            return Optional.empty();
        }
    }
}
