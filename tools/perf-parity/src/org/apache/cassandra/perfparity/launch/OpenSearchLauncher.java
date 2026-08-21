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

package org.apache.cassandra.perfparity.launch;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;

/**
 * Manages the single-node OpenSearch container via the {@code docker} CLI, with the same image and
 * environment toggles as the migration parity tests' {@code OpenSearchFixture}: {@code discovery.type=single-node},
 * demo config and security plugin disabled (plain HTTP on 9200), modest heap.
 */
public final class OpenSearchLauncher
{
    public static final String DEFAULT_IMAGE = "opensearchproject/opensearch:3.6.0";
    public static final String DEFAULT_NAME = "perf-parity-os";
    public static final int DEFAULT_PORT = 9200;

    private final String name;
    private final String image;
    private final int port;

    public OpenSearchLauncher(String name, String image, int port)
    {
        this.name = name;
        this.image = image;
        this.port = port;
    }

    public void start(String heap, long waitSeconds) throws Exception
    {
        String state = containerState();
        if ("running".equals(state))
        {
            System.out.println("perf-parity: container " + name + " already running");
        }
        else if (state != null)
        {
            System.out.println("perf-parity: starting existing container " + name);
            docker(true, "start", name);
        }
        else
        {
            System.out.println("perf-parity: creating container " + name + " from " + image +
                               " (port " + port + ", heap " + heap + ')');
            docker(true, "run", "-d", "--name", name,
                   "-p", port + ":9200",
                   "-e", "discovery.type=single-node",
                   "-e", "DISABLE_INSTALL_DEMO_CONFIG=true",
                   "-e", "DISABLE_SECURITY_PLUGIN=true",
                   "-e", "OPENSEARCH_JAVA_OPTS=-Xms" + heap + " -Xmx" + heap,
                   image);
        }
        waitForHttp(waitSeconds);
        System.out.println("perf-parity: OpenSearch ready at http://127.0.0.1:" + port);
    }

    public void stop() throws Exception
    {
        if (containerState() == null)
        {
            System.out.println("perf-parity: container " + name + " does not exist");
            return;
        }
        docker(true, "stop", name);
        System.out.println("perf-parity: container " + name + " stopped");
    }

    /** docker rm -f: container and its anonymous volumes (-v) are gone; a later start recreates from scratch */
    public void reset() throws Exception
    {
        if (containerState() == null)
        {
            System.out.println("perf-parity: container " + name + " does not exist — nothing to reset");
            return;
        }
        docker(true, "rm", "-f", "-v", name);
        System.out.println("perf-parity: container " + name + " removed");
    }

    /** {@code running}, {@code exited}, ... or null when the container does not exist */
    private String containerState() throws Exception
    {
        ExecResult r = exec("docker", "inspect", "-f", "{{.State.Status}}", name);
        return r.exitCode == 0 ? r.stdout.trim() : null;
    }

    private void waitForHttp(long waitSeconds) throws Exception
    {
        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + '/'))
                                         .timeout(Duration.ofSeconds(5)).GET().build();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(waitSeconds);
        while (true)
        {
            try
            {
                if (http.send(request, HttpResponse.BodyHandlers.ofString()).statusCode() == 200)
                    return;
            }
            catch (IOException e)
            {
                // not up yet
            }
            if (System.nanoTime() > deadline)
                throw new IllegalStateException("OpenSearch did not answer on port " + port + " within " + waitSeconds +
                                                "s — check 'docker logs " + name + '\'');
            Thread.sleep(1000);
        }
    }

    private void docker(boolean echo, String... args) throws Exception
    {
        String[] cmd = new String[args.length + 1];
        cmd[0] = "docker";
        System.arraycopy(args, 0, cmd, 1, args.length);
        ExecResult r = exec(cmd);
        if (r.exitCode != 0)
            throw new IllegalStateException("'" + String.join(" ", cmd) + "' failed (" + r.exitCode + "): " + r.stdout.trim());
        if (echo && !r.stdout.trim().isEmpty())
            System.out.println(r.stdout.trim());
    }

    private static final class ExecResult
    {
        final int exitCode;
        final String stdout;
        final String stderr;

        ExecResult(int exitCode, String stdout, String stderr)
        {
            this.exitCode = exitCode;
            this.stdout = stdout;
            this.stderr = stderr;
        }
    }

    private static ExecResult exec(String... cmd) throws Exception
    {
        // Merge stderr into stdout: draining the streams sequentially can deadlock when the child fills the
        // un-drained pipe first (e.g. 'docker run' pulling a missing image writes progress to stderr, which
        // can exceed the OS pipe buffer while we block reading stdout to EOF). Interleaved ordering does not
        // matter for any of our docker invocations.
        Process p = new ProcessBuilder(Arrays.asList(cmd)).redirectErrorStream(true).start();
        String stdout = readAll(p.getInputStream());
        int exit = p.waitFor();
        return new ExecResult(exit, stdout, "");
    }

    private static String readAll(InputStream in) throws IOException
    {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[8192];
        int n;
        while ((n = in.read(buf)) != -1)
            out.write(buf, 0, n);
        return new String(out.toByteArray(), StandardCharsets.UTF_8);
    }
}
