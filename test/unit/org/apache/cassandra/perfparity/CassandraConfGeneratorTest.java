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

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.stream.Stream;

import org.junit.Test;

import org.apache.cassandra.perfparity.launch.CassandraLauncher;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class CassandraConfGeneratorTest
{
    @Test
    public void testGenerateConfAgainstThisCheckout() throws Exception
    {
        // the build runs from the checkout root, which has the real conf/ templates
        Path home = Paths.get(System.getProperty("user.dir"));
        assertTrue("expected to run from a checkout with conf/cassandra.yaml",
                   Files.exists(home.resolve("conf").resolve("cassandra.yaml")));

        Path workdir = Files.createTempDirectory("perf-parity-conf");
        try
        {
            Path include = CassandraLauncher.generateConf(workdir, home);

            // isolated dirs created
            assertTrue(Files.isDirectory(workdir.resolve("conf")));
            assertTrue(Files.isDirectory(workdir.resolve("data")));
            assertTrue(Files.isDirectory(workdir.resolve("logs")));

            // yaml copied and patched to a single token
            List<String> yaml = Files.readAllLines(workdir.resolve("conf").resolve("cassandra.yaml"), StandardCharsets.UTF_8);
            assertEquals(1, yaml.stream().filter(l -> l.startsWith("num_tokens:")).count());
            assertTrue(yaml.contains("num_tokens: 1"));

            // per-version jvm options templates came along (the include reads them)
            assertTrue(Files.exists(workdir.resolve("conf").resolve("jvm-server.options")));
            assertTrue(Files.exists(workdir.resolve("conf").resolve("jvm22-server.options")));

            // the generated include points at the workdir conf/data and the checkout's build classpath
            String script = new String(Files.readAllBytes(include), StandardCharsets.UTF_8);
            assertTrue(script.contains("CASSANDRA_HOME=\"" + home.toAbsolutePath() + '"'));
            assertTrue(script.contains("CASSANDRA_CONF=\"" + workdir.resolve("conf") + '"'));
            assertTrue(script.contains("cassandra_storagedir=\"" + workdir.resolve("data") + '"'));
            assertTrue(script.contains("/build/dse-db*.jar"));
            assertTrue(script.contains("/build/lib/jars/*.jar"));

            // cassandra-env.sh no longer points at the non-existent lib/jamm-0.4.0.jar when the build has jamm
            if (Files.isDirectory(home.resolve("build").resolve("lib").resolve("jars")))
            {
                boolean hasJamm;
                try (Stream<Path> jars = Files.list(home.resolve("build").resolve("lib").resolve("jars")))
                {
                    hasJamm = jars.anyMatch(p -> p.getFileName().toString().startsWith("jamm-"));
                }
                if (hasJamm)
                {
                    String env = new String(Files.readAllBytes(workdir.resolve("conf").resolve("cassandra-env.sh")),
                                            StandardCharsets.UTF_8);
                    assertTrue("cassandra-env.sh should point jamm at build/lib/jars",
                               env.contains("build/lib/jars/jamm-"));
                }
            }
        }
        finally
        {
            try (Stream<Path> files = Files.walk(workdir))
            {
                files.sorted((a, b) -> b.compareTo(a)).forEach(p -> p.toFile().delete());
            }
        }
    }
}
