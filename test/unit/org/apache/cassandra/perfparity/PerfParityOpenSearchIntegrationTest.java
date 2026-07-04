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

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.stream.Stream;

import org.junit.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.cassandra.index.sai.migration.OpenSearchFixture;
import org.apache.cassandra.perfparity.datagen.DataGenerator;
import org.apache.cassandra.perfparity.engine.OpenSearchClient;
import org.apache.cassandra.perfparity.report.Report;
import org.apache.cassandra.perfparity.run.LoadRunner;
import org.apache.cassandra.perfparity.run.MixScheduler;
import org.apache.cassandra.perfparity.run.MixedRunner;
import org.apache.cassandra.perfparity.run.OpType;
import org.apache.cassandra.perfparity.run.RunResult;
import org.apache.cassandra.perfparity.workload.Workload;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Drives the perf-parity load and mixed phases programmatically against the shared
 * {@link OpenSearchFixture} container (Docker required, image pinned to {@value OpenSearchFixture#IMAGE}),
 * at tiny scale: every workload's mapping, writes, GETs and search/aggregation bodies must be accepted with
 * zero errors, land the expected document counts, and produce plausible reports.
 */
public class PerfParityOpenSearchIntegrationTest
{
    private static final long ROWS = 200;
    private static final long OPS = 240;

    @Test
    public void testTextWorkload() throws Exception
    {
        loadAndRun("text");
    }

    @Test
    public void testNestedWorkload() throws Exception
    {
        loadAndRun("nested");
    }

    @Test
    public void testAggregationWorkload() throws Exception
    {
        loadAndRun("aggregation");
    }

    private static void loadAndRun(String workloadName) throws Exception
    {
        OpenSearchFixture fixture = OpenSearchFixture.instance();
        PrintStream sink = new PrintStream(new ByteArrayOutputStream());
        Workload workload = Workload.create(workloadName, new DataGenerator(42), false);
        OpenSearchClient client = new OpenSearchClient(fixture.baseUrl(), workload);
        try
        {
            client.setupSchema();
            client.truncate();

            RunResult load = LoadRunner.run(client, ROWS, 2000.0, 4, sink);
            assertEquals(ROWS, (long) load.counts.get(OpType.WRITE));
            assertEquals("load phase reported errors", 0, load.totalErrors());

            // finishLoad() refreshed the index: exactly the requested corpus is searchable
            JsonNode count = fixture.request("GET", '/' + workload.index() + "/_count", null);
            assertEquals(ROWS, count.get("count").asLong());
            // and point reads see it
            assertTrue(client.readById(0));
            assertTrue(client.readById(ROWS - 1));

            // the pre-run corpus sanity check passes for the loaded size and fails loudly for a larger one
            client.verifyCorpus(ROWS);
            try
            {
                client.verifyCorpus(ROWS + 1);
                fail("verifyCorpus must reject --rows larger than the loaded corpus");
            }
            catch (IllegalStateException expected)
            {
            }

            RunResult run = MixedRunner.run(client, workload, ROWS, MixScheduler.parse("writes=20,reads=40,searches=40"),
                                            1000.0, 4, 0, OPS, 0, 42, sink);
            assertEquals("mixed phase reported errors", 0, run.totalErrors());
            assertTrue(run.counts.get(OpType.WRITE) > 0);
            assertTrue(run.counts.get(OpType.READ) > 0);
            assertTrue(run.counts.get(OpType.SEARCH) > 0);
            assertTrue(run.totalOps() >= OPS);

            assertReport(run, workloadName);
        }
        finally
        {
            fixture.deleteIndex(workload.index());
            client.close();
        }
    }

    private static void assertReport(RunResult run, String workloadName) throws Exception
    {
        Path dir = Files.createTempDirectory("perf-parity-os-it");
        try
        {
            Report report = new Report("run", "opensearch", workloadName, new LinkedHashMap<>(), run);
            Path json = report.write(dir);
            assertTrue(Files.exists(json));
            JsonNode node = new ObjectMapper().readTree(json.toFile());
            assertEquals(0, node.get("totalErrors").asLong());
            for (OpType t : OpType.values())
            {
                JsonNode op = node.get("ops").get(t.label);
                assertTrue("non-zero throughput for " + t.label, op.get("opsPerSec").asDouble() > 0);
                double p50 = op.get("latencyMs").get("p50").asDouble();
                assertTrue("plausible latency for " + t.label + ": " + p50, p50 > 0 && p50 < 60_000);
            }
        }
        finally
        {
            try (Stream<Path> files = Files.walk(dir))
            {
                files.sorted((a, b) -> b.compareTo(a)).forEach(p -> p.toFile().delete());
            }
        }
    }
}
