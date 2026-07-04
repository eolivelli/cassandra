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
import java.util.Map;
import java.util.SplittableRandom;
import java.util.stream.Stream;

import org.junit.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.cassandra.perfparity.datagen.DataGenerator;
import org.apache.cassandra.perfparity.engine.EngineClient;
import org.apache.cassandra.perfparity.report.Report;
import org.apache.cassandra.perfparity.run.LoadRunner;
import org.apache.cassandra.perfparity.run.MixScheduler;
import org.apache.cassandra.perfparity.run.MixedRunner;
import org.apache.cassandra.perfparity.run.RunResult;
import org.apache.cassandra.perfparity.workload.Workload;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class ReportJsonTest
{
    private static final class NoopClient implements EngineClient
    {
        public String engineName()
        {
            return "fake";
        }

        public void setupSchema()
        {
        }

        public void truncate()
        {
        }

        public void write(long id) throws Exception
        {
            Thread.sleep(0, 100_000); // ~0.1ms so histograms are non-trivial
        }

        public boolean readById(long id)
        {
            return true;
        }

        public void search(int queryIndex, SplittableRandom rnd)
        {
        }

        public void finishLoad()
        {
        }

        public void close()
        {
        }
    }

    /** JsonNode.equals is node-type-strict (LongNode(0) != IntNode(0)); compare numbers by value instead */
    private static void assertSameJson(JsonNode expected, JsonNode actual)
    {
        assertTrue("JSON mismatch:\nexpected " + expected + "\nactual   " + actual,
                   expected.equals((a, b) -> {
                       if (a.isNumber() && b.isNumber())
                           return Double.compare(a.doubleValue(), b.doubleValue());
                       return a.equals(b) ? 0 : 1;
                   }, actual));
    }

    @Test
    public void testJsonRoundTripAndFiles() throws Exception
    {
        RunResult result = LoadRunner.run(new NoopClient(), 200, 5000.0, 2,
                                          new PrintStream(new ByteArrayOutputStream()));

        Map<String, Object> config = new LinkedHashMap<>();
        config.put("rows", 200L);
        config.put("rate", 5000.0);
        Report report = new Report("load", "fake", "text", config, result);

        // serialize → parse → same numbers (numeric comparison: reparsing narrows LongNode(0) to IntNode(0))
        ObjectMapper mapper = new ObjectMapper();
        JsonNode reparsed = mapper.readTree(mapper.writeValueAsString(report.json()));
        assertSameJson(report.json(), reparsed);
        assertEquals(200, reparsed.get("ops").get("write").get("count").asLong());
        assertEquals(0, reparsed.get("totalErrors").asLong());
        assertTrue(reparsed.get("ops").get("write").get("opsPerSec").asDouble() > 0);
        double p50 = reparsed.get("ops").get("write").get("latencyMs").get("p50").asDouble();
        double max = reparsed.get("ops").get("write").get("latencyMs").get("max").asDouble();
        assertTrue("p50 " + p50 + " must be positive", p50 > 0);
        assertTrue("max " + max + " must be >= p50", max >= p50);
        assertEquals("load", reparsed.get("phase").asText());
        assertEquals("200", reparsed.get("config").get("rows").asText());
        assertTrue(reparsed.get("coordinatedOmissionNote").asText().contains("coordinated omission"));

        // files: JSON report + write .hgrm land in the report dir
        Path dir = Files.createTempDirectory("perf-parity-report");
        try
        {
            Path json = report.write(dir);
            assertTrue(Files.exists(json));
            // the basename carries the phase (load vs run reports of the same second must not collide)
            assertTrue("filename should carry the phase: " + json,
                       json.getFileName().toString().startsWith("report-load-fake-text-"));
            JsonNode fromDisk = mapper.readTree(json.toFile());
            assertSameJson(report.json(), fromDisk);
            try (Stream<Path> files = Files.list(dir))
            {
                assertTrue(files.anyMatch(p -> p.getFileName().toString().endsWith("-write.hgrm")));
            }

            // the text rendering mentions every populated op and the caveat
            ByteArrayOutputStream text = new ByteArrayOutputStream();
            report.printText(new PrintStream(text));
            String rendered = text.toString();
            assertTrue(rendered.contains("write"));
            assertTrue(rendered.contains("coordinated omission"));
        }
        finally
        {
            try (Stream<Path> files = Files.walk(dir))
            {
                files.sorted((a, b) -> b.compareTo(a)).forEach(p -> p.toFile().delete());
            }
        }
    }

    @Test
    public void testFilenameCollisionAppendsSuffixInsteadOfTruncating() throws Exception
    {
        RunResult result = LoadRunner.run(new NoopClient(), 10, 5000.0, 1,
                                          new PrintStream(new ByteArrayOutputStream()));
        // same Report instance → identical timestamped basename → the second write must collide and suffix
        Report report = new Report("load", "fake", "text", new LinkedHashMap<>(), result);
        Path dir = Files.createTempDirectory("perf-parity-collide");
        try
        {
            Path first = report.write(dir);
            Path second = report.write(dir);
            assertTrue(Files.exists(first));
            assertTrue(Files.exists(second));
            assertFalse("collision must not overwrite the first report", first.equals(second));
            String firstName = first.getFileName().toString();
            String secondName = second.getFileName().toString();
            assertEquals(firstName.replace(".json", "-1.json"), secondName);
        }
        finally
        {
            try (Stream<Path> files = Files.walk(dir))
            {
                files.sorted((a, b) -> b.compareTo(a)).forEach(p -> p.toFile().delete());
            }
        }
    }

    @Test
    public void testPerShapeSearchStatsRoundTrip() throws Exception
    {
        PrintStream sink = new PrintStream(new ByteArrayOutputStream());
        NoopClient client = new NoopClient();
        client.write(0);
        Workload workload = Workload.create("text", new DataGenerator(42), false);
        RunResult run = MixedRunner.run(client, workload, 1, MixScheduler.parse("searches=1"), 5000.0, 2,
                                        0, 200, 0, 42, sink);
        Report report = new Report("run", "fake", "text", new LinkedHashMap<>(), run);

        // per-shape stats present under ops.search.shapes and consistent with the aggregate — after a
        // serialization round trip (what consumers parse)
        ObjectMapper mapper = new ObjectMapper();
        JsonNode reparsed = mapper.readTree(mapper.writeValueAsString(report.json()));
        assertSameJson(report.json(), reparsed);
        JsonNode shapes = reparsed.get("ops").get("search").get("shapes");
        assertEquals(workload.searchCount(), shapes.size());
        long shapeSum = 0;
        for (int i = 0; i < workload.searchCount(); i++)
        {
            JsonNode shape = shapes.get(workload.searchName(i));
            assertTrue("missing shape " + workload.searchName(i), shape != null);
            assertTrue(shape.get("count").asLong() > 0);
            assertTrue(shape.get("opsPerSec").asDouble() > 0);
            assertTrue(shape.get("latencyMs").get("p50").asDouble() >= 0);
            shapeSum += shape.get("count").asLong();
        }
        assertEquals(reparsed.get("ops").get("search").get("count").asLong(), shapeSum);

        // per-shape .hgrm files and text rows
        Path dir = Files.createTempDirectory("perf-parity-shapes");
        try
        {
            Path json = report.write(dir);
            String base = json.getFileName().toString().replace(".json", "");
            for (int i = 0; i < workload.searchCount(); i++)
                assertTrue("missing per-shape hgrm for " + workload.searchName(i),
                           Files.exists(dir.resolve(base + "-search-" + workload.searchName(i) + ".hgrm")));

            ByteArrayOutputStream text = new ByteArrayOutputStream();
            report.printText(new PrintStream(text));
            String rendered = text.toString();
            for (int i = 0; i < workload.searchCount(); i++)
                assertTrue("missing per-shape text row for " + workload.searchName(i),
                           rendered.contains("search/" + workload.searchName(i)));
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
