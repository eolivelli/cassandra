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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import org.junit.Test;

import org.apache.cassandra.utils.JsonUtils;

import static org.apache.cassandra.test.microbench.index.json.BuildComparison.Verdict.FAIL;
import static org.apache.cassandra.test.microbench.index.json.BuildComparison.Verdict.MORE_PAIRS;
import static org.apache.cassandra.test.microbench.index.json.BuildComparison.Verdict.PASS;
import static org.apache.cassandra.test.microbench.index.json.BuildComparison.Verdict.UNDECIDED;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class BuildComparisonTest
{
    private static final double[] SAME = { 100, 101, 99, 100, 101, 99, 100, 101, 99, 100 };

    /** The results of one build, each in an hour of its own; the builds start by turns. */
    private static class Side
    {
        final String build;
        String workload = "SATURATED_WRITE";
        String cpu = "machine";
        double nodeLoad = 0.95;
        double clientLoad = 0.5;
        List<Integer> disturbed = List.of();
        boolean alwaysAtTheSamePlace;
        final Map<Integer, Map<String, Object>> results = new LinkedHashMap<>();

        Side(String build)
        {
            this.build = build;
        }

        /** Adds the runs from 1 on, of a CPU time and a speed. */
        Side runs(double[] cpuTimes, double[] speeds)
        {
            for (int run = 1; run <= cpuTimes.length; run++)
                results.put(run, result(run, cpuTimes[run - 1], speeds[run - 1]));
            return this;
        }

        Map<String, Object> result(int run, double cpuTime, double speed)
        {
            boolean first = build.equals("old") == (alwaysAtTheSamePlace || run % 2 == 1);
            Map<String, Object> metrics = new LinkedHashMap<>();
            metrics.put("cpu", Map.of("unit", "µs", "value", cpuTime, "higherIsBetter", false));
            metrics.put("speed", Map.of("unit", "writes/s", "value", speed, "higherIsBetter", true));
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("status", BenchmarkResults.COMPLETE);
            result.put("workload", workload);
            result.put("run", run);
            result.put("started", String.format("2026-01-01T%02d:%02d:00Z", run, first ? 0 : 1));
            result.put("parameters", Map.of("table", "kv"));
            result.put("environment", Map.of("cpu", cpu));
            result.put("build", Map.of("commit", build));
            result.put("settings", Map.of("compaction_throughput", "0MiB/s"));
            result.put("metrics", metrics);
            result.put("disturbed", disturbed.contains(run));
            result.put("measurements", Map.of("node.cpuLoad", nodeLoad,
                                              "client.cpuLoad", clientLoad,
                                              "foreign.cpuLoad", disturbed.contains(run) ? 0.1 : 0.01));
            result.put("warnings", run == 1 ? List.of("noise") : List.of());
            result.put("configuration", Map.of("cassandra.yaml", Map.of("num_tokens", 16), "jvmOptions", List.of("-ea", "-D" + build)));
            // As it is read from a file.
            return JsonUtils.fromJsonMap(JsonUtils.writeAsJsonString(result));
        }

        BenchmarkResults read()
        {
            return new BenchmarkResults(new ArrayList<>(results.values()));
        }
    }

    private static double[] pairs(int pairs, double factor)
    {
        return Arrays.stream(SAME).limit(pairs).map(value -> value * factor).toArray();
    }

    /** Results where the CPU time and the speed are, apart from a little noise, multiplied by a factor. */
    private static Side side(String build, int pairs, double cpuFactor, double speedFactor)
    {
        return new Side(build).runs(pairs(pairs, cpuFactor), pairs(pairs, speedFactor));
    }

    private static BuildComparison compare(Side old, Side changed)
    {
        return new BuildComparison(old.read(), changed.read());
    }

    private static void assertVerdict(BuildComparison.Verdict expected, Side old, Side changed)
    {
        BuildComparison comparison = compare(old, changed);
        assertEquals(comparison.render(), expected, comparison.verdict());
    }

    @Test
    public void testResultsThatDoNotBelongTogether()
    {
        Side old = side("old", 2, 1, 1);
        List<Map<String, Object>> mixed = new ArrayList<>(old.results.values());
        mixed.add(new Side("new").result(3, 1, 1));
        assertThrows("builds", IllegalArgumentException.class, () -> new BenchmarkResults(mixed));
        mixed.set(2, new Side("old").result(2, 1, 1));
        assertThrows("run twice", IllegalArgumentException.class, () -> new BenchmarkResults(mixed));

        Side otherMachine = new Side("new");
        otherMachine.cpu = "other machine";
        otherMachine.runs(pairs(2, 1), pairs(2, 1));
        assertThrows("machines", IllegalArgumentException.class, () -> compare(old, otherMachine));

        Side otherWorkload = new Side("new");
        otherWorkload.workload = "MAJOR_COMPACTION";
        otherWorkload.runs(pairs(2, 1), pairs(2, 1));
        assertThrows("workloads", IllegalArgumentException.class, () -> compare(old, otherWorkload));
    }

    @Test
    public void testBothMetricsMustPass()
    {
        Side old = side("old", 4, 1, 1);
        assertVerdict(PASS, old, side("new", 4, 1, 1));
        assertVerdict(PASS, old, side("new", 4, 0.9, 1.1));
        assertVerdict(FAIL, old, side("new", 4, 1.1, 1));
        assertVerdict(FAIL, old, side("new", 4, 1, 0.9));

        Side atTheLimit = new Side("new").runs(pairs(4, 1), new double[]{ 95, 100, 94, 99 });
        assertVerdict(MORE_PAIRS, old, atTheLimit);
    }

    @Test
    public void testLooks()
    {
        for (int pairs = 1; pairs <= 3; pairs++)
            assertVerdict(MORE_PAIRS, side("old", pairs, 1, 1), side("new", pairs, 1, 1));

        // Four pairs do not decide, and a fifth one is not looked at.
        double[] speeds = { 95, 100, 94, 99, 100, 101, 99, 100, 101, 99 };
        assertVerdict(MORE_PAIRS, side("old", 5, 1, 1), new Side("new").runs(pairs(5, 1), Arrays.copyOf(speeds, 5)));

        double[] noise = { 90, 110, 95, 105, 100, 90, 110, 95, 105, 100 };
        assertVerdict(MORE_PAIRS, side("old", 9, 1, 1), new Side("new").runs(pairs(9, 1), Arrays.copyOf(noise, 9)));
        assertVerdict(UNDECIDED, side("old", 10, 1, 1), new Side("new").runs(pairs(10, 1), noise));

        // The first decision stays.
        double[] later = pairs(10, 1);
        Arrays.fill(later, 4, 10, 50);
        assertVerdict(PASS, side("old", 10, 1, 1), new Side("new").runs(pairs(10, 1), later));
    }

    /** Frequencies of a simulation of the same rule that is independent of this code. */
    @Test
    public void testErrorsOfTheRule()
    {
        assertFrequencies(0.01, 1, 100, 0, 4.4);
        assertFrequencies(0.01, 0.97, 5.6, 5.6, 9.6);
        assertFrequencies(0.01, 0.95, 0, 99, 5.6);
        assertFrequencies(0.02, 1, 88, 0, 6.9);
        assertFrequencies(0.02, 0.95, 0.1, 60, 8.2);
        assertFrequencies(0.05, 1, 29, 0.6, 9.1);
    }

    private static void assertFrequencies(double noise, double ratio, double pass, double fail, double meanPairs)
    {
        int trials = 10_000;
        Random random = new Random(1);
        int passed = 0;
        int failed = 0;
        int pairs = 0;
        for (int trial = 0; trial < trials; trial++)
        {
            double[] ratios = new double[10];
            for (int i = 0; i < ratios.length; i++)
                ratios[i] = ratio * Math.exp(Math.sqrt(2) * noise * random.nextGaussian());
            BuildComparison.Decision decision = BuildComparison.decide(List.of(ratios), look -> true);
            passed += decision.verdict == PASS ? 1 : 0;
            failed += decision.verdict == FAIL ? 1 : 0;
            pairs += decision.pairs;
        }
        String title = "noise " + noise + ", ratio " + ratio;
        assertEquals(title, pass, 100.0 * passed / trials, 2);
        assertEquals(title, fail, 100.0 * failed / trials, 2);
        assertEquals(title, meanPairs, (double) pairs / trials, 0.15);
    }

    @Test
    public void testDisturbedRunsDoNotCount()
    {
        Side old = side("old", 4, 1, 1);
        Side disturbed = new Side("new");
        disturbed.disturbed = List.of(2);
        disturbed.runs(pairs(4, 1), pairs(4, 1));
        assertVerdict(MORE_PAIRS, old, disturbed);
        String text = compare(old, disturbed).render();
        assertTrue(text, text.contains("during the runs 2 (1.0% and 10.0%), these pairs do not count"));

        // Of five pairs, three started with the old build and only one, the disturbed one apart, with the new build.
        disturbed.runs(pairs(5, 1), pairs(5, 1));
        assertVerdict(MORE_PAIRS, side("old", 5, 1, 1), disturbed);
        disturbed.runs(pairs(6, 1), pairs(6, 1));
        assertVerdict(PASS, side("old", 6, 1, 1), disturbed);
    }

    @Test
    public void testSpeedThatTheNodesDoNotLimit()
    {
        Side idle = new Side("old");
        idle.nodeLoad = 0.7;
        idle.runs(pairs(4, 1), pairs(4, 1));
        assertVerdict(UNDECIDED, idle, side("new", 4, 1, 1));
        assertVerdict("the CPU time is enough to fail", FAIL, idle, side("new", 4, 1.1, 1));

        // The change makes the nodes wait.
        Side waiting = new Side("new");
        waiting.nodeLoad = 0.7;
        waiting.runs(pairs(4, 1), pairs(4, 0.9));
        assertVerdict(FAIL, side("old", 4, 1, 1), waiting);

        Side busyClient = new Side("new");
        busyClient.clientLoad = 0.9;
        busyClient.runs(pairs(4, 1), pairs(4, 1));
        assertVerdict(UNDECIDED, side("old", 4, 1, 1), busyClient);

        Side compaction = new Side("old");
        compaction.workload = "MAJOR_COMPACTION";
        compaction.nodeLoad = 0.2;
        compaction.runs(pairs(4, 1), pairs(4, 1));
        Side compactionAfter = new Side("new");
        compactionAfter.workload = "MAJOR_COMPACTION";
        compactionAfter.runs(pairs(4, 1), pairs(4, 1));
        assertVerdict(PASS, compaction, compactionAfter);
    }

    private static void assertVerdict(String message, BuildComparison.Verdict expected, Side old, Side changed)
    {
        assertEquals(message, expected, compare(old, changed).verdict());
    }

    @Test
    public void testPairsMustAlternate()
    {
        Side old = new Side("old");
        old.alwaysAtTheSamePlace = true;
        Side changed = new Side("new");
        changed.alwaysAtTheSamePlace = true;
        assertThrows(IllegalArgumentException.class,
                     () -> compare(old.runs(pairs(4, 1), pairs(4, 1)), changed.runs(pairs(4, 1), pairs(4, 1))));

        Side later = side("new", 4, 1, 1);
        later.results.forEach((run, result) -> result.put("started", "2026-01-02T0" + run + ":00:00Z"));
        assertThrows(IllegalArgumentException.class, () -> compare(side("old", 4, 1, 1), later));
    }

    @Test
    public void testResultOfOneBuildOnlyWithholdsThePass()
    {
        Side old = side("old", 5, 1, 1);
        assertVerdict(MORE_PAIRS, old, side("new", 4, 1, 1));
        String text = compare(old, side("new", 4, 1, 1)).render();
        assertTrue(text, text.contains("the runs [5] have the result of one build only"));
        assertVerdict(FAIL, old, side("new", 4, 1.1, 1));
    }

    @Test
    public void testInterval()
    {
        // The logarithms are 0 and +-0.01 with a standard deviation of 0.01, and the factor for 2 degrees of freedom is 4.303.
        BuildComparison.Ratio ratio = new BuildComparison.Ratio(new double[]{ Math.exp(-0.01), 1, Math.exp(0.01) });
        assertEquals(1, ratio.mean, 1e-9);
        assertEquals(0.01, ratio.deviation, 1e-9);
        assertEquals(Math.exp(-4.3027 * 0.01 / Math.sqrt(3)), ratio.lower, 1e-5);
        assertEquals(Math.exp(4.3027 * 0.01 / Math.sqrt(3)), ratio.upper, 1e-5);
    }

    @Test
    public void testText()
    {
        String text = compare(side("old", 4, 1, 1), side("new", 4, 1, 1)).render();
        assertTrue(text, text.contains("| SATURATED_WRITE | table kv | µs | 4 | 100 | 100 | 1.000 | 1.000 to 1.000 | 0.0% | pass | pass |\n"));
        assertTrue(text, text.contains("| SATURATED_WRITE | table kv | writes/s | 4 | 100 | 100 | 1.000 | 1.000 to 1.000 | 0.0% | pass | pass |\n"));
        assertTrue(text, text.contains("only the baseline has [-Dold], only the candidate has [-Dnew]\n"));
        assertTrue(text, text.contains("- SATURATED_WRITE table kv: noise (run 1)\n"));
        assertTrue(text, text.contains("- SATURATED_WRITE, table kv: compaction_throughput 0MiB/s\n"));
        assertFalse(text, text.contains("do not count"));
    }
}
