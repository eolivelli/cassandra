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
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.cassandra.utils.JsonUtils;

/**
 * The complete results of a directory, one per measurement, in groups that differ in nothing but the number of the run.
 */
class BenchmarkResults
{
    static final String COMPLETE = "complete";
    static final String FAILED = "failed";

    /** Results of the same workload with the same parameters, by the number of the run. */
    static class Group
    {
        final String name;
        final Map<Integer, Map<String, Object>> runs = new TreeMap<>();

        private Group(String name)
        {
            this.name = name;
        }

        Map<String, Object> first()
        {
            return runs.values().iterator().next();
        }

        String workload()
        {
            return (String) first().get("workload");
        }

        Map<String, Object> parameters()
        {
            return map(first().get("parameters"));
        }

        /** The names of the metrics, the CPU time first. */
        List<String> metrics()
        {
            return new ArrayList<>(map(first().get("metrics")).keySet());
        }

        String unit(String metric)
        {
            return (String) metric(first(), metric).get("unit");
        }

        boolean higherIsBetter(String metric)
        {
            return (Boolean) metric(first(), metric).get("higherIsBetter");
        }

        double value(String metric, int run)
        {
            return ((Number) metric(runs.get(run), metric).get("value")).doubleValue();
        }

        private static Map<String, Object> metric(Map<String, Object> result, String metric)
        {
            return map(map(result.get("metrics")).get(metric));
        }

        Instant started(int run)
        {
            return Instant.parse((String) runs.get(run).get("started"));
        }

        /** Whether other processes used too much of the machine. */
        boolean isDisturbed(int run)
        {
            return (Boolean) runs.get(run).get("disturbed");
        }

        /** The part of the CPUs of the machine that other processes used. */
        double foreignLoad(int run)
        {
            return ((Number) map(runs.get(run).get("measurements")).get("foreign.cpuLoad")).doubleValue();
        }

        /** The mean part of its CPUs that a side, node or client, used in some runs. */
        double meanLoad(String side, List<Integer> some)
        {
            return some.stream()
                       .mapToDouble(run -> ((Number) map(runs.get(run).get("measurements")).get(side + ".cpuLoad")).doubleValue())
                       .average()
                       .orElse(0);
        }
    }

    final Map<String, Object> environment;
    final Map<String, Object> build;
    final Map<String, Group> groups = new TreeMap<>();

    static List<Path> files(Path directory) throws IOException
    {
        try (Stream<Path> files = Files.list(directory))
        {
            return files.filter(file -> file.toString().endsWith(".json")).sorted().collect(Collectors.toList());
        }
    }

    static BenchmarkResults read(Path directory) throws Exception
    {
        List<Map<String, Object>> results = new ArrayList<>();
        for (Path file : files(directory))
        {
            Map<String, Object> result = JsonUtils.fromJsonMap(Files.readString(file));
            if (result.get("status").equals(COMPLETE))
                results.add(result);
        }
        if (results.isEmpty())
            throw new IllegalArgumentException("No results in " + directory);
        return new BenchmarkResults(results);
    }

    BenchmarkResults(List<Map<String, Object>> results)
    {
        environment = map(results.get(0).get("environment"));
        build = map(results.get(0).get("build"));
        for (Map<String, Object> result : results)
        {
            checkEqual("environments", environment, map(result.get("environment")));
            checkEqual("builds", build, map(result.get("build")));
            String name = group(result);
            Integer run = (Integer) result.get("run");
            if (groups.computeIfAbsent(name, Group::new).runs.put(run, result) != null)
                throw new IllegalArgumentException("Two results of run " + run + " of " + name);
        }
    }

    /** The name of the group of a result, which has to be read from a file. */
    static String group(Map<String, Object> result)
    {
        return result.get("workload") + " " + result.get("parameters") + ' ' + result.get("settings");
    }

    static void checkEqual(String what, Map<String, Object> left, Map<String, Object> right)
    {
        List<String> differences = differences(left, right);
        if (!differences.isEmpty())
            throw new IllegalArgumentException("The results are of different " + what + ": " + String.join(", ", differences));
    }

    static List<String> differences(Map<String, Object> left, Map<String, Object> right)
    {
        Set<String> names = new HashSet<>(left.keySet());
        names.addAll(right.keySet());
        return names.stream()
                    .filter(name -> !String.valueOf(left.get(name)).equals(String.valueOf(right.get(name))))
                    .sorted()
                    .map(name -> name + " (" + left.get(name) + " and " + right.get(name) + ')')
                    .collect(Collectors.toList());
    }

    /** Every warning of the results, with the runs that have it. */
    Map<String, String> warnings()
    {
        Map<String, String> warnings = new LinkedHashMap<>();
        for (Group group : groups.values())
        {
            String title = group.workload() + ' ' + inline(group.parameters()) + ": ";
            group.runs.forEach((run, result) -> {
                for (Object warning : (List<?>) result.get("warnings"))
                    warnings.merge(title + warning, "run " + run, (runs, more) -> runs + ", " + more);
            });
        }
        return warnings;
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> map(Object value)
    {
        return (Map<String, Object>) value;
    }

    static String inline(Map<String, Object> map)
    {
        List<String> entries = new ArrayList<>();
        map.forEach((key, value) -> entries.add(key + ' ' + value));
        return String.join(", ", entries);
    }

    static String number(double value)
    {
        return value == Math.rint(value) || value >= 1000 ? String.format(Locale.ROOT, "%,.0f", value)
                                                          : String.format(Locale.ROOT, "%.2f", value);
    }
}
