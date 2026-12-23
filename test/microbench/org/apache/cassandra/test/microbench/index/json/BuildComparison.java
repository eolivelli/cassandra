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

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeSet;
import java.util.function.IntPredicate;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import org.apache.commons.math3.distribution.TDistribution;
import org.apache.commons.math3.stat.StatUtils;

import static org.apache.cassandra.test.microbench.index.json.BenchmarkResults.inline;
import static org.apache.cassandra.test.microbench.index.json.BenchmarkResults.map;
import static org.apache.cassandra.test.microbench.index.json.BenchmarkResults.number;

/**
 * Compares the results of two builds that ran alternately. The runs with the same number are a pair, and each pair gives a
 * ratio of the performance of the candidate to the one of the baseline, for the CPU time of the nodes per operation and
 * for the speed. Where lower is better it is the inverse of the ratio of the values, so that below 1 always means worse.
 * The mean ratio and its confidence interval are computed on the logarithms, with the t distribution.
 * <p>
 * The decision is looked for after 4, 6 and 10 pairs only: with a look after every pair a loss at the limit would pass by
 * chance much more often. Half of the pairs of a look started with each build, so an effect of the order cancels. Runs
 * that other processes disturbed do not count.
 */
class BuildComparison
{
    /** A build may lose less than 3%. */
    static final double LIMIT = 0.97;

    private static final double CONFIDENCE = 0.95;

    /** The numbers of pairs after which a decision is possible; more than the last cost too much time. */
    private static final int[] LOOKS = { 4, 6, 10 };
    static final int MAX_PAIRS = LOOKS[LOOKS.length - 1];

    /** From the least to the most important, when several are put together. */
    enum Verdict
    {
        PASS("pass", 0), MORE_PAIRS("more pairs needed", 4), UNDECIDED("not decided", 3), FAIL("fail", 2);

        final String text;
        final int exitStatus;

        Verdict(String text, int exitStatus)
        {
            this.text = text;
            this.exitStatus = exitStatus;
        }

        Verdict and(Verdict other)
        {
            return compareTo(other) > 0 ? this : other;
        }
    }

    /** The ratios of one metric. */
    static class Ratio
    {
        final double mean;
        final double deviation;
        final double lower;
        final double upper;

        Ratio(double[] ratios)
        {
            int pairs = ratios.length;
            double[] logs = Arrays.stream(ratios).map(Math::log).toArray();
            double meanLog = StatUtils.mean(logs);
            mean = Math.exp(meanLog);
            deviation = pairs < 2 ? Double.NaN : Math.sqrt(StatUtils.variance(logs));
            double factor = pairs < 2 ? Double.NaN : new TDistribution(pairs - 1).inverseCumulativeProbability((1 + CONFIDENCE) / 2);
            double margin = factor * deviation / Math.sqrt(pairs);
            lower = Math.exp(meanLog - margin);
            upper = Math.exp(meanLog + margin);
        }

        private Verdict verdict()
        {
            return lower > LIMIT ? Verdict.PASS : upper < LIMIT ? Verdict.FAIL : Verdict.MORE_PAIRS;
        }
    }

    static class Decision
    {
        final Verdict verdict;

        /** The pairs of the look that decided, or of the last one. */
        final int pairs;

        Decision(Verdict verdict, int pairs)
        {
            this.verdict = verdict;
            this.pairs = pairs;
        }
    }

    /**
     * The first decision of the looks.
     *
     * @param ratios            the ratios of each metric, in the same order of the pairs
     * @param isSpeedMeaningful whether the metrics after the first one can be judged after a number of pairs
     */
    static Decision decide(List<double[]> ratios, IntPredicate isSpeedMeaningful)
    {
        int available = ratios.get(0).length;
        int pairs = available;
        for (int look : LOOKS)
        {
            if (look > available)
                break;
            pairs = look;
            Verdict verdict = Verdict.PASS;
            for (int i = 0; i < ratios.size(); i++)
                verdict = verdict.and(verdict(ratios.get(i), look, i == 0 || isSpeedMeaningful.test(look)));
            if (verdict == Verdict.MORE_PAIRS && look == MAX_PAIRS)
                verdict = Verdict.UNDECIDED;
            if (verdict != Verdict.MORE_PAIRS)
                return new Decision(verdict, look);
        }
        return new Decision(Verdict.MORE_PAIRS, pairs);
    }

    private static Verdict verdict(double[] ratios, int look, boolean isMeaningful)
    {
        return isMeaningful ? new Ratio(Arrays.copyOf(ratios, look)).verdict() : Verdict.UNDECIDED;
    }

    private final BenchmarkResults baseline;
    private final BenchmarkResults candidate;
    private final List<String> notes = new ArrayList<>();
    private final StringBuilder rows = new StringBuilder();
    private Verdict verdict = Verdict.PASS;

    BuildComparison(BenchmarkResults baseline, BenchmarkResults candidate)
    {
        this(baseline, candidate, group -> true);
    }

    /** @param groups the names of the groups of results to compare */
    BuildComparison(BenchmarkResults baseline, BenchmarkResults candidate, Predicate<String> groups)
    {
        this.baseline = baseline;
        this.candidate = candidate;
        BenchmarkResults.checkEqual("environments", baseline.environment, candidate.environment);
        TreeSet<String> names = new TreeSet<>(baseline.groups.keySet());
        names.removeIf(groups.negate());
        TreeSet<String> others = new TreeSet<>(candidate.groups.keySet());
        others.removeIf(groups.negate());
        if (names.isEmpty() || !names.equals(others))
            throw new IllegalArgumentException("The results are of different workloads, parameters or settings:\n" +
                                               String.join("\n", names) + "\nand\n" + String.join("\n", others));
        for (String name : names)
            compare(baseline.groups.get(name), candidate.groups.get(name));
    }

    /** The most important verdict of the workloads. */
    Verdict verdict()
    {
        return verdict;
    }

    private void compare(BenchmarkResults.Group before, BenchmarkResults.Group after)
    {
        String title = before.workload() + ' ' + inline(before.parameters());
        if (before.workload().equals(BenchmarkWorkload.HELD_RATE.toString()))
            throw new IllegalArgumentException(title + ": the search of a rate is too coarse for a comparison");
        noteConfiguration(title, before, after);

        TreeSet<Integer> runs = new TreeSet<>(before.runs.keySet());
        runs.retainAll(after.runs.keySet());
        TreeSet<Integer> alone = new TreeSet<>(before.runs.keySet());
        alone.addAll(after.runs.keySet());
        alone.removeAll(runs);

        List<Integer> pairs = pairs(title, before, after, runs);
        List<double[]> ratios = new ArrayList<>();
        for (String metric : before.metrics())
            ratios.add(pairs.stream().mapToDouble(run -> ratio(before, after, metric, run)).toArray());
        Decision decision = decide(ratios, look -> isSpeedOfNodes(before, after, pairs.subList(0, look)));
        Verdict result = decision.verdict;
        if (!alone.isEmpty())
        {
            notes.add(title + ": the runs " + alone + " have the result of one build only, repeat them with --first-run");
            result = result.and(Verdict.MORE_PAIRS);
        }
        verdict = verdict.and(result);

        List<Integer> used = pairs.subList(0, decision.pairs);
        boolean isSpeedMeaningful = isSpeedOfNodes(before, after, used);
        if (!isSpeedMeaningful && !used.isEmpty())
            notes.add(title + ": the nodes did not limit the speed, which hides a loss; more pairs do not help, change --threads or the CPUs");
        for (int i = 0; i < ratios.size(); i++)
        {
            String metric = before.metrics().get(i);
            Ratio ratio = new Ratio(Arrays.copyOf(ratios.get(i), used.size()));
            Verdict own = used.size() < LOOKS[0] ? Verdict.MORE_PAIRS : verdict(ratios.get(i), used.size(), i == 0 || isSpeedMeaningful);
            rows.append(String.format(Locale.ROOT, "| %s | %s | %s | %d | %s | %s | %s | %s | %s | %s | %s |\n",
                                      before.workload(), inline(before.parameters()), before.unit(metric), used.size(),
                                      median(before, metric, used), median(after, metric, used),
                                      used.isEmpty() ? "n/a" : String.format(Locale.ROOT, "%.3f", ratio.mean),
                                      used.size() < 2 ? "n/a" : String.format(Locale.ROOT, "%.3f to %.3f", ratio.lower, ratio.upper),
                                      used.size() < 2 ? "n/a" : String.format(Locale.ROOT, "%.1f%%", 100 * ratio.deviation),
                                      own.text, result.text));
        }
    }

    /** The undisturbed pairs in the order of their runs, but by turns one that started with each build. */
    private List<Integer> pairs(String title, BenchmarkResults.Group before, BenchmarkResults.Group after, TreeSet<Integer> runs)
    {
        List<Integer> baselineFirst = new ArrayList<>();
        List<Integer> candidateFirst = new ArrayList<>();
        List<String> disturbed = new ArrayList<>();
        boolean sameOrder = true;
        Boolean lastOrder = null;
        Instant lastStart = Instant.MIN;
        for (int run : runs)
        {
            boolean order = before.started(run).isBefore(after.started(run));
            Instant first = order ? before.started(run) : after.started(run);
            if (!first.isAfter(lastStart))
                throw new IllegalArgumentException(title + ": the pairs did not run one after the other");
            lastStart = order ? after.started(run) : before.started(run);
            sameOrder &= lastOrder == null || lastOrder == order;
            lastOrder = order;

            if (before.isDisturbed(run) || after.isDisturbed(run))
                disturbed.add(String.format(Locale.ROOT, "%d (%.1f%% and %.1f%%)", run, 100 * before.foreignLoad(run), 100 * after.foreignLoad(run)));
            else
                (order ? baselineFirst : candidateFirst).add(run);
        }
        if (sameOrder && runs.size() >= LOOKS[0])
            throw new IllegalArgumentException(title + ": every pair started with the same build");
        if (!disturbed.isEmpty())
            notes.add(title + ": other processes used the CPUs during the runs " + String.join(", ", disturbed) + ", these pairs do not count");

        List<Integer> pairs = new ArrayList<>();
        for (int i = 0; i < Math.min(baselineFirst.size(), candidateFirst.size()); i++)
            pairs.addAll(List.of(baselineFirst.get(i), candidateFirst.get(i)));
        return pairs;
    }

    private static double ratio(BenchmarkResults.Group before, BenchmarkResults.Group after, String metric, int run)
    {
        double ratio = after.value(metric, run) / before.value(metric, run);
        return before.higherIsBetter(metric) ? ratio : 1 / ratio;
    }

    /**
     * Whether the speed shows what the nodes can do. Of a load that does not use the CPUs of the baseline up, or that the
     * client limits, a loss is hidden. A major compaction is a load of a few threads, which always run.
     */
    private static boolean isSpeedOfNodes(BenchmarkResults.Group before, BenchmarkResults.Group after, List<Integer> runs)
    {
        return before.workload().equals(BenchmarkWorkload.MAJOR_COMPACTION.toString()) ||
               before.meanLoad("node", runs) >= BenchmarkRunner.BUSY &&
               before.meanLoad("client", runs) <= BenchmarkRunner.BUSY &&
               after.meanLoad("client", runs) <= BenchmarkRunner.BUSY;
    }

    private static String median(BenchmarkResults.Group group, String metric, List<Integer> runs)
    {
        if (runs.isEmpty())
            return "n/a";
        return number(StatUtils.percentile(runs.stream().mapToDouble(run -> group.value(metric, run)).toArray(), 50));
    }

    private void noteConfiguration(String title, BenchmarkResults.Group before, BenchmarkResults.Group after)
    {
        for (String part : List.of("cassandra.yaml", "jvmOptions"))
        {
            Object left = map(before.first().get("configuration")).get(part);
            Object right = map(after.first().get("configuration")).get(part);
            if (left.equals(right))
                continue;
            String differences;
            if (left instanceof Map)
                differences = String.join(", ", BenchmarkResults.differences(map(left), map(right)));
            else
                differences = "only the baseline has " + without((List<?>) left, (List<?>) right) +
                              ", only the candidate has " + without((List<?>) right, (List<?>) left);
            notes.add(title + ": the builds have different " + part + ": " + differences);
        }
    }

    private static List<?> without(List<?> left, List<?> right)
    {
        return left.stream().filter(value -> !right.contains(value)).collect(Collectors.toList());
    }

    String render()
    {
        StringBuilder text = new StringBuilder("# Comparison of two builds\n\n");
        text.append("- Baseline: ").append(inline(baseline.build)).append('\n');
        text.append("- Candidate: ").append(inline(candidate.build)).append('\n');
        text.append("- Machine: ").append(inline(baseline.environment)).append("\n\n");
        text.append("The ratio is the performance of the candidate relative to the baseline, below 1 is worse, with its 95% confidence\n");
        text.append("interval. A metric passes when the interval is above ").append(LIMIT).append(" and fails when it is below; a workload\n");
        text.append("passes when all its metrics do. It is decided after ").append(Arrays.toString(LOOKS)).append(" pairs.\n\n");
        text.append("| Workload | Parameters | Metric | Pairs | Baseline, median | Candidate, median | Ratio | 95% interval ");
        text.append("| Deviation of the ratios | Verdict of the metric | Verdict |\n");
        text.append("| :--- | :--- | :--- | ---: | ---: | ---: | ---: | :--- | ---: | :--- | :--- |\n");
        text.append(rows);
        if (!notes.isEmpty())
            text.append('\n');
        for (String note : notes)
            text.append("- ").append(note).append('\n');
        appendWarnings(text, "baseline", baseline);
        appendWarnings(text, "candidate", candidate);

        text.append("\nSettings of `cassandra.yaml` other than the shipped ones:\n\n");
        for (BenchmarkResults.Group group : baseline.groups.values())
        {
            Map<String, Object> settings = map(group.first().get("settings"));
            text.append("- ").append(group.workload()).append(", table ").append(group.parameters().get("table")).append(": ");
            text.append(settings.isEmpty() ? "none" : inline(settings)).append('\n');
        }
        return text.toString();
    }

    private static void appendWarnings(StringBuilder text, String side, BenchmarkResults results)
    {
        Map<String, String> warnings = results.warnings();
        if (warnings.isEmpty())
            return;
        text.append("\nWarnings of the ").append(side).append(":\n\n");
        warnings.forEach((warning, runs) -> text.append("- ").append(warning).append(" (").append(runs).append(")\n"));
    }
}
