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
import java.util.List;

/**
 * Finds the highest write rate that a node holds: the one at which its compactions do not fall behind.
 * <p>
 * The client threads are doubled, without a limit of the rate, until the rate no longer rises. Short probes at limited
 * rates then bisect the range below the rate reached. They see only the smaller compactions, so runs of the full
 * duration follow, from well below the rate of the probes, until the interval between the highest rate that held and the
 * lowest that did not is small, or their number is used up. The result is that interval: it is an absolute figure, too
 * coarse to compare two builds.
 */
class HeldRateSearch
{
    /** More threads are worth it only when they raise the rate by this part. */
    static final double MIN_GAIN = 0.03;

    /** Precision of the search, relative to the rate. */
    static final double RESOLUTION = 0.03;

    /** The first long run is at this part of the rate of the probes. */
    static final double LONG_RUN_MARGIN = 0.85;

    private static final double TARGET_TOLERANCE = 0.01;
    private static final int FIRST_THREADS = 8;

    /** A load on an empty table. */
    interface Load
    {
        Outcome run(int threads, double rate, int seconds, boolean longRun) throws Exception;
    }

    static class Outcome
    {
        /** Operations per second that succeeded. */
        final double rate;

        /** Whether the compactions kept up. */
        final boolean held;

        Outcome(double rate, boolean held)
        {
            this.rate = rate;
            this.held = held;
        }
    }

    private final Load load;
    private final int maxThreads;
    private final int threadProbeSeconds;
    private final int probeSeconds;
    private final int runSeconds;
    private final int longRuns;

    private int threads;
    private double held;
    private double failed;

    HeldRateSearch(Load load, int maxThreads, int threadProbeSeconds, int probeSeconds, int runSeconds, int longRuns)
    {
        this.load = load;
        this.maxThreads = maxThreads;
        this.threadProbeSeconds = threadProbeSeconds;
        this.probeSeconds = probeSeconds;
        this.runSeconds = runSeconds;
        this.longRuns = longRuns;
    }

    /** The number of client threads that reach the highest rate. */
    int threads()
    {
        return threads;
    }

    /** The highest rate that held in a long run. */
    double held()
    {
        return held;
    }

    /** The lowest rate that is known not to hold, or that the client did not reach. */
    double failed()
    {
        return failed;
    }

    void run() throws Exception
    {
        double probed = probe(findThreads());
        double rate = probed * LONG_RUN_MARGIN;
        for (int run = 0; run < longRuns && !isPrecise(); run++)
        {
            step(rate, runSeconds, true);
            rate = held == 0 ? rate * LONG_RUN_MARGIN : (held + failed) / 2;
        }
        if (held == 0)
            throw new IllegalStateException("No rate held in " + longRuns + " long runs, the last at less than " + failed);
    }

    /** Sets the number of threads, and returns their rate. One noisy load does not end the search. */
    private double findThreads() throws Exception
    {
        List<Double> rates = new ArrayList<>();
        List<Integer> counts = new ArrayList<>();
        double best = 0;
        int withoutGain = 0;
        for (int count = Math.min(FIRST_THREADS, maxThreads); count <= maxThreads && withoutGain < 2; count *= 2)
        {
            double rate = load.run(count, LoadGenerator.UNLIMITED, threadProbeSeconds, false).rate;
            withoutGain = rate < best * (1 + MIN_GAIN) ? withoutGain + 1 : 0;
            best = Math.max(best, rate);
            rates.add(rate);
            counts.add(count);
        }
        int first = 0;
        while (rates.get(first) * (1 + MIN_GAIN) < best)
            first++;
        threads = counts.get(first);
        return rates.get(first);
    }

    /** Returns the highest rate that held in a probe, and leaves the lowest one that did not. */
    private double probe(double ceiling) throws Exception
    {
        held = 0;
        failed = Double.POSITIVE_INFINITY;
        double rate = ceiling;
        do
        {
            step(rate, probeSeconds, false);
            // Above the first rate there is nothing to look for: the client does not reach it.
            if (Double.isInfinite(failed))
                failed = ceiling * (1 + RESOLUTION);
            if (failed < 1)
                throw new IllegalStateException("The node does not hold one operation per second");
            rate = (held + failed) / 2;
        }
        while (!isPrecise());

        double probed = held;
        held = 0;
        return probed;
    }

    private void step(double target, int seconds, boolean longRun) throws Exception
    {
        Outcome outcome = load.run(threads, target, seconds, longRun);
        // A longer load can be slower than the one that gave its target.
        boolean reached = outcome.rate > target * (1 - TARGET_TOLERANCE);
        if (outcome.held)
            held = Math.max(held, Math.min(target, outcome.rate));
        else
            failed = Math.min(failed, reached ? target : outcome.rate);
        if (!reached)
            failed = Math.min(failed, outcome.rate * (1 + RESOLUTION));
    }

    private boolean isPrecise()
    {
        return held > 0 && failed - held <= RESOLUTION * failed * 1.0001;
    }
}
