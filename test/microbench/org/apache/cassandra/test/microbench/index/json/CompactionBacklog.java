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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The compactions of a table during a write load, sampled about once per second, and the judgement whether they keep up
 * with the writes. The number of compactions says little, since one can be of any size, so the judgement is made on the
 * bytes they still have to read.
 */
class CompactionBacklog
{
    /**
     * The backlog may grow by this part of the bytes written meanwhile. Every byte written is compacted several times, so
     * this is a few percent of the work of the compactions.
     */
    static final double MAX_GROWTH = 0.1;

    /** A load is given up early only when the backlog is this many times the one of the second quarter. */
    private static final double CLEARLY_BEHIND = 3;

    static class Sample
    {
        final int second;
        final long pendingBytes;
        final int pendingCompactions;
        final int sstables;

        Sample(int second, long pendingBytes, int pendingCompactions, int sstables)
        {
            this.second = second;
            this.pendingBytes = pendingBytes;
            this.pendingCompactions = pendingCompactions;
            this.sstables = sstables;
        }
    }

    private final int seconds;
    private final double writtenBytesPerSecond;
    private final List<Sample> samples = new ArrayList<>();

    /** @param writtenBytesPerSecond the uncompressed bytes that the load writes */
    CompactionBacklog(int seconds, double writtenBytesPerSecond)
    {
        this.seconds = seconds;
        this.writtenBytesPerSecond = writtenBytesPerSecond;
    }

    void add(Sample sample)
    {
        samples.add(sample);
    }

    /**
     * Whether the backlog grows in the second half of the load; the first is left to the start on an empty table. The
     * growth is the one of the line of least squares, since a backlog rises and falls with every compaction.
     */
    boolean grows()
    {
        return growthPerSecond(seconds / 2, seconds) > MAX_GROWTH * writtenBytesPerSecond;
    }

    double growthPerSecond(int from, int to)
    {
        double n = 0;
        double meanSecond = 0;
        double meanBytes = 0;
        for (Sample sample : between(from, to))
        {
            n++;
            meanSecond += (sample.second - meanSecond) / n;
            meanBytes += (sample.pendingBytes - meanBytes) / n;
        }
        double covariance = 0;
        double variance = 0;
        for (Sample sample : between(from, to))
        {
            covariance += (sample.second - meanSecond) * (sample.pendingBytes - meanBytes);
            variance += (sample.second - meanSecond) * (sample.second - meanSecond);
        }
        return variance == 0 ? 0 : covariance / variance;
    }

    /** Whether the load can end now: past the half of its time, the backlog was far above the one of the second quarter twice. */
    boolean isClearlyBehind()
    {
        int window = seconds / 20;
        int now = samples.get(samples.size() - 1).second;
        if (window == 0 || now < seconds / 2 + 2 * window)
            return false;
        double limit = Math.max(CLEARLY_BEHIND * mean(seconds / 4, seconds / 2), 2 * MAX_GROWTH * writtenBytesPerSecond * seconds);
        return mean(now - window, now) > limit && mean(now - 2 * window, now - window) > limit;
    }

    private double mean(int from, int to)
    {
        double sum = 0;
        List<Sample> between = between(from, to);
        for (Sample sample : between)
            sum += sample.pendingBytes;
        return between.isEmpty() ? 0 : sum / between.size();
    }

    private List<Sample> between(int from, int to)
    {
        List<Sample> between = new ArrayList<>();
        for (Sample sample : samples)
        {
            if (sample.second > from && sample.second <= to)
                between.add(sample);
        }
        return between;
    }

    /** The samples in columns, for the result file: another judgement can be made without another run. */
    Map<String, Object> toMap()
    {
        List<Integer> second = new ArrayList<>();
        List<Long> pendingBytes = new ArrayList<>();
        List<Integer> pendingCompactions = new ArrayList<>();
        List<Integer> sstables = new ArrayList<>();
        for (Sample sample : samples)
        {
            second.add(sample.second);
            pendingBytes.add(sample.pendingBytes);
            pendingCompactions.add(sample.pendingCompactions);
            sstables.add(sample.sstables);
        }
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("second", second);
        map.put("pendingBytes", pendingBytes);
        map.put("pendingCompactions", pendingCompactions);
        map.put("sstables", sstables);
        return map;
    }
}
