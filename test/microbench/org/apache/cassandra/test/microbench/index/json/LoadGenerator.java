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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.LockSupport;

import com.datastax.driver.core.exceptions.DriverException;
import org.HdrHistogram.Histogram;
import org.HdrHistogram.Recorder;

/**
 * Client threads that run one operation at a time each, for a given time or number of operations.
 * <p>
 * With a limited rate every operation has a planned start, and its latency is measured from there: the wait behind a
 * slow operation counts. Without a limit an operation starts when the one before ends.
 */
class LoadGenerator
{
    static final double UNLIMITED = Double.POSITIVE_INFINITY;

    private static final int INTERVAL_SECONDS = 10;
    private static final long LONGEST_PARK_NANOS = TimeUnit.MILLISECONDS.toNanos(100);
    private static final long STOP_TIMEOUT_MILLIS = TimeUnit.MINUTES.toMillis(5);

    /** A rate that changes more than this between the first and the last third of the time is reported. */
    private static final double MAX_DRIFT = 0.02;

    interface Operation
    {
        /** Runs the operation with this number, from 0 on. */
        void run(long number);
    }

    interface Monitor
    {
        /** Called when the measurement starts, after the warm-up. */
        void start() throws Exception;

        /**
         * Called about once per second. A second that a slow call missed is skipped.
         *
         * @return false to end the load
         */
        boolean sample(int second) throws Exception;

        /** Called when the measurement ends, while the load still runs. */
        void end() throws Exception;
    }

    private final Operation operation;
    private final int threads;
    private final double rate;
    private final long operations;
    private final AtomicLong next = new AtomicLong();
    private final Recorder latencies = new Recorder(3);
    private final LongAdder errors = new LongAdder();
    private volatile long firstStart;
    private volatile Throwable firstError;
    private volatile boolean stopped;

    private LoadGenerator(Operation operation, int threads, double rate, long operations)
    {
        this.operation = operation;
        this.threads = threads;
        this.rate = rate;
        this.operations = operations;
    }

    static class Result
    {
        final double seconds;
        final long errors;
        final Histogram micros;

        /** Operations per second and 99th percentile of each interval of 10 seconds. */
        final List<Map<String, Object>> intervals;

        Result(double seconds, long errors, Histogram micros, List<Map<String, Object>> intervals)
        {
            this.seconds = seconds;
            this.errors = errors;
            this.micros = micros;
            this.intervals = intervals;
        }

        long operations()
        {
            return micros.getTotalCount();
        }

        double rate()
        {
            return operations() / seconds;
        }

        double errorFraction()
        {
            return errors == 0 ? 0 : (double) errors / (errors + operations());
        }

        /** Whether the rate of the last third of the intervals differs from the one of the first third. */
        boolean drifts()
        {
            int third = intervals.size() / 3;
            if (third == 0)
                return false;
            double first = meanRate(intervals.subList(0, third));
            double last = meanRate(intervals.subList(intervals.size() - third, intervals.size()));
            return Math.abs(last - first) > MAX_DRIFT * first;
        }

        private static double meanRate(List<Map<String, Object>> intervals)
        {
            double sum = 0;
            for (Map<String, Object> interval : intervals)
                sum += (Double) interval.get("operationsPerSecond");
            return sum / intervals.size();
        }

        Map<String, Object> toMap()
        {
            Map<String, Object> map = new LinkedHashMap<>();
            map.put("seconds", seconds);
            map.put("operations", operations());
            map.put("operationsPerSecond", rate());
            map.put("errors", errors);
            map.put("meanMillis", micros.getMean() / 1000);
            for (String percentile : List.of("50", "95", "99", "99.9"))
                map.put('p' + percentile + "Millis", micros.getValueAtPercentile(Double.parseDouble(percentile)) / 1000.0);
            map.put("maxMillis", micros.getMaxValue() / 1000.0);
            return map;
        }
    }

    /** Runs the operations 0 to {@code operations - 1} once each as fast as possible. The first failure ends the load. */
    static void runAll(Operation operation, int threads, long operations) throws InterruptedException
    {
        LoadGenerator generator = new LoadGenerator(operation, threads, UNLIMITED, operations);
        for (Thread worker : generator.start())
            worker.join();
        if (generator.firstError != null)
            throw new IllegalStateException("The load failed", generator.firstError);
    }

    /** Runs operations for a time, of which the warm-up is not measured. */
    static Result runFor(Operation operation, int threads, double rate, int warmupSeconds, int seconds, Monitor monitor) throws Exception
    {
        LoadGenerator generator = new LoadGenerator(operation, threads, rate, Long.MAX_VALUE);
        List<Thread> workers = generator.start();
        try
        {
            TimeUnit.SECONDS.sleep(warmupSeconds);
            generator.forgetDelay();
            return generator.measure(seconds, monitor);
        }
        finally
        {
            generator.stopped = true;
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(STOP_TIMEOUT_MILLIS);
            for (Thread worker : workers)
                worker.join(Math.max(1, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())));
        }
    }

    /** What the warm-up did not manage is not caught up: that would raise the measured rate above the limit. */
    private void forgetDelay()
    {
        if (!Double.isInfinite(rate))
            firstStart += Math.max(0, System.nanoTime() - planned(next.get()));
    }

    private long planned(long number)
    {
        return firstStart + (long) (number / rate * 1e9);
    }

    private Result measure(int seconds, Monitor monitor) throws Exception
    {
        monitor.start();
        latencies.reset();
        long errorsBefore = errors.sum();
        Histogram total = new Histogram(3);
        List<Map<String, Object>> intervals = new ArrayList<>();
        long start = System.nanoTime();
        long intervalStart = start;
        int intervalSecond = 0;
        for (int second = 1; second <= seconds; )
        {
            TimeUnit.NANOSECONDS.sleep(start + TimeUnit.SECONDS.toNanos(second) - System.nanoTime());
            boolean goOn = monitor.sample(second);
            if (stopped)
                throw new IllegalStateException("The load failed", firstError);
            if (!goOn)
                break;
            long now = System.nanoTime();
            if (second - intervalSecond >= INTERVAL_SECONDS)
            {
                intervals.add(interval(total, now - intervalStart, now - start));
                intervalStart = now;
                intervalSecond = second;
            }
            second = Math.max(second, (int) TimeUnit.NANOSECONDS.toSeconds(now - start)) + 1;
        }
        total.add(latencies.getIntervalHistogram());
        double elapsed = (System.nanoTime() - start) / 1e9;
        long failed = errors.sum() - errorsBefore;
        monitor.end();
        if (failed > 0)
            System.err.println("The first of " + failed + " errors: " + firstError);
        return new Result(elapsed, failed, total, intervals);
    }

    private Map<String, Object> interval(Histogram total, long nanos, long nanosSinceStart)
    {
        Histogram interval = latencies.getIntervalHistogram();
        total.add(interval);
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("second", TimeUnit.NANOSECONDS.toSeconds(nanosSinceStart));
        map.put("operationsPerSecond", interval.getTotalCount() * 1e9 / nanos);
        map.put("p99Millis", interval.getValueAtPercentile(99) / 1000.0);
        return map;
    }

    private List<Thread> start()
    {
        firstStart = System.nanoTime();
        List<Thread> workers = new ArrayList<>(threads);
        for (int i = 0; i < threads; i++)
        {
            Thread worker = new Thread(this::work, "load-" + i);
            worker.setDaemon(true);
            worker.start();
            workers.add(worker);
        }
        return workers;
    }

    private void work()
    {
        while (!stopped)
        {
            long number = next.getAndIncrement();
            if (number >= operations)
                return;
            long start = Double.isInfinite(rate) ? System.nanoTime() : waitForPlannedStart(number);
            if (stopped)
                return;
            try
            {
                operation.run(number);
                latencies.recordValue(TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - start));
            }
            catch (DriverException e)
            {
                failed(e);
                if (operations != Long.MAX_VALUE)
                    stopped = true;
            }
            catch (Throwable t)
            {
                // Not an answer of the node: the load cannot go on.
                failed(t);
                stopped = true;
            }
        }
    }

    private long waitForPlannedStart(long number)
    {
        long planned = planned(number);
        long left;
        while (!stopped && (left = planned - System.nanoTime()) > 0)
            LockSupport.parkNanos(Math.min(left, LONGEST_PARK_NANOS));
        return planned;
    }

    private synchronized void failed(Throwable t)
    {
        errors.increment();
        if (firstError == null)
            firstError = t;
    }
}
