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

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLong;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.Test;

import com.datastax.driver.core.exceptions.InvalidQueryException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class LoadGeneratorTest
{
    /** Counts its calls, and ends the load after some samples. */
    private static class CountingMonitor implements LoadGenerator.Monitor
    {
        private final int samples;
        int started;
        int sampled;
        int ended;

        CountingMonitor(int samples)
        {
            this.samples = samples;
        }

        @Override
        public void start()
        {
            started++;
        }

        @Override
        public boolean sample(int second)
        {
            return ++sampled < samples;
        }

        @Override
        public void end()
        {
            ended++;
        }
    }

    @Test
    public void testEveryOperationRunsOnce() throws Exception
    {
        AtomicIntegerArray runs = new AtomicIntegerArray(10_000);
        LoadGenerator.runAll(number -> runs.incrementAndGet((int) number), 16, runs.length());
        for (int i = 0; i < runs.length(); i++)
            assertEquals(1, runs.get(i));
    }

    @Test
    public void testFailureEndsTheLoadOfAllOperations()
    {
        InvalidQueryException failure = new InvalidQueryException("failure");
        AtomicLong runs = new AtomicLong();
        IllegalStateException e = assertThrows(IllegalStateException.class, () -> LoadGenerator.runAll(number -> {
            runs.incrementAndGet();
            if (number == 100)
                throw failure;
        }, 4, Long.MAX_VALUE - 1));
        assertSame(failure, e.getCause());
        assertTrue(runs.get() > 100);
    }

    @Test
    public void testLimitedRate() throws Exception
    {
        AtomicLong runs = new AtomicLong();
        CountingMonitor monitor = new CountingMonitor(Integer.MAX_VALUE);
        LoadGenerator.Result result = LoadGenerator.runFor(number -> runs.incrementAndGet(), 4, 1000, 1, 3, monitor);

        // The warm-up is not counted, and nothing is run ahead of the plan.
        assertEquals(3, result.seconds, 0.5);
        assertTrue(result.operations() + " of " + runs.get(), result.operations() < runs.get() - 500);
        assertTrue(Long.toString(runs.get()), runs.get() <= 1000 * (result.seconds + 2));
        assertEquals(0, result.errors);
        assertEquals(1, monitor.started);
        assertEquals(1, monitor.ended);
    }

    @Test
    public void testDelayOfTheWarmUpIsNotCaughtUp() throws Exception
    {
        LoadGenerator.Result result = LoadGenerator.runFor(number -> {
            if (number == 0)
                Uninterruptibles.sleepUninterruptibly(1900, TimeUnit.MILLISECONDS);
        }, 1, 100, 1, 3, new CountingMonitor(Integer.MAX_VALUE));
        assertTrue(Long.toString(result.operations()), result.operations() <= 100 * (result.seconds + 0.5));
    }

    /** The operations planned during a pause are late by the rest of it, whenever a thread gets to them. */
    @Test
    public void testLatencyHasTheWaitForThePlannedStart() throws Exception
    {
        LoadGenerator.Result result = LoadGenerator.runFor(number -> {
            if (number == 100)
                Uninterruptibles.sleepUninterruptibly(1, TimeUnit.SECONDS);
        }, 1, 100, 0, 3, new CountingMonitor(Integer.MAX_VALUE));
        long slow = result.micros.getTotalCount() - result.micros.getCountBetweenValues(0, TimeUnit.MILLISECONDS.toMicros(500));
        assertTrue(Long.toString(slow), slow >= 40);
    }

    @Test
    public void testErrorsAreCounted() throws Exception
    {
        LoadGenerator.Result result = LoadGenerator.runFor(number -> {
            if (number % 10 == 0)
                throw new InvalidQueryException("failure");
        }, 2, 1000, 0, 2, new CountingMonitor(Integer.MAX_VALUE));
        assertEquals(0.1, result.errorFraction(), 0.01);
    }

    @Test
    public void testOtherFailuresEndTheLoad()
    {
        IllegalStateException failure = new IllegalStateException("wrong answer");
        IllegalStateException e = assertThrows(IllegalStateException.class, () -> LoadGenerator.runFor(number -> {
            throw failure;
        }, 2, LoadGenerator.UNLIMITED, 0, 60, new CountingMonitor(Integer.MAX_VALUE)));
        assertSame(failure, e.getCause());
    }

    @Test
    public void testMonitorEndsTheLoad() throws Exception
    {
        CountingMonitor monitor = new CountingMonitor(1);
        LoadGenerator.Result result = LoadGenerator.runFor(number -> {}, 2, 100, 0, 600, monitor);
        assertTrue(Double.toString(result.seconds), result.seconds < 60);
        assertEquals(1, monitor.ended);
        assertFalse(result.drifts());
    }
}
