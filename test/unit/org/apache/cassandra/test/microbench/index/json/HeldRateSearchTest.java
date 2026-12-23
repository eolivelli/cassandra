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
import java.util.Random;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class HeldRateSearchTest
{
    private static final int THREAD_PROBE = 1;
    private static final int PROBE = 10;
    private static final int RUN = 100;

    /** A node that serves a rate per thread up to a limit, and whose compactions follow a lower one. */
    private static HeldRateSearch.Load node(double limit, double heldByProbe, double heldByRun)
    {
        return (threads, rate, seconds, longRun) -> {
            assertEquals(seconds == RUN, longRun);
            double achieved = Math.min(rate, Math.min(threads * 100, limit));
            return new HeldRateSearch.Outcome(achieved, achieved <= (longRun ? heldByRun : heldByProbe));
        };
    }

    private static HeldRateSearch search(HeldRateSearch.Load load, int maxThreads, int longRuns)
    {
        return new HeldRateSearch(load, maxThreads, THREAD_PROBE, PROBE, RUN, longRuns);
    }

    @Test
    public void testCompactionsLimitTheRate() throws Exception
    {
        for (double held : new double[]{ 9, 1700, 2999, 6300 })
        {
            HeldRateSearch search = search(node(6400, held, held), 1024, 10);
            search.run();
            assertInterval(search, held);
            // 128 threads reach no more than 64
            assertEquals(64, search.threads());
        }
    }

    @Test
    public void testClientLimitsTheRate() throws Exception
    {
        HeldRateSearch search = search(node(6400, 5000, 5000), 32, 10);
        search.run();
        assertInterval(search, 3200);
        assertEquals(32, search.threads());
    }

    @Test
    public void testLongRunHoldsLessThanAProbe() throws Exception
    {
        HeldRateSearch search = search(node(6400, 6400, 3000), 1024, 20);
        search.run();
        assertInterval(search, 3000);
    }

    @Test
    public void testLongLoadIsSlowerThanAShortOne() throws Exception
    {
        HeldRateSearch search = search((threads, rate, seconds, longRun) -> {
            double achieved = Math.min(rate, seconds == THREAD_PROBE ? 6400 : longRun ? 4000 : 5000);
            return new HeldRateSearch.Outcome(achieved, true);
        }, 1024, 10);
        search.run();
        assertInterval(search, 4000);
    }

    @Test
    public void testLongRunsAreBounded() throws Exception
    {
        int[] longRuns = { 0 };
        HeldRateSearch.Load node = node(6400, 6000, 5000);
        HeldRateSearch search = search((threads, rate, seconds, longRun) -> {
            longRuns[0] += longRun ? 1 : 0;
            return node.run(threads, rate, seconds, longRun);
        }, 1024, 2);
        search.run();
        assertEquals(2, longRuns[0]);
        // not precise, but the interval is right
        assertTrue(search.held() > 0);
        assertTrue(search.held() <= 5000);
        assertTrue(search.failed() > 5000);

        assertThrows(IllegalStateException.class, () -> search(node(6400, 6000, 100), 1024, 3).run());
    }

    @Test
    public void testNothingHolds()
    {
        assertThrows(IllegalStateException.class, () -> search(node(6400, 0, 0), 1024, 3).run());
    }

    /** With 1% of noise in the rates and one wrong verdict in twenty, most searches are near the right rate. */
    @Test
    public void testNoise() throws Exception
    {
        double held = 3000;
        List<Double> rates = new ArrayList<>();
        for (int seed = 0; seed < 1000; seed++)
        {
            Random random = new Random(seed);
            HeldRateSearch search = search((threads, rate, seconds, longRun) -> {
                double capacity = Math.min(threads * 100, 6400) * (1 + 0.01 * random.nextGaussian());
                double achieved = Math.min(rate, capacity);
                return new HeldRateSearch.Outcome(achieved, achieved <= held ^ random.nextInt(20) == 0);
            }, 1024, 6);
            try
            {
                search.run();
                rates.add(search.held());
            }
            catch (IllegalStateException e)
            {
                rates.add(0.0);
            }
        }
        rates.sort(null);
        assertEquals(held, rates.get(500), 0.03 * held);
        assertEquals(held, rates.get(200), 0.1 * held);
        assertEquals(held, rates.get(800), 0.1 * held);
    }

    private static void assertInterval(HeldRateSearch search, double held)
    {
        String interval = search.held() + " to " + search.failed();
        assertTrue(interval, search.held() <= held);
        assertTrue(interval, search.failed() >= held);
        assertTrue(interval, search.failed() - search.held() <= 1.001 * HeldRateSearch.RESOLUTION * search.failed());
    }
}
