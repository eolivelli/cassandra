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

import java.util.EnumMap;
import java.util.SplittableRandom;

import org.junit.Test;

import org.apache.cassandra.perfparity.run.MixScheduler;
import org.apache.cassandra.perfparity.run.OpType;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class MixSchedulerTest
{
    @Test
    public void testProportionsWithinTwoPercent()
    {
        MixScheduler mix = MixScheduler.parse("writes=20,reads=40,searches=40");
        EnumMap<OpType, Integer> counts = new EnumMap<>(OpType.class);
        SplittableRandom rnd = new SplittableRandom(1);
        int draws = 10_000;
        for (int i = 0; i < draws; i++)
            counts.merge(mix.pick(rnd), 1, Integer::sum);

        assertShare(counts.getOrDefault(OpType.WRITE, 0), draws, 0.20);
        assertShare(counts.getOrDefault(OpType.READ, 0), draws, 0.40);
        assertShare(counts.getOrDefault(OpType.SEARCH, 0), draws, 0.40);
    }

    private static void assertShare(int count, int draws, double expected)
    {
        double share = (double) count / draws;
        assertTrue(String.format("share %.4f not within 2%% of %.2f", share, expected),
                   Math.abs(share - expected) <= 0.02);
    }

    @Test
    public void testZeroWeightNeverPicked()
    {
        MixScheduler mix = MixScheduler.parse("writes=0,reads=1,searches=1");
        SplittableRandom rnd = new SplittableRandom(2);
        for (int i = 0; i < 1000; i++)
            assertTrue(mix.pick(rnd) != OpType.WRITE);
    }

    @Test
    public void testParseRejectsGarbage()
    {
        for (String bad : new String[]{ "writes=1,bogus=2", "writes", "writes=x", "writes=0,reads=0,searches=0" })
        {
            try
            {
                MixScheduler.parse(bad);
                fail("expected rejection of '" + bad + '\'');
            }
            catch (IllegalArgumentException expected)
            {
                // expected
            }
        }
    }

    @Test
    public void testMissingKindMeansZero()
    {
        MixScheduler mix = MixScheduler.parse("reads=1");
        SplittableRandom rnd = new SplittableRandom(3);
        for (int i = 0; i < 100; i++)
            assertEquals(OpType.READ, mix.pick(rnd));
    }
}
