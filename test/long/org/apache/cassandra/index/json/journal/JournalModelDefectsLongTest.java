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

package org.apache.cassandra.index.json.journal;

import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.Test;

import static org.junit.Assert.assertTrue;

/**
 * The share of the default seeds of {@link JournalModelTest} that each defect of {@link JournalModel} fails with the
 * bursts, a separate entry point ({@code ant long-testsome}); {@link JournalModelDefectsWithoutBurstsLongTest} gives
 * it without them. The shares are printed: they move with any change to how the model draws its operations. Each
 * defect must fail at least one of the seeds, here with {@link ReferenceState} and, for those that {@link JournalState}
 * can take, in {@link JournalStateModelDefectsLongTest}; its fixed case is in {@code JournalModelTest}.
 */
public class JournalModelDefectsLongTest
{
    @Test
    public void testShareOfFailingSeeds() throws Exception
    {
        assertFound(printShares(new JournalModelTest(), true));
    }

    static void assertFound(Map<JournalModel.Defect, Integer> shares)
    {
        for (Map.Entry<JournalModel.Defect, Integer> share : shares.entrySet())
            assertTrue(share.getKey() + " is not found", share.getValue() > 0);
    }

    /**
     * @param test the runs of the state under test, with the defects it can take
     */
    static Map<JournalModel.Defect, Integer> printShares(JournalModelTest test, boolean areBurstsOn) throws Exception
    {
        Set<JournalModel.Defect> defects = test.controls();
        Map<JournalModel.Defect, Integer> shares = new EnumMap<>(JournalModel.Defect.class);
        // the runs of a defect are independent: one task for each defect
        ExecutorService executor = Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors());
        try
        {
            Map<JournalModel.Defect, Future<Integer>> failures = new EnumMap<>(JournalModel.Defect.class);
            for (JournalModel.Defect defect : defects)
            {
                failures.put(defect, executor.submit(() -> test.failures(EnumSet.of(defect),
                                                                         JournalModelTest.FIRST_SEED,
                                                                         JournalModelTest.RUNS, JournalModelTest.STEPS,
                                                                         areBurstsOn)));
            }
            for (JournalModel.Defect defect : defects)
            {
                shares.put(defect, failures.get(defect).get());
                System.out.println(defect + " fails " + shares.get(defect) + " of " + JournalModelTest.RUNS
                                   + " seeds " + (areBurstsOn ? "with" : "without") + " bursts");
            }
        }
        finally
        {
            executor.shutdownNow();
        }
        return shares;
    }
}
