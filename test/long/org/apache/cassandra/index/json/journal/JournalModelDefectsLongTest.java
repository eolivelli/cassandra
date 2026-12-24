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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.Test;

/**
 * The share of the default seeds of {@link JournalModelTest} that each defect of {@link JournalModel} fails with the
 * bursts, a separate entry point ({@code ant long-testsome}); {@link JournalModelDefectsWithoutBurstsLongTest} gives
 * it without them. The shares are printed, not asserted: they move with any change to how the model draws its
 * operations. The fixed case of each defect and its failure on one of the default seeds are the gates, in
 * {@code JournalModelTest}.
 */
public class JournalModelDefectsLongTest
{
    @Test
    public void testShareOfFailingSeeds() throws Exception
    {
        printShares(true);
    }

    static void printShares(boolean areBurstsOn) throws Exception
    {
        // the runs of a defect are independent: one task for each defect
        ExecutorService executor = Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors());
        try
        {
            Map<JournalModel.Defect, Future<Integer>> failures = new EnumMap<>(JournalModel.Defect.class);
            for (JournalModel.Defect defect : JournalModel.Defect.values())
            {
                failures.put(defect, executor.submit(() -> JournalModelTest.failures(EnumSet.of(defect),
                                                                                     JournalModelTest.FIRST_SEED,
                                                                                     JournalModelTest.RUNS,
                                                                                     JournalModelTest.STEPS,
                                                                                     areBurstsOn)));
            }
            for (JournalModel.Defect defect : JournalModel.Defect.values())
                System.out.println(defect + " fails " + failures.get(defect).get() + " of " + JournalModelTest.RUNS
                                   + " seeds " + (areBurstsOn ? "with" : "without") + " bursts");
        }
        finally
        {
            executor.shutdownNow();
        }
    }
}
