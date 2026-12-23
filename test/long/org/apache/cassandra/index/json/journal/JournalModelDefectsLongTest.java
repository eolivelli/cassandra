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

import java.util.EnumSet;

import org.junit.Test;

import static org.junit.Assert.assertTrue;

/**
 * The share of the default seeds of {@link JournalModelTest} that each defect of {@link JournalModel} must fail, a
 * separate entry point ({@code ant long-testsome}).
 */
public class JournalModelDefectsLongTest
{
    /** Each defect fails at least this share of the default seeds, in percent. */
    private static final int MIN_FAILING_PERCENT = 5;

    /**
     * Each defect alone breaks a rule in at least 5% of the default runs, bursts included as in every run: the share
     * measures the search as a whole, the bursts with the operations drawn one by one. The count stops once enough
     * seeds have failed.
     */
    @Test
    public void testDefectsFailEnoughSeeds()
    {
        int enough = MIN_FAILING_PERCENT * JournalModelTest.RUNS / 100;
        for (JournalModel.Defect defect : JournalModel.Defect.values())
        {
            int failures = JournalModelTest.failures(EnumSet.of(defect), JournalModelTest.FIRST_SEED,
                                                     JournalModelTest.RUNS, JournalModelTest.STEPS, enough);
            assertTrue(defect + " fails " + failures + " of " + JournalModelTest.RUNS + " seeds", failures >= enough);
        }
    }
}
