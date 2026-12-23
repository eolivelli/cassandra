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

/**
 * The long runs of {@link JournalModel}, a separate entry point ({@code ant long-testsome}): more seeds than
 * {@link JournalModelTest}. The share of the default seeds that each defect must fail is in
 * {@code JournalModelDefectsLongTest}, a class of its own for the time it takes.
 */
public class JournalModelLongTest
{
    /** After the seeds of {@link JournalModelTest}. */
    private static final long FIRST_SEED = 1_001;
    private static final int RUNS = 400;

    @Test
    public void testLongRandomRuns()
    {
        for (long seed = FIRST_SEED; seed < FIRST_SEED + RUNS; seed++)
            new JournalModel(seed, EnumSet.noneOf(JournalModel.Defect.class)).run(JournalModelTest.STEPS);
    }
}
