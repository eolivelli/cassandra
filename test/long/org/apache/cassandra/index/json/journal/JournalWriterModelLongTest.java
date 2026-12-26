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

import org.junit.Rule;
import org.junit.Test;

import org.apache.cassandra.index.json.fault.FaultRule;

/**
 * Every default run of {@link JournalModelTest} with the records written by the {@link Journal}, a separate entry point
 * ({@code ant long-testsome}): {@link JournalWriterModelTest} runs only the first ones. One run at a time, since they
 * share the file system.
 */
public class JournalWriterModelLongTest
{
    @Rule
    public FaultRule faultRule = new FaultRule();

    @Test
    public void testRandomRuns()
    {
        try (JournalDirectories.InMemory memory = new JournalDirectories.InMemory())
        {
            for (long seed = JournalModelTest.FIRST_SEED; seed < JournalModelTest.FIRST_SEED + JournalModelTest.RUNS;
                 seed++)
            {
                ModelState.Factory factory = JournalWriterState.factory(memory, seed % 4 == 0);
                new JournalModel(seed, JournalModelLongTest.NO_DEFECT, factory).run(JournalModelTest.STEPS);
            }
        }
    }
}
