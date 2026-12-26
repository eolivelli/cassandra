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
import java.util.Set;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;

import org.apache.cassandra.index.json.fault.FaultRule;

/**
 * The runs of {@link JournalModelTest} with the records written by the {@link Journal}: what a crash of the model
 * leaves is what the files of the writer hold.
 */
public class JournalWriterModelTest extends JournalModelTest
{
    private static final int WRITER_RUNS = 8;

    private static JournalDirectories.InMemory memory;

    @Rule
    public FaultRule faultRule = new FaultRule();

    private boolean isSingleDirectory;

    @BeforeClass
    public static void setUpClass()
    {
        memory = new JournalDirectories.InMemory();
    }

    @AfterClass
    public static void restore()
    {
        if (memory != null)
            memory.close();
    }

    @Override
    protected ModelState.Factory factory(Set<JournalModel.Defect> defects)
    {
        return JournalWriterState.factory(memory, isSingleDirectory);
    }

    /**
     * The defects are found with the states alone.
     */
    @Override
    protected Set<JournalModel.Defect> controls()
    {
        return EnumSet.noneOf(JournalModel.Defect.class);
    }

    @Test
    @Override
    public void testRandomRuns()
    {
        for (long seed = FIRST_SEED; seed < FIRST_SEED + WRITER_RUNS; seed++)
        {
            isSingleDirectory = seed % 4 == 0;
            new JournalModel(seed, EnumSet.noneOf(JournalModel.Defect.class), factory(Set.of())).run(STEPS);
        }
    }
}
