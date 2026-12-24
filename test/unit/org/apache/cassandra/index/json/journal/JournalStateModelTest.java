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

import org.junit.Test;

/**
 * The tests of {@link JournalModelTest} with {@link JournalState} as the state under test. The controls are the
 * defects that can be expressed on it: those of the node, and the mutations of {@link JournalStateAdapter}. Some of
 * the default runs also compare it with the reference after every call; {@code JournalStateModelLongTest} compares
 * them in all.
 */
public class JournalStateModelTest extends JournalModelTest
{
    /** The default runs that compare the state with the reference after every call. */
    static final int COMPARED_RUNS = 3;
    /** The default runs of the state alone; {@link JournalModelTest} runs the reference in more. */
    private static final int STATE_RUNS = 20;

    /** The defects of the node alone: the state under test stays as it is. */
    private static final Set<JournalModel.Defect> NODE_DEFECTS =
    EnumSet.of(JournalModel.Defect.COMPACTION_ACROSS_TRUNCATE,
               JournalModel.Defect.NO_FAILED_SLICE,
               JournalModel.Defect.NO_OPENING,
               JournalModel.Defect.NO_REPLACE_LIST,
               JournalModel.Defect.ONE_TRUNCATE_INCREASE,
               JournalModel.Defect.PARTS_APPLIED_TWICE,
               JournalModel.Defect.WINDOW_DURING_SWITCH);

    @Override
    protected ModelState.Factory factory(Set<JournalModel.Defect> defects)
    {
        Set<JournalModel.Defect> mutations = EnumSet.noneOf(JournalModel.Defect.class);
        for (JournalModel.Defect defect : defects)
        {
            if (JournalStateAdapter.MUTATIONS.contains(defect))
                mutations.add(defect);
        }
        return JournalStateAdapter.factory(mutations);
    }

    @Test
    @Override
    public void testRandomRuns()
    {
        for (long seed = FIRST_SEED; seed < FIRST_SEED + STATE_RUNS; seed++)
            new JournalModel(seed, EnumSet.noneOf(JournalModel.Defect.class), factory(Set.of())).run(STEPS);
    }

    @Test
    public void testComparedWithTheReference()
    {
        for (long seed = FIRST_SEED; seed < FIRST_SEED + COMPARED_RUNS; seed++)
            new JournalModel(seed, EnumSet.noneOf(JournalModel.Defect.class), PairedState.factory()).run(STEPS);
    }

    @Override
    protected Set<JournalModel.Defect> controls()
    {
        Set<JournalModel.Defect> controls = EnumSet.copyOf(NODE_DEFECTS);
        controls.addAll(JournalStateAdapter.MUTATIONS);
        return controls;
    }
}
