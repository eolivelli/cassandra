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

import org.junit.Test;

/**
 * Every default run of {@link JournalModelTest} with {@link JournalState} compared with the reference after every call,
 * a separate entry point ({@code ant long-testsome}).
 */
public class JournalStateModelLongTest
{
    @Test
    public void testComparedWithTheReference() throws Exception
    {
        JournalModelLongTest.run(JournalModelTest.FIRST_SEED, JournalModelTest.RUNS,
                                 seed -> new JournalModel(seed, JournalModelLongTest.NO_DEFECT,
                                                          PairedState.factory()));
    }
}
