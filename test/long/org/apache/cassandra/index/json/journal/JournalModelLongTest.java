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

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.LongFunction;

import org.junit.Test;

/**
 * The long runs of {@link JournalModel}, a separate entry point ({@code ant long-testsome}): more seeds than
 * {@link JournalModelTest}, which runs only the first of the default ones. The share of the default seeds that each
 * defect fails is in {@code JournalModelDefectsLongTest}, a class of its own for the time it takes.
 */
public class JournalModelLongTest
{
    static final Set<JournalModel.Defect> NO_DEFECT = Set.of();

    /** Besides the default seeds. */
    private static final long FIRST_SEED = 1_001;
    private static final int RUNS = 400;

    @Test
    public void testDefaultRandomRuns() throws Exception
    {
        run(JournalModelTest.FIRST_SEED, JournalModelTest.RUNS, seed -> new JournalModel(seed, NO_DEFECT));
    }

    @Test
    public void testLongRandomRuns() throws Exception
    {
        run(FIRST_SEED, RUNS, seed -> new JournalModel(seed, NO_DEFECT));
    }

    static void run(long first, int runs, LongFunction<JournalModel> models) throws Exception
    {
        // the runs are independent: one task for each
        ExecutorService executor = Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors());
        try
        {
            List<Future<?>> futures = new ArrayList<>(runs);
            for (long seed = first; seed < first + runs; seed++)
            {
                long run = seed;
                futures.add(executor.submit(() -> models.apply(run).run(JournalModelTest.STEPS)));
            }
            for (Future<?> future : futures)
                future.get();
        }
        finally
        {
            executor.shutdownNow();
        }
    }
}
