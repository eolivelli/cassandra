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

package org.apache.cassandra.index.json.fault;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.rules.TestRule;
import org.junit.runner.Description;
import org.junit.runners.model.Statement;

/**
 * Closes the faults that a test leaves armed, and fails the test for them. To a test that fails it adds the seeds and
 * the outcome of its {@linkplain FaultyFileSystem#tornCrash torn crashes}.
 */
public final class FaultRule implements TestRule
{
    private static final String SEED_PROPERTY = "cassandra.test.torn_crash_seed";

    private static final List<String> tornCrashes = new CopyOnWriteArrayList<>();

    static void tornCrash(long seed, List<String> report)
    {
        tornCrashes.add("Torn crash with seed " + seed + ":\n  " + String.join("\n  ", report));
    }

    /** @return a seed for a torn crash: that of the property {@value #SEED_PROPERTY}, or a new one */
    public static long seed()
    {
        return Long.getLong(SEED_PROPERTY, System.nanoTime()); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
    }

    @Override
    public Statement apply(Statement base, Description description)
    {
        return new Statement()
        {
            @Override
            public void evaluate() throws Throwable
            {
                tornCrashes.clear();
                try
                {
                    base.evaluate();
                }
                catch (Throwable t)
                {
                    if (!tornCrashes.isEmpty())
                        t.addSuppressed(new AssertionError(String.join("\n", tornCrashes)));
                    Fault.closeAll();
                    throw t;
                }
                List<Fault> left = Fault.closeAll();
                if (!left.isEmpty())
                    throw new AssertionError("Faults left armed: " + left);
            }
        };
    }
}
