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

package org.apache.cassandra.test.microbench.index.json;

/**
 * The work that a {@link Handicap} adds to a node, which loads this class.
 */
public class BusyWait
{
    /** Uses the CPU, as slower code would, instead of giving it away. */
    public void work(long nanos)
    {
        long start = System.nanoTime();
        while (System.nanoTime() - start < nanos)
            Thread.onSpinWait();
    }
}
