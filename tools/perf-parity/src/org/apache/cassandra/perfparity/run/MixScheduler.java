/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.perfparity.run;

import java.util.SplittableRandom;

/**
 * Picks the next operation type according to integer proportions, e.g. {@code writes=20,reads=40,searches=40}.
 */
public final class MixScheduler
{
    private final int writes;
    private final int reads;
    private final int total;

    public MixScheduler(int writes, int reads, int searches)
    {
        if (writes < 0 || reads < 0 || searches < 0 || writes + reads + searches <= 0)
            throw new IllegalArgumentException("mix proportions must be non-negative and sum > 0");
        this.writes = writes;
        this.reads = reads;
        this.total = writes + reads + searches;
    }

    /** Parses {@code writes=X,reads=Y,searches=Z} (order-insensitive; a missing kind means 0). */
    public static MixScheduler parse(String spec)
    {
        int writes = 0, reads = 0, searches = 0;
        for (String part : spec.split(","))
        {
            String[] kv = part.trim().split("=");
            if (kv.length != 2)
                throw new IllegalArgumentException("bad mix element '" + part + "' (expected kind=weight)");
            int weight;
            try
            {
                weight = Integer.parseInt(kv[1].trim());
            }
            catch (NumberFormatException e)
            {
                throw new IllegalArgumentException("bad mix weight in '" + part + '\'');
            }
            switch (kv[0].trim())
            {
                case "writes":
                    writes = weight;
                    break;
                case "reads":
                    reads = weight;
                    break;
                case "searches":
                    searches = weight;
                    break;
                default:
                    throw new IllegalArgumentException("unknown mix kind '" + kv[0].trim() + "' (writes|reads|searches)");
            }
        }
        return new MixScheduler(writes, reads, searches);
    }

    public OpType pick(SplittableRandom rnd)
    {
        int x = rnd.nextInt(total);
        if (x < writes)
            return OpType.WRITE;
        if (x < writes + reads)
            return OpType.READ;
        return OpType.SEARCH;
    }
}
