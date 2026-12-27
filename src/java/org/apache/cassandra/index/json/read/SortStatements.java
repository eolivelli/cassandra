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

package org.apache.cassandra.index.json.read;

import java.util.function.IntSupplier;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.utils.Closeable;

/**
 * Counts the statements of a kind, the pages of sorted queries or the counts, that this node coordinates at the same
 * time. Each holds a thread of the client requests until it ends, so beyond a number they are refused.
 */
final class SortStatements
{
    private static final SortStatements NODE =
        new SortStatements("sorted queries", "search_max_statements",
                           () -> DatabaseDescriptor.getRawConfig().json_index.search_max_statements);
    private static final SortStatements COUNTS =
        new SortStatements("counts", "aggregation_max_statements",
                           () -> DatabaseDescriptor.getRawConfig().json_index.aggregation_max_statements);

    private final String kind;
    private final String setting;
    private final IntSupplier max;
    /** Guarded by this. */
    private int running;

    @VisibleForTesting
    SortStatements(String kind, String setting, IntSupplier max)
    {
        this.kind = kind;
        this.setting = setting;
        this.max = max;
    }

    static SortStatements node()
    {
        return NODE;
    }

    static SortStatements counts()
    {
        return COUNTS;
    }

    /**
     * @return closed once, when the statement ends
     * @throws OverloadedException if there are too many
     */
    synchronized Closeable start()
    {
        int allowed = max.getAsInt();
        if (running >= allowed)
            throw new OverloadedException("The coordinator runs json_index." + setting + " (" + allowed + ") " + kind +
                                          " already");
        running++;
        return this::end;
    }

    @VisibleForTesting
    synchronized int running()
    {
        return running;
    }

    private synchronized void end()
    {
        running--;
    }
}
