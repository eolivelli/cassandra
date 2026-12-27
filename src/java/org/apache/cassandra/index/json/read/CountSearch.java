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

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.schema.TableMetadata;

/**
 * Counts the documents that match on this replica, as its index has them at its last refresh. It reads no row, so
 * those that only a look at the row tells apart are counted.
 */
final class CountSearch extends ReplicaSearch
{
    /** The kind of query in the registry. */
    static final String KIND = "count";

    private final long max;
    private final AtomicLong count = new AtomicLong();

    CountSearch(TableMetadata table,
                SortRequest request,
                JsonExpression expression,
                ReadShards shards,
                TokenIntervals replicated,
                RunningQueries queries,
                BooleanSupplier stopped)
    {
        super(table, request, expression, shards, replicated, queries, KIND, stopped);
        this.max = expression.maxCount();
    }

    @Override
    List<Runnable> tasks(Consumer<Runnable> more)
    {
        List<Runnable> tasks = new ArrayList<>(parts.size());
        for (Part part : parts)
            tasks.add(() -> run(part, () -> count(part)));
        return tasks;
    }

    private void count(Part part) throws IOException
    {
        isStarting();
        long left = max - count.get();
        if (left > 0)
        {
            try (ShardReader reader = acquireReader(part.shard))
            {
                long matches = reader.count(matches(part), part.tokens, left, this::visited, stopped);
                searchesSegments(part);
                count.addAndGet(matches);
            }
        }
        partIsSearched();
    }

    @Override
    SortAnswer answer(long submittedNanos)
    {
        checkSearched();
        reportLackingRows();
        // each shard counts up to the maximum
        return new SortAnswer(Math.min(count.get(), max), excluded, incomplete, counters(submittedNanos, 0));
    }
}
