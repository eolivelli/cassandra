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

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.index.IndexExpressionUnavailableException;
import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.shard.DirectoryView;
import org.apache.cassandra.index.json.shard.DirectoryViews;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.concurrent.Ref;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * The views that one search reads, one of each data directory of the table, from {@link #take} until it is closed.
 * What is written, refreshed or moved meanwhile does not change them.
 */
final class SearchViews implements AutoCloseable
{
    private static final Logger logger = LoggerFactory.getLogger(SearchViews.class);

    /** Between two attempts to take the views: a shard goes from one to another in a few swaps. */
    private static final long RETRY_NANOS = TimeUnit.MILLISECONDS.toNanos(1);
    /** For all the attempts: after it another replica is asked, as the shard may never come back. */
    private static final long MAX_WAIT_NANOS = TimeUnit.SECONDS.toNanos(1);

    private final List<Ref<DirectoryView>> views = new ArrayList<>();

    private SearchViews()
    {
    }

    /**
     * Takes the last view of each data directory, again while a shard on its way from one to another is in none of them
     * or in two, for at most a second.
     *
     * @param searched the shards of the search. One that does not serve any more has no {@link #reader}
     * @param stopped asked between two attempts
     * @throws OperationStoppedException when {@code stopped} answers true
     * @throws IndexExpressionUnavailableException when the shards are closed, or one is still not in exactly one
     * view after a second
     */
    static SearchViews take(TableMetadata table,
                            ReadShards shards,
                            Collection<IndexShard> searched,
                            BooleanSupplier stopped)
    {
        long start = nanoTime();
        while (true)
        {
            SearchViews taken = new SearchViews();
            boolean isAccepted = false;
            IndexShard misplaced;
            int found;
            try
            {
                for (DirectoryViews directory : shards.views())
                {
                    Ref<DirectoryView> view = directory.acquire();
                    if (view == null)
                        throw IndexReads.unavailable(table, "its shards are closed");
                    taken.views.add(view);
                }
                misplaced = taken.misplaced(searched, shards);
                isAccepted = misplaced == null;
                if (isAccepted)
                    return taken;
                found = taken.viewsWith(misplaced);
            }
            finally
            {
                if (!isAccepted)
                    taken.close();
            }
            if (stopped.getAsBoolean())
                throw new OperationStoppedException();
            if (nanoTime() - start >= MAX_WAIT_NANOS)
            {
                // in one view by its id, it is not the shard that the view has
                String place = found == 1 ? "another shard with its id is in the views of the data directories"
                                          : "it is in " + found + " of the views of the data directories";
                NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 1, TimeUnit.MINUTES,
                                 "Searches of {} fail: {} serves, but {}", table, misplaced, place);
                throw IndexReads.unavailable(table, misplaced + " serves, but " + place);
            }
            LockSupport.parkNanos(RETRY_NANOS);
        }
    }

    /**
     * @return a shard that still serves and is not in exactly one view, null when there is none
     */
    @Nullable
    private IndexShard misplaced(Collection<IndexShard> searched, ReadShards shards)
    {
        for (IndexShard shard : searched)
        {
            if ((viewsWith(shard) != 1 || reader(shard) == null) && shards.shards().contains(shard))
                return shard;
        }
        return null;
    }

    @VisibleForTesting
    int viewsWith(IndexShard shard)
    {
        int found = 0;
        for (Ref<DirectoryView> view : views)
        {
            if (view.get().hasIdOf(shard))
                found++;
        }
        return found;
    }

    /**
     * @return the reader of the shard, which closes with the views; null when it does not serve any more
     */
    @Nullable
    ShardReader reader(IndexShard shard)
    {
        for (Ref<DirectoryView> view : views)
        {
            ShardReader reader = view.get().reader(shard);
            if (reader != null)
                return reader;
        }
        return null;
    }

    /**
     * Closing twice has no effect.
     */
    @Override
    public void close()
    {
        for (Ref<DirectoryView> view : views)
            view.release();
        views.clear();
    }
}
