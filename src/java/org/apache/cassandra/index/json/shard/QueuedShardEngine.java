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

package org.apache.cassandra.index.json.shard;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.engine.AppliedBatch;
import org.apache.cassandra.index.json.engine.CommitData;
import org.apache.cassandra.index.json.engine.DocumentUpdate;
import org.apache.cassandra.index.json.engine.EngineFailedException;
import org.apache.cassandra.index.json.engine.PinnedCommit;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.engine.ShardEngine;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.engine.ShardStatistics;
import org.apache.cassandra.index.json.engine.TokenIntervals;

/**
 * The engine of a shard that a queue applies writes to, as others see it. The queue keeps the versions of the keys
 * it wrote since the last refresh, which a removal or an addition of documents behind its back would make wrong: a
 * later write would be skipped, or a key would get two documents. Those operations are refused here; they have to go
 * through the queue, which keeps its versions right. Everything else is the engine's.
 */
final class QueuedShardEngine implements ShardEngine
{
    private final ShardEngine engine;

    QueuedShardEngine(ShardEngine engine)
    {
        this.engine = engine;
    }

    private static UnsupportedOperationException refused(String operation)
    {
        return new UnsupportedOperationException(operation + " of a shard that a queue writes to goes through the " +
                                                 "queue, which keeps the versions of the keys right");
    }

    @Override
    public AppliedBatch apply(List<DocumentUpdate> updates) throws IOException
    {
        return engine.apply(updates);
    }

    /** @throws UnsupportedOperationException always */
    @Override
    public long deleteTokens(TokenIntervals tokens)
    {
        throw refused("The removal of tokens");
    }

    /** @throws UnsupportedOperationException always */
    @Override
    public long deleteMatching(QueryDescription query)
    {
        throw refused("The removal of matching documents");
    }

    /** @throws UnsupportedOperationException always */
    @Override
    public long deleteAll()
    {
        throw refused("The removal of every document");
    }

    /** @throws UnsupportedOperationException always */
    @Override
    public long addShards(Collection<Path> directories)
    {
        throw refused("The addition of shards");
    }

    @Override
    public List<ShardEngine> split(List<Part> parts) throws IOException
    {
        return engine.split(parts);
    }

    @Override
    public boolean refresh() throws IOException
    {
        return engine.refresh();
    }

    @Override
    public ShardReader acquireReader() throws IOException
    {
        return engine.acquireReader();
    }

    @Override
    public long commit(Supplier<CommitData> data, CommitStep beforeDurable) throws IOException
    {
        return engine.commit(data, beforeDurable);
    }

    @Override
    public CommitData openedCommit()
    {
        return engine.openedCommit();
    }

    @Override
    public PinnedCommit pinLastCommit() throws IOException
    {
        return engine.pinLastCommit();
    }

    @Override
    public void maybeMerge() throws IOException
    {
        engine.maybeMerge();
    }

    @Override
    public boolean hasPendingMerges()
    {
        return engine.hasPendingMerges();
    }

    @Override
    public boolean mergedSinceRefresh()
    {
        return engine.mergedSinceRefresh();
    }

    @Override
    public void expungeDeletes(BooleanSupplier stopped) throws IOException
    {
        engine.expungeDeletes(stopped);
    }

    @Override
    public ShardStatistics statistics()
    {
        return engine.statistics();
    }

    @Override
    public ShardRole role()
    {
        return engine.role();
    }

    @Override
    public void setRole(ShardRole role)
    {
        engine.setRole(role);
    }

    @Override
    @Nullable
    public EngineFailedException failure()
    {
        return engine.failure();
    }

    @Override
    public void close() throws IOException
    {
        engine.close();
    }

    @Override
    public String toString()
    {
        return engine.toString();
    }
}
