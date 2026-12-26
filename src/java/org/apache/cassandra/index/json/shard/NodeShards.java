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

import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.index.json.engine.MergeExecutor;
import org.apache.cassandra.index.json.engine.MergeGuard;
import org.apache.cassandra.index.json.engine.MergeSettings;
import org.apache.cassandra.index.json.engine.MergeTask;
import org.apache.cassandra.index.json.engine.NodeMergeExecutor;

/**
 * What the open shards of all the tables of the node share: the executor of their merges, and their number, which
 * divides {@code indexing_buffer_space} between them.
 * <p>
 * The merges are not guarded: every merge starts when its turn comes, without a reservation of disk space.
 * <p>
 * Thread-safe.
 */
public final class NodeShards implements MergeSettings
{
    private static volatile NodeShards node;

    private final JsonIndexOptions settings;
    /** The data directory of each open shard, by the directory of the shard. */
    private final Map<Path, Path> dataDirectories = new ConcurrentHashMap<>();
    private final MergeExecutor merges;

    private NodeShards(JsonIndexOptions settings)
    {
        this.settings = settings;
        this.merges = new NodeMergeExecutor(settings.merge_threads, this, new MergeGuard()
        {
            @Override
            public boolean tryStart(MergeTask task)
            {
                return true;
            }

            @Override
            public void ended(MergeTask task)
            {
            }
        });
    }

    /**
     * @return the shared state of the shards of the node, whose merge threads are started the first time
     */
    public static NodeShards node()
    {
        if (node == null)
            createNode();
        return node;
    }

    private static synchronized void createNode()
    {
        if (node == null)
            node = new NodeShards(DatabaseDescriptor.getRawConfig().json_index);
    }

    /**
     * Stops the merges of the node for good, if it has any, see {@link MergeExecutor#shutdown}.
     */
    public static boolean stopMerges(long timeout, TimeUnit unit) throws InterruptedException
    {
        NodeShards current = node;
        return current == null || current.merges.shutdown(timeout, unit);
    }

    public JsonIndexOptions settings()
    {
        return settings;
    }

    public MergeExecutor merges()
    {
        return merges;
    }

    /**
     * A shard is open in this data directory.
     */
    public void opened(Path shardDirectory, Path dataDirectory)
    {
        dataDirectories.put(shardDirectory, dataDirectory);
    }

    /**
     * A shard that {@link #opened} told of is closed.
     */
    public void closed(Path shardDirectory)
    {
        dataDirectories.remove(shardDirectory);
    }

    /**
     * @return whether a shard is open under the directory
     */
    public boolean hasOpenShardIn(Path directory)
    {
        for (Path shardDirectory : dataDirectories.keySet())
        {
            if (shardDirectory.startsWith(directory))
                return true;
        }
        return false;
    }

    /**
     * @return the shards open on the node
     */
    public int openShards()
    {
        return dataDirectories.size();
    }

    /**
     * @return the data directory of an open shard; the directory of the shard itself for one that is not open, so that
     * its merges have a rate of their own
     */
    @Override
    public Path dataDirectory(Path shardDirectory)
    {
        return dataDirectories.getOrDefault(shardDirectory, shardDirectory);
    }

    @Override
    public long throughput(Path dataDirectory)
    {
        return (long) settings.merge_throughput.toBytesPerSecond();
    }

    @Override
    public int liveSharePercent()
    {
        return settings.merge_live_share;
    }
}
