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
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.vector.VectorView;

/**
 * What the searches see of one data directory of a table at one moment: a reader of each shard in it that serves, and
 * the vectors that the documents of these readers name. It never changes; {@link DirectoryViews} publishes the next one.
 * Who holds a reference to it uses its readers and does not close them.
 */
public final class DirectoryView
{
    /** The bits of an id for the sequence, below the boot counter. */
    private static final int SEQUENCE_BITS = 40;

    private final long id;
    /** By the id of the shard. */
    private final Map<Long, ServingShard> shards;
    /** By the nonce of the vector index. */
    private final Map<String, VectorView> vectors;

    DirectoryView(long id, Map<Long, ServingShard> shards, Map<String, VectorView> vectors)
    {
        this.id = id;
        this.shards = shards;
        this.vectors = vectors;
    }

    /**
     * @param bootCounter of this opening of the index
     * @return the ids of the views of an index, in all its data directories: no two views of it have the same one, also
     * after a restart. An index with another nonce can have the same ones
     */
    public static LongSupplier ids(long bootCounter)
    {
        return new AtomicLong(bootCounter << SEQUENCE_BITS)::incrementAndGet;
    }

    public long id()
    {
        return id;
    }

    /**
     * @return whether it has the shard, or the one with the same id that takes its place
     */
    public boolean hasIdOf(IndexShard shard)
    {
        return shards.containsKey(idOf(shard));
    }

    /**
     * @return the reader of the shard, null when it has none
     */
    @Nullable
    public ShardReader reader(IndexShard shard)
    {
        ServingShard serving = shards.get(idOf(shard));
        return serving == null || serving.shard != shard ? null : serving.reader;
    }

    /**
     * @param nonce of a vector index
     * @return the vectors of the directory, of which those that the documents of the readers name are live; null when the
     * index has no store here
     */
    @Nullable
    public VectorView vectors(String nonce)
    {
        return vectors.get(nonce);
    }

    static long idOf(IndexShard shard)
    {
        return shard.lastCommit().shard();
    }

    Map<Long, ServingShard> shards()
    {
        return shards;
    }

    /**
     * A shard with the reader that several views in a row can share.
     */
    static final class ServingShard implements AutoCloseable
    {
        final IndexShard shard;
        private final ShardReader reader;
        /** The views that have it. */
        private final AtomicInteger views = new AtomicInteger(1);

        /**
         * @param reader closed with the last of the views, of which the caller makes the first one
         */
        ServingShard(IndexShard shard, ShardReader reader)
        {
            this.shard = shard;
            this.reader = reader;
        }

        /**
         * For one more view, while another one has it.
         */
        ServingShard share()
        {
            views.incrementAndGet();
            return this;
        }

        /**
         * One view less.
         */
        @Override
        public void close() throws IOException
        {
            if (views.decrementAndGet() == 0)
                reader.close();
        }
    }
}
