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

import java.util.List;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.document.DocumentSettings;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.utils.concurrent.Future;

/**
 * The shards of the document index of a table that are open on this node, as the reads see them.
 */
public interface ReadShards
{
    /**
     * @return the shards that serve, in any order. Their slices may overlap: shards of two generations, or a shard and
     * its halves during a split, whose keys the read merges. Each has every document of its slice but those of
     * {@link #notIndexed}, so a read may also take a token from any one of them. A shard may be closed while a read
     * uses it: the read then fails as if the index were not available
     */
    List<IndexShard> shards();

    /**
     * @return the tokens for which the shards may lack rows that the table has. A read takes them before it acquires a
     * reader of a shard, does not search them and reports them
     */
    TokenIntervals notIndexed();

    /**
     * @return the tokens for which the shards may lack a few rows that the table has got lately. A read takes them
     * before it acquires a reader of a shard, and reports those that it searches
     */
    TokenIntervals incomplete();

    /**
     * @return what the definition of the index says of the documents of the shards
     */
    DocumentSettings documentSettings();

    /**
     * @return the keys written to a shard since its last refresh, whose document its readers do not show. The end of a
     * refresh removes the keys that it shows, also when an older reader is still in use
     */
    WrittenKeys writtenSinceRefresh(IndexShard shard);

    /** Thread-safe. */
    interface WrittenKeys
    {
        boolean contains(Bytes key, long token);
    }

    /**
     * @param read tells the shards that a read uses
     * @param sinceNanos a time of {@code Clock.Global.nanoTime()}, not after now
     * @param deadlineNanos of the read, in the same time: the future is done by then
     * @return {@code null} when a reader of these shards acquired from now on shows every write that reached them
     * before {@code sinceNanos}; otherwise a future that succeeds once it does, or fails with the reason why the read
     * is refused
     * @throws RuntimeException which is an {@link org.apache.cassandra.exceptions.ExpectedReadFailure}, when the read
     * is refused at once
     */
    @Nullable
    Future<?> awaitVisible(Predicate<IndexShard> read, long sinceNanos, long deadlineNanos);
}
