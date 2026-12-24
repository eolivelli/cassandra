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
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.MultiRangeReadCommand;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.partitions.AbstractUnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.exceptions.QueryCancelledException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexExpressionUnavailableException;
import org.apache.cassandra.index.json.document.QueryBuilder;
import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.index.json.engine.SearchCursor;
import org.apache.cassandra.index.json.engine.SearchRequest;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.NoSpamLogger;

/**
 * The search of one read command in the shards of this node: the shards that intersect its ranges, one after the other
 * in ring order, each with a reader of its own that is taken first, and then the query of the filter bound to the
 * dedicated paths of the shard. For each match it reads the row, applies the matcher and returns the row as stored;
 * a rejected candidate is not returned. The prepared query lives for this search only.
 * <p>
 * A single-partition command, which short-read protection makes from a range read, is answered as a point read.
 * <p>
 * Once the read is aborted or its timeout has passed, the search stops at the next question of the engine or the
 * matcher, releases what it holds and ends with a {@link QueryCancelledException}: the read times out. A stopped read
 * never marks the shard failed. A shard that cannot be read fails the read with {@code INDEX_NOT_AVAILABLE}; the
 * engine applies its own failure rules to the error.
 * <p>
 * The keys come in ascending order, since the slices of the shards do not overlap. A key at or before the previous
 * one fails the read, so that a read never returns its partitions out of order.
 */
final class JsonSearcher implements Index.Searcher
{
    private static final Logger logger = LoggerFactory.getLogger(JsonSearcher.class);

    private static final ClusteringIndexSliceFilter WHOLE_PARTITION = new ClusteringIndexSliceFilter(Slices.ALL, false);

    /**
     * The fewest matches a window of the engine aims at, whatever the limit of the command: with fewer, each candidate
     * that the matcher or the filter after the index rejects would cost a window over every segment.
     */
    @VisibleForTesting
    static final int MIN_WINDOW_MATCHES = 128;

    private final ReadCommand command;
    private final JsonExpression expression;
    private final ReadShards shards;
    private final LongSupplier clock;

    JsonSearcher(ReadCommand command, JsonExpression expression, ReadShards shards, LongSupplier clock)
    {
        this.command = command;
        this.expression = expression;
        this.shards = shards;
        this.clock = clock;
    }

    @Override
    public ReadCommand command()
    {
        return command;
    }

    @Override
    public UnfilteredPartitionIterator search(ReadExecutionController controller)
    {
        ReadStop stop = new ReadStop(command, clock);
        if (command instanceof SinglePartitionReadCommand)
        {
            DecoratedKey key = ((SinglePartitionReadCommand) command).partitionKey();
            return new Matches(controller, stop, null, List.of(), key);
        }

        List<AbstractBounds<PartitionPosition>> ranges = new ArrayList<>();
        if (command instanceof MultiRangeReadCommand)
        {
            for (DataRange range : ((MultiRangeReadCommand) command).ranges())
                ranges.add(range.keyRange());
        }
        else
        {
            ranges.add(((PartitionRangeReadCommand) command).dataRange().keyRange());
        }
        ReadRanges keys = new ReadRanges(ranges);
        List<Part> parts = new ArrayList<>();
        for (IndexShard shard : shards.shards())
        {
            for (TokenIntervals slice : ReadRanges.sliceParts(shard.lastCommit().slice()))
            {
                TokenIntervals tokens = ReadRanges.intersection(slice, keys.intervals());
                if (!tokens.intervals().isEmpty())
                    parts.add(new Part(shard, tokens));
            }
        }
        parts.sort((a, b) -> Long.compare(a.first(), b.first()));
        return new Matches(controller, stop, keys, parts, null);
    }

    /**
     * The tokens of a read in one shard.
     */
    private static final class Part
    {
        final IndexShard shard;
        final TokenIntervals tokens;

        Part(IndexShard shard, TokenIntervals tokens)
        {
            this.shard = shard;
            this.tokens = tokens;
        }

        long first()
        {
            return tokens.intervals().get(0).first();
        }
    }

    private final class Matches extends AbstractUnfilteredPartitionIterator
    {
        private final ReadExecutionController controller;
        private final ReadStop stop;
        @Nullable
        private final ReadRanges keys;
        private final List<Part> parts;
        private final TableMetadata table;
        private final ColumnFamilyStore store;
        /** The key of a point read, until it is read. */
        @Nullable
        private DecoratedKey pointKey;
        @Nullable
        private QueryBuilder.PreparedQuery query;
        private int nextPart;
        @Nullable
        private Part part;
        @Nullable
        private ShardReader reader;
        @Nullable
        private SearchCursor cursor;
        @Nullable
        private UnfilteredRowIterator next;
        /** The last key that the index gave. */
        @Nullable
        private DecoratedKey lastKey;
        private boolean closed;

        Matches(ReadExecutionController controller,
                ReadStop stop,
                @Nullable ReadRanges keys,
                List<Part> parts,
                @Nullable DecoratedKey pointKey)
        {
            this.controller = controller;
            this.stop = stop;
            this.keys = keys;
            this.parts = parts;
            this.pointKey = pointKey;
            this.table = command.metadata();
            this.store = Keyspace.openAndGetStore(table);
        }

        @Override
        public TableMetadata metadata()
        {
            return table;
        }

        @Override
        public boolean hasNext()
        {
            if (closed)
                return false;
            try
            {
                while (next == null)
                {
                    DecoratedKey key = nextCandidate();
                    if (key == null)
                    {
                        close();
                        return false;
                    }
                    next = readIfMatches(key);
                }
                return true;
            }
            catch (OperationStoppedException e)
            {
                close();
                // aborted, so that the read is answered as timed out, never as completed
                command.abort();
                throw new QueryCancelledException(command);
            }
            catch (IOException e)
            {
                close();
                NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 1, TimeUnit.MINUTES,
                                 "A shard of the JSON index of {} cannot be read: {}", table, e.toString());
                throw new IndexExpressionUnavailableException("A read of " + table + " cannot be served: a shard " +
                                                              "of its JSON index cannot be read: " + e.getMessage());
            }
            catch (RuntimeException | Error e)
            {
                close();
                throw e;
            }
        }

        @Override
        public UnfilteredRowIterator next()
        {
            if (!hasNext())
                throw new NoSuchElementException();
            UnfilteredRowIterator result = next;
            next = null;
            return result;
        }

        /**
         * @return the next key of the read that the index gives, null when there is none
         */
        @Nullable
        private DecoratedKey nextCandidate() throws IOException
        {
            if (keys == null)
            {
                DecoratedKey key = pointKey;
                pointKey = null;
                return key;
            }
            while (true)
            {
                if (cursor == null && !open())
                    return null;
                if (cursor.next())
                {
                    DecoratedKey key = table.partitioner.decorateKey(ByteBuffer.wrap(cursor.key().array()));
                    if (lastKey != null && key.compareTo(lastKey) <= 0)
                        throw new IllegalStateException("The shards of the JSON index of " + table + " gave the key " +
                                                        key + " after " + lastKey + ": their slices overlap");
                    lastKey = key;
                    if (keys.contains(key))
                        return key;
                }
                else
                {
                    release();
                }
            }
        }

        /**
         * Starts the search of the next part.
         *
         * @return false when no part is left
         */
        private boolean open() throws IOException
        {
            if (nextPart == parts.size())
                return false;
            part = parts.get(nextPart++);
            try
            {
                reader = part.shard.engine().acquireReader();
            }
            catch (IllegalStateException e)
            {
                throw new IndexExpressionUnavailableException("A read of " + table + " cannot be served: the shard " +
                                                              part.shard + " is closed");
            }
            if (query == null)
                query = new QueryBuilder(shards.documentSettings()).prepare(expression.ids().expression().filter(),
                                                                            expression.ids());
            // the paths are read after the reader, so that they cover every document it sees
            SearchRequest request = SearchRequest.builder(query.bind(part.shard.dedicatedPaths()), part.tokens,
                                                          Math.max(MIN_WINDOW_MATCHES, command.limits().count()))
                                                 .stopped(stop)
                                                 .build();
            cursor = reader.search(request);
            return true;
        }

        @Nullable
        private UnfilteredRowIterator readIfMatches(DecoratedKey key)
        {
            SinglePartitionReadCommand read = SinglePartitionReadCommand.create(table, command.nowInSec(), key,
                                                                                command.columnFilter(),
                                                                                WHOLE_PARTITION);
            ImmutableBTreePartition partition;
            try (UnfilteredRowIterator rows = read.queryMemtableAndDisk(store, controller))
            {
                partition = ImmutableBTreePartition.create(rows);
            }
            // a table of a JSON index has no clustering columns
            if (!expression.matches(key, partition.getRow(Clustering.EMPTY), command.nowInSec(), stop))
                return null;
            return partition.unfilteredIterator();
        }

        /**
         * Closes the cursor and the reader of the current part.
         */
        private void release()
        {
            SearchCursor searched = cursor;
            ShardReader read = reader;
            cursor = null;
            reader = null;
            if (searched != null)
                searched.close();
            if (read != null)
            {
                try
                {
                    read.close();
                }
                catch (IOException e)
                {
                    logger.warn("A reader of the shard {} of the JSON index of {} did not close", part.shard, table, e);
                }
            }
        }

        @Override
        public void close()
        {
            if (closed)
                return;
            closed = true;
            release();
            if (next != null)
            {
                next.close();
                next = null;
            }
        }
    }
}
