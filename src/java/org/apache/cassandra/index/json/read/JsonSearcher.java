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
import java.util.PriorityQueue;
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
import org.apache.cassandra.db.MessageParams;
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
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.QueryCancelledException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexReadRequest;
import org.apache.cassandra.index.IndexReadResult;
import org.apache.cassandra.index.json.document.QueryBuilder;
import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.index.json.engine.SearchCursor;
import org.apache.cassandra.index.json.engine.SearchRequest;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.shard.ShardCommitData;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.NoSpamLogger;

/**
 * The search of one read command in the shards of this node: the shards that intersect its ranges, each with a reader
 * of its own that is taken first, and then the query of the filter bound to the dedicated paths of the shard. The keys
 * of the shards are merged in ascending order, and a key that shards whose slices overlap both give is read once; a key
 * out of order, within a shard or across the merge, fails the read. For each key it reads the row, applies the matcher
 * and returns the row as stored: a rejected candidate, a deleted row and a row whose document changed are not
 * returned, whatever the shard holds for the key. The prepared query lives for this search only.
 * <p>
 * A single-partition command, which short-read protection makes from a range read, is answered as a point read.
 * <p>
 * The search checks the fingerprint of the expression against the commits of the shards it reads: their nonce must be
 * that of the document index, and their path indexes must hold those of the expression. Otherwise the read fails with
 * {@code INDEX_NOT_AVAILABLE}.
 * <p>
 * While it runs the search is listed in the {@link RunningQueries} of the node. Once the read is aborted or its timeout
 * has passed, the search stops at the next question of the engine or the matcher, releases what it holds and ends with
 * a {@link QueryCancelledException}: the read times out. A query that is ended stops in the same way and fails with
 * {@code INDEX_NOT_AVAILABLE}. A stopped read never marks the shard failed. A shard that cannot be read fails the read
 * with {@code INDEX_NOT_AVAILABLE}; the engine applies its own failure rules to the error.
 * <p>
 * When the coordinator sent an {@link IndexReadRequest}, a search that reaches its end sets the
 * {@link IndexReadResult} of the answer: its ranges are complete, with the parts of them that no shard covers. A search
 * closed before its end, whose answer lacks rows, sets none.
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

    /** The kind of query in the registry. */
    static final String KIND = "filter";

    private final ReadCommand command;
    private final JsonExpression expression;
    private final ReadShards shards;
    @Nullable
    private final IndexReadRequest request;
    private final RunningQueries queries;
    private final LongSupplier clock;

    /**
     * @param request what the coordinator asked of this replica, or {@code null}
     * @param clock in nanoseconds, the approximate clock against which the read measures its timeout
     */
    JsonSearcher(ReadCommand command,
                 JsonExpression expression,
                 ReadShards shards,
                 @Nullable IndexReadRequest request,
                 RunningQueries queries,
                 LongSupplier clock)
    {
        this.command = command;
        this.expression = expression;
        this.shards = shards;
        this.request = request;
        this.queries = queries;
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
        // for the time the request was queued, which only a result reports
        long start = request == null ? 0 : clock.getAsLong();
        RunningQueries.Query query = queries.register(command.metadata(), KIND, expression.text());
        try
        {
            ReadStop stop = new ReadStop(command, clock, () -> query.endedBecause() != null);
            if (command instanceof SinglePartitionReadCommand)
            {
                DecoratedKey key = ((SinglePartitionReadCommand) command).partitionKey();
                return new Matches(controller, stop, query, null, List.of(), key, List.of(), start);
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
            List<TokenIntervals.Interval> covered = new ArrayList<>();
            for (IndexShard shard : shards.shards())
            {
                ShardCommitData commit = shard.lastCommit();
                boolean checked = false;
                for (TokenIntervals slice : ReadRanges.sliceParts(commit.slice()))
                {
                    covered.addAll(slice.intervals());
                    TokenIntervals tokens = ReadRanges.intersection(slice, keys.intervals());
                    if (!tokens.intervals().isEmpty())
                    {
                        if (!checked)
                            checkFingerprint(shard, commit);
                        checked = true;
                        parts.add(new Part(shard, tokens));
                    }
                }
            }
            parts.sort((a, b) -> Long.compare(a.first(), b.first()));
            TokenIntervals notIndexed = ReadRanges.difference(keys.intervals(), TokenIntervals.of(covered));
            return new Matches(controller, stop, query, keys, parts, null, ranges(notIndexed), start);
        }
        catch (RuntimeException | Error e)
        {
            query.close();
            throw e;
        }
    }

    private void checkFingerprint(IndexShard shard, ShardCommitData commit)
    {
        if (!commit.nonce().equals(expression.documentIndexNonce())
            || !commit.pathIndexes().values().containsAll(expression.pathIndexNonces()))
            throw IndexReads.unavailable(command.metadata(), "the expression uses another definition of the index " +
                                                             expression.getTargetIndex().name + " than the shard " +
                                                             shard);
    }

    /**
     * @return the token ranges of the intervals, each {@code (first - 1, last]}
     */
    private static List<Range<Token>> ranges(TokenIntervals intervals)
    {
        List<Range<Token>> ranges = new ArrayList<>(intervals.intervals().size());
        for (TokenIntervals.Interval interval : intervals.intervals())
        {
            // no key has the minimum token, which a range excludes
            long left = interval.first() == Long.MIN_VALUE ? Long.MIN_VALUE : interval.first() - 1;
            ranges.add(new Range<>(new LongToken(left), new LongToken(interval.last())));
        }
        return ranges;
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

    /**
     * The search of one part: its reader, its cursor and the key it gave last.
     */
    private static final class Source
    {
        final Part part;
        final ShardReader reader;
        @Nullable
        SearchCursor cursor;
        @Nullable
        DecoratedKey key;

        Source(Part part, ShardReader reader)
        {
            this.part = part;
            this.reader = reader;
        }
    }

    private final class Matches extends AbstractUnfilteredPartitionIterator
    {
        private final ReadExecutionController controller;
        private final ReadStop stop;
        private final RunningQueries.Query registered;
        @Nullable
        private final ReadRanges keys;
        private final List<Part> parts;
        private final List<Range<Token>> notIndexed;
        private final long start;
        private final TableMetadata table;
        private final ColumnFamilyStore store;
        /** The sources that have a key, by that key. */
        private final PriorityQueue<Source> heads = new PriorityQueue<>((a, b) -> a.key.compareTo(b.key));
        /** Every source not released yet. */
        private final List<Source> open = new ArrayList<>();
        /** The key of a point read, until it is read. */
        @Nullable
        private DecoratedKey pointKey;
        @Nullable
        private QueryBuilder.PreparedQuery query;
        private int nextPart;
        @Nullable
        private UnfilteredRowIterator next;
        /** The last key that the merge gave. */
        @Nullable
        private DecoratedKey lastKey;
        private boolean closed;

        Matches(ReadExecutionController controller,
                ReadStop stop,
                RunningQueries.Query registered,
                @Nullable ReadRanges keys,
                List<Part> parts,
                @Nullable DecoratedKey pointKey,
                List<Range<Token>> notIndexed,
                long start)
        {
            this.controller = controller;
            this.stop = stop;
            this.registered = registered;
            this.keys = keys;
            this.parts = parts;
            this.pointKey = pointKey;
            this.notIndexed = notIndexed;
            this.start = start;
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
                    registered.phase(RunningQueries.Phase.SEARCHING);
                    DecoratedKey key = nextCandidate();
                    if (key == null)
                    {
                        complete();
                        return false;
                    }
                    registered.phase(RunningQueries.Phase.READING);
                    next = readIfMatches(key);
                }
                return true;
            }
            catch (OperationStoppedException e)
            {
                String ended = registered.endedBecause();
                close();
                if (ended != null)
                    throw IndexReads.unavailable(table, "the queries of its JSON index were ended on this node: " +
                                                        ended);
                // aborted, so that the read is answered as timed out, never as completed
                command.abort();
                throw new QueryCancelledException(command);
            }
            catch (IOException e)
            {
                close();
                NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 1, TimeUnit.MINUTES,
                                 "A shard of the JSON index of {} cannot be read: {}", table, e.toString());
                throw IndexReads.unavailable(table, "a shard of its JSON index cannot be read: " + e.getMessage());
            }
            catch (RuntimeException | Error e)
            {
                close();
                throw e;
            }
        }

        /**
         * The search reached its end, so the answer has every match of its ranges.
         */
        private void complete()
        {
            close();
            if (request == null)
                return;
            // from the creation of the request, on this node's clock: it includes the transit
            long created = command.creationTimeNanos();
            long queued = created < 0 ? 0 : TimeUnit.NANOSECONDS.toMillis(Math.max(0, start - created));
            MessageParams.add(ParamType.INDEX_READ_RESULT, new IndexReadResult(null, notIndexed, List.of(), queued));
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
                // a part that starts at or before the smallest key may hold a smaller one
                while (nextPart < parts.size()
                       && (heads.isEmpty() || parts.get(nextPart).first() <= tokenOf(heads.peek().key)))
                {
                    Source source = open(parts.get(nextPart++));
                    if (advance(source))
                        heads.add(source);
                }
                Source source = heads.poll();
                if (source == null)
                    return null;
                DecoratedKey key = source.key;
                if (advance(source))
                    heads.add(source);
                int order = lastKey == null ? 1 : key.compareTo(lastKey);
                if (order < 0)
                    throw new IllegalStateException("The shards of the JSON index of " + table + " gave the key " +
                                                    key + " after " + lastKey);
                // shards whose slices overlap can both give a key
                if (order == 0)
                    continue;
                lastKey = key;
                if (keys.contains(key))
                    return key;
            }
        }

        private long tokenOf(DecoratedKey key)
        {
            return key.getToken().getLongValue();
        }

        /**
         * Moves the source to its next key, or releases it when it has none.
         *
         * @return whether the source has a key
         */
        private boolean advance(Source source) throws IOException
        {
            if (!source.cursor.next())
            {
                release(source);
                return false;
            }
            DecoratedKey key = table.partitioner.decorateKey(ByteBuffer.wrap(source.cursor.key().array()));
            if (source.key != null && key.compareTo(source.key) <= 0)
                throw new IllegalStateException("The shard " + source.part.shard + " of the JSON index of " + table +
                                                " gave the key " + key + " after " + source.key);
            source.key = key;
            registered.visited();
            return true;
        }

        /**
         * Starts the search of a part.
         */
        private Source open(Part part) throws IOException
        {
            ShardReader reader;
            try
            {
                reader = part.shard.engine().acquireReader();
            }
            catch (IllegalStateException e)
            {
                throw IndexReads.unavailable(table, "the shard " + part.shard + " is closed");
            }
            Source source = new Source(part, reader);
            open.add(source);
            if (query == null)
                query = new QueryBuilder(shards.documentSettings()).prepare(expression.ids().expression().filter(),
                                                                            expression.ids());
            // the paths are read after the reader, so that they cover every document it sees
            SearchRequest search = SearchRequest.builder(query.bind(part.shard.dedicatedPaths()), part.tokens,
                                                         Math.max(MIN_WINDOW_MATCHES, command.limits().count()))
                                                .stopped(stop)
                                                .build();
            source.cursor = reader.search(search);
            return source;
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
         * Closes the cursor and the reader of a source.
         */
        private void release(Source source)
        {
            open.remove(source);
            SearchCursor searched = source.cursor;
            source.cursor = null;
            if (searched != null)
                searched.close();
            try
            {
                source.reader.close();
            }
            catch (IOException e)
            {
                logger.warn("A reader of the shard {} of the JSON index of {} did not close", source.part.shard,
                            table, e);
            }
        }

        @Override
        public void close()
        {
            if (closed)
                return;
            closed = true;
            try
            {
                heads.clear();
                for (Source source : new ArrayList<>(open))
                    release(source);
                if (next != null)
                {
                    next.close();
                    next = null;
                }
            }
            finally
            {
                registered.close();
            }
        }
    }
}
