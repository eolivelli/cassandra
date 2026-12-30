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
import java.util.function.Supplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.MessageParams;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.monitoring.Monitorable;
import org.apache.cassandra.db.partitions.AbstractUnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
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
import org.apache.cassandra.index.json.engine.TooManyTermsException;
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
 * A single-partition command never carries the plan, so the search refuses one.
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
 * When the coordinator sent an {@link IndexReadRequest}, the search ends at the row or byte limit of the request, or
 * once it has examined {@code max_docs_visited} documents or rejected {@code max_rejected_candidates} rows, at the end
 * of the token where it reaches one of them. It sets the {@link IndexReadResult} of the answer: the token up to which
 * it has returned every match, or none when its ranges are complete, and the parts of them that are not indexed: no
 * shard covers them, or rows that this node received for them are not built yet. Without a request nothing reports such
 * a part, and the read fails with {@code INDEX_NOT_AVAILABLE}. The result also says which parts are incomplete: they
 * are searched, and their shards may lack a few rows that this node received. Without a request the search gives the
 * warning of the coordinator itself. Only the rows that also pass the filter after the index count as returned, since
 * the others are not in the answer. A search closed before its end, whose answer lacks rows, sets none.
 */
final class JsonSearcher implements Index.Searcher
{
    private static final Logger logger = LoggerFactory.getLogger(JsonSearcher.class);

    private static final ClusteringIndexSliceFilter WHOLE_PARTITION = new ClusteringIndexSliceFilter(Slices.ALL, false);

    /** The tokens of a rejected row that count as one more: the analysis of a long text costs more than its read. */
    private static final int TOKENS_PER_REJECTED_ROW = 500;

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
    private final RowFilter postIndexFilter;
    private final ReadShards shards;
    @Nullable
    private final IndexReadRequest request;
    private final RunningQueries queries;
    private final LongSupplier clock;

    /**
     * @param postIndexFilter the rest of the filter of the command, which is applied to the rows after the search
     * @param request what the coordinator asked of this replica, or {@code null}
     * @param clock in nanoseconds, the approximate clock against which the read measures its timeout
     */
    JsonSearcher(ReadCommand command,
                 JsonExpression expression,
                 RowFilter postIndexFilter,
                 ReadShards shards,
                 @Nullable IndexReadRequest request,
                 RunningQueries queries,
                 LongSupplier clock)
    {
        this.command = command;
        this.expression = expression;
        this.postIndexFilter = postIndexFilter;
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
    @Nullable
    public Supplier<Monitorable.ExecutionInfo> monitorableExecutionInfo()
    {
        // the generic execution info of the command is used
        return null;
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
            ReadRanges keys = ReadRanges.of(command);
            // before any reader is acquired: a build removes its tokens once new readers show its rows
            UnbuiltTokens reported = shards.unbuilt();
            TokenIntervals unbuilt = reported.notIndexed();
            TokenIntervals incomplete = TokenIntervals.intersection(keys.intervals(), reported.incomplete());
            TokenIntervals searched = TokenIntervals.difference(keys.intervals(), unbuilt);
            List<Part> parts = new ArrayList<>();
            List<TokenIntervals.Interval> covered = new ArrayList<>();
            for (IndexShard shard : shards.shards())
            {
                ShardCommitData commit = shard.lastCommit();
                boolean checked = false;
                for (TokenIntervals slice : ReadRanges.sliceParts(commit.slice()))
                {
                    covered.addAll(slice.intervals());
                    TokenIntervals tokens = TokenIntervals.intersection(slice, searched);
                    if (!tokens.intervals().isEmpty())
                    {
                        if (!checked)
                            IndexReads.checkDefinition(command.metadata(), expression, shard, commit);
                        checked = true;
                        parts.add(new Part(shard, tokens));
                    }
                }
            }
            parts.sort((a, b) -> Long.compare(a.first(), b.first()));
            TokenIntervals indexed = TokenIntervals.difference(TokenIntervals.of(covered), unbuilt);
            TokenIntervals notIndexed = TokenIntervals.difference(keys.intervals(), indexed);
            // only a result reports them
            if (request == null && !notIndexed.intervals().isEmpty())
                throw IndexReads.unavailable(command.metadata(), "its JSON index is not built for a part of the " +
                                                                 "ranges of the read on this node");
            if (request == null)
                expression.warnIncomplete(!incomplete.intervals().isEmpty(), false, 0);
            return new Matches(controller, stop, query, keys, parts, ranges(notIndexed), ranges(incomplete), start);
        }
        catch (RuntimeException | Error e)
        {
            query.close();
            throw e;
        }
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
        private final ReadRanges keys;
        private final List<Part> parts;
        private final List<Range<Token>> notIndexed;
        private final List<Range<Token>> incomplete;
        private final long start;
        private final TableMetadata table;
        private final ColumnFamilyStore store;
        /** The sources that have a key, by that key. */
        private final PriorityQueue<Source> heads = new PriorityQueue<>((a, b) -> a.key.compareTo(b.key));
        /** Every source not released yet. */
        private final List<Source> open = new ArrayList<>();
        @Nullable
        private QueryBuilder.PreparedQuery query;
        private int nextPart;
        @Nullable
        private UnfilteredRowIterator next;
        /** The last key that the merge gave. */
        @Nullable
        private DecoratedKey lastKey;
        private boolean closed;
        // read once, so that they do not change during the search
        private final long maxVisited;
        private final int maxRejected;
        private int returnedRows;
        private long returnedBytes;
        /** The rows rejected, and one more for some tokens of their texts. */
        private long rejectedRows;
        /** Of the row that is tested. */
        private int analyzedTokens;
        /** The documents examined by the sources released. */
        private long visitedBefore;
        private boolean allExhausted = true;
        /** The search returns no match after this token; the greatest one when it goes on to the end of its ranges. */
        private long lastToken = Long.MAX_VALUE;

        Matches(ReadExecutionController controller,
                ReadStop stop,
                RunningQueries.Query registered,
                ReadRanges keys,
                List<Part> parts,
                List<Range<Token>> notIndexed,
                List<Range<Token>> incomplete,
                long start)
        {
            this.controller = controller;
            this.stop = stop;
            this.registered = registered;
            this.keys = keys;
            this.parts = parts;
            this.notIndexed = notIndexed;
            this.incomplete = incomplete;
            this.start = start;
            this.table = command.metadata();
            this.store = Keyspace.openAndGetStore(table);
            JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
            this.maxVisited = request == null ? Long.MAX_VALUE : settings.max_docs_visited;
            this.maxRejected = settings.max_rejected_candidates;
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
                    // the engine does not ask for the matches it holds, nor the matcher for a row that is gone
                    if (stop.getAsBoolean())
                        throw new OperationStoppedException();
                    registered.phase(RunningQueries.Phase.READING);
                    next = readIfMatches(key);
                    if (request != null && isLimitReached())
                        lastToken = Math.min(lastToken, tokenOf(key));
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
            catch (TooManyTermsException e)
            {
                close();
                throw IndexReads.tooManyTerms(table, expression);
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

        private boolean isLimitReached()
        {
            return returnedRows >= request.rowLimit
                   || returnedBytes >= request.byteLimit
                   || rejectedRows >= maxRejected;
        }

        /**
         * The search reached its end: the answer has every match of its ranges up to the last token.
         */
        private void complete()
        {
            // nothing is left after the last token
            boolean wholeRanges = lastToken == Long.MAX_VALUE
                                  || (allExhausted && heads.isEmpty() && nextPart == parts.size());
            close();
            if (request == null)
                return;
            // from the creation of the request, on this node's clock: it includes the transit
            long created = command.creationTimeNanos();
            long queued = created < 0 ? 0 : TimeUnit.NANOSECONDS.toMillis(Math.max(0, start - created));
            Token stopPosition = wholeRanges ? null : new LongToken(lastToken);
            MessageParams.add(ParamType.INDEX_READ_RESULT,
                              new IndexReadResult(stopPosition, notIndexed, incomplete, queued));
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
         * @return the next key of the read that the index gives, null when there is none up to the last token
         */
        @Nullable
        private DecoratedKey nextCandidate() throws IOException
        {
            while (true)
            {
                // a part that starts at or before the smallest key may hold a smaller one
                while (nextPart < parts.size()
                       && (heads.isEmpty() || parts.get(nextPart).first() <= tokenOf(heads.peek().key)))
                {
                    long first = parts.get(nextPart).first();
                    // the parts that start with the first one are always searched, so that each request makes progress
                    if (first > parts.get(0).first() && visited() >= maxVisited)
                        lastToken = Math.min(lastToken, first - 1);
                    if (first > lastToken)
                        break;
                    Source source = open(parts.get(nextPart++));
                    if (advance(source))
                        heads.add(source);
                }
                if (heads.isEmpty() || tokenOf(heads.peek().key) > lastToken)
                    return null;
                Source source = heads.poll();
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
                if (!source.cursor.isExhausted())
                {
                    allExhausted = false;
                    lastToken = Math.min(lastToken, source.cursor.stopToken());
                }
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
         * @return the documents examined so far
         */
        private long visited()
        {
            long visited = visitedBefore;
            for (Source source : open)
                visited += source.cursor.visited();
            return visited;
        }

        /**
         * Starts the search of a part.
         */
        private Source open(Part part) throws IOException
        {
            long visited = visited();
            ShardReader reader = IndexReads.acquireReader(table, expression, part.shard);
            Source source = new Source(part, reader);
            open.add(source);
            if (query == null)
                query = new QueryBuilder(shards.documentSettings()).prepare(expression.ids().expression().filter(),
                                                                            expression.ids());
            long left = Math.max(1, maxVisited - visited);
            // the paths are read after the reader, so that they cover every document it sees
            int rowLimit = request == null ? command.limits().count() : request.rowLimit;
            SearchRequest search = SearchRequest.builder(query.bindForMatcher(part.shard.dedicatedPaths()),
                                                         part.tokens, Math.max(MIN_WINDOW_MATCHES, rowLimit))
                                                .mayLeaveMembersOut()
                                                .maxVisited(left)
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
            Row row = partition.getRow(Clustering.EMPTY);
            analyzedTokens = 0;
            if (!expression.matches(key, expression.document(row, command.nowInSec()), stop,
                                    tokens -> analyzedTokens += tokens)
                || (request != null && !postIndexFilter.isSatisfiedBy(table, key, row, command.nowInSec())))
            {
                rejectedRows += 1 + analyzedTokens / TOKENS_PER_REJECTED_ROW;
                return null;
            }
            returnedRows++;
            returnedBytes += row.dataSize();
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
            {
                visitedBefore += searched.visited();
                searched.close();
            }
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
