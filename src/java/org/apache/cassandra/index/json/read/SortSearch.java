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
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.index.IndexRangeIncompleteException;
import org.apache.cassandra.index.json.document.DocumentSort;
import org.apache.cassandra.index.json.document.Fields;
import org.apache.cassandra.index.json.document.QueryBuilder;
import org.apache.cassandra.index.json.engine.BestEntries;
import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.engine.SearchCursor;
import org.apache.cassandra.index.json.engine.SearchRequest;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.SortPosition;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.model.InvalidJsonException;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.shard.ShardCommitData;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.Throwables;

/**
 * The search of one {@link SortRequest} on this replica: a {@link #tasks task} for each shard, which can run at the
 * same time, then the {@link #answer}. The creator closes it.
 * <p>
 * The entries are those of the index at its last refresh: whether a row still matches at its position is for the
 * coordinator, which reads it. Only the rows of the documents that the index cannot sort are read here.
 * <p>
 * Beside what the engine takes for a search it holds {@link SortRequest#maxBytes} of entries, at most
 * {@code search_merge_space}, as much again for each task that runs, the positions of the rows read here, and one of
 * these rows.
 */
final class SortSearch implements AutoCloseable
{
    private static final Logger logger = LoggerFactory.getLogger(SortSearch.class);

    /** The kind of query in the registry. */
    static final String KIND = "sort";

    static final ClusteringIndexSliceFilter WHOLE_PARTITION = new ClusteringIndexSliceFilter(Slices.ALL, false);

    /** The matches a window of the engine aims at when it gives the documents to read apart, which are few. */
    private static final int UNSORTED_WINDOW_MATCHES = 128;

    private final ColumnFamilyStore store;
    private final TableMetadata table;
    private final SortRequest request;
    private final JsonExpression expression;
    private final RunningQueries.Query registered;
    private final BooleanSupplier stopped;
    private final DocumentSort sort;
    private final QueryBuilder.PreparedQuery query;
    private final QueryDescription notExpired;
    private final BestEntries best;
    private final List<Part> parts = new ArrayList<>();
    private final double shareOfNode;
    private final TokenIntervals notOwned;
    private final TokenIntervals notIndexed;
    private final int maxRows;
    private final long maxRowBytes;

    /** Why the search has no answer. */
    @Nullable
    private volatile Throwable failure;
    /** Where that was. */
    @Nullable
    private Part failedPart;

    /**
     * Held while the rows of a shard are read, so that a request has one large document in memory at a time. It guards
     * the next.
     */
    private final ReentrantLock rowLock = new ReentrantLock();
    private final List<SortAnswer.Entry> outOfPlace = new ArrayList<>();
    private int rows;
    private long rowBytes;

    /**
     * @param replicated the tokens that this node replicates: it searches no other, whose rows can be old
     * @param stopped whether nobody waits for the answer any more
     */
    SortSearch(ColumnFamilyStore store,
               SortRequest request,
               JsonExpression expression,
               ReadShards shards,
               TokenIntervals replicated,
               RunningQueries queries,
               BooleanSupplier stopped)
    {
        this.store = store;
        this.table = store.metadata();
        this.request = request;
        this.expression = expression;
        this.sort = new DocumentSort(shards.documentSettings(), expression.sort());
        this.query = new QueryBuilder(shards.documentSettings()).prepare(expression.ids().expression().filter(),
                                                                         expression.ids());
        this.notExpired = QueryDescription.longRange(Fields.LOCAL_DELETION_TIME, request.nowInSec + 1, Long.MAX_VALUE);
        this.best = new BestEntries(sort.order(), request.maxEntries, maxBytes(request), searchStart());
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        this.maxRows = settings.max_recheck_rows;
        this.maxRowBytes = settings.max_recheck_bytes.toBytes();
        this.notOwned = ReadRanges.difference(request.tokens, replicated);
        this.notIndexed = addParts(shards, ReadRanges.intersection(request.tokens, replicated));
        this.shareOfNode = shareOf(replicated);
        this.registered = queries.register(table, KIND, expression.text());
        this.stopped = () -> stopped.getAsBoolean() || registered.endedBecause() != null || failure != null;
    }

    /**
     * @return the limit that the coordinator asked for, unless this node cannot hold or send as much
     */
    private static long maxBytes(SortRequest request)
    {
        long node = Math.min(DatabaseDescriptor.getRawConfig().json_index.search_merge_space.toBytes(),
                             DatabaseDescriptor.getInternodeMaxMessageSizeInBytes() / 2);
        return Math.min(request.maxBytes, Math.max(1, node));
    }

    /**
     * @return the later of the two positions that the entries must be after
     */
    @Nullable
    private SortPosition searchStart()
    {
        SortPosition pageStart = request.pageStart;
        SortPosition continueAfter = request.continueAfter;
        if (pageStart == null || continueAfter == null)
            return pageStart == null ? continueAfter : pageStart;
        return sort.order().compare(pageStart, continueAfter) > 0 ? pageStart : continueAfter;
    }

    /**
     * Gives each token to one shard at most, since the slices of two shards can overlap.
     *
     * @return the tokens that are not indexed: no shard has them, or their rows are not built yet
     */
    private TokenIntervals addParts(ReadShards shards, TokenIntervals tokensToSearch)
    {
        // before any reader is acquired: a build removes its tokens once new readers show its rows
        TokenIntervals unbuilt = ReadRanges.intersection(tokensToSearch, shards.notIndexed());
        TokenIntervals left = ReadRanges.difference(tokensToSearch, unbuilt);
        for (IndexShard shard : shards.shards())
        {
            ShardCommitData commit = shard.lastCommit();
            List<TokenIntervals.Interval> intervals = new ArrayList<>();
            for (TokenIntervals slice : ReadRanges.sliceParts(commit.slice()))
                intervals.addAll(ReadRanges.intersection(slice, left).intervals());
            if (intervals.isEmpty())
                continue;
            IndexReads.checkDefinition(table, expression, shard, commit);
            TokenIntervals tokens = TokenIntervals.of(intervals);
            parts.add(new Part(shard, tokens));
            left = ReadRanges.difference(left, tokens);
        }
        List<TokenIntervals.Interval> notIndexed = new ArrayList<>(left.intervals());
        notIndexed.addAll(unbuilt.intervals());
        return notIndexed.isEmpty() ? TokenIntervals.NONE : TokenIntervals.of(notIndexed);
    }

    /**
     * The tokens that are searched in one shard.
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
    }

    /**
     * @return one for each shard to search; they throw nothing
     */
    List<Runnable> tasks()
    {
        List<Runnable> tasks = new ArrayList<>(parts.size());
        for (Part part : parts)
            tasks.add(() -> search(part));
        return tasks;
    }

    private double shareOf(TokenIntervals replicated)
    {
        double searched = 0;
        for (Part part : parts)
            searched += tokensIn(part.tokens);
        return searched == 0 ? 0 : searched / tokensIn(replicated);
    }

    /**
     * @return the part that the request searches of the tokens that this node replicates, between 0 and 1
     */
    double shareOfNode()
    {
        return shareOfNode;
    }

    private static double tokensIn(TokenIntervals intervals)
    {
        double tokens = 0;
        for (TokenIntervals.Interval interval : intervals.intervals())
            tokens += (double) interval.last() - interval.first() + 1;
        return tokens;
    }

    private void search(Part part)
    {
        if (stopped.getAsBoolean())
            return;
        try (ShardReader reader = acquireReader(part.shard))
        {
            // the paths are read after the reader, so that they cover every document it sees
            QueryDescription matches = QueryDescription.and(List.of(query.bind(part.shard.dedicatedPaths()),
                                                                    notExpired));
            boolean hasRows = request.continueAfter == null;
            // when another task reads rows, this one searches first
            if (hasRows && rowLock.tryLock())
            {
                readUnsortedAndUnlock(reader, matches, part.tokens);
                hasRows = false;
            }
            registered.visited(reader.findBest(matches, sort.unsortedDocuments(), part.tokens, best, stopped));
            if (hasRows)
            {
                rowLock.lock();
                readUnsortedAndUnlock(reader, matches, part.tokens);
            }
        }
        catch (OperationStoppedException e)
        {
            // the answer says why, when somebody waits for it
        }
        catch (IOException e)
        {
            NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 1, TimeUnit.MINUTES,
                             "A shard of the JSON index of {} cannot be read: {}", table, e.toString());
            fail(part, IndexReads.unavailable(table, "a shard of its JSON index cannot be read: " + e.getMessage()));
        }
        catch (Throwable t)
        {
            fail(part, t);
        }
    }

    private ShardReader acquireReader(IndexShard shard) throws IOException
    {
        try
        {
            return shard.engine().acquireReader();
        }
        catch (IllegalStateException e)
        {
            throw IndexReads.unavailable(table, "the shard " + shard + " is closed");
        }
    }

    private synchronized void fail(Part part, Throwable t)
    {
        if (failure == null)
        {
            failedPart = part;
            failure = t;
        }
    }

    /**
     * @return where the search failed, for the log
     */
    synchronized String place()
    {
        return failedPart == null ? table.toString() : table + ", shard " + failedPart.shard;
    }

    /**
     * @return the failure of a search that was ended with the queries of its table
     */
    RuntimeException ended()
    {
        return IndexReads.unavailable(table, "the queries of its JSON index were ended on this node: " +
                                             registered.endedBecause());
    }

    /**
     * @param action runs when the queries of the table are ended on this node
     */
    void onEnd(Runnable action)
    {
        registered.onEnd(action);
    }

    private void readUnsortedAndUnlock(ShardReader reader, QueryDescription matches, TokenIntervals tokens)
    throws IOException
    {
        try
        {
            readUnsorted(reader, matches, tokens);
        }
        finally
        {
            rowLock.unlock();
        }
    }

    /**
     * Reads the rows of the documents that the index cannot sort, and keeps the positions of those that match.
     */
    private void readUnsorted(ShardReader reader, QueryDescription matches, TokenIntervals tokens) throws IOException
    {
        QueryDescription unsorted = QueryDescription.and(List.of(matches, sort.unsortedDocuments()));
        SearchRequest search = SearchRequest.builder(unsorted, tokens, UNSORTED_WINDOW_MATCHES)
                                            .stopped(stopped)
                                            .build();
        try (SearchCursor cursor = reader.search(search))
        {
            while (cursor.next())
            {
                registered.visited(1);
                DecoratedKey key = table.partitioner.decorateKey(ByteBuffer.wrap(cursor.key().array()));
                registered.phase(RunningQueries.Phase.READING);
                readUnsorted(key);
                registered.phase(RunningQueries.Phase.SEARCHING);
            }
        }
    }

    private void readUnsorted(DecoratedKey key)
    {
        if (stopped.getAsBoolean())
            throw new OperationStoppedException();
        if (++rows > maxRows)
            throw tooManyUnsorted("max_recheck_rows (" + maxRows + ')');
        ByteBuffer document = read(key);
        if (document == null)
            return;
        rowBytes += document.remaining();
        if (rowBytes > maxRowBytes)
            throw tooManyUnsorted("max_recheck_bytes (" + maxRowBytes + " bytes)");
        if (!expression.matches(key, document, stopped))
            return;
        SortPosition position;
        try
        {
            position = sort.position(key.getKey(), key.getToken().getLongValue(), document);
        }
        catch (InvalidJsonException e)
        {
            throw new IllegalStateException("A document that matches is not valid", e);
        }
        if (request.pageStart == null || sort.order().compare(position, request.pageStart) > 0)
            outOfPlace.add(new SortAnswer.Entry(position, true));
    }

    private IndexRangeIncompleteException tooManyUnsorted(String limit)
    {
        return new IndexRangeIncompleteException("The documents of " + table + " that its JSON index cannot sort " +
                                                 "pass " + limit);
    }

    /**
     * @return the document of the key on this node, null when it has none
     */
    @Nullable
    private ByteBuffer read(DecoratedKey key)
    {
        ColumnFilter columns = ColumnFilter.selection(RegularAndStaticColumns.of(expression.documentColumn()));
        SinglePartitionReadCommand read = SinglePartitionReadCommand.create(table, request.nowInSec, key, columns,
                                                                            WHOLE_PARTITION);
        try (ReadExecutionController controller = read.executionController();
             UnfilteredRowIterator partition = read.queryMemtableAndDisk(store, controller))
        {
            return expression.document(ImmutableBTreePartition.create(partition).getRow(Clustering.EMPTY),
                                       request.nowInSec);
        }
    }

    /**
     * To be called once the {@link #tasks} have ended.
     *
     * @throws OperationStoppedException when the search was stopped because nobody waits for the answer
     */
    SortAnswer answer()
    {
        if (registered.endedBecause() != null)
            throw ended();
        if (failure != null)
            throw Throwables.throwAsUncheckedException(failure);
        if (stopped.getAsBoolean())
            throw new OperationStoppedException();

        List<SortPosition> found = best.entries();
        List<SortAnswer.Entry> entries = new ArrayList<>(found.size() + outOfPlace.size());
        for (SortPosition position : found)
            entries.add(new SortAnswer.Entry(position, false));
        entries.addAll(outOfPlace);
        entries.sort((a, b) -> sort.order().compare(a.position, b.position));
        SortPosition bound = best.isExhausted() ? null : found.get(found.size() - 1);
        List<SortAnswer.Report> excluded = new ArrayList<>();
        addExcluded(excluded, notOwned, SortAnswer.Reason.NOT_OWNED);
        addExcluded(excluded, notIndexed, SortAnswer.Reason.NOT_INDEXED);
        return new SortAnswer(entries, bound, excluded, List.of(), Map.of(), SortAnswer.Counters.NONE);
    }

    private static void addExcluded(List<SortAnswer.Report> excluded, TokenIntervals tokens, SortAnswer.Reason reason)
    {
        if (!tokens.intervals().isEmpty())
            excluded.add(new SortAnswer.Report(tokens, reason, SortAnswer.Scope.ALL_QUERIES));
    }

    @Override
    public void close()
    {
        registered.close();
    }
}
