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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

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
import org.apache.cassandra.index.json.document.Fields;
import org.apache.cassandra.index.json.document.QueryBuilder;
import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.SortPosition;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.engine.TooManyTermsException;
import org.apache.cassandra.index.json.read.SortAnswer.Reason;
import org.apache.cassandra.index.json.read.SortAnswer.Scope;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.shard.ShardCommitData;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.Throwables;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * The search of one {@link SortRequest} on this replica: a {@link #tasks task} for each shard, which can run at the
 * same time, then the {@link #answer}. The creator closes it. It searches the tokens of the request that this node has
 * indexed, and reports the others.
 */
abstract class ReplicaSearch implements AutoCloseable
{
    private static final Logger logger = LoggerFactory.getLogger(ReplicaSearch.class);

    static final QueryDescription PLACEHOLDERS = QueryDescription.marked(Fields.REINDEX);

    static final ClusteringIndexSliceFilter WHOLE_PARTITION = new ClusteringIndexSliceFilter(Slices.ALL, false);

    private final ColumnFamilyStore store;
    final TableMetadata table;
    final SortRequest request;
    final JsonExpression expression;
    final RunningQueries.Query registered;
    final BooleanSupplier stopped;
    private final QueryBuilder.PreparedQuery query;
    private final QueryDescription notExpired;
    final List<Part> parts = new ArrayList<>();
    private final double shareOfNode;
    /** The parts whose shard is not searched to its end. */
    private final AtomicInteger unfinished;

    /** Why the search has no answer. */
    @Nullable
    private volatile Throwable failure;
    /** Where that was. */
    @Nullable
    private Part failedPart;

    /** Once the tasks have started, changed by one of them at a time. */
    final List<SortAnswer.Report> excluded = new ArrayList<>();
    /** As {@link #excluded}. */
    final List<SortAnswer.Report> incomplete = new ArrayList<>();
    /** The tokens to search although their index may lack a few rows, since the request accepts it. */
    private TokenIntervals lackingRows = TokenIntervals.NONE;
    /** The tokens to search, when this node waits for their hints: those above too. */
    private TokenIntervals awaitingHints = TokenIntervals.NONE;

    // for the counters
    private final LongAdder segments = new LongAdder();
    private final LongAdder visited = new LongAdder();
    /** When the first task started. */
    private final AtomicLong startedNanos = new AtomicLong();

    /**
     * @param replicated the tokens that this node replicates: it searches no other, whose rows can be old
     * @param awaitsHints whether this node waits for the hints of rows that it can lack
     * @param kind of the query in the registry
     * @param stopped whether nobody waits for the answer any more
     */
    ReplicaSearch(ColumnFamilyStore store,
                  SortRequest request,
                  JsonExpression expression,
                  ReadShards shards,
                  TokenIntervals replicated,
                  boolean awaitsHints,
                  RunningQueries queries,
                  String kind,
                  BooleanSupplier stopped)
    {
        this.store = store;
        this.table = store.metadata();
        this.request = request;
        this.expression = expression;
        this.query = new QueryBuilder(shards.documentSettings()).prepare(expression.ids().expression().filter(),
                                                                         expression.ids());
        this.notExpired = QueryDescription.longRange(Fields.LOCAL_DELETION_TIME, request.nowInSec + 1, Long.MAX_VALUE);
        exclude(TokenIntervals.difference(request.tokens, replicated), Reason.NOT_OWNED, Scope.ALL_QUERIES);
        exclude(addParts(shards, TokenIntervals.intersection(request.tokens, replicated), awaitsHints),
                Reason.NOT_INDEXED, Scope.ALL_QUERIES);
        if (awaitsHints)
            noteAwaitedHints();
        this.shareOfNode = shareOf(replicated);
        this.unfinished = new AtomicInteger(parts.size());
        this.registered = queries.register(table, kind, expression.text());
        this.stopped = () -> stopped.getAsBoolean() || registered.endedBecause() != null || failure != null;
    }

    /**
     * Gives each token to one shard at most, since the slices of two shards can overlap. The incomplete tokens are
     * reported, and searched only if the request accepts them. When this node waits for hints, which counts more, its
     * parts have them too.
     *
     * @return the tokens that are not indexed: no shard has them, or their rows are not built yet
     */
    private TokenIntervals addParts(ReadShards shards, TokenIntervals tokensToSearch, boolean awaitsHints)
    {
        // before any reader is acquired: a build removes its tokens once new readers show its rows
        UnbuiltTokens reported = shards.unbuilt();
        TokenIntervals unbuilt = TokenIntervals.intersection(tokensToSearch, reported.notIndexed());
        TokenIntervals left = TokenIntervals.difference(tokensToSearch, unbuilt);
        TokenIntervals lacking = TokenIntervals.intersection(left, reported.incomplete());
        if (request.acceptIncomplete)
        {
            lackingRows = lacking;
        }
        else if (!awaitsHints)
        {
            exclude(lacking, Reason.INCOMPLETE, Scope.ALL_QUERIES);
            left = TokenIntervals.difference(left, lacking);
        }
        for (IndexShard shard : shards.shards())
        {
            ShardCommitData commit = shard.lastCommit();
            List<TokenIntervals.Interval> intervals = new ArrayList<>();
            for (TokenIntervals slice : ReadRanges.sliceParts(commit.slice()))
                intervals.addAll(TokenIntervals.intersection(slice, left).intervals());
            if (intervals.isEmpty())
                continue;
            IndexReads.checkDefinition(table, expression, shard, commit);
            TokenIntervals tokens = TokenIntervals.of(intervals);
            parts.add(new Part(shard, shards.writtenSinceRefresh(shard), tokens));
            left = TokenIntervals.difference(left, tokens);
        }
        List<TokenIntervals.Interval> notIndexed = new ArrayList<>(left.intervals());
        notIndexed.addAll(unbuilt.intervals());
        return notIndexed.isEmpty() ? TokenIntervals.NONE : TokenIntervals.of(notIndexed);
    }

    /**
     * The tokens that this node would search lack the rows of its hints. It leaves them to others, unless none is left.
     */
    private void noteAwaitedHints()
    {
        List<TokenIntervals.Interval> searched = new ArrayList<>();
        for (Part part : parts)
            searched.addAll(part.tokens.intervals());
        if (searched.isEmpty())
            return;
        if (request.acceptIncomplete)
        {
            awaitingHints = TokenIntervals.of(searched);
        }
        else
        {
            exclude(TokenIntervals.of(searched), Reason.AWAITS_HINTS, Scope.ALL_QUERIES);
            parts.clear();
        }
    }

    /**
     * The tokens that are searched in one shard.
     */
    static final class Part
    {
        final IndexShard shard;
        final ReadShards.WrittenKeys written;
        final TokenIntervals tokens;

        Part(IndexShard shard, ReadShards.WrittenKeys written, TokenIntervals tokens)
        {
            this.shard = shard;
            this.written = written;
            this.tokens = tokens;
        }
    }

    /**
     * @param more adds a task to these, for one that runs
     * @return one for each shard to search; they throw nothing
     */
    abstract List<Runnable> tasks(Consumer<Runnable> more);

    /**
     * To be called once the {@link #tasks} have ended, with those added.
     *
     * @param submittedNanos when the search began to wait for a thread and a slot
     * @throws OperationStoppedException when the search was stopped because nobody waits for the answer
     */
    abstract SortAnswer answer(long submittedNanos);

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

    /**
     * @return whether the row was written since the last refresh, so that the index shows it as it was
     */
    final boolean isSuperseded(SortPosition position)
    {
        for (Part part : parts)
        {
            if (part.tokens.contains(position.token()))
                return part.written.contains(position.key(), position.token());
        }
        return false;
    }

    final void warnOfPlaceholders(long placeholders, int maxRows)
    {
        NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 1, TimeUnit.MINUTES,
                         "Sorts on the JSON index of {} are refused for a part of its tokens: {} documents wait " +
                         "for their rows to be read again, more than max_recheck_rows, {}. The node does it by " +
                         "itself, and nodetool rebuild_index at once; see the metric Placeholders",
                         table, placeholders, maxRows);
    }

    interface Step
    {
        void run() throws IOException;
    }

    /**
     * Runs a step of the search of a part, unless the search is stopped. A failure ends the search.
     */
    final void run(Part part, Step step)
    {
        if (stopped.getAsBoolean())
            return;
        try
        {
            step.run();
        }
        catch (OperationStoppedException e)
        {
            // the answer says why, when somebody waits for it
        }
        catch (TooManyTermsException e)
        {
            fail(part, IndexReads.tooManyTerms(table, expression));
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

    /** To be called by each task when it starts. */
    final void isStarting()
    {
        startedNanos.compareAndSet(0, nanoTime());
    }

    /**
     * To be called once the reader of the shard was acquired, so that the dedicated paths cover every document it sees.
     *
     * @return the documents that match and are not expired
     */
    final QueryDescription matches(Part part)
    {
        return QueryDescription.and(List.of(query.bind(part.shard.dedicatedPaths()), notExpired));
    }

    /**
     * As {@link #matches}, only those that match or not by what the index does not have.
     */
    final QueryDescription undecided(Part part)
    {
        return QueryDescription.and(List.of(query.bindUndecided(part.shard.dedicatedPaths()), notExpired));
    }

    final void searchesSegments(Part part)
    {
        segments.add(part.shard.engine().statistics().segments());
    }

    final void visited(long documents)
    {
        registered.visited(documents);
        visited.add(documents);
    }

    /**
     * The answer needs every shard: one whose search ends otherwise does not count.
     *
     * @return whether it was the last one
     */
    final boolean partIsSearched()
    {
        return unfinished.decrementAndGet() == 0;
    }

    final ShardReader acquireReader(IndexShard shard) throws IOException
    {
        return IndexReads.acquireReader(table, expression, shard);
    }

    /**
     * @return the document of the key on this node, null when it has none
     */
    @Nullable
    final ByteBuffer read(DecoratedKey key)
    {
        if (stopped.getAsBoolean())
            throw new OperationStoppedException();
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

    /**
     * Throws when the search has no answer.
     */
    final void checkSearched()
    {
        if (registered.endedBecause() != null)
            throw ended();
        if (failure != null)
            throw Throwables.throwAsUncheckedException(failure);
        if (stopped.getAsBoolean())
            throw new OperationStoppedException();
        // an answer without a shard would lose its rows silently
        if (unfinished.get() != 0)
            throw new IllegalStateException(unfinished.get() + " shards were not searched");
    }

    /**
     * Adds to {@link #incomplete} the tokens searched whose index may lack rows. The search of a shard can have left
     * out some of them.
     */
    final void reportLackingRows()
    {
        reportLacking(lackingRows, Reason.INCOMPLETE);
        reportLacking(awaitingHints, Reason.AWAITS_HINTS);
    }

    private void reportLacking(TokenIntervals lacking, Reason reason)
    {
        for (SortAnswer.Report report : excluded)
            lacking = TokenIntervals.difference(lacking, report.tokens);
        if (!lacking.intervals().isEmpty())
            incomplete.add(new SortAnswer.Report(lacking, reason, Scope.ALL_QUERIES));
    }

    final SortAnswer.Counters counters(long submittedNanos, long rowsRead)
    {
        // no task has started when no shard has the tokens
        long started = startedNanos.get() == 0 ? nanoTime() : startedNanos.get();
        return new SortAnswer.Counters(segments.intValue(), visited.sum(), rowsRead,
                                       Math.max(0, started - submittedNanos), Math.max(0, nanoTime() - started));
    }

    final void exclude(TokenIntervals tokens, Reason reason, Scope scope)
    {
        if (!tokens.intervals().isEmpty())
            excluded.add(new SortAnswer.Report(tokens, reason, scope));
    }

    /**
     * Once no task runs.
     */
    @Override
    public void close()
    {
        registered.close();
    }
}
