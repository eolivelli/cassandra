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

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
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
import org.apache.cassandra.index.IndexOverloadedException;
import org.apache.cassandra.index.json.document.DocumentSort;
import org.apache.cassandra.index.json.document.Fields;
import org.apache.cassandra.index.json.document.QueryBuilder;
import org.apache.cassandra.index.json.engine.BestEntries;
import org.apache.cassandra.index.json.engine.MissingSortKeyException;
import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.engine.SearchCursor;
import org.apache.cassandra.index.json.engine.SearchRequest;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.SortPosition;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.read.SortAnswer.Reason;
import org.apache.cassandra.index.json.read.SortAnswer.Scope;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.shard.ShardCommitData;
import org.apache.cassandra.index.json.space.SearchSpace;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.Throwables;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * The search of one {@link SortRequest} on this replica: a {@link #tasks task} for each shard, which can run at the
 * same time, then the {@link #answer}. The creator closes it.
 * <p>
 * The entries are those of the index at its last refresh: whether a row still matches at its position is for the
 * coordinator, which reads it. Only the rows of the documents that the index cannot sort are read here, and those of
 * the entries written since that refresh.
 * <p>
 * Beside what the engine takes for a search it holds the entries of the answer and as much again for each task that
 * runs, which it reserves in the {@link SearchSpace} of the node, the positions of the rows read here, which it does
 * not reserve, and one of these rows.
 */
final class SortSearch implements AutoCloseable
{
    private static final Logger logger = LoggerFactory.getLogger(SortSearch.class);

    /** The kind of query in the registry. */
    static final String KIND = "sort";

    static final ClusteringIndexSliceFilter WHOLE_PARTITION = new ClusteringIndexSliceFilter(Slices.ALL, false);

    private static final QueryDescription PLACEHOLDERS = QueryDescription.marked(Fields.REINDEX);

    /** An entry is expected to take less; when the entries take more the answer has fewer of them. */
    private static final long ENTRY_BYTES = 1024;

    /** The space without which a search does not start, for the entries of the answer and for those of a shard. */
    private static final long MIN_BYTES = 1 << 16;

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
    /** The entries of the index and the documents that it cannot sort are given after it, null for all. */
    @Nullable
    private final SortPosition start;
    private final SearchSpace space;
    private final int maxTasks;
    /** Of {@link #space}. Guarded by this. */
    private long reserved;
    /** Set by the first task, before it is used. */
    private volatile BestEntries best;
    private final List<Part> parts = new ArrayList<>();
    private final double shareOfNode;
    /** Those that are not closed. */
    private final Set<PartRead> reads = ConcurrentHashMap.newKeySet();
    /** The parts whose shard is not searched to its end. */
    private final AtomicInteger unfinished;
    /** Set by the last task: the best documents, at the positions that their rows have. */
    private List<SortAnswer.Entry> bestEntries = List.of();
    /** Set by the last task. */
    @Nullable
    private SortPosition bound;
    private final int maxRows;
    private final long maxRowBytes;

    /** Why the search has no answer. */
    @Nullable
    private volatile Throwable failure;
    /** Where that was. */
    @Nullable
    private Part failedPart;

    /**
     * The shards that wait for the thread that reads the rows of the documents that the index cannot sort: only one
     * does, so that a request has one large document in memory at a time. Guarded by itself.
     */
    private final Deque<PartRead> withUnsorted = new ArrayDeque<>();
    /** Whether a thread reads rows. Guarded by {@link #withUnsorted}. */
    private boolean isReadingRows;

    // used by that thread, once the tasks have started
    private final List<SortAnswer.Entry> outOfPlace = new ArrayList<>();
    private final List<SortAnswer.Report> excluded = new ArrayList<>();
    private final List<SortAnswer.Report> incomplete = new ArrayList<>();
    /** The tokens to search although their index may lack a few rows, since the request accepts it. */
    private TokenIntervals lackingRows = TokenIntervals.NONE;
    /** The documents that the index cannot sort whose rows were not read. */
    private long leftOut;
    private int rows;
    private long rowBytes;

    // for the counters
    private final LongAdder segments = new LongAdder();
    private final LongAdder visited = new LongAdder();
    /** Set by the last task: the rows read of those written since the last refresh. */
    private int superseded;
    /** When the first task started. */
    private final AtomicLong startedNanos = new AtomicLong();

    /**
     * @param replicated the tokens that this node replicates: it searches no other, whose rows can be old
     * @param space for the memory of the entries
     * @param maxTasks how many of the {@link #tasks} run at once at most
     * @param stopped whether nobody waits for the answer any more
     */
    SortSearch(ColumnFamilyStore store,
               SortRequest request,
               JsonExpression expression,
               ReadShards shards,
               TokenIntervals replicated,
               RunningQueries queries,
               SearchSpace space,
               int maxTasks,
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
        this.start = searchStart();
        this.space = space;
        this.maxTasks = maxTasks;
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        this.maxRows = settings.max_recheck_rows;
        this.maxRowBytes = settings.max_recheck_bytes.toBytes();
        exclude(ReadRanges.difference(request.tokens, replicated), Reason.NOT_OWNED, Scope.ALL_QUERIES);
        exclude(addParts(shards, ReadRanges.intersection(request.tokens, replicated)), Reason.NOT_INDEXED,
                Scope.ALL_QUERIES);
        this.shareOfNode = shareOf(replicated);
        this.unfinished = new AtomicInteger(parts.size());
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
     * Gives each token to one shard at most, since the slices of two shards can overlap. The incomplete tokens are
     * reported, and searched only if the request accepts them.
     *
     * @return the tokens that are not indexed: no shard has them, or their rows are not built yet
     */
    private TokenIntervals addParts(ReadShards shards, TokenIntervals tokensToSearch)
    {
        // before any reader is acquired: a build removes its tokens once new readers show its rows
        TokenIntervals unbuilt = ReadRanges.intersection(tokensToSearch, shards.notIndexed());
        TokenIntervals left = ReadRanges.difference(tokensToSearch, unbuilt);
        TokenIntervals lacking = ReadRanges.intersection(left, shards.incomplete());
        if (request.acceptIncomplete)
        {
            lackingRows = lacking;
        }
        else
        {
            exclude(lacking, Reason.INCOMPLETE, Scope.ALL_QUERIES);
            left = ReadRanges.difference(left, lacking);
        }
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
            parts.add(new Part(shard, shards.writtenSinceRefresh(shard), tokens));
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
    List<Runnable> tasks(Consumer<Runnable> more)
    {
        List<Runnable> tasks = new ArrayList<>(parts.size());
        for (Part part : parts)
            tasks.add(() -> run(part, () -> search(part, more)));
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

    private interface Step
    {
        void run() throws IOException;
    }

    /**
     * Runs a step of the search of a part, unless the search is stopped. A failure ends the search.
     */
    private void run(Part part, Step step)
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
        catch (MissingSortKeyException e)
        {
            // an answer without the document would be wrong: another replica may have its key
            fail(part, missingSortKey(part, e));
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

    private RuntimeException missingSortKey(Part part, MissingSortKeyException e)
    {
        // a path index dropped since the search was prepared: documents are made without its sort key
        RuntimeException dropped = IndexReads.definitionFailure(table, expression, part.shard, part.shard.lastCommit());
        if (dropped != null)
            return dropped;
        NoSpamLogger.log(logger, NoSpamLogger.Level.ERROR, 1, TimeUnit.MINUTES,
                         "The shard {} of the JSON index of {} cannot sort, nodetool rebuild_index of the index of the " +
                         "path repairs it: {}", part.shard, table, e.getMessage());
        return IndexReads.unavailable(table, "a document of its JSON index cannot be sorted: " + e.getMessage());
    }

    /**
     * @param more runs a task later, as one more of the search
     */
    private void search(Part part, Consumer<Runnable> more) throws IOException
    {
        startedNanos.compareAndSet(0, nanoTime());
        reserveSpace();
        PartRead read = new PartRead(part);
        if (read.unsortedCount == 0)
        {
            findBest(read);
            return;
        }
        if (!startsReadingRows(read))
            return;
        for (PartRead next = nextWithUnsorted(); next != null; next = nextWithUnsorted())
        {
            PartRead current = next;
            run(current.part, () -> readRows(current, more));
        }
    }

    /**
     * Reads the rows of a part, then leaves the rest of its search to another task: other parts can wait for their
     * rows.
     */
    private void readRows(PartRead read, Consumer<Runnable> more) throws IOException
    {
        // first: once the others are among the best entries the part cannot be left out
        if (addUnsorted(read))
        {
            more.accept(() -> run(read.part, () -> findBest(read)));
            return;
        }
        read.close();
        shardIsSearched();
    }

    private void findBest(PartRead read) throws IOException
    {
        segments.add(read.part.shard.engine().statistics().segments());
        QueryDescription sorted = QueryDescription.andNot(read.matches, sort.unsortedDocuments());
        visited(read.reader.findBest(sorted, sort.sortableDocuments(), read.part.tokens, best, stopped));
        read.close();
        shardIsSearched();
    }

    /**
     * What the search reads of a part. One reader for the rows and the best entries: a document can lose its sort key
     * with a refresh, and would be in neither.
     */
    private final class PartRead implements Closeable
    {
        final Part part;
        final ShardReader reader;
        final QueryDescription matches;
        /** Those that match and that the index cannot sort. */
        final QueryDescription unsorted;
        final long unsortedCount;

        PartRead(Part part) throws IOException
        {
            this.part = part;
            this.reader = acquireReader(part.shard);
            reads.add(this);
            // the paths are read after the reader, so that they cover every document it sees
            this.matches = QueryDescription.and(List.of(query.bind(part.shard.dedicatedPaths()), notExpired));
            this.unsorted = QueryDescription.and(List.of(matches, sort.unsortedDocuments()));
            this.unsortedCount = reader.count(unsorted, part.tokens, stopped);
        }

        @Override
        public void close() throws IOException
        {
            if (reads.remove(this))
                reader.close();
        }
    }

    /**
     * @return false when another thread reads rows: it goes on with those of this part
     */
    private boolean startsReadingRows(PartRead read)
    {
        synchronized (withUnsorted)
        {
            withUnsorted.add(read);
            if (isReadingRows)
                return false;
            isReadingRows = true;
            return true;
        }
    }

    @Nullable
    private PartRead nextWithUnsorted()
    {
        synchronized (withUnsorted)
        {
            PartRead next = withUnsorted.poll();
            isReadingRows = next != null;
            return next;
        }
    }

    /**
     * The answer needs every shard: one whose search ends otherwise does not count.
     */
    private void shardIsSearched()
    {
        if (unfinished.decrementAndGet() == 0)
            readSuperseded();
    }

    /**
     * Reserves the memory of the entries, for the first task that runs. When little is free the answer has fewer
     * entries.
     *
     * @throws IndexOverloadedException when too little is free
     */
    private synchronized void reserveSpace()
    {
        if (best != null)
            return;
        // the engine holds as much as the best entries for each shard that it searches
        int shares = 1 + Math.min(parts.size(), maxTasks);
        long wanted = Math.min(maxBytes(request), (long) request.maxEntries * ENTRY_BYTES);
        long min = shares * Math.min(wanted, MIN_BYTES);
        reserved = space.reserveUpTo(min, Math.max(min, Math.min(shares * wanted, space.maxPerStatement())));
        if (reserved == 0)
            throw new IndexOverloadedException("A sorted query found no room in " + space.name() + " for the entries " +
                                               "of its search");
        best = new BestEntries(sort.order(), request.maxEntries, reserved / shares, start);
    }

    private void visited(long documents)
    {
        registered.visited(documents);
        visited.add(documents);
    }

    /**
     * Makes the entries of the best documents. The rows written since the last refresh are read, as the index shows
     * them as they were: those that do not match any more are left out, and the others get the position they have. So
     * the coordinator does not have to read the rows of a bulk delete or of a queue consumed at its head. A row that a
     * refresh shows meanwhile is not read here.
     * <p>
     * The answer ends before a row that is over the limit.
     */
    private void readSuperseded()
    {
        List<SortPosition> found = best.entries();
        bestEntries = new ArrayList<>(found.size());
        bound = best.isExhausted() ? null : found.get(found.size() - 1);
        registered.phase(RunningQueries.Phase.READING);
        long supersededBytes = 0;
        for (int i = 0; i < found.size(); i++)
        {
            SortPosition position = found.get(i);
            if (!isSuperseded(position))
            {
                bestEntries.add(new SortAnswer.Entry(position, false));
                continue;
            }
            // one at least, so that every answer goes further than the one before
            if (superseded >= Math.max(1, maxRows) || superseded > 0 && supersededBytes >= maxRowBytes)
            {
                bound = found.get(i - 1);
                return;
            }
            superseded++;
            DecoratedKey key = table.partitioner.decorateKey(ByteBuffer.wrap(position.key().array()));
            ByteBuffer document = read(key);
            if (document != null)
                supersededBytes += document.remaining();
            SortPosition current = position(key, document);
            if (current != null)
                bestEntries.add(new SortAnswer.Entry(current, sort.order().compare(current, position) != 0));
        }
    }

    private boolean isSuperseded(SortPosition position)
    {
        for (Part part : parts)
        {
            if (part.tokens.contains(position.token()))
                return part.written.contains(position.key(), position.token());
        }
        return false;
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

    /**
     * Reads the rows of the documents that the index cannot sort, and keeps the positions of those that match. When
     * they are more than a request may read, the tokens are left out of the search, unless what the index lacks is the
     * same on every replica and the request accepts it.
     * <p>
     * A continuation reads them again, those after its start only: a document that the index could sort at the first
     * request, after the bound, can be one of them since.
     *
     * @return whether the other documents of these tokens are to be searched
     */
    private boolean addUnsorted(PartRead read) throws IOException
    {
        ShardReader reader = read.reader;
        QueryDescription unsorted = read.unsorted;
        TokenIntervals tokens = read.part.tokens;
        QueryDescription placeholders = QueryDescription.and(List.of(unsorted, PLACEHOLDERS));
        QueryDescription others = QueryDescription.andNot(unsorted, PLACEHOLDERS);
        long placeholderCount = reader.count(placeholders, tokens, stopped);
        List<SortAnswer.Entry> found = new ArrayList<>();
        // a row that waits to be indexed again can be indexed on another replica
        if (placeholderCount > maxRows - rows || readRows(reader, placeholders, tokens, found) > 0)
        {
            exclude(tokens, Reason.NOT_INDEXED, Scope.ALL_QUERIES);
            return false;
        }
        long unread = 0;
        boolean isOver = read.unsortedCount - placeholderCount > maxRows - rows;
        if (request.acceptIncomplete || !isOver)
        {
            unread = readRows(reader, others, tokens, found);
            isOver = unread > 0;
        }
        if (isOver && !request.acceptIncomplete)
        {
            exclude(tokens, Reason.INCOMPLETE, Scope.SORTS_BY_PATH);
            return false;
        }
        if (isOver)
            incomplete.add(new SortAnswer.Report(tokens, Reason.INCOMPLETE, Scope.SORTS_BY_PATH));
        leftOut += unread;
        outOfPlace.addAll(found);
        return true;
    }

    /**
     * Reads rows as long as the request may read more.
     *
     * @param found gets the positions of the rows that match, after the start of the search
     * @return how many rows were not read
     */
    private long readRows(ShardReader reader,
                          QueryDescription documents,
                          TokenIntervals tokens,
                          List<SortAnswer.Entry> found) throws IOException
    {
        long unread = 0;
        SearchRequest search = SearchRequest.builder(documents, tokens, UNSORTED_WINDOW_MATCHES)
                                            .stopped(stopped)
                                            .build();
        try (SearchCursor cursor = reader.search(search))
        {
            while (cursor.next())
            {
                visited(1);
                if (rows >= maxRows || rowBytes >= maxRowBytes)
                {
                    unread++;
                    continue;
                }
                DecoratedKey key = table.partitioner.decorateKey(ByteBuffer.wrap(cursor.key().array()));
                registered.phase(RunningQueries.Phase.READING);
                readRow(key, found);
                registered.phase(RunningQueries.Phase.SEARCHING);
            }
        }
        return unread;
    }

    private void readRow(DecoratedKey key, List<SortAnswer.Entry> found)
    {
        rows++;
        ByteBuffer document = read(key);
        if (document != null)
            rowBytes += document.remaining();
        SortPosition position = position(key, document);
        if (position != null && (start == null || sort.order().compare(position, start) > 0))
            found.add(new SortAnswer.Entry(position, true));
    }

    /**
     * @return the position of a row with this document, null when it does not match or is not after the start of the
     * page
     */
    @Nullable
    private SortPosition position(DecoratedKey key, @Nullable ByteBuffer document)
    {
        if (document == null || !expression.matches(key, document, stopped))
            return null;
        SortPosition position = expression.position(sort, key, document);
        if (position == null)
            return null;
        boolean isAfterStart = request.pageStart == null || sort.order().compare(position, request.pageStart) > 0;
        return isAfterStart ? position : null;
    }

    /**
     * @return the document of the key on this node, null when it has none
     */
    @Nullable
    private ByteBuffer read(DecoratedKey key)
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

    /**
     * To be called once the {@link #tasks} have ended, with those added.
     *
     * @param submittedNanos when the search began to wait for a thread and a slot
     * @throws OperationStoppedException when the search was stopped because nobody waits for the answer
     */
    SortAnswer answer(long submittedNanos)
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

        List<SortAnswer.Entry> entries = new ArrayList<>(bestEntries);
        entries.addAll(outOfPlace);
        entries.sort((a, b) -> sort.order().compare(a.position, b.position));
        Map<SortAnswer.Note, Long> notes = leftOut == 0
                                           ? Map.of()
                                           : Map.of(SortAnswer.Note.UNSORTED_DOCUMENTS_LEFT_OUT, leftOut);
        // the search of a shard can have left out some of them
        TokenIntervals lacking = lackingRows;
        for (SortAnswer.Report report : excluded)
            lacking = ReadRanges.difference(lacking, report.tokens);
        if (!lacking.intervals().isEmpty())
            incomplete.add(new SortAnswer.Report(lacking, Reason.INCOMPLETE, Scope.ALL_QUERIES));
        // no task has started when no shard has the tokens
        long started = startedNanos.get() == 0 ? nanoTime() : startedNanos.get();
        SortAnswer.Counters counters = new SortAnswer.Counters(segments.intValue(), visited.sum(), rows + superseded,
                                                               Math.max(0, started - submittedNanos),
                                                               Math.max(0, nanoTime() - started));
        return new SortAnswer(entries, bound, excluded, incomplete, notes, counters);
    }

    private void exclude(TokenIntervals tokens, Reason reason, Scope scope)
    {
        if (!tokens.intervals().isEmpty())
            excluded.add(new SortAnswer.Report(tokens, reason, scope));
    }

    /**
     * Once no task runs.
     */
    @Override
    public synchronized void close()
    {
        registered.close();
        for (PartRead read : reads)
            FileUtils.closeQuietly(read);
        space.release(reserved);
        reserved = 0;
    }
}
