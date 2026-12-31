package org.apache.cassandra.index.json.read;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.engine.SearchCursor;
import org.apache.cassandra.index.json.engine.SearchRequest;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.io.util.FileUtils;

/**
 * Counts the documents that match on this replica, as its index has them at its last refresh.
 * <p>
 * It reads only the rows of the documents that the index cannot decide on, once the others are counted, and no more
 * than a request may read. Those left are counted in the proportion of the ones read that match: these come first in
 * the order of the tokens, so they are a sample of all.
 */
final class CountSearch extends ReplicaSearch
{
    /** The kind of query in the registry. */
    static final String KIND = "count";

    /** The matches that a window of the engine aims at when it gives the documents to read, which are few. */
    private static final int WINDOW_MATCHES = 128;

    private final long max;
    private final int maxRows;
    private final long maxRowBytes;
    /** Of the documents that the index decides on. */
    private final AtomicLong decided = new AtomicLong();
    /** Of the parts with others. */
    private final Map<Part, Undecided> undecided = new ConcurrentHashMap<>();

    // used by the last task
    private int rows;
    private long rowBytes;
    private long matchingRows;
    /** The documents whose rows were not read. */
    private long unread;

    CountSearch(ColumnFamilyStore store,
                SortRequest request,
                JsonExpression expression,
                ReadShards shards,
                TokenIntervals replicated,
                boolean awaitsHints,
                RunningQueries queries,
                BooleanSupplier stopped)
    {
        super(store, request, expression, shards, replicated, awaitsHints, queries, KIND, stopped);
        this.max = expression.maxCount();
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        this.maxRows = settings.max_recheck_rows;
        this.maxRowBytes = settings.max_recheck_bytes.toBytes();
    }

    /** The documents of a part that the index cannot decide on, in the view in which the others were counted. */
    private static final class Undecided implements Closeable
    {
        final ShardReader reader;
        final QueryDescription documents;
        final long count;

        Undecided(ShardReader reader, QueryDescription documents, long count)
        {
            this.reader = reader;
            this.documents = documents;
            this.count = count;
        }

        @Override
        public void close() throws IOException
        {
            reader.close();
        }
    }

    @Override
    List<Runnable> tasks(Consumer<Runnable> more)
    {
        List<Runnable> tasks = new ArrayList<>(parts.size());
        for (Part part : parts)
            tasks.add(() -> run(part, () -> count(part)));
        return tasks;
    }

    private void count(Part part) throws IOException
    {
        isStarting();
        long left = max - decided.get();
        if (left > 0)
            count(part, left);
        if (partIsSearched())
            readUndecided();
    }

    private void count(Part part, long left) throws IOException
    {
        ShardReader reader = acquireReader(part.shard);
        boolean isKept = false;
        try
        {
            QueryDescription matches = matches(part);
            QueryDescription others = undecided(part);
            long count = reader.count(others, part.tokens, stopped);
            if (count > 0)
                matches = QueryDescription.andNot(matches, others);
            decided.addAndGet(reader.count(matches, part.tokens, left, this::visited, stopped));
            searchesSegments(reader);
            if (count > 0)
            {
                undecided.put(part, new Undecided(reader, others, count));
                isKept = true;
            }
        }
        finally
        {
            if (!isKept)
                reader.close();
        }
    }

    /** One row at a time, as they can be large. */
    private void readUndecided() throws IOException
    {
        registered.phase(RunningQueries.Phase.READING);
        for (Part part : parts)
        {
            Undecided others = undecided.get(part);
            if (others == null)
                continue;
            long left = others.count;
            SearchRequest search = SearchRequest.builder(others.documents, part.tokens, WINDOW_MATCHES)
                                                .stopped(stopped)
                                                .build();
            try (SearchCursor cursor = others.reader.search(search))
            {
                while (mayRead() && cursor.next())
                {
                    visited(1);
                    left--;
                    readRow(table.partitioner.decorateKey(ByteBuffer.wrap(cursor.key().array())));
                }
            }
            unread += left;
        }
    }

    private boolean mayRead()
    {
        return rows < maxRows && rowBytes < maxRowBytes && decided.get() + matchingRows < max;
    }

    private void readRow(DecoratedKey key)
    {
        rows++;
        ByteBuffer document = read(key);
        if (document != null)
            rowBytes += document.remaining();
        if (expression.matches(key, document, stopped))
            matchingRows++;
    }

    @Override
    SortAnswer answer(long submittedNanos)
    {
        checkSearched();
        reportLackingRows();
        long count = decided.get() + matchingRows;
        Map<SortAnswer.Note, Long> notes = Map.of();
        if (count < max && unread > 0)
        {
            long certain = count;
            if (rows > 0)
                count = Math.min(max, count + Math.round((double) unread * matchingRows / rows));
            notes = count == certain ? Map.of(SortAnswer.Note.UNDECIDED_DOCUMENTS, unread)
                                     : Map.of(SortAnswer.Note.UNDECIDED_DOCUMENTS, unread,
                                              SortAnswer.Note.ESTIMATED_MATCHES, count - certain);
        }
        // each shard counts up to the maximum
        return new SortAnswer(Math.min(count, max), excluded, incomplete, notes, counters(submittedNanos, rows));
    }

    /**
     * Once no task runs.
     */
    @Override
    public void close()
    {
        super.close();
        for (Undecided others : undecided.values())
            FileUtils.closeQuietly(others);
    }
}
