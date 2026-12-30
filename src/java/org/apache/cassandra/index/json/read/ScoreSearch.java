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
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import javax.annotation.Nullable;

import com.google.common.collect.Lists;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.index.IndexExpressionUnavailableException;
import org.apache.cassandra.index.json.document.DocumentBuilder;
import org.apache.cassandra.index.json.document.Fields;
import org.apache.cassandra.index.json.document.QueryBuilder;
import org.apache.cassandra.index.json.engine.BestEntries;
import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.engine.RankedText;
import org.apache.cassandra.index.json.engine.SearchCursor;
import org.apache.cassandra.index.json.engine.SearchRequest;
import org.apache.cassandra.index.json.engine.ShardReader;
import org.apache.cassandra.index.json.engine.SortOrder;
import org.apache.cassandra.index.json.engine.SortPosition;
import org.apache.cassandra.index.json.engine.TextStatistics;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.query.TextQuery;
import org.apache.cassandra.index.json.read.SortAnswer.Reason;
import org.apache.cassandra.index.json.read.SortAnswer.Scope;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.space.SearchSpace;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.NoSpamLogger;

/**
 * The search of a sort by the score of a text on this replica.
 * <p>
 * It first adds up the statistics of the text over all the shards of the node, those without a token of the request
 * too, so that a document has the same score in every request. The score is that of the document in the index: the row
 * cannot give it. A document without indexed text has none and is left out, which the answer says; when more of them
 * than {@code max_recheck_rows} only wait to be indexed again, which another replica can have done, their tokens are
 * left out of the search.
 * <p>
 * The rows written since the last refresh that do not match any more are left out, as in a sort by paths, the others
 * have the score of the indexed document.
 */
final class ScoreSearch extends ReplicaSearch
{
    private static final Logger logger = LoggerFactory.getLogger(ScoreSearch.class);

    /** The kind of query in the registry. */
    static final String KIND = "bm25";

    /** The keys that are looked up at once. */
    private static final int KEYS_PER_QUERY = 512;

    private final ReadShards shards;
    private final TextStatistics statistics;
    private final QueryDescription cutTexts;
    private final SearchSpace space;
    private final int maxRows;
    private final long maxRowBytes;
    /** Those that are not closed. */
    private final Map<Part, ShardReader> readers = new ConcurrentHashMap<>();
    /** Of {@link #space}. Guarded by this. */
    private long reserved;
    /** Whether the node had less than the request allows. Written before {@link #best}. */
    private boolean lacksSpace;
    /** Set by the first task, before it is used. */
    private volatile BestEntries best;

    /** The parts with too many placeholders. Written before the first part is searched. */
    private final Set<Part> leftOut = ConcurrentHashMap.newKeySet();
    /** Guarded by this. */
    private long placeholders;
    private final LongAdder withoutText = new LongAdder();
    /** The documents that can be among the entries though the index does not know whether they match. */
    private final LongAdder undecided = new LongAdder();

    // set by the last task
    private List<SortAnswer.Entry> entries = List.of();
    @Nullable
    private SortPosition bound;
    private int superseded;
    /** Whether more entries were found and asked for than their bytes allow. */
    private boolean isCutByBytes;

    ScoreSearch(ColumnFamilyStore store,
                SortRequest request,
                JsonExpression expression,
                ReadShards shards,
                TokenIntervals replicated,
                boolean awaitsHints,
                RunningQueries queries,
                SearchSpace space,
                BooleanSupplier stopped)
    {
        super(store, request, expression, shards, replicated, awaitsHints, queries, KIND, stopped);
        this.shards = shards;
        TextQuery text = expression.sort().text();
        this.statistics = new TextStatistics(rankedText(text));
        this.cutTexts = QueryBuilder.documentsWithCutText(text.index().nonce());
        this.space = space;
        JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
        this.maxRows = settings.max_recheck_rows;
        this.maxRowBytes = settings.max_recheck_bytes.toBytes();
    }

    private static RankedText rankedText(TextQuery text)
    {
        List<RankedText.Word> words = new ArrayList<>(text.words().size());
        for (int i = 0; i < text.words().size(); i++)
            words.add(new RankedText.Word(text.words().get(i), text.occurrences().get(i)));
        return new RankedText(Fields.text(text.index().nonce()), words);
    }

    /**
     * @return a task for each shard of the node, of which the last one adds those of the searches
     */
    @Override
    List<Runnable> tasks(Consumer<Runnable> more)
    {
        if (parts.isEmpty())
            return List.of();
        List<Part> counted = countedParts();
        AtomicInteger left = new AtomicInteger(counted.size());
        List<Runnable> tasks = new ArrayList<>(counted.size());
        for (Part part : counted)
            tasks.add(() -> run(part, () -> {
                addStatistics(part);
                if (left.decrementAndGet() > 0)
                    return;
                for (Part searched : parts)
                    more.accept(() -> run(searched, () -> search(searched)));
            }));
        return tasks;
    }

    /**
     * @return the parts, and one without tokens for each other shard with documents that no shard before it has: those
     * of a shard that is split are in its halves too
     */
    private List<Part> countedParts()
    {
        List<Part> counted = new ArrayList<>(parts);
        TokenIntervals left = TokenIntervals.ALL;
        Set<IndexShard> searched = new HashSet<>();
        for (Part part : parts)
        {
            searched.add(part.shard);
            left = TokenIntervals.difference(left, slice(part.shard));
        }
        for (IndexShard shard : shards.shards())
        {
            TokenIntervals slice = slice(shard);
            if (searched.contains(shard) || TokenIntervals.intersection(left, slice).intervals().isEmpty())
                continue;
            counted.add(new Part(shard, shards.writtenSinceRefresh(shard), TokenIntervals.NONE));
            left = TokenIntervals.difference(left, slice);
        }
        return counted;
    }

    private static TokenIntervals slice(IndexShard shard)
    {
        List<TokenIntervals.Interval> intervals = new ArrayList<>();
        for (TokenIntervals part : ReadRanges.sliceParts(shard.lastCommit().slice()))
            intervals.addAll(part.intervals());
        return TokenIntervals.of(intervals);
    }

    private void addStatistics(Part part) throws IOException
    {
        isStarting();
        reserveSpace();
        if (part.tokens.intervals().isEmpty())
        {
            addStatisticsOfOthers(part.shard);
            return;
        }
        ShardReader reader = acquireReader(part.shard);
        readers.put(part, reader);
        addStatistics(reader);
        countWithoutText(part, reader);
    }

    /** All those of the shard or none. */
    private void addStatistics(ShardReader reader) throws IOException
    {
        TextStatistics ofShard = new TextStatistics(statistics.text());
        reader.addStatistics(ofShard, stopped);
        statistics.add(ofShard);
    }

    /**
     * Adds those of a shard without a token of the request. One that cannot be read is left out, since the shards with
     * these tokens can answer: the scores are a little different, as they are on another node.
     */
    private void addStatisticsOfOthers(IndexShard shard)
    {
        try (ShardReader reader = acquireReader(shard))
        {
            addStatistics(reader);
        }
        catch (IOException | IndexExpressionUnavailableException e)
        {
            NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 1, TimeUnit.MINUTES,
                             "The scores of a sort by the JSON index of {} are without the statistics of the shard " +
                             "{}, which cannot be read: {}", table, shard, e.toString());
        }
    }

    /**
     * For the first task that runs. The engine adds to the entries of the answer, so they are held once.
     */
    private synchronized void reserveSpace()
    {
        if (best != null)
            return;
        long wanted = Math.min(SortSearch.maxBytes(request), space.maxPerStatement());
        reserved = SortSearch.reserve(space, wanted, 1);
        lacksSpace = reserved < wanted;
        best = new BestEntries(SortOrder.byScore(), request.maxEntries, reserved, null);
    }

    private void countWithoutText(Part part, ShardReader reader) throws IOException
    {
        QueryDescription documents = QueryDescription.and(List.of(matches(part), QueryBuilder.UNSORTED_DOCUMENTS));
        long count = reader.count(documents, part.tokens, stopped);
        if (count == 0)
            return;
        long waiting = reader.count(QueryDescription.and(List.of(documents, PLACEHOLDERS)), part.tokens, stopped);
        synchronized (this)
        {
            if (waiting > maxRows - placeholders)
            {
                warnOfPlaceholders(waiting, maxRows);
                exclude(part.tokens, Reason.NOT_INDEXED, Scope.ALL_QUERIES);
                leftOut.add(part);
                return;
            }
            placeholders += waiting;
        }
        withoutText.add(count);
    }

    private void search(Part part) throws IOException
    {
        if (!leftOut.contains(part))
        {
            ShardReader reader = readers.get(part);
            searchesSegments(part);
            visited(reader.findBest(matches(part), statistics, part.tokens, best, stopped));
            // the coordinator reads rows in vain, maybe for them; most searches are not continued
            if (request.continueAfter != null)
                undecided.add(reader.count(QueryDescription.andNot(undecided(part), QueryBuilder.UNSORTED_DOCUMENTS),
                                           part.tokens, stopped));
        }
        if (partIsSearched())
            makeEntries();
    }

    /**
     * Leaves out the entries whose row was written since the last refresh and does not match any more. A request may
     * read a limited number of rows; the coordinator tests the others.
     */
    private void makeEntries() throws IOException
    {
        List<SortPosition> found = best.entries();
        bound = best.isExhausted() ? null : found.get(found.size() - 1);
        isCutByBytes = bound != null && found.size() < request.maxEntries;
        // only a continuation: what it gives beside the entries of the first request can be nothing
        if (isCutByBytes && lacksSpace && request.continueAfter != null)
            throw SortSearch.noSpace(space);
        Set<Bytes> cut = keysWithCutText(found);
        registered.phase(RunningQueries.Phase.READING);
        entries = new ArrayList<>(found.size());
        long bytes = 0;
        for (SortPosition position : found)
        {
            if (superseded < maxRows && bytes < maxRowBytes && isSuperseded(position))
            {
                superseded++;
                DecoratedKey key = table.partitioner.decorateKey(ByteBuffer.wrap(position.key().array()));
                ByteBuffer document = read(key);
                if (document == null)
                    continue;
                bytes += document.remaining();
                if (!expression.matches(key, document, stopped))
                    continue;
            }
            entries.add(SortAnswer.Entry.scored(position, cut.contains(position.key())));
        }
    }

    private Set<Bytes> keysWithCutText(List<SortPosition> found) throws IOException
    {
        Set<Bytes> cut = new HashSet<>();
        for (Part part : parts)
        {
            ShardReader reader = readers.get(part);
            if (leftOut.contains(part) || reader.count(cutTexts, part.tokens, 1, documents -> {}, stopped) == 0)
                continue;
            List<Bytes> terms = new ArrayList<>();
            for (SortPosition position : found)
            {
                if (part.tokens.contains(position.token()))
                    terms.add(DocumentBuilder.key(ByteBuffer.wrap(position.key().array()), position.token()).term());
            }
            for (List<Bytes> some : Lists.partition(terms, KEYS_PER_QUERY))
            {
                QueryDescription documents =
                    QueryDescription.and(List.of(QueryDescription.terms(FieldDescription.KEY, some), cutTexts));
                SearchRequest search = SearchRequest.builder(documents, part.tokens, KEYS_PER_QUERY)
                                                    .stopped(stopped)
                                                    .build();
                try (SearchCursor cursor = reader.search(search))
                {
                    while (cursor.next())
                        cut.add(cursor.key());
                }
            }
        }
        return cut;
    }

    @Override
    SortAnswer answer(long submittedNanos)
    {
        checkSearched();
        Map<SortAnswer.Note, Long> notes = new EnumMap<>(SortAnswer.Note.class);
        if (withoutText.sum() > 0)
            notes.put(SortAnswer.Note.UNSORTED_DOCUMENTS_LEFT_OUT, withoutText.sum());
        if (undecided.sum() > 0)
            notes.put(SortAnswer.Note.UNDECIDED_DOCUMENTS, undecided.sum());
        if (isCutByBytes)
            notes.put(SortAnswer.Note.ENTRIES_THAT_FIT, (long) best.entries().size());
        reportLackingRows();
        return new SortAnswer(entries, bound, excluded, incomplete, notes, counters(submittedNanos, superseded));
    }

    private void close(Part part)
    {
        ShardReader reader = readers.remove(part);
        if (reader != null)
            FileUtils.closeQuietly(reader);
    }

    /**
     * Once no task runs.
     */
    @Override
    public synchronized void close()
    {
        super.close();
        for (Part part : List.copyOf(readers.keySet()))
            close(part);
        space.release(reserved);
        reserved = 0;
    }
}
