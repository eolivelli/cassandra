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

package org.apache.cassandra.index.json.engine;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.LongConsumer;
import java.util.function.UnaryOperator;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.BytesRef;

/**
 * Reads a {@link DirectoryReader}. The live documents of Lucene do not count: a reader that comes from the writer
 * leaves the tombstones out of them, and one that comes from a commit does not.
 */
final class LuceneShardReader implements ShardReader
{
    private static final Logger logger = LoggerFactory.getLogger(LuceneShardReader.class);

    private final DirectoryReader reader;
    private final EngineSettings settings;
    private final Path shard;
    private final DocumentsWithoutSortKey withoutSortKey;
    private final UnaryOperator<IOException> onFailure;
    private final AtomicBoolean closed = new AtomicBoolean();

    /**
     * @param reader with a reference that is given back when this one is closed
     * @param settings asked for the bytes of a search or a count when it starts, and told of those that do not fit
     * @param shard the directory of the shard, which the log names
     * @param withoutSortKey of the segments of the shard
     * @param onFailure told of an exception of a read, and gives the one to throw
     */
    LuceneShardReader(DirectoryReader reader,
                      EngineSettings settings,
                      Path shard,
                      DocumentsWithoutSortKey withoutSortKey,
                      UnaryOperator<IOException> onFailure)
    {
        this.reader = reader;
        this.settings = settings;
        this.shard = shard;
        this.withoutSortKey = withoutSortKey;
        this.onFailure = onFailure;
    }

    long maxPatternTerms()
    {
        return settings.maxPatternTerms();
    }

    void patternTermsRead(long terms)
    {
        settings.patternTermsRead(terms);
    }

    /**
     * Tells the settings, and the log at a limited rate, that a search or a count closed members after each use
     * because its filter did not fit in its bytes: with the size of the filter, the documents of the largest segment
     * and the most bytes the read held, which tell how much more space the filter needs.
     */
    void readInReducedMode(LuceneSearch.Memory memory, QueryDescription query)
    {
        settings.readInReducedMode();
        int documents = 0;
        for (LeafReaderContext segment : reader.leaves())
            documents = Math.max(documents, segment.reader().maxDoc());
        NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 1, TimeUnit.MINUTES,
                         "A read of the JSON index of table {} in shard {} ran in reduced mode: its filter of {} "
                         + "queries on fields does not fit in filter_read_space ({} bytes) on segments of up to {} "
                         + "documents, so it held at most {} bytes and closed and opened again its members {} times",
                         settings.tableName(), shard, ShardQuery.leaves(query), memory.budget(), documents,
                         memory.mostBytes(), memory.closings());
    }

    /**
     * @return the documents that were not replaced or removed, tombstones included, null when these are all
     */
    @Nullable
    static Bits documentsOf(LeafReader leaf)
    {
        return ((SegmentReader) leaf).getHardLiveDocs();
    }

    void checkOpen()
    {
        if (closed.get())
            throw new IllegalStateException("The reader is closed");
    }

    List<LeafReaderContext> leaves()
    {
        return reader.leaves();
    }

    DocumentsWithoutSortKey withoutSortKey()
    {
        return withoutSortKey;
    }

    DirectoryReader reader()
    {
        return reader;
    }

    /**
     * @return the vector indexes of which some document may have an id
     */
    static Set<String> vectorIndexes(DirectoryReader reader)
    {
        Set<String> indexes = new HashSet<>();
        for (LeafReaderContext context : reader.leaves())
        {
            for (FieldInfo field : context.reader().getFieldInfos())
            {
                if (field.name.startsWith(FieldDescription.VECTOR_ID_PREFIX))
                    indexes.add(field.name.substring(FieldDescription.VECTOR_ID_PREFIX.length()));
            }
        }
        return indexes;
    }

    IOException failure(IOException e)
    {
        return onFailure.apply(e);
    }

    @Override
    @Nullable
    public StoredDocument lookup(DocumentKey key) throws IOException
    {
        checkOpen();
        try
        {
            BytesRef full = LuceneDocuments.ref(key.key());
            for (LeafReaderContext context : reader.leaves())
            {
                LeafReader leaf = context.reader();
                PostingsEnum documents = DocumentKeyQuery.documentsWithTerm(leaf, key);
                if (documents == null)
                    continue;
                Bits live = documentsOf(leaf);
                BinaryDocValues keys = leaf.getBinaryDocValues(LuceneDocuments.KEY);
                int document;
                while ((document = documents.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS)
                {
                    if ((live == null || live.get(document)) && DocumentKeyQuery.hasKey(keys, document, full))
                    {
                        int found = document;
                        LeafValues values = new LeafValues(leaf);
                        return new Document()
                        {
                            @Override
                            int document()
                            {
                                checkOpen();
                                return found;
                            }

                            @Override
                            LeafValues values()
                            {
                                return values;
                            }
                        };
                    }
                }
            }
            return null;
        }
        catch (IOException e)
        {
            throw failure(e);
        }
    }

    @Override
    public SearchCursor search(SearchRequest request) throws IOException
    {
        checkOpen();
        return new LuceneSearch(this, request, settings.maxReadBytes());
    }

    @Override
    public long count(QueryDescription query, TokenIntervals intervals, long max, LongConsumer visited,
                      BooleanSupplier stopped) throws IOException
    {
        return read(query, stopped, memory -> LuceneSearch.count(this, query, intervals, max, visited, memory));
    }

    @Override
    public long findBest(QueryDescription query, QueryDescription sortable, TokenIntervals intervals, BestEntries best,
                         BooleanSupplier stopped) throws IOException
    {
        return read(query, stopped,
                    memory -> LuceneSearch.visit(this, query, intervals, memory,
                                                 new LuceneSort(best, sortable, memory)));
    }

    @Override
    public void addStatistics(TextStatistics statistics, BooleanSupplier stopped) throws IOException
    {
        checkOpen();
        TextStatistics ofShard = new TextStatistics(statistics.text());
        try
        {
            for (LeafReaderContext leaf : reader.leaves())
                LuceneTextSearch.addStatistics(new StoppableReader(leaf.reader(), stopped), ofShard);
        }
        catch (IOException e)
        {
            throw failure(e);
        }
        statistics.add(ofShard);
    }

    @Override
    public long findBest(QueryDescription query, TextStatistics statistics, TokenIntervals intervals, BestEntries best,
                         BooleanSupplier stopped) throws IOException
    {
        return read(query, stopped,
                    memory -> LuceneSearch.visit(this, query, intervals, memory,
                                                 new LuceneTextSearch(best, statistics)));
    }

    private interface Read
    {
        long run(LuceneSearch.Memory memory) throws IOException;
    }

    /**
     * Runs a read that ends in one call.
     */
    private long read(QueryDescription query, BooleanSupplier stopped, Read read) throws IOException
    {
        checkOpen();
        try
        {
            LuceneSearch.Memory memory = new LuceneSearch.Memory(settings.maxReadBytes(),
                                                                  new PatternTerms(maxPatternTerms()), stopped);
            try
            {
                return read.run(memory);
            }
            finally
            {
                settings.patternTermsRead(memory.patterns().read());
                if (memory.closings() > 0)
                    readInReducedMode(memory, query);
            }
        }
        catch (IOException e)
        {
            throw failure(e);
        }
    }

    @Override
    public long estimateMatches(QueryDescription query) throws IOException
    {
        checkOpen();
        try
        {
            return LuceneEstimates.estimate(reader.leaves(), query);
        }
        catch (IOException e)
        {
            throw failure(e);
        }
    }

    @Override
    public long documents()
    {
        checkOpen();
        return reader.maxDoc();
    }

    @Override
    public int segments()
    {
        checkOpen();
        return reader.leaves().size();
    }

    @Override
    public OptionalLong medianToken(TokenIntervals intervals) throws IOException
    {
        checkOpen();
        try
        {
            // the middle token of each segment, and its documents in the intervals
            long[][] middles = new long[reader.leaves().size()][];
            int segments = 0;
            long total = 0;
            for (LeafReaderContext context : reader.leaves())
            {
                int[] ranges = documentRanges(context.reader(), intervals);
                int documents = 0;
                for (int i = 0; i < ranges.length; i += 2)
                    documents += ranges[i + 1] - ranges[i];
                if (documents == 0)
                    continue;
                int middle = (documents - 1) / 2;
                int range = 0;
                while (middle >= ranges[range + 1] - ranges[range])
                {
                    middle -= ranges[range + 1] - ranges[range];
                    range += 2;
                }
                middles[segments++] = new long[]{ token(context.reader(), ranges[range] + middle), documents };
                total += documents;
            }
            if (total == 0)
                return OptionalLong.empty();
            Arrays.sort(middles, 0, segments, (a, b) -> Long.compare(a[0], b[0]));
            long before = 0;
            int median = 0;
            while (2 * (before + middles[median][1]) < total)
                before += middles[median++][1];
            return OptionalLong.of(middles[median][0]);
        }
        catch (IOException e)
        {
            throw failure(e);
        }
    }

    /**
     * @return for each interval the first document of the segment in it, and the one after the last. The documents of a
     * segment are sorted by token.
     */
    static int[] documentRanges(LeafReader leaf, TokenIntervals intervals) throws IOException
    {
        Tokens tokens = new Tokens(leaf);
        int[] ranges = new int[2 * intervals.intervals().size()];
        int i = 0;
        int from = 0;
        for (TokenIntervals.Interval interval : intervals.intervals())
        {
            // a segment inside the interval is taken whole, without a search of its tokens
            if (from == 0 && tokens.areIn(interval))
            {
                i++;
                from = ranges[i++] = leaf.maxDoc();
                continue;
            }
            from = ranges[i++] = tokens.firstDocument(interval.first(), from);
            from = ranges[i++] = interval.last() == Long.MAX_VALUE ? leaf.maxDoc()
                                                                   : tokens.firstDocument(interval.last() + 1, from);
        }
        return ranges;
    }

    /**
     * Finds documents of a segment by their tokens, by which they are sorted. It reads them with one iterator, which is
     * made again only when a search goes back.
     */
    static final class Tokens
    {
        private final LeafReader leaf;
        @Nullable
        private NumericDocValues tokens;

        Tokens(LeafReader leaf)
        {
            this.leaf = leaf;
        }

        long token(int document) throws IOException
        {
            if (tokens == null || tokens.docID() > document)
            {
                tokens = leaf.getNumericDocValues(LuceneDocuments.TOKEN);
                if (tokens == null)
                    return 0;
            }
            return LuceneShardReader.token(tokens, document);
        }

        /** @return whether the interval has all the documents, from the tokens of the first and the last one */
        boolean areIn(TokenIntervals.Interval interval) throws IOException
        {
            int documents = leaf.maxDoc();
            return documents > 0
                   && (interval.first() == Long.MIN_VALUE || token(0) >= interval.first())
                   && (interval.last() == Long.MAX_VALUE || token(documents - 1) <= interval.last());
        }

        /**
         * @param from a document before which every token is below the one searched
         * @return the first document at or after {@code from} whose token is at least the one given
         */
        int firstDocument(long token, int from) throws IOException
        {
            if (token == Long.MIN_VALUE)
                return from;
            int low = from;
            int high = leaf.maxDoc();
            while (low < high)
            {
                int middle = (low + high) >>> 1;
                if (token(middle) < token)
                    low = middle + 1;
                else
                    high = middle;
            }
            return low;
        }
    }

    private static long token(LeafReader leaf, int document) throws IOException
    {
        return new Tokens(leaf).token(document);
    }

    /**
     * A document that Lucene rejected for the type of a field stays in the segment as a removed one, sorted as if
     * its token were 0.
     */
    static long token(NumericDocValues tokens, int document) throws IOException
    {
        return tokens.advanceExact(document) ? tokens.longValue() : 0;
    }

    @Override
    public void close() throws IOException
    {
        if (closed.compareAndSet(false, true))
            LuceneShardEngine.release(reader::decRef);
    }

    /**
     * The values of the documents of one segment. It keeps the iterators for the next document.
     */
    static final class LeafValues
    {
        final LeafReader leaf;
        private final Map<String, NumericDocValues> numbers = new HashMap<>();
        private final Map<String, BinaryDocValues> bytes = new HashMap<>();
        /** The fields without numeric doc values in the segment. */
        private final Set<String> noNumbers = new HashSet<>();

        LeafValues(LeafReader leaf)
        {
            this.leaf = leaf;
        }

        private static boolean isPast(DocIdSetIterator values, int document)
        {
            return values.docID() > document;
        }

        @Nullable
        Long number(String field, int document) throws IOException
        {
            NumericDocValues values = numbers.get(field);
            if (values == null || isPast(values, document))
            {
                if (values == null && noNumbers.contains(field))
                    return null;
                values = leaf.getNumericDocValues(field);
                if (values == null)
                {
                    noNumbers.add(field);
                    return null;
                }
                numbers.put(field, values);
            }
            return values.advanceExact(document) ? values.longValue() : null;
        }

        @Nullable
        Bytes binary(String field, int document) throws IOException
        {
            BinaryDocValues values = bytes.get(field);
            if (values == null || isPast(values, document))
            {
                values = leaf.getBinaryDocValues(field);
                if (values == null)
                    return null;
                bytes.put(field, values);
            }
            return values.advanceExact(document) ? copy(values.binaryValue()) : null;
        }

        @Nullable
        Bytes sorted(String field, int document) throws IOException
        {
            SortedDocValues values = leaf.getSortedDocValues(field);
            return values != null && values.advanceExact(document) ? copy(values.lookupOrd(values.ordValue())) : null;
        }

        boolean mark(String field, int document) throws IOException
        {
            PostingsEnum documents = leaf.postings(new Term(field, LuceneDocuments.ref(FieldValue.ONE)),
                                                   PostingsEnum.NONE);
            return documents != null && documents.advance(document) == document;
        }

        static Bytes copy(BytesRef value)
        {
            return Bytes.wrap(Arrays.copyOfRange(value.bytes, value.offset, value.offset + value.length));
        }
    }

    abstract class Document implements StoredDocument
    {
        /**
         * @return the number of the document in its segment
         * @throws IllegalStateException when there is no document to read
         */
        abstract int document();

        abstract LeafValues values();

        @Override
        public long token() throws IOException
        {
            return longValue(FieldDescription.TOKEN);
        }

        @Override
        public Bytes key() throws IOException
        {
            int document = document();
            try
            {
                return values().binary(LuceneDocuments.KEY, document);
            }
            catch (IOException e)
            {
                throw failure(e);
            }
        }

        @Override
        public boolean isTombstone() throws IOException
        {
            int document = document();
            try
            {
                return values().number(LuceneDocuments.TOMBSTONE, document) != null;
            }
            catch (IOException e)
            {
                throw failure(e);
            }
        }

        /**
         * @return null when the document has no value, and a {@link Boolean} for a mark
         */
        @Nullable
        private Object find(FieldDescription field) throws IOException
        {
            int document = document();
            String name = field.name();
            try
            {
                switch (field.type())
                {
                    case MARK:
                        return values().mark(name, document) ? Boolean.TRUE : null;
                    case VERSION:
                        return values().binary(name, document);
                    case SORT_KEY:
                        return values().sorted(name, document);
                    case INDEXED_LONG_VALUE:
                    case LONG_VALUE:
                        return values().number(name, document);
                    default:
                        throw new IllegalArgumentException("Field " + field + " cannot be read");
                }
            }
            catch (IOException e)
            {
                throw failure(e);
            }
        }

        private Object get(FieldDescription field) throws IOException
        {
            Object value = find(field);
            if (value == null)
                throw new IllegalStateException("No value of " + field);
            return value;
        }

        @Override
        public boolean hasValue(FieldDescription field) throws IOException
        {
            return find(field) != null;
        }

        @Override
        public long longValue(FieldDescription field) throws IOException
        {
            FieldValue.checkType(field, field.type().values == FieldType.Values.LONG);
            return (Long) get(field);
        }

        @Override
        public Bytes bytesValue(FieldDescription field) throws IOException
        {
            FieldValue.checkType(field, field.type().values == FieldType.Values.BYTES);
            return (Bytes) get(field);
        }
    }
}
