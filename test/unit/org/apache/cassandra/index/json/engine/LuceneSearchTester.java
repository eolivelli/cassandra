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
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.rules.TemporaryFolder;

import org.apache.lucene.index.LeafReaderContext;

import static org.apache.cassandra.index.json.engine.ShardEngineTester.SORT_KEY;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Shards of the Lucene engine and of {@link InMemoryShardEngine} for the tests of the searches.
 */
abstract class LuceneSearchTester
{
    static final int WINDOW = 4;
    static final FieldDescription OTHER_SORT_KEY = FieldDescription.of("o:1f:q", FieldType.SORT_KEY);
    static final FieldDescription UNSORTED = FieldDescription.of("_unsorted", FieldType.MARK);
    static final long BUDGET = 64L << 20;

    /** The reads that the shards told to have run in reduced mode. */
    final AtomicInteger readsInReducedMode = new AtomicInteger();
    volatile long readBytes = BUDGET;
    volatile long bufferedBytes = 64L << 20;
    final EngineSettings settings = new EngineSettings()
    {
        @Override
        public long maxSegmentBytes()
        {
            return 5L << 30;
        }

        @Override
        public int deletesPercentAllowed()
        {
            return 20;
        }

        @Override
        public int purgeMergeThresholdPercent()
        {
            return 10;
        }

        @Override
        public long maxBufferedBytes()
        {
            return bufferedBytes;
        }

        @Override
        public long maxReadBytes()
        {
            return readBytes;
        }

        @Override
        public void readInReducedMode()
        {
            readsInReducedMode.incrementAndGet();
        }

        @Override
        public long maxPatternTerms()
        {
            return 10_000_000;
        }

        @Override
        public void patternTermsRead(long terms)
        {
        }

        @Override
        public String tableName()
        {
            return "keyspace.table";
        }
    };

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    volatile boolean mergesAllowed = true;
    final MergeGuard guard = new MergeGuard()
    {
        @Override
        public boolean tryStart(MergeTask task)
        {
            return mergesAllowed;
        }

        @Override
        public void ended(MergeTask task)
        {
        }
    };

    final List<AutoCloseable> opened = new ArrayList<>();
    InMemoryMergeExecutor luceneMerges;
    InMemoryMergeExecutor referenceMerges;
    ShardEngine.Factory lucene;
    ShardEngine.Factory reference;

    @Before
    public void createFactories() throws IOException
    {
        luceneMerges = new InMemoryMergeExecutor(guard);
        referenceMerges = new InMemoryMergeExecutor(guard);
        lucene = new LuceneShards(settings, directory -> {}, luceneMerges);
        reference = new InMemoryShards(settings, directory -> {}, referenceMerges);
    }

    @After
    public void closeAll() throws Exception
    {
        Collections.reverse(opened);
        for (AutoCloseable closeable : opened)
            closeable.close();
        assertThat(luceneMerges.shutdown(1, TimeUnit.MINUTES)).isTrue();
        assertThat(referenceMerges.shutdown(1, TimeUnit.MINUTES)).isTrue();
    }

    Path directory(String name)
    {
        return folder.getRoot().toPath().resolve(name);
    }

    <T extends AutoCloseable> T closeAtEnd(T closeable)
    {
        opened.add(closeable);
        return closeable;
    }

    ShardEngine create(ShardEngine.Factory factory, String name) throws IOException
    {
        return closeAtEnd(factory.create(directory(name), ShardEngineTester.data("created"), ShardRole.SERVING));
    }

    ShardEngine open(ShardEngine.Factory factory, String name) throws IOException
    {
        return closeAtEnd(factory.open(directory(name), ShardRole.SERVING));
    }

    static Bytes bytes(String text)
    {
        return Bytes.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    static Bytes point(long prefix, long value)
    {
        return Bytes.wrap(ByteBuffer.allocate(FieldType.POINT_LENGTH).putLong(prefix).putLong(value).array());
    }

    /**
     * @return each match as its token and its key
     */
    static List<String> matches(ShardReader reader, SearchRequest request) throws IOException
    {
        return matches(reader, request, BUDGET);
    }

    /**
     * @return a search of a Lucene shard that keeps at most that many bytes
     */
    static SearchCursor search(ShardReader reader, SearchRequest request, long budget) throws IOException
    {
        if (reader instanceof LuceneShardReader)
            return new LuceneSearch((LuceneShardReader) reader, request, budget);
        return reader.search(request);
    }

    static List<String> matches(ShardReader reader, SearchRequest request, long budget) throws IOException
    {
        List<String> matches = new ArrayList<>();
        try (SearchCursor cursor = search(reader, request, budget))
        {
            while (cursor.next())
                matches.add(cursor.token() + " " + cursor.key());
            assertThat(cursor.isExhausted()).isTrue();
            if (cursor instanceof LuceneSearch)
            {
                assertThat(((LuceneSearch) cursor).memory().bytes()).isZero();
                assertWithinBudget(reader, request.query(), ((LuceneSearch) cursor).memory());
            }
        }
        return matches;
    }

    /**
     * @return the bytes that a search or a count of a query on a reader may keep beyond its budget: those of its
     * segments and those that the members open along one path of the query take
     */
    static long leastBytes(ShardReader reader, QueryDescription query)
    {
        List<LeafReaderContext> leaves = ((LuceneShardReader) reader).leaves();
        int documents = 0;
        for (LeafReaderContext leaf : leaves)
            documents = Math.max(documents, leaf.reader().maxDoc());
        return leaves.size() * LuceneSearch.SEGMENT_BYTES
               + SegmentMatcher.pathBytes(new ShardQuery(query).depth(), documents);
    }

    /**
     * Checks that a search or a count did not hold more than its budget, when the budget holds the bytes that it
     * keeps whatever its budget. The matches of one token can pass the budget; those of these tests are few.
     */
    static void assertWithinBudget(ShardReader reader, QueryDescription query, LuceneSearch.Memory memory)
    {
        if (memory.budget() >= leastBytes(reader, query))
            assertThat(memory.mostBytes()).as("the most bytes held, of a budget of %d", memory.budget())
                                          .isLessThanOrEqualTo(memory.budget());
    }

    static List<String> matches(ShardReader reader, QueryDescription query) throws IOException
    {
        return matches(reader, SearchRequest.builder(query, TokenIntervals.ALL, WINDOW).build());
    }

    /**
     * Searches again from the stop token, until the intervals are exhausted.
     */
    static List<String> matchesInSteps(ShardReader reader, SearchRequest request, long maxVisited, long budget)
    throws IOException
    {
        List<String> matches = new ArrayList<>();
        List<TokenIntervals.Interval> left = request.intervals().intervals();
        long lastStop = Long.MIN_VALUE;
        while (!left.isEmpty())
        {
            SearchRequest.Builder step = SearchRequest.builder(request.query(), TokenIntervals.of(left), WINDOW)
                                                      .maxVisited(maxVisited);
            if (request.withTombstones())
                step.withTombstones();
            try (SearchCursor cursor = search(reader, step.build(), budget))
            {
                while (cursor.next())
                    matches.add(cursor.token() + " " + cursor.key());
                if (cursor instanceof LuceneSearch)
                    assertWithinBudget(reader, request.query(), ((LuceneSearch) cursor).memory());
                if (cursor.isExhausted())
                    break;
                long stop = cursor.stopToken();
                assertThat(stop).isGreaterThan(lastStop);
                assertThat(cursor.visited()).isGreaterThanOrEqualTo(maxVisited);
                lastStop = stop;
                List<TokenIntervals.Interval> after = new ArrayList<>();
                for (TokenIntervals.Interval interval : left)
                {
                    if (interval.last() > stop)
                        after.add(new TokenIntervals.Interval(Math.max(interval.first(), stop + 1), interval.last()));
                }
                left = after;
            }
        }
        return matches;
    }

    static void apply(ShardEngine engine, List<DocumentUpdate> updates) throws IOException
    {
        assertThat(engine.apply(updates).rejections()).isEmpty();
    }

    static DocumentUpdate replace(long token, FieldValue... values)
    {
        return DocumentUpdate.replace(DocumentDescription.document(ShardEngineTester.key(token), List.of(values)));
    }

    static final class CountingSignal implements BooleanSupplier
    {
        final AtomicLong questions = new AtomicLong();

        @Override
        public boolean getAsBoolean()
        {
            questions.incrementAndGet();
            return false;
        }
    }
}
