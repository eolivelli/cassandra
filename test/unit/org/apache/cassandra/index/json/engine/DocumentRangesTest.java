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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.junit.Test;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.FilterNumericDocValues;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The documents of a segment that are in token intervals, against a scan of its tokens.
 */
public class DocumentRangesTest
{
    private static final long MIN = Long.MIN_VALUE;
    private static final long MAX = Long.MAX_VALUE;

    @Test
    public void testEveryPosition() throws IOException
    {
        long[][] segments = { { 10 },
                              { 10, 10, 10 },
                              { 10, 20, 20, 30, 40, 50 },
                              { MIN, -5, 0, 5, MAX },
                              { MIN },
                              { MAX, MAX } };
        // below, on and above each token of the segments
        long[] bounds = { MIN, MIN + 1, -6, -5, 0, 9, 10, 11, 19, 20, 21, 30, 40, 49, 50, 51, MAX - 1, MAX };
        for (long[] tokens : segments)
        {
            List<TokenIntervals> intervals = new ArrayList<>();
            intervals.add(TokenIntervals.NONE);
            for (int a = 0; a < bounds.length; a++)
            {
                for (int b = a; b < bounds.length; b++)
                {
                    intervals.add(TokenIntervals.of(bounds[a], bounds[b]));
                    for (int c = b + 1; c < bounds.length; c++)
                    {
                        for (int d = c; d < bounds.length; d++)
                            intervals.add(TokenIntervals.of(List.of(interval(bounds[a], bounds[b]),
                                                                    interval(bounds[c], bounds[d]))));
                    }
                }
            }
            check(tokens, intervals);
        }
    }

    @Test
    public void testThreeIntervals() throws IOException
    {
        long[] tokens = { 10, 20, 30 };
        check(tokens, List.of(TokenIntervals.of(List.of(interval(0, 5), interval(10, 30), interval(40, 50))),
                              TokenIntervals.of(List.of(interval(0, 5), interval(7, 8), interval(10, 31))),
                              TokenIntervals.of(List.of(interval(0, 10), interval(20, 20), interval(30, 50)))));
    }

    @Test
    public void testSegmentWithoutDocuments() throws IOException
    {
        try (Directory directory = segment(10); DirectoryReader reader = DirectoryReader.open(directory))
        {
            LeafReader empty = new Leaf(leaf(reader), 0);
            assertThat(LuceneShardReader.documentRanges(empty, TokenIntervals.ALL)).containsExactly(0, 0);
            assertThat(LuceneShardReader.documentRanges(empty, TokenIntervals.of(1, 2))).containsExactly(0, 0);
        }
    }

    /** The tokens of a segment inside an interval are not searched. */
    @Test
    public void testTokensRead() throws IOException
    {
        long[] tokens = new long[1000];
        Arrays.setAll(tokens, i -> i);
        assertThat(tokensRead(tokens, TokenIntervals.of(0, 999))).isEqualTo(2);
        assertThat(tokensRead(tokens, TokenIntervals.of(List.of(interval(-20, -10), interval(-1, 1000)))))
            .isLessThanOrEqualTo(24);
        assertThat(tokensRead(tokens, TokenIntervals.ALL)).isZero();
    }

    private static TokenIntervals.Interval interval(long first, long last)
    {
        return new TokenIntervals.Interval(first, last);
    }

    private static void check(long[] tokens, List<TokenIntervals> requests) throws IOException
    {
        try (Directory directory = segment(tokens); DirectoryReader reader = DirectoryReader.open(directory))
        {
            for (TokenIntervals request : requests)
            {
                int[] ranges = LuceneShardReader.documentRanges(leaf(reader), request);
                assertThat(ranges).hasSize(2 * request.intervals().size());
                for (int i = 0; i < request.intervals().size(); i++)
                {
                    TokenIntervals.Interval interval = request.intervals().get(i);
                    List<Integer> expected = new ArrayList<>();
                    for (int document = 0; document < tokens.length; document++)
                    {
                        if (interval.contains(tokens[document]))
                            expected.add(document);
                    }
                    List<Integer> found = new ArrayList<>();
                    for (int document = ranges[2 * i]; document < ranges[2 * i + 1]; document++)
                        found.add(document);
                    assertThat(found).as("%s of %s in %s", interval, request, Arrays.toString(tokens))
                                     .isEqualTo(expected);
                }
            }
        }
    }

    private static int tokensRead(long[] tokens, TokenIntervals intervals) throws IOException
    {
        try (Directory directory = segment(tokens); DirectoryReader reader = DirectoryReader.open(directory))
        {
            Leaf leaf = new Leaf(leaf(reader), tokens.length);
            LuceneShardReader.documentRanges(leaf, intervals);
            return leaf.reads;
        }
    }

    /** @param tokens in their order, one per document */
    private static Directory segment(long... tokens) throws IOException
    {
        Directory directory = new ByteBuffersDirectory();
        try (IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig()))
        {
            for (long token : tokens)
            {
                Document document = new Document();
                document.add(new NumericDocValuesField(LuceneDocuments.TOKEN, token));
                writer.addDocument(document);
            }
            writer.forceMerge(1);
        }
        return directory;
    }

    private static LeafReader leaf(DirectoryReader reader)
    {
        return reader.leaves().get(0).reader();
    }

    /** Counts the values read. */
    private static final class Leaf extends FilterLeafReader
    {
        private final int documents;
        private int reads;

        private Leaf(LeafReader in, int documents)
        {
            super(in);
            this.documents = documents;
        }

        @Override
        public int maxDoc()
        {
            return documents;
        }

        @Override
        public NumericDocValues getNumericDocValues(String field) throws IOException
        {
            return new FilterNumericDocValues(super.getNumericDocValues(field))
            {
                @Override
                public boolean advanceExact(int target) throws IOException
                {
                    reads++;
                    return super.advanceExact(target);
                }
            };
        }

        @Override
        public CacheHelper getCoreCacheHelper()
        {
            return null;
        }

        @Override
        public CacheHelper getReaderCacheHelper()
        {
            return null;
        }
    }
}
