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
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;

import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.Bits;

/**
 * A plain search: it walks the matches of all the segments side by side, one token at a time. It holds the matches of
 * one token, and counts as visited the documents that the query of Lucene matches.
 */
final class LuceneSearch implements SearchCursor
{
    private static final class Match
    {
        private final LuceneShardReader.LeafValues values;
        private final int document;
        private final Bytes key;

        private Match(LuceneShardReader.LeafValues values, int document, Bytes key)
        {
            this.values = values;
            this.document = document;
            this.key = key;
        }
    }

    /**
     * The matches in one segment, in the order of their tokens.
     */
    private static final class Leaf
    {
        private final LuceneShardReader.LeafValues values;
        private final DocIdSetIterator matches;
        private final int[] ranges;
        private final Bits live;
        private final NumericDocValues tokens;
        private int range;
        private int document = -1;
        private long token;

        private Leaf(LeafReader leaf, DocIdSetIterator matches, int[] ranges) throws IOException
        {
            this.values = new LuceneShardReader.LeafValues(leaf);
            this.matches = matches;
            this.ranges = ranges;
            this.live = LuceneShardReader.documentsOf(leaf);
            this.tokens = leaf.getNumericDocValues(LuceneDocuments.TOKEN);
        }

        /**
         * @return false when there is no other match
         */
        private boolean next() throws IOException
        {
            int target = document + 1;
            for (; range < ranges.length; range += 2)
            {
                target = Math.max(target, ranges[range]);
                if (target >= ranges[range + 1])
                    continue;
                if (matches.docID() < target)
                    matches.advance(target);
                document = matches.docID();
                if (document == DocIdSetIterator.NO_MORE_DOCS)
                    return false;
                if (document < ranges[range + 1])
                {
                    token = LuceneShardReader.token(tokens, document);
                    return true;
                }
                target = document;
            }
            return false;
        }

        private long token()
        {
            return token;
        }
    }

    private final LuceneShardReader reader;
    private final SearchRequest request;
    private final PriorityQueue<Leaf> leaves = new PriorityQueue<>(Comparator.comparingLong(Leaf::token));
    /** The matches of the current token that were not returned yet. */
    private final ArrayDeque<Match> matches = new ArrayDeque<>();
    private final LuceneShardReader.Document document;
    private Match current;
    private long lastToken;
    private long visited;
    private boolean ended;
    private boolean closed;

    LuceneSearch(LuceneShardReader reader, SearchRequest request) throws IOException
    {
        this.reader = reader;
        this.request = request;
        this.document = reader.new Document()
        {
            @Override
            int document()
            {
                checkOpen();
                if (current == null)
                    throw new IllegalStateException("There is no current document");
                return current.document;
            }

            @Override
            LuceneShardReader.LeafValues values()
            {
                return current.values;
            }
        };

        Query query = LuceneQueries.translate(request.query());
        IndexSearcher searcher = new IndexSearcher(reader.reader());
        searcher.setQueryCache(null);
        Weight weight = searcher.createWeight(searcher.rewrite(query), ScoreMode.COMPLETE_NO_SCORES, 1);
        for (LeafReaderContext context : reader.leaves())
        {
            Scorer scorer = weight.scorer(context);
            if (scorer == null)
                continue;
            Leaf leaf = new Leaf(context.reader(), scorer.iterator(),
                                 LuceneShardReader.documentRanges(context.reader(), request.intervals()));
            if (leaf.next())
                leaves.add(leaf);
        }
    }

    private void checkOpen()
    {
        reader.checkOpen();
        if (closed)
            throw new IllegalStateException("The cursor is closed");
    }

    @Override
    public boolean next() throws IOException
    {
        checkOpen();
        current = null;
        try
        {
            while (matches.isEmpty() && !ended)
            {
                if (leaves.isEmpty() || visited >= request.maxVisited())
                    ended = true;
                else
                    collectNextToken();
            }
        }
        catch (IOException e)
        {
            throw reader.failure(e);
        }
        current = matches.poll();
        return current != null;
    }

    private void collectNextToken() throws IOException
    {
        List<Match> found = new ArrayList<>();
        lastToken = leaves.peek().token;
        while (!leaves.isEmpty() && leaves.peek().token == lastToken)
        {
            Leaf leaf = leaves.poll();
            do
            {
                if (request.stopped().getAsBoolean())
                    throw new OperationStoppedException();
                visited++;
                if (accepts(leaf))
                    found.add(new Match(leaf.values, leaf.document,
                                        leaf.values.binary(LuceneDocuments.KEY, leaf.document)));
                if (!leaf.next())
                {
                    leaf = null;
                    break;
                }
            }
            while (leaf.token == lastToken);
            if (leaf != null)
                leaves.add(leaf);
        }
        found.sort(Comparator.comparing(match -> match.key));
        matches.addAll(found);
    }

    private boolean accepts(Leaf leaf) throws IOException
    {
        return (leaf.live == null || leaf.live.get(leaf.document))
               && (request.withTombstones()
                   || leaf.values.number(LuceneDocuments.TOMBSTONE, leaf.document) == null);
    }

    @Override
    public boolean isExhausted()
    {
        checkEnded(ended);
        return leaves.isEmpty();
    }

    @Override
    public long stopToken()
    {
        checkEnded(ended && !leaves.isEmpty());
        return lastToken;
    }

    private void checkEnded(boolean condition)
    {
        checkOpen();
        if (!condition)
            throw new IllegalStateException("The search is not in the state that this call needs");
    }

    @Override
    public long visited()
    {
        checkOpen();
        return visited;
    }

    @Override
    public long token() throws IOException
    {
        return document.token();
    }

    @Override
    public Bytes key() throws IOException
    {
        return document.key();
    }

    @Override
    public boolean isTombstone() throws IOException
    {
        return document.isTombstone();
    }

    @Override
    public boolean hasValue(FieldDescription field) throws IOException
    {
        return document.hasValue(field);
    }

    @Override
    public long longValue(FieldDescription field) throws IOException
    {
        return document.longValue(field);
    }

    @Override
    public Bytes bytesValue(FieldDescription field) throws IOException
    {
        return document.bytesValue(field);
    }

    @Override
    public void close()
    {
        current = null;
        closed = true;
    }
}
