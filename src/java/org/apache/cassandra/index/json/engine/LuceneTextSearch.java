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
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import javax.annotation.Nullable;

import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.CollectionStatistics;
import org.apache.lucene.search.ConstantScoreScorer;
import org.apache.lucene.search.ConstantScoreWeight;
import org.apache.lucene.search.DisjunctionMaxQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TermStatistics;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.search.Weight;
import org.apache.lucene.search.similarities.BM25Similarity;
import org.apache.lucene.util.BytesRef;

/**
 * Finds the best entries of the segments of a shard by the score of a text, among the documents that match a query.
 * Lucene computes the scores, with the statistics that it is given in place of those of the segment. It is told of the
 * score that an entry needs, so that it passes over the blocks of documents that cannot reach it.
 * <p>
 * The documents of a segment are in the order of their tokens: after an entry has a score, the following documents of
 * the segment need a higher one, unless they share its token.
 */
final class LuceneTextSearch implements LuceneSearch.SegmentVisitor
{
    /** What Lucene holds to read the documents of a term with their scores. */
    static final long TERM_BYTES = 12 << 10;

    /**
     * With more different words every document that has one is scored: to find out those that cannot be among the best
     * ones costs more than their scores. In natural text, whose words are not equally frequent, the two ways take the
     * same time somewhat above it.
     */
    static final int MAX_WORDS_TO_SKIP_BY = 128;

    private final BestEntries best;
    private final TextStatistics statistics;
    @Nullable
    private final BooleanQuery words;

    LuceneTextSearch(BestEntries best, TextStatistics statistics)
    {
        this.best = best;
        this.statistics = statistics;
        this.words = query(statistics);
    }

    /**
     * Adds what a segment says of the tokens of the text.
     */
    static void addStatistics(LeafReader segment, TextStatistics statistics) throws IOException
    {
        RankedText text = statistics.text();
        Terms terms = segment.terms(text.field().name());
        if (terms == null)
            return;
        statistics.addDocuments(segment.maxDoc(), terms.getDocCount(), terms.getSumDocFreq(),
                                terms.getSumTotalTermFreq());
        TermsEnum term = terms.iterator();
        // in the order of the terms of the segment
        for (Bytes token : new TreeSet<>(text.tokens()))
        {
            if (term.seekExact(LuceneDocuments.ref(token)))
                statistics.addToken(token, term.docFreq(), term.totalTermFreq());
        }
    }

    /**
     * @return null when no document has a word of the text
     */
    @Nullable
    private static BooleanQuery query(TextStatistics statistics)
    {
        BooleanQuery.Builder words = new BooleanQuery.Builder();
        boolean isEmpty = true;
        for (RankedText.Word word : statistics.text().words())
        {
            Query query = query(word.alternatives, statistics);
            if (query == null)
                continue;
            isEmpty = false;
            words.add(word.occurrences == 1 ? query : new BoostQuery(query, word.occurrences),
                      BooleanClause.Occur.SHOULD);
        }
        return isEmpty ? null : words.build();
    }

    @Nullable
    private static Query query(Set<Bytes> alternatives, TextStatistics statistics)
    {
        String field = statistics.text().field().name();
        List<Query> tokens = new ArrayList<>(alternatives.size());
        for (Bytes token : alternatives)
        {
            if (statistics.frequency(token).documents > 0)
                tokens.add(new TermQuery(new Term(field, LuceneDocuments.ref(token))));
        }
        if (tokens.size() <= 1)
            return tokens.isEmpty() ? null : tokens.get(0);
        return new DisjunctionMaxQuery(tokens, 0);
    }

    @Override
    public void visit(LuceneSearch.SegmentRead segment) throws IOException
    {
        if (words == null || segment.reader.terms(statistics.text().field().name()) == null)
            return;
        long bytes = TERM_BYTES * statistics.text().tokens().size();
        segment.memory.charged(bytes);
        SegmentFilter filter = new SegmentFilter(segment);
        try
        {
            Query matching = new BooleanQuery.Builder().add(words, BooleanClause.Occur.MUST)
                                                       .add(filter, BooleanClause.Occur.FILTER)
                                                       .build();
            IndexSearcher searcher = new Searcher(segment.stoppable, statistics);
            // nothing to rewrite: each of these queries has a weight of its own
            Weight weight = searcher.createWeight(matching, scoreMode(), 1);
            ScorerSupplier scorer = weight.scorerSupplier(searcher.getIndexReader().leaves().get(0));
            if (scorer != null)
            {
                // without it the documents with a low score are not skipped
                scorer.setTopLevelScoringClause();
                collect(segment, scorer.get(Long.MAX_VALUE));
            }
        }
        finally
        {
            filter.release();
            segment.memory.charged(-bytes);
        }
    }

    private ScoreMode scoreMode()
    {
        return words.clauses().size() > MAX_WORDS_TO_SKIP_BY ? ScoreMode.COMPLETE : ScoreMode.TOP_SCORES;
    }

    private void collect(LuceneSearch.SegmentRead segment, Scorer scorer) throws IOException
    {
        LuceneShardReader.LeafValues values = new LuceneShardReader.LeafValues(segment.reader);
        LuceneShardReader.Tokens tokens = new LuceneShardReader.Tokens(segment.reader);
        SortPosition bound = null;
        float needed = 0;
        DocIdSetIterator documents = scorer.iterator();
        long token = Long.MIN_VALUE;
        while (true)
        {
            // the searches of the other shards move it too
            SortPosition current = best.bound();
            if (current != null && (current != bound || current.token() < token))
            {
                bound = current;
                float least = current.token() < token ? Math.nextUp(current.score()) : current.score();
                if (least > needed)
                {
                    needed = least;
                    scorer.setMinCompetitiveScore(needed);
                }
            }
            int document = documents.nextDoc();
            if (document == DocIdSetIterator.NO_MORE_DOCS)
                return;
            float score = scorer.score();
            if (score < needed)
                continue;
            token = tokens.token(document);
            best.add(SortPosition.ofScore(score, token, values.binary(LuceneDocuments.KEY, document)));
        }
    }

    /**
     * Searches a segment with the statistics of all the shards.
     */
    private static final class Searcher extends IndexSearcher
    {
        private final TextStatistics statistics;

        private Searcher(LeafReader segment, TextStatistics statistics)
        {
            super(segment);
            this.statistics = statistics;
            setQueryCache(null);
            setSimilarity(new BM25Similarity());
        }

        @Override
        public TermStatistics termStatistics(Term term, int docFreq, long totalTermFreq)
        {
            BytesRef token = term.bytes();
            TextStatistics.Frequency frequency = statistics.frequency(LuceneShardReader.LeafValues.copy(token));
            return new TermStatistics(token, frequency.documents, frequency.occurrences);
        }

        @Override
        public CollectionStatistics collectionStatistics(String field)
        {
            return new CollectionStatistics(field, statistics.documents(), statistics.documentsWithText(),
                                            statistics.tokens(), statistics.tokensOfDocuments());
        }
    }

    /**
     * The documents of one segment that match the query of the search and are in its token intervals. The one with the
     * fewer documents of the query and the text leads; the other tests its documents.
     */
    private static final class SegmentFilter extends Query
    {
        /** A document is tested after its words: it may read values of several fields. */
        private static final float MATCH_COST = 1_000;

        private final LuceneSearch.SegmentRead segment;
        @Nullable
        private SegmentMatcher matcher;

        private SegmentFilter(LuceneSearch.SegmentRead segment)
        {
            this.segment = segment;
        }

        private void release()
        {
            if (matcher != null)
                matcher.release();
        }

        private long documentsInRanges()
        {
            long documents = 0;
            for (int i = 0; i < segment.ranges.length; i += 2)
                documents += segment.ranges[i + 1] - segment.ranges[i];
            return documents;
        }

        @Override
        public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost)
        {
            return new ConstantScoreWeight(this, boost)
            {
                @Override
                public ScorerSupplier scorerSupplier(LeafReaderContext context) throws IOException
                {
                    Weight weight = this;
                    SegmentMatcher.Plan plan = segment.plan();
                    long candidates = plan.cost();
                    long cost = Math.min(candidates, documentsInRanges());
                    return new ScorerSupplier()
                    {
                        @Override
                        public Scorer get(long leadCost) throws IOException
                        {
                            boolean isLead = candidates <= leadCost;
                            matcher = plan.open(isLead ? Long.MAX_VALUE : leadCost);
                            return new ConstantScoreScorer(weight, 0, scoreMode, new Matches(isLead, cost));
                        }

                        @Override
                        public long cost()
                        {
                            return cost;
                        }
                    };
                }

                @Override
                public Scorer scorer(LeafReaderContext context) throws IOException
                {
                    return scorerSupplier(context).get(Long.MAX_VALUE);
                }

                @Override
                public boolean isCacheable(LeafReaderContext context)
                {
                    return false;
                }
            };
        }

        private final class Matches extends TwoPhaseIterator
        {
            private final Candidates candidates;

            private Matches(boolean isLead, long cost)
            {
                this(new Candidates(isLead, cost));
            }

            private Matches(Candidates candidates)
            {
                super(candidates);
                this.candidates = candidates;
            }

            @Override
            public boolean matches() throws IOException
            {
                int document = candidates.docID();
                if (!segment.visit(document))
                    return false;
                candidates.next = candidates.isLead ? matcher.confirm() : matcher.check(document);
                return candidates.next == document;
            }

            @Override
            public float matchCost()
            {
                return MATCH_COST;
            }
        }

        /**
         * The documents in the ranges, of these only the candidates of the matcher when it leads.
         */
        private final class Candidates extends DocIdSetIterator
        {
            private final boolean isLead;
            private final long cost;
            private int document = -1;
            /** None before it matches. */
            private int next;
            private int range;

            private Candidates(boolean isLead, long cost)
            {
                this.isLead = isLead;
                this.cost = cost;
            }

            @Override
            public int docID()
            {
                return document;
            }

            @Override
            public int nextDoc() throws IOException
            {
                return advance(document + 1);
            }

            @Override
            public int advance(int target) throws IOException
            {
                int from = Math.max(target, next);
                for (; range < segment.ranges.length; range += 2)
                {
                    from = Math.max(from, segment.ranges[range]);
                    if (from >= segment.ranges[range + 1])
                        continue;
                    if (isLead)
                        from = matcher.advance(from);
                    if (from < segment.ranges[range + 1])
                        return document = from;
                    if (from == NO_MORE_DOCS)
                        break;
                }
                range = segment.ranges.length;
                return document = NO_MORE_DOCS;
            }

            @Override
            public long cost()
            {
                return cost;
            }
        }

        @Override
        public void visit(QueryVisitor visitor)
        {
            visitor.visitLeaf(this);
        }

        @Override
        public String toString(String field)
        {
            return "the documents of a segment that match";
        }

        @Override
        public boolean equals(Object other)
        {
            return this == other;
        }

        @Override
        public int hashCode()
        {
            return System.identityHashCode(this);
        }
    }
}
