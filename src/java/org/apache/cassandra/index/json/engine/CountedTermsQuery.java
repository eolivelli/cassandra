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
import java.util.Objects;
import javax.annotation.Nullable;

import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.ConstantScoreScorer;
import org.apache.lucene.search.ConstantScoreWeight;
import org.apache.lucene.search.DisiPriorityQueue;
import org.apache.lucene.search.DisiWrapper;
import org.apache.lucene.search.DisjunctionDISIApproximation;
import org.apache.lucene.search.DocIdSet;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MultiTermQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.TermInSetQuery;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.DocIdSetBuilder;

/**
 * A range or a set of terms, or the terms of a wildcard, whose cost in a segment is the number of documents it counts,
 * see {@link #countSet} and {@link #countRange}. The cost that Lucene gives it can be about the size of the field when
 * a few documents match, so it would not lead a conjunction that it should lead.
 * <p>
 * Its scorer reads the postings of up to {@link SegmentMatcher#MAX_POSTINGS} terms as a disjunction, and builds a set
 * of the documents of more terms, as the rewrites of Lucene do; it tells the size of that set, see
 * {@link TermsScorer#bytes}.
 */
final class CountedTermsQuery extends Query
{
    /** The terms whose documents are counted in a segment, from which the documents of the others are estimated. */
    static final int MAX_COUNTED_TERMS = 256;

    private final MultiTermQuery terms;
    /** The values of a set, sorted, or null for a range or a wildcard. */
    @Nullable
    private final List<BytesRef> values;
    /** The range whose documents are the cost, or null for a set. */
    @Nullable
    private final TermsBetweenQuery range;

    private CountedTermsQuery(MultiTermQuery terms, @Nullable List<BytesRef> values, @Nullable TermsBetweenQuery range)
    {
        this.terms = terms;
        this.values = values;
        this.range = range;
    }

    /**
     * @param values sorted
     */
    static CountedTermsQuery set(String field, List<BytesRef> values)
    {
        return new CountedTermsQuery(new TermInSetQuery(field, values), values, null);
    }

    static CountedTermsQuery range(TermsBetweenQuery range)
    {
        return new CountedTermsQuery(range, null, range);
    }

    /**
     * Its cost is that of all the terms among which the wildcard accepts some.
     */
    static CountedTermsQuery wildcard(WildcardTermsQuery wildcard)
    {
        return new CountedTermsQuery(wildcard, null, wildcard.range());
    }

    /**
     * @param values sorted
     * @param work told how many terms were looked up, when it is not null
     * @return the sum of the document frequencies of the values in the segment, removed documents included. Of more
     * than {@link #MAX_COUNTED_TERMS} values, that many spread over the set are looked up, and their sum is scaled to
     * the size of the set, up to the documents that have the field.
     */
    static long countSet(LeafReader segment, String field, List<BytesRef> values, @Nullable LuceneEstimates.Work work)
    throws IOException
    {
        Terms terms = segment.terms(field);
        if (terms == null)
            return 0;
        TermsEnum enumeration = terms.iterator();
        int size = values.size();
        int counted = Math.min(size, MAX_COUNTED_TERMS);
        long documents = 0;
        for (int i = 0; i < counted; i++)
        {
            if (enumeration.seekExact(values.get(counted == size ? i : (int) ((long) i * size / counted))))
                documents += enumeration.docFreq();
        }
        if (work != null)
            work.add(counted);
        return counted == size ? documents : scaled(documents, size, terms.getDocCount());
    }

    /**
     * @param work told how many terms were enumerated, when it is not null
     * @return the sum of the document frequencies of the terms of the range in the segment, removed documents
     * included. After {@link #MAX_COUNTED_TERMS} terms, their sum is scaled to the number of terms between the bounds
     * when the field has sorted doc values, which give that number; otherwise it is the documents that have the field.
     * Either is at most the documents that have the field.
     */
    static long countRange(LeafReader segment, TermsBetweenQuery range, @Nullable LuceneEstimates.Work work)
    throws IOException
    {
        Terms terms = segment.terms(range.getField());
        if (terms == null)
            return 0;
        TermsEnum matching = range.getTermsEnum(terms);
        long documents = 0;
        int counted = 0;
        while (matching.next() != null)
        {
            if (counted == MAX_COUNTED_TERMS)
            {
                if (work != null)
                    work.add(counted);
                long inRange = termsInRange(segment, range);
                return inRange < 0 ? terms.getDocCount() : scaled(documents, inRange, terms.getDocCount());
            }
            documents += matching.docFreq();
            counted++;
        }
        if (work != null)
            work.add(Math.max(1, counted));
        return documents;
    }

    private static long scaled(long documents, long terms, long most)
    {
        return Math.min(most, Math.round((double) documents * terms / MAX_COUNTED_TERMS));
    }

    private interface Ordinals
    {
        /**
         * @return the ordinal of a value, or minus one minus the ordinal of the first value above it
         */
        long lookup(BytesRef value) throws IOException;
    }

    /**
     * @return the distinct values of the doc values of the field between the bounds of the range, -1 when the field has
     * no sorted doc values
     */
    private static long termsInRange(LeafReader segment, TermsBetweenQuery range) throws IOException
    {
        FieldInfo field = segment.getFieldInfos().fieldInfo(range.getField());
        if (field == null)
            return -1;
        switch (field.getDocValuesType())
        {
            case SORTED_SET:
                SortedSetDocValues set = segment.getSortedSetDocValues(range.getField());
                return between(set::lookupTerm, set.getValueCount(), range);
            case SORTED:
                SortedDocValues sorted = segment.getSortedDocValues(range.getField());
                return between(sorted::lookupTerm, sorted.getValueCount(), range);
            default:
                return -1;
        }
    }

    private static long between(Ordinals ordinals, long values, TermsBetweenQuery range) throws IOException
    {
        long first = range.getLowerTerm() == null
                     ? 0
                     : position(ordinals.lookup(range.getLowerTerm()), !range.includesLower());
        long end = range.getUpperTerm() == null
                   ? values
                   : position(ordinals.lookup(range.getUpperTerm()), range.includesUpper());
        return Math.max(0, end - first);
    }

    /**
     * @return the ordinal of a value that was looked up, plus one when the value is to be passed; the ordinal of the
     * first value above it when it is not there
     */
    private static long position(long ordinal, boolean passed)
    {
        if (ordinal < 0)
            return -ordinal - 1;
        return passed ? ordinal + 1 : ordinal;
    }

    private long count(LeafReader segment) throws IOException
    {
        return values == null ? countRange(segment, range, null)
                              : countSet(segment, terms.getField(), values, null);
    }

    /**
     * The documents of the terms in a segment.
     */
    static final class TermsScorer extends Scorer
    {
        private final DocIdSetIterator documents;
        private final float score;
        private final long bytes;
        @Nullable
        private final DocIdSet set;

        private TermsScorer(Weight weight, DocIdSetIterator documents, float score, long bytes,
                            @Nullable DocIdSet set)
        {
            super(weight);
            this.documents = documents;
            this.score = score;
            this.bytes = bytes;
            this.set = set;
        }

        /**
         * @return the bytes that the scorer keeps beyond the postings of one term: the postings of the others, or the
         * set of their documents
         */
        long bytes()
        {
            return bytes;
        }

        /**
         * @return the documents, when a set of them was built, otherwise null
         */
        @Nullable
        DocIdSet set()
        {
            return set;
        }

        boolean areOfWildcard()
        {
            return ((CountedTermsQuery) getWeight().getQuery()).terms instanceof WildcardTermsQuery;
        }

        @Override
        public DocIdSetIterator iterator()
        {
            return documents;
        }

        @Override
        public float getMaxScore(int upTo)
        {
            return score;
        }

        @Override
        public float score()
        {
            return score;
        }

        @Override
        public int docID()
        {
            return documents.docID();
        }
    }

    private TermsScorer documents(Weight weight, LeafReaderContext context, Terms segmentTerms, float score)
    throws IOException
    {
        TermsEnum enumeration = terms.getTermsEnum(segmentTerms);
        List<PostingsEnum> postings = new ArrayList<>(SegmentMatcher.MAX_POSTINGS);
        DocIdSetBuilder builder = null;
        PostingsEnum reused = null;
        while (enumeration.next() != null)
        {
            if (builder == null && postings.size() < SegmentMatcher.MAX_POSTINGS)
            {
                postings.add(enumeration.postings(null, PostingsEnum.NONE));
                continue;
            }
            if (builder == null)
            {
                builder = new DocIdSetBuilder(context.reader().maxDoc(), segmentTerms);
                for (PostingsEnum read : postings)
                    builder.add(read);
                postings.clear();
            }
            reused = enumeration.postings(reused, PostingsEnum.NONE);
            builder.add(reused);
        }
        if (builder != null)
        {
            DocIdSet set = builder.build();
            DocIdSetIterator documents = set.iterator();
            return new TermsScorer(weight, documents == null ? DocIdSetIterator.empty() : documents, score,
                                   set.ramBytesUsed(), documents == null ? null : set);
        }
        if (postings.isEmpty())
            return new TermsScorer(weight, DocIdSetIterator.empty(), score, 0, null);
        if (postings.size() == 1)
            return new TermsScorer(weight, postings.get(0), score, 0, null);
        DisiPriorityQueue queue = new DisiPriorityQueue(postings.size());
        for (PostingsEnum read : postings)
            queue.add(new DisiWrapper(new ConstantScoreScorer(weight, score, ScoreMode.COMPLETE_NO_SCORES, read)));
        return new TermsScorer(weight, new DisjunctionDISIApproximation(queue), score,
                               (postings.size() - 1) * SegmentMatcher.LEAF_BYTES, null);
    }

    @Override
    public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost)
    {
        return new ConstantScoreWeight(this, boost)
        {
            /** The count of the segment, kept since a plan asks for the scorer again when it is opened. */
            private LeafReaderContext counted;
            private long count;

            @Override
            public ScorerSupplier scorerSupplier(LeafReaderContext context) throws IOException
            {
                Terms segmentTerms = context.reader().terms(terms.getField());
                if (segmentTerms == null)
                    return null;
                if (counted != context)
                {
                    count = CountedTermsQuery.this.count(context.reader());
                    counted = context;
                }
                long cost = count;
                Weight weight = this;
                return new ScorerSupplier()
                {
                    @Override
                    public Scorer get(long leadCost) throws IOException
                    {
                        return documents(weight, context, segmentTerms, score());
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
                ScorerSupplier supplier = scorerSupplier(context);
                return supplier == null ? null : supplier.get(Long.MAX_VALUE);
            }

            @Override
            public boolean isCacheable(LeafReaderContext context)
            {
                return false;
            }
        };
    }

    @Override
    public void visit(QueryVisitor visitor)
    {
        terms.visit(visitor);
    }

    @Override
    public String toString(String field)
    {
        return terms.toString(field);
    }

    @Override
    public boolean equals(Object other)
    {
        return sameClassAs(other) && terms.equals(((CountedTermsQuery) other).terms);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(classHash(), terms);
    }
}
