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
import java.util.Arrays;
import java.util.List;

import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.search.ConstantScoreWeight;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.BytesRef;

/**
 * The documents whose sorted doc values of a field hold one of a set of terms, read per document, to verify the
 * candidates of another clause. It keeps what the set needs, never a bit per distinct value of the field: a document
 * is checked by looking its values up in the sorted terms, and after {@link #LOOKED_UP_DOCUMENTS} documents the
 * ordinals of the terms are found once and searched instead, see {@link SetScorer#bytes}.
 */
final class DocValuesSetQuery extends Query
{
    /** The documents checked by their terms before the ordinals of the set are found. */
    static final int LOOKED_UP_DOCUMENTS = 16;

    private final String field;
    private final BytesRef[] terms;

    /**
     * @param terms sorted, without duplicates
     */
    DocValuesSetQuery(String field, List<BytesRef> terms)
    {
        this.field = field;
        this.terms = terms.toArray(new BytesRef[0]);
    }

    /**
     * The documents of the set in a segment, verified by a two-phase iterator over the documents with values.
     */
    static final class SetScorer extends Scorer
    {
        private final SortedSetDocValues values;
        private final BytesRef[] terms;
        private final float score;
        private final TwoPhaseIterator verification;
        /** The ordinals of the terms in the segment, sorted, null until they are found. */
        private long[] ordinals;
        private int checked;

        private SetScorer(Weight weight, SortedSetDocValues values, BytesRef[] terms, float score)
        {
            super(weight);
            this.values = values;
            this.terms = terms;
            this.score = score;
            this.verification = new TwoPhaseIterator(values)
            {
                @Override
                public boolean matches() throws IOException
                {
                    return hasTerm();
                }

                @Override
                public float matchCost()
                {
                    return terms.length;
                }
            };
        }

        /**
         * @return the most bytes that the scorer keeps beyond its doc values: the ordinals of the set
         */
        long bytes()
        {
            return 16 + 8L * terms.length;
        }

        private boolean hasTerm() throws IOException
        {
            if (ordinals == null && ++checked > LOOKED_UP_DOCUMENTS)
                ordinals = ordinals();
            for (int i = values.docValueCount(); i > 0; i--)
            {
                long ordinal = values.nextOrd();
                boolean found = ordinals != null ? Arrays.binarySearch(ordinals, ordinal) >= 0
                                                 : Arrays.binarySearch(terms, values.lookupOrd(ordinal)) >= 0;
                if (found)
                    return true;
            }
            return false;
        }

        private long[] ordinals() throws IOException
        {
            long[] found = new long[terms.length];
            int size = 0;
            for (BytesRef term : terms)
            {
                long ordinal = values.lookupTerm(term);
                if (ordinal >= 0)
                    found[size++] = ordinal;
            }
            // the terms are sorted, so are their ordinals
            return Arrays.copyOf(found, size);
        }

        @Override
        public DocIdSetIterator iterator()
        {
            return TwoPhaseIterator.asDocIdSetIterator(verification);
        }

        @Override
        public TwoPhaseIterator twoPhaseIterator()
        {
            return verification;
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
            return values.docID();
        }
    }

    @Override
    public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost)
    {
        return new ConstantScoreWeight(this, boost)
        {
            @Override
            public ScorerSupplier scorerSupplier(LeafReaderContext context) throws IOException
            {
                if (context.reader().getFieldInfos().fieldInfo(field) == null)
                    return null;
                SortedSetDocValues values = DocValues.getSortedSet(context.reader(), field);
                Weight weight = this;
                return new ScorerSupplier()
                {
                    @Override
                    public Scorer get(long leadCost)
                    {
                        return new SetScorer(weight, values, terms, score());
                    }

                    @Override
                    public long cost()
                    {
                        return values.cost();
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
        if (visitor.acceptField(field))
            visitor.visitLeaf(this);
    }

    @Override
    public String toString(String defaultField)
    {
        return field + ":" + terms.length + " values in doc values";
    }

    @Override
    public boolean equals(Object other)
    {
        return sameClassAs(other)
               && field.equals(((DocValuesSetQuery) other).field)
               && Arrays.equals(terms, ((DocValuesSetQuery) other).terms);
    }

    @Override
    public int hashCode()
    {
        return 31 * (31 * classHash() + field.hashCode()) + Arrays.hashCode(terms);
    }
}
