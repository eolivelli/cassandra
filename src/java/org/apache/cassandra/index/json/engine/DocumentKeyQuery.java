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

import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.ConstantScoreScorer;
import org.apache.lucene.search.ConstantScoreWeight;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.BytesRef;

/**
 * The document of a key whose term other keys may have too.
 */
final class DocumentKeyQuery extends Query
{
    private final DocumentKey key;

    DocumentKeyQuery(DocumentKey key)
    {
        this.key = key;
    }

    /**
     * @return the documents of the segment that have the term of the key, null when there is none
     */
    static PostingsEnum documentsWithTerm(LeafReader reader, DocumentKey key) throws IOException
    {
        Terms terms = reader.terms(LuceneDocuments.KEY);
        if (terms == null)
            return null;
        TermsEnum termsEnum = terms.iterator();
        return termsEnum.seekExact(LuceneDocuments.ref(key.term())) ? termsEnum.postings(null, PostingsEnum.NONE)
                                                                    : null;
    }

    /**
     * @param keys the keys of the documents, moved forward to the document
     */
    static boolean hasKey(BinaryDocValues keys, int document, BytesRef key) throws IOException
    {
        return keys.advanceExact(document) && keys.binaryValue().bytesEquals(key);
    }

    @Override
    public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost)
    {
        return new ConstantScoreWeight(this, boost)
        {
            @Override
            public Scorer scorer(LeafReaderContext context) throws IOException
            {
                PostingsEnum documents = documentsWithTerm(context.reader(), key);
                if (documents == null)
                    return null;
                BinaryDocValues keys = context.reader().getBinaryDocValues(LuceneDocuments.KEY);
                BytesRef full = LuceneDocuments.ref(key.key());
                return new ConstantScoreScorer(this, score(), scoreMode, new TwoPhaseIterator(documents)
                {
                    @Override
                    public boolean matches() throws IOException
                    {
                        return hasKey(keys, documents.docID(), full);
                    }

                    @Override
                    public float matchCost()
                    {
                        return 10;
                    }
                });
            }

            @Override
            public boolean isCacheable(LeafReaderContext context)
            {
                return true;
            }
        };
    }

    @Override
    public void visit(QueryVisitor visitor)
    {
        visitor.visitLeaf(this);
    }

    @Override
    public String toString(String field)
    {
        return "key " + key;
    }

    @Override
    public boolean equals(Object other)
    {
        return other instanceof DocumentKeyQuery && key.equals(((DocumentKeyQuery) other).key);
    }

    @Override
    public int hashCode()
    {
        return key.hashCode();
    }
}
