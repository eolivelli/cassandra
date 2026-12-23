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

import java.util.ArrayList;
import java.util.List;

import org.apache.lucene.document.LongPoint;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;

/**
 * Translates {@link QueryDescription}s into the queries of Lucene. So far it knows single terms, the conditions on
 * the values of {@link FieldType#INDEXED_LONG_VALUE}, and conjunctions and disjunctions of these. It throws an
 * {@link UnsupportedOperationException} for anything else, and for a query with more clauses than Lucene accepts:
 * given to the writer as a deletion, such a query would destroy it.
 */
final class LuceneQueries implements QueryDescription.Visitor<Query, RuntimeException>
{
    private int clauses;

    private LuceneQueries()
    {
    }

    static Query translate(QueryDescription query)
    {
        LuceneQueries translation = new LuceneQueries();
        Query translated = query.accept(translation);
        if (translation.clauses > IndexSearcher.getMaxClauseCount())
            throw new UnsupportedOperationException("A query of " + translation.clauses
                                                    + " clauses is not supported yet");
        return translated;
    }

    /**
     * It has to be one deletion for the writer, which takes several queries as one.
     */
    static Query[] tokens(TokenIntervals tokens)
    {
        List<TokenIntervals.Interval> intervals = tokens.intervals();
        Query[] queries = new Query[intervals.size()];
        for (int i = 0; i < queries.length; i++)
            queries[i] = tokens(intervals.get(i).first(), intervals.get(i).last());
        return queries;
    }

    static TokenIntervals complement(TokenIntervals tokens)
    {
        List<TokenIntervals.Interval> complement = new ArrayList<>();
        long next = Long.MIN_VALUE;
        for (TokenIntervals.Interval interval : tokens.intervals())
        {
            if (interval.first() > next)
                complement.add(new TokenIntervals.Interval(next, interval.first() - 1));
            if (interval.last() == Long.MAX_VALUE)
                return TokenIntervals.of(complement);
            next = interval.last() + 1;
        }
        complement.add(new TokenIntervals.Interval(next, Long.MAX_VALUE));
        return TokenIntervals.of(complement);
    }

    private static Query tokens(long first, long last)
    {
        return LongPoint.newRangeQuery(LuceneDocuments.TOKEN, first, last);
    }

    private static UnsupportedOperationException unsupported(QueryDescription query)
    {
        return new UnsupportedOperationException("The query " + query + " is not supported yet");
    }

    /**
     * Not a {@code MatchAllDocsQuery}, for which the writer deletes the whole index instead of the documents.
     */
    @Override
    public Query visitEveryDocument()
    {
        return tokens(Long.MIN_VALUE, Long.MAX_VALUE);
    }

    @Override
    public Query visitNoDocument()
    {
        return new MatchNoDocsQuery();
    }

    @Override
    public Query visitTerms(QueryDescription.Terms query)
    {
        if (query.values().size() != 1)
            throw unsupported(query);
        return new TermQuery(new Term(query.field().name(), LuceneDocuments.ref(query.values().first())));
    }

    @Override
    public Query visitTermRange(QueryDescription.TermRange query)
    {
        throw unsupported(query);
    }

    @Override
    public Query visitLongs(QueryDescription.Longs query)
    {
        if (query.field().type() != FieldType.INDEXED_LONG_VALUE)
            throw unsupported(query);
        return LongPoint.newSetQuery(query.field().name(), query.values());
    }

    @Override
    public Query visitLongRange(QueryDescription.LongRange query)
    {
        if (query.field().type() != FieldType.INDEXED_LONG_VALUE)
            throw unsupported(query);
        return query.lower() > query.upper() ? new MatchNoDocsQuery()
                                             : LongPoint.newRangeQuery(query.field().name(), query.lower(),
                                                                       query.upper());
    }

    @Override
    public Query visitDoubles(QueryDescription.Doubles query)
    {
        throw unsupported(query);
    }

    @Override
    public Query visitDoubleRange(QueryDescription.DoubleRange query)
    {
        throw unsupported(query);
    }

    @Override
    public Query visitPointRange(QueryDescription.PointRange query)
    {
        throw unsupported(query);
    }

    @Override
    public Query visitAnd(QueryDescription.And query)
    {
        return compound(query.members(), BooleanClause.Occur.FILTER);
    }

    @Override
    public Query visitOr(QueryDescription.Or query)
    {
        return compound(query.members(), BooleanClause.Occur.SHOULD);
    }

    private Query compound(List<QueryDescription> members, BooleanClause.Occur occur)
    {
        BooleanQuery.Builder builder = new BooleanQuery.Builder();
        for (QueryDescription member : members)
        {
            clauses++;
            builder.add(member.accept(this), occur);
        }
        return builder.build();
    }

    @Override
    public Query visitAndNot(QueryDescription.AndNot query)
    {
        throw unsupported(query);
    }
}
