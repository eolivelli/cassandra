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
import java.util.Collection;
import java.util.List;
import java.util.SortedSet;
import java.util.TreeSet;
import javax.annotation.Nullable;

import org.apache.lucene.document.BinaryPoint;
import org.apache.lucene.document.DoubleField;
import org.apache.lucene.document.IntField;
import org.apache.lucene.document.LongField;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.IndexOrDocValuesQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.util.BytesRef;

/**
 * Translates {@link QueryDescription}s into the queries of Lucene: a whole query into a {@link ShardQuery}, and each
 * query on a field into the query of Lucene that finds its documents, with doc values to verify a candidate where the
 * field has them.
 */
final class LuceneQueries implements QueryDescription.Visitor<Query, RuntimeException>
{
    private static final LuceneQueries FIELDS = new LuceneQueries();

    private LuceneQueries()
    {
    }

    /**
     * A query of any size: Lucene does not count the clauses of a {@link ShardQuery}.
     */
    static Query translate(QueryDescription query)
    {
        return new ShardQuery(query);
    }

    /**
     * @param query a query on a field
     * @return a {@link MatchNoDocsQuery} when no document can match
     */
    static Query field(QueryDescription query)
    {
        return query.accept(FIELDS);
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

    static List<BytesRef> refs(Collection<Bytes> values)
    {
        List<BytesRef> refs = new ArrayList<>(values.size());
        for (Bytes value : values)
            refs.add(LuceneDocuments.ref(value));
        return refs;
    }

    @Nullable
    static BytesRef refOrNull(@Nullable Bytes value)
    {
        return value == null ? null : LuceneDocuments.ref(value);
    }

    private static long[] longs(Collection<Long> values)
    {
        long[] longs = new long[values.size()];
        int i = 0;
        for (long value : values)
            longs[i++] = value;
        return longs;
    }

    private static IllegalArgumentException notOnAField(QueryDescription query)
    {
        return new IllegalArgumentException(query + " is not a query on a field");
    }

    @Override
    public Query visitEveryDocument()
    {
        throw notOnAField(QueryDescription.everyDocument());
    }

    @Override
    public Query visitNoDocument()
    {
        return new MatchNoDocsQuery();
    }

    @Override
    public Query visitTerms(QueryDescription.Terms query)
    {
        String name = query.field().name();
        if (query.field().type() == FieldType.BOOLEAN)
            return booleans(name, query.values());
        if (query.values().size() == 1)
            return new TermQuery(new Term(name, LuceneDocuments.ref(query.values().first())));
        List<BytesRef> terms = refs(query.values());
        Query index = CountedTermsQuery.set(name, terms);
        if (query.field().type() != FieldType.KEYWORD)
            return index;
        return new IndexOrDocValuesQuery(index, new DocValuesSetQuery(name, terms));
    }

    @Override
    public Query visitTermRange(QueryDescription.TermRange query)
    {
        String name = query.field().name();
        if (query.field().type() == FieldType.BOOLEAN)
        {
            SortedSet<Bytes> inside = new TreeSet<>();
            for (Bytes term : new Bytes[]{ FieldValue.ZERO, FieldValue.ONE })
            {
                if (isInside(query, term))
                    inside.add(term);
            }
            return booleans(name, inside);
        }
        BytesRef lower = refOrNull(query.lower());
        BytesRef upper = refOrNull(query.upper());
        Query index = CountedTermsQuery.range(between(query));
        if (query.field().type() != FieldType.KEYWORD)
            return index;
        return new IndexOrDocValuesQuery(index, SortedSetDocValuesField.newSlowRangeQuery(name, lower, upper,
                                                                                          query.isLowerInclusive(),
                                                                                          query.isUpperInclusive()));
    }

    static TermsBetweenQuery between(QueryDescription.TermRange range)
    {
        return new TermsBetweenQuery(range.field().name(), refOrNull(range.lower()), range.isLowerInclusive(),
                                     refOrNull(range.upper()), range.isUpperInclusive());
    }

    @Override
    public Query visitWildcard(QueryDescription.Wildcard query)
    {
        return CountedTermsQuery.wildcard(new WildcardTermsQuery(query, between(query.range())));
    }

    private static boolean isInside(QueryDescription.TermRange range, Bytes term)
    {
        int lower = range.lower() == null ? 1 : term.compareTo(range.lower());
        int upper = range.upper() == null ? -1 : term.compareTo(range.upper());
        return (lower > 0 || lower == 0 && range.isLowerInclusive())
               && (upper < 0 || upper == 0 && range.isUpperInclusive());
    }

    /**
     * The terms of a {@link FieldType#BOOLEAN} that are false or true; the values per document verify a candidate.
     */
    private static Query booleans(String name, SortedSet<Bytes> terms)
    {
        boolean withFalse = terms.contains(FieldValue.ZERO);
        boolean withTrue = terms.contains(FieldValue.ONE);
        if (!withFalse && !withTrue)
            return new MatchNoDocsQuery();
        Query index = withFalse && withTrue
                      ? CountedTermsQuery.set(name, List.of(LuceneDocuments.ref(FieldValue.ZERO),
                                                            LuceneDocuments.ref(FieldValue.ONE)))
                      : new TermQuery(new Term(name, LuceneDocuments.ref(withTrue ? FieldValue.ONE
                                                                                  : FieldValue.ZERO)));
        return new IndexOrDocValuesQuery(index, NumericDocValuesField.newSlowRangeQuery(name, withFalse ? 0 : 1,
                                                                                        withTrue ? 1 : 0));
    }

    @Override
    public Query visitLongs(QueryDescription.Longs query)
    {
        String name = query.field().name();
        switch (query.field().type())
        {
            case LONG:
                return LongField.newSetQuery(name, longs(query.values()));
            case INT:
                int[] ints = new int[query.values().size()];
                int i = 0;
                for (long value : query.values())
                    ints[i++] = (int) value;
                return IntField.newSetQuery(name, ints);
            default:
                long[] values = longs(query.values());
                return new IndexOrDocValuesQuery(LongPoint.newSetQuery(name, values),
                                                 NumericDocValuesField.newSlowSetQuery(name, values));
        }
    }

    @Override
    public Query visitLongRange(QueryDescription.LongRange query)
    {
        long lower = query.lower();
        long upper = query.upper();
        if (lower > upper)
            return new MatchNoDocsQuery();
        String name = query.field().name();
        switch (query.field().type())
        {
            case LONG:
                return LongField.newRangeQuery(name, lower, upper);
            case INT:
                return IntField.newRangeQuery(name, (int) lower, (int) upper);
            default:
                return new IndexOrDocValuesQuery(LongPoint.newRangeQuery(name, lower, upper),
                                                 NumericDocValuesField.newSlowRangeQuery(name, lower, upper));
        }
    }

    @Override
    public Query visitDoubles(QueryDescription.Doubles query)
    {
        double[] values = new double[query.values().size()];
        int i = 0;
        for (double value : query.values())
            values[i++] = value;
        return DoubleField.newSetQuery(query.field().name(), values);
    }

    @Override
    public Query visitDoubleRange(QueryDescription.DoubleRange query)
    {
        if (Double.compare(query.lower(), query.upper()) > 0)
            return new MatchNoDocsQuery();
        return DoubleField.newRangeQuery(query.field().name(), query.lower(), query.upper());
    }

    @Override
    public Query visitPointRange(QueryDescription.PointRange query)
    {
        if (query.lower().compareTo(query.upper()) > 0)
            return new MatchNoDocsQuery();
        return BinaryPoint.newRangeQuery(query.field().name(), query.lower().array(), query.upper().array());
    }

    @Override
    public Query visitAnd(QueryDescription.And query)
    {
        throw notOnAField(query);
    }

    @Override
    public Query visitOr(QueryDescription.Or query)
    {
        throw notOnAField(query);
    }

    @Override
    public Query visitAndNot(QueryDescription.AndNot query)
    {
        throw notOnAField(query);
    }
}
