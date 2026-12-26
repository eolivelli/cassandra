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
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.google.common.annotations.VisibleForTesting;

import org.apache.lucene.document.DoublePoint;
import org.apache.lucene.document.IntPoint;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.Terms;
import org.apache.lucene.util.BytesRef;

/**
 * The estimates of {@link ShardReader#estimateMatches}. A query on a field is estimated on the largest segments, and
 * scaled to the documents of all of them: terms by their document frequencies, values and ranges of points by their
 * count. After {@link #MAX_WORK}, the queries on fields are estimated from the
 * statistics of their fields.
 */
final class LuceneEstimates implements QueryDescription.Visitor<Long, IOException>
{
    /** The segments in which the queries on fields are estimated. */
    static final int MAX_SEGMENTS = 8;

    /** The values of a set of points that are counted in a segment, from which the others are estimated. */
    static final int MAX_COUNTED_POINTS = CountedTermsQuery.MAX_COUNTED_TERMS;

    /**
     * The terms looked up or enumerated, and values and ranges of points counted, over all segments, after which the
     * queries on fields are estimated from the statistics of their fields. A value or a range reads at most two leaves
     * of the tree of the points.
     */
    static final long MAX_WORK = 4_096;

    /**
     * The work done by an estimate.
     */
    static final class Work
    {
        private long done;

        void add(long units)
        {
            done += units;
        }

        long done()
        {
            return done;
        }

        private boolean isOver()
        {
            return done >= MAX_WORK;
        }
    }

    /**
     * The statistics of a field in the segments of the sample.
     */
    private static final class FieldStatistics
    {
        /** The documents that have the field. */
        private long documents;
        /** The sum over the segments of the mean documents of a term, -1 when a segment does not tell. */
        private double termDocuments;
    }

    private final List<LeafReader> sample;
    private final long documents;
    private final long sampled;
    private final Work work;
    private final Map<String, FieldStatistics> statistics = new HashMap<>();

    private LuceneEstimates(List<LeafReader> sample, long documents, long sampled, Work work)
    {
        this.sample = sample;
        this.documents = documents;
        this.sampled = sampled;
        this.work = work;
    }

    static long estimate(List<LeafReaderContext> segments, QueryDescription query) throws IOException
    {
        return estimate(segments, query, new Work());
    }

    @VisibleForTesting
    static long estimate(List<LeafReaderContext> segments, QueryDescription query, Work work) throws IOException
    {
        List<LeafReader> sample = new ArrayList<>(segments.size());
        long documents = 0;
        for (LeafReaderContext segment : segments)
        {
            sample.add(segment.reader());
            documents += segment.reader().maxDoc();
        }
        if (documents == 0)
            return 0;
        sample.sort(Comparator.comparingInt(LeafReader::maxDoc).reversed());
        sample = sample.subList(0, Math.min(MAX_SEGMENTS, sample.size()));
        long sampled = 0;
        for (LeafReader segment : sample)
            sampled += segment.maxDoc();
        return query.accept(new LuceneEstimates(sample, documents, sampled, work));
    }

    private interface SegmentEstimate
    {
        long estimate(LeafReader segment) throws IOException;
    }

    private long scaled(SegmentEstimate estimate) throws IOException
    {
        long sum = 0;
        for (LeafReader segment : sample)
            sum += estimate.estimate(segment);
        return scaled(sum);
    }

    /**
     * @param sum the estimate in the sample
     */
    private long scaled(long sum)
    {
        if (sampled == documents)
            return Math.min(documents, sum);
        return Math.min(documents, Math.round((double) sum * documents / sampled));
    }

    private FieldStatistics statistics(FieldDescription field) throws IOException
    {
        FieldStatistics found = statistics.get(field.name());
        if (found != null)
            return found;
        found = new FieldStatistics();
        for (LeafReader segment : sample)
        {
            if (!field.type().hasTerms())
            {
                PointValues points = segment.getPointValues(field.name());
                if (points != null)
                    found.documents += points.getDocCount();
                continue;
            }
            Terms terms = segment.terms(field.name());
            if (terms == null)
                continue;
            found.documents += terms.getDocCount();
            found.termDocuments = found.termDocuments < 0 || terms.size() <= 0
                                  ? -1
                                  : found.termDocuments + (double) terms.getSumDocFreq() / terms.size();
        }
        statistics.put(field.name(), found);
        return found;
    }

    /**
     * Estimates a query on a field from the statistics of the field, once the work is over.
     *
     * @param values the values of a set of terms, 0 for any other query: it then counts as all the documents that
     * have the field
     */
    private long fromStatistics(FieldDescription field, int values) throws IOException
    {
        FieldStatistics found = statistics(field);
        if (values == 0 || found.termDocuments < 0)
            return scaled(found.documents);
        return scaled(Math.min(found.documents, Math.round(found.termDocuments * values)));
    }

    /**
     * @param values the values of a set, packed as the points of the field
     */
    private long pointSet(FieldDescription field, List<byte[]> values) throws IOException
    {
        int size = values.size();
        int counted = Math.min(size, MAX_COUNTED_POINTS);
        return scaled(segment -> {
            PointValues points = segment.getPointValues(field.name());
            if (points == null)
                return 0;
            long sum = 0;
            for (int i = 0; i < counted; i++)
            {
                byte[] value = values.get(counted == size ? i : (int) ((long) i * size / counted));
                sum += new Count(value, value).in(points);
            }
            work.add(counted);
            if (counted == size)
                return sum;
            return Math.min(points.getDocCount(), Math.round((double) sum * size / counted));
        });
    }

    /**
     * @param lower the lower bound of the range, inclusive, packed as the points of the field
     * @param upper the upper bound, inclusive
     */
    private long pointRange(FieldDescription field, byte[] lower, byte[] upper) throws IOException
    {
        return scaled(segment -> {
            PointValues points = segment.getPointValues(field.name());
            if (points == null)
                return 0;
            work.add(1);
            return new Count(lower, upper).in(points);
        });
    }

    private static byte[] pack(FieldDescription field, long value)
    {
        if (field.type() == FieldType.INT)
        {
            byte[] packed = new byte[Integer.BYTES];
            IntPoint.encodeDimension((int) value, packed, 0);
            return packed;
        }
        byte[] packed = new byte[Long.BYTES];
        LongPoint.encodeDimension(value, packed, 0);
        return packed;
    }

    private static byte[] pack(double value)
    {
        byte[] packed = new byte[Double.BYTES];
        DoublePoint.encodeDimension(value, packed, 0);
        return packed;
    }

    /**
     * Counts the points between two bounds, inclusive, in one dimension. The parts of the tree that are inside tell
     * their size, so only the leaves with an end of the range are read.
     */
    private static final class Count implements PointValues.IntersectVisitor
    {
        private final byte[] lower;
        private final byte[] upper;
        private long points;

        private Count(byte[] lower, byte[] upper)
        {
            this.lower = lower;
            this.upper = upper;
        }

        long in(PointValues values) throws IOException
        {
            count(values.getPointTree());
            return points;
        }

        private void count(PointValues.PointTree tree) throws IOException
        {
            switch (compare(tree.getMinPackedValue(), tree.getMaxPackedValue()))
            {
                case CELL_INSIDE_QUERY:
                    points += tree.size();
                    return;
                case CELL_OUTSIDE_QUERY:
                    return;
                default:
                    if (!tree.moveToChild())
                    {
                        tree.visitDocValues(this);
                        return;
                    }
                    do
                    {
                        count(tree);
                    }
                    while (tree.moveToSibling());
                    tree.moveToParent();
            }
        }

        @Override
        public void visit(int document)
        {
            points++;
        }

        @Override
        public void visit(int document, byte[] point)
        {
            if (Arrays.compareUnsigned(point, lower) >= 0 && Arrays.compareUnsigned(point, upper) <= 0)
                points++;
        }

        @Override
        public PointValues.Relation compare(byte[] min, byte[] max)
        {
            if (Arrays.compareUnsigned(max, lower) < 0 || Arrays.compareUnsigned(min, upper) > 0)
                return PointValues.Relation.CELL_OUTSIDE_QUERY;
            if (Arrays.compareUnsigned(min, lower) >= 0 && Arrays.compareUnsigned(max, upper) <= 0)
                return PointValues.Relation.CELL_INSIDE_QUERY;
            return PointValues.Relation.CELL_CROSSES_QUERY;
        }
    }

    @Override
    public Long visitEveryDocument()
    {
        return documents;
    }

    @Override
    public Long visitNoDocument()
    {
        return 0L;
    }

    @Override
    public Long visitTerms(QueryDescription.Terms query) throws IOException
    {
        if (work.isOver())
            return fromStatistics(query.field(), query.values().size());
        List<BytesRef> values = LuceneQueries.refs(query.values());
        return scaled(segment -> CountedTermsQuery.countSet(segment, query.field().name(), values, work));
    }

    @Override
    public Long visitTermRange(QueryDescription.TermRange query) throws IOException
    {
        if (work.isOver())
            return fromStatistics(query.field(), 0);
        TermsBetweenQuery range = LuceneQueries.between(query);
        return scaled(segment -> CountedTermsQuery.countRange(segment, range, work));
    }

    /**
     * The estimate of the range of the terms among which the pattern accepts some.
     */
    @Override
    public Long visitWildcard(QueryDescription.Wildcard query) throws IOException
    {
        return visitTermRange(query.range());
    }

    @Override
    public Long visitLongs(QueryDescription.Longs query) throws IOException
    {
        if (work.isOver())
            return fromStatistics(query.field(), 0);
        List<byte[]> values = new ArrayList<>(query.values().size());
        for (long value : query.values())
            values.add(pack(query.field(), value));
        return pointSet(query.field(), values);
    }

    @Override
    public Long visitLongRange(QueryDescription.LongRange query) throws IOException
    {
        if (query.lower() > query.upper())
            return 0L;
        if (work.isOver())
            return fromStatistics(query.field(), 0);
        return pointRange(query.field(), pack(query.field(), query.lower()), pack(query.field(), query.upper()));
    }

    @Override
    public Long visitDoubles(QueryDescription.Doubles query) throws IOException
    {
        if (work.isOver())
            return fromStatistics(query.field(), 0);
        List<byte[]> values = new ArrayList<>(query.values().size());
        for (double value : query.values())
            values.add(pack(value));
        return pointSet(query.field(), values);
    }

    @Override
    public Long visitDoubleRange(QueryDescription.DoubleRange query) throws IOException
    {
        if (Double.compare(query.lower(), query.upper()) > 0)
            return 0L;
        if (work.isOver())
            return fromStatistics(query.field(), 0);
        return pointRange(query.field(), pack(query.lower()), pack(query.upper()));
    }

    @Override
    public Long visitPointRange(QueryDescription.PointRange query) throws IOException
    {
        if (query.lower().compareTo(query.upper()) > 0)
            return 0L;
        if (work.isOver())
            return fromStatistics(query.field(), 0);
        return pointRange(query.field(), query.lower().array(), query.upper().array());
    }

    /**
     * Ends at the first member estimated at 0.
     */
    @Override
    public Long visitAnd(QueryDescription.And query) throws IOException
    {
        long lowest = documents;
        for (QueryDescription member : query.members())
        {
            lowest = Math.min(lowest, member.accept(this));
            if (lowest == 0)
                break;
        }
        return lowest;
    }

    /**
     * Ends when the sum reaches the documents of the view.
     */
    @Override
    public Long visitOr(QueryDescription.Or query) throws IOException
    {
        long sum = 0;
        for (QueryDescription member : query.members())
        {
            sum = Math.min(documents, sum + member.accept(this));
            if (sum == documents)
                break;
        }
        return sum;
    }

    @Override
    public Long visitAndNot(QueryDescription.AndNot query) throws IOException
    {
        return query.included().accept(this);
    }
}
