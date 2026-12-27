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
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.ConstantScoreScorer;
import org.apache.lucene.search.ConstantScoreWeight;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.search.Weight;

/**
 * A {@link QueryDescription} as one query of Lucene. Lucene runs only the queries on fields; the conjunctions,
 * disjunctions and exclusions are run by a {@link SegmentMatcher}. Lucene does not look into it, so neither its limit
 * on the clauses of a query nor that on the clauses of a {@code BooleanQuery} applies: a query has no limit but that of
 * the members of a conjunction or a disjunction, {@link QueryDescription#MAX_CLAUSES}.
 * <p>
 * The queries on fields are translated once. Their weights are made for one segment at a time, see {@link Segment}, so
 * that what a query holds for a segment is released with the plan of that segment. A plan is made in constant time:
 * the plans of the members of a conjunction or a disjunction, and the weights of the queries on fields, are made when
 * they are first needed, see {@link SegmentMatcher}.
 * <p>
 * The members of a disjunction that are sets of terms of the same field, but for the keys, are one set: Lucene finds
 * the documents of a set of terms faster than those of a disjunction of the same terms.
 */
final class ShardQuery extends Query
{
    private static final Nodes NODES = new Nodes();
    /**
     * A member of a conjunction leads without costing the following ones when its cost is at most 1/1,024 of the
     * documents of the segment, or at most 16: a few lookups of terms cost as much as verifying that many candidates.
     */
    private static final int CHEAP_SHIFT = 10;
    private static final int CHEAP = 16;

    private final QueryDescription description;
    private final Node root;
    private final int depth;

    ShardQuery(QueryDescription description)
    {
        this.description = description;
        this.root = description.accept(NODES);
        this.depth = depth(description);
    }

    /**
     * @return the levels of conjunctions, disjunctions and exclusions of the plans of the query, plus one
     */
    int depth()
    {
        return depth;
    }

    private static int depth(QueryDescription query)
    {
        if (query instanceof QueryDescription.And)
            return 1 + depth(((QueryDescription.And) query).members());
        if (query instanceof QueryDescription.Or)
            return 1 + depth(((QueryDescription.Or) query).members());
        if (query instanceof QueryDescription.AndNot)
        {
            QueryDescription.AndNot andNot = (QueryDescription.AndNot) query;
            return 1 + Math.max(depth(andNot.included()), depth(andNot.excluded()));
        }
        // a set of keys is a disjunction of its keys
        if (query instanceof QueryDescription.Terms && ((QueryDescription.Terms) query).field().type() == FieldType.KEY)
            return 2;
        return 1;
    }

    private static int depth(List<QueryDescription> members)
    {
        int depth = 0;
        for (QueryDescription member : members)
            depth = Math.max(depth, depth(member));
        return depth;
    }

    /**
     * @return the queries on fields of a query: those that are not conjunctions, disjunctions or exclusions
     */
    static long leaves(QueryDescription query)
    {
        if (query instanceof QueryDescription.And)
            return leaves(((QueryDescription.And) query).members());
        if (query instanceof QueryDescription.Or)
            return leaves(((QueryDescription.Or) query).members());
        if (query instanceof QueryDescription.AndNot)
        {
            QueryDescription.AndNot andNot = (QueryDescription.AndNot) query;
            return leaves(andNot.included()) + leaves(andNot.excluded());
        }
        return 1;
    }

    private static long leaves(List<QueryDescription> members)
    {
        long leaves = 0;
        for (QueryDescription member : members)
            leaves += leaves(member);
        return leaves;
    }

    /**
     * @param tracker told of the weights that the plans of the segment make, and of the matchers they open and release
     * @param isReopened whether the plan is opened many times, see {@link SegmentMatcher#leaf}
     * @param wanted about the documents that the search still looks at in the segment, when it may leave out the
     * members for which {@link QueryDescription.And#mayBeLeftOut} is true, otherwise -1
     */
    Segment segment(LeafReader segment, SegmentMatcher.Tracker tracker, boolean isReopened, long wanted)
    {
        return new Segment(segment, tracker, isReopened, wanted);
    }

    /**
     * @return the plan of the query in a segment
     */
    SegmentMatcher.Plan plan(Segment segment)
    {
        return root.plan(segment);
    }

    /**
     * One segment searched alone, with the weights of the queries on fields made for it.
     */
    static final class Segment
    {
        private final IndexSearcher searcher;
        private final LeafReaderContext context;
        private final SegmentMatcher.Tracker tracker;
        private final boolean isReopened;
        private final long wanted;

        private Segment(LeafReader segment, SegmentMatcher.Tracker tracker, boolean isReopened, long wanted)
        {
            this.wanted = wanted;
            this.isReopened = isReopened;
            this.searcher = new IndexSearcher(segment);
            searcher.setQueryCache(null);
            this.context = searcher.getIndexReader().leaves().get(0);
            this.tracker = tracker;
        }

        /**
         * Rewrites a query on a field without counting its clauses, which {@link IndexSearcher#rewrite} would do.
         */
        private Query rewrite(Query query) throws IOException
        {
            Query rewritten = query;
            for (Query next = rewritten.rewrite(searcher); next != rewritten; next = rewritten.rewrite(searcher))
                rewritten = next;
            return rewritten;
        }

        private SegmentMatcher.Plan leaf(Query query)
        {
            return SegmentMatcher.leaf(() -> searcher.createWeight(rewrite(query), ScoreMode.COMPLETE_NO_SCORES, 1),
                                       context, isReopened, tracker);
        }

        private SegmentMatcher.Members members(List<Node> members)
        {
            return new SegmentMatcher.Members(members.size(), tracker)
            {
                @Override
                SegmentMatcher.Plan make(int member)
                {
                    return members.get(member).plan(Segment.this);
                }
            };
        }

        private int documents()
        {
            return context.reader().maxDoc();
        }
    }

    /**
     * Makes the plan of a segment.
     */
    private interface Node
    {
        SegmentMatcher.Plan plan(Segment segment);
    }

    /**
     * Makes the nodes of a query, with the translations of its queries on fields.
     */
    private static final class Nodes implements QueryDescription.Visitor<Node, RuntimeException>
    {
        private static final Node NONE = segment -> SegmentMatcher.NONE;

        private static Node field(QueryDescription query)
        {
            return field(LuceneQueries.field(query));
        }

        private static Node field(Query translated)
        {
            if (translated instanceof MatchNoDocsQuery)
                return NONE;
            return segment -> segment.leaf(translated);
        }

        private List<Node> members(List<QueryDescription> members)
        {
            List<Node> nodes = new ArrayList<>(members.size());
            for (QueryDescription member : members)
                nodes.add(member.accept(this));
            return nodes;
        }

        private static Node or(List<Node> members)
        {
            if (members.size() == 1)
                return members.get(0);
            return segment -> SegmentMatcher.or(segment.members(members), segment.tracker);
        }

        @Override
        public Node visitEveryDocument()
        {
            return segment -> SegmentMatcher.all(segment.documents(), segment.tracker);
        }

        @Override
        public Node visitNoDocument()
        {
            return NONE;
        }

        /**
         * Each key of a set is looked up on its own, as an exact term, which the format of the keys answers without
         * reading the terms of the segment when the key is not there.
         */
        @Override
        public Node visitTerms(QueryDescription.Terms query)
        {
            if (query.field().type() != FieldType.KEY || query.values().size() == 1)
                return field(query);
            List<Node> keys = new ArrayList<>(query.values().size());
            for (Bytes key : query.values())
                keys.add(field(new TermQuery(new Term(query.field().name(), LuceneDocuments.ref(key)))));
            return or(keys);
        }

        @Override
        public Node visitTermRange(QueryDescription.TermRange query)
        {
            return field(query);
        }

        @Override
        public Node visitWildcard(QueryDescription.Wildcard query)
        {
            return segment -> new WildcardPlan(query, segment.context.reader(), segment.tracker);
        }

        @Override
        public Node visitLongs(QueryDescription.Longs query)
        {
            return field(query);
        }

        @Override
        public Node visitLongRange(QueryDescription.LongRange query)
        {
            return field(query);
        }

        @Override
        public Node visitDoubles(QueryDescription.Doubles query)
        {
            return field(query);
        }

        @Override
        public Node visitDoubleRange(QueryDescription.DoubleRange query)
        {
            return field(query);
        }

        @Override
        public Node visitPointRange(QueryDescription.PointRange query)
        {
            return field(query);
        }

        @Override
        public Node visitAnd(QueryDescription.And query)
        {
            List<Node> members = members(query.members());
            if (members.size() == 1)
                return members.get(0);
            return segment -> SegmentMatcher.and(segment.members(members),
                                                 Math.max(CHEAP, segment.documents() >> CHEAP_SHIFT),
                                                 segment.wanted < 0 ? member -> false : query::mayBeLeftOut,
                                                 segment.wanted,
                                                 segment.tracker);
        }

        @Override
        public Node visitOr(QueryDescription.Or query)
        {
            return or(members(setsByField(query.members())));
        }

        /**
         * @return the members, with the sets of terms of each field but the keys as one set
         */
        private static List<QueryDescription> setsByField(List<QueryDescription> members)
        {
            Map<FieldDescription, Set<Bytes>> sets = new LinkedHashMap<>();
            List<QueryDescription> others = new ArrayList<>(members.size());
            for (QueryDescription member : members)
            {
                QueryDescription.Terms terms = member instanceof QueryDescription.Terms
                                               ? (QueryDescription.Terms) member
                                               : null;
                if (terms != null && terms.field().type() != FieldType.KEY)
                    sets.computeIfAbsent(terms.field(), field -> new HashSet<>()).addAll(terms.values());
                else
                    others.add(member);
            }
            if (sets.size() + others.size() == members.size())
                return members;
            for (Map.Entry<FieldDescription, Set<Bytes>> set : sets.entrySet())
                others.add(QueryDescription.terms(set.getKey(), set.getValue()));
            return others;
        }

        @Override
        public Node visitAndNot(QueryDescription.AndNot query)
        {
            List<Node> members = List.of(query.included().accept(this), query.excluded().accept(this));
            return segment -> SegmentMatcher.andNot(segment.members(members), segment.tracker);
        }
    }

    /**
     * The weight of a query when the writer deletes the documents that match it.
     */
    private final class ShardWeight extends ConstantScoreWeight
    {
        private ShardWeight()
        {
            super(ShardQuery.this, 1);
        }

        @Override
        public Scorer scorer(LeafReaderContext segment) throws IOException
        {
            SegmentMatcher.Plan plan = plan(segment(segment.reader(), SegmentMatcher.Tracker.NONE, false, -1));
            if (plan == SegmentMatcher.NONE)
                return null;
            Candidates candidates = new Candidates(plan.open(Long.MAX_VALUE), segment.reader().maxDoc());
            return new ConstantScoreScorer(this, score(), ScoreMode.COMPLETE_NO_SCORES, new TwoPhaseIterator(candidates)
            {
                @Override
                public boolean matches() throws IOException
                {
                    return candidates.matches();
                }

                @Override
                public float matchCost()
                {
                    return 1;
                }
            });
        }

        @Override
        public boolean isCacheable(LeafReaderContext segment)
        {
            return false;
        }
    }

    /**
     * The candidates of a matcher, which skip the documents before which {@link SegmentMatcher#confirm} found that none
     * matches.
     */
    private static final class Candidates extends DocIdSetIterator
    {
        private final SegmentMatcher matcher;
        private final long cost;
        private int next = -1;

        private Candidates(SegmentMatcher matcher, long cost)
        {
            this.matcher = matcher;
            this.cost = cost;
        }

        private boolean matches() throws IOException
        {
            int document = matcher.docID();
            next = matcher.confirm();
            return next == document;
        }

        @Override
        public int docID()
        {
            return matcher.docID();
        }

        @Override
        public int nextDoc() throws IOException
        {
            return advance(matcher.docID() + 1);
        }

        @Override
        public int advance(int target) throws IOException
        {
            return matcher.advance(Math.max(target, next));
        }

        @Override
        public long cost()
        {
            return cost;
        }
    }

    @Override
    public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost)
    {
        return new ShardWeight();
    }

    @Override
    public void visit(QueryVisitor visitor)
    {
        visitor.visitLeaf(this);
    }

    @Override
    public String toString(String field)
    {
        return description.toString();
    }

    @Override
    public boolean equals(Object other)
    {
        return sameClassAs(other) && description.equals(((ShardQuery) other).description);
    }

    @Override
    public int hashCode()
    {
        return 31 * classHash() + description.hashCode();
    }
}
