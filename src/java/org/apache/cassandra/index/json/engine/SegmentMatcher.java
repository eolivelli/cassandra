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
import java.util.Comparator;
import javax.annotation.Nullable;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSet;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.TermScorer;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.BitDocIdSet;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.DocIdSetBuilder;
import org.apache.lucene.util.FixedBitSet;

/**
 * Finds the documents of one segment that match a query. The clause of a conjunction that costs the least leads and
 * gives the candidates, and the others verify them; a disjunction gives the candidates of all its members; an exclusion
 * those of the query it includes. A call examines one candidate, so that whoever drives the matcher can count the
 * candidates and stop between two.
 * <p>
 * A matcher either leads, through {@link #advance} and {@link #confirm}, or verifies the candidates of another one,
 * through {@link #check}. In both roles the documents only go up.
 * <p>
 * Plans and iterators are made only when they are needed: the plan of a member of a conjunction or a disjunction is
 * made when its cost or its matcher is first asked for, and the weight of a query on a field when its cost or its
 * iterator is; a conjunction costs its members in order until one is cheap, see {@link AndPlan}; the members of a
 * conjunction that verify, and the excluded query of an exclusion, are opened at their first candidate.
 * <p>
 * Plans and matchers tell their {@link Tracker} the bytes they keep, as estimated by the constants below or, for a set
 * of documents built over the segment, as its size. While the tracker {@link Tracker#isFull is full}, a member of a
 * conjunction, a disjunction or an exclusion is closed after each use, with its plan, and opened again where it was
 * at its next use: beyond the bytes held when the tracker became full, a matcher then holds at most one member open
 * per level of the query, see {@link #pathBytes}.
 */
abstract class SegmentMatcher
{
    static final int END = DocIdSetIterator.NO_MORE_DOCS;

    /** A plan of a conjunction, a disjunction, an exclusion or all the documents. */
    static final long PLAN_BYTES = 64;
    /** The plan of a query on a field, without its weight. */
    static final long LEAF_PLAN_BYTES = 128;
    /** The weight of a query on a field, with what its cost looked up. */
    static final long WEIGHT_BYTES = 768;
    /** A matcher of a query on a field: the scorer of Lucene, and the postings or doc values it reads. */
    static final long LEAF_BYTES = 3_584;
    /** A matcher of a conjunction, a disjunction, an exclusion or all the documents, without its members. */
    static final long NODE_BYTES = 64;
    /** Per member of a conjunction or a disjunction: its plan and its matcher slots, and its keys. */
    static final long MEMBER_BYTES = 64;
    /**
     * Beyond the bits of a set of documents, what a query on a field that Lucene builds over a segment can keep: a set
     * of up to 1,024 values of points or numbers.
     */
    static final long SET_BYTES = 16 << 10;
    /** The postings of a set of terms that are read as a disjunction rather than built into a set of documents. */
    static final int MAX_POSTINGS = 16;

    /**
     * @return the current candidate, -1 before the first one and {@link #END} after the last one
     */
    abstract int docID();

    /**
     * @return the first candidate at or after the target, where the matcher stays when it is there already
     */
    abstract int advance(int target) throws IOException;

    /**
     * @return the current candidate when it matches, otherwise a later document before which no other one matches
     */
    abstract int confirm() throws IOException;

    /**
     * @param document at least the one of the previous call
     * @return the document when it matches, otherwise a later document before which no other one matches
     */
    abstract int check(int document) throws IOException;

    /**
     * Releases the iterators of the matcher, which is not used afterwards. It can be called after any exception of
     * the matcher, and more than once.
     */
    abstract void release();

    /**
     * @param depth the levels of conjunctions, disjunctions and exclusions of the query, plus one
     * @param documents of the segment
     * @return the most bytes that the members open along one path of the query, from the root to a query on a field,
     * keep: what a matcher can hold beyond the bytes held when its tracker became full. A query on a field holds at
     * most {@link #MAX_POSTINGS} postings, or a set of documents and a set of values, see {@link LeafPlan#open}.
     */
    static long pathBytes(int depth, int documents)
    {
        // the set of documents of a query on a field is charged at most twice its bits
        long level = NODE_BYTES + PLAN_BYTES + (long) QueryDescription.MAX_CLAUSES * (MEMBER_BYTES + 8);
        long leaf = LEAF_PLAN_BYTES + WEIGHT_BYTES + LEAF_BYTES * (MAX_POSTINGS + 1) + SET_BYTES
                    + documents / 4 + 64;
        return depth * level + leaf;
    }

    /**
     * Told of the bytes that plans and matchers keep, and asked whether they keep too many.
     */
    interface Tracker
    {
        Tracker NONE = new Tracker()
        {
            @Override
            public void charged(long bytes)
            {
            }

            @Override
            public void planned(long bytes)
            {
            }

            @Override
            public void unplanned(long bytes)
            {
            }

            @Override
            public void opened(long bytes)
            {
            }

            @Override
            public void released(long bytes)
            {
            }

            @Override
            public boolean isFull()
            {
                return false;
            }

            @Override
            public void setNotKept(long documents)
            {
            }

            @Override
            public void closedAfterUse()
            {
            }

            @Override
            public void check()
            {
            }
        };

        /**
         * A plan or a matcher of a conjunction, a disjunction, an exclusion or all the documents was made, or released
         * when the bytes are negative.
         */
        void charged(long bytes);

        /**
         * The weight of a query on a field was made.
         */
        void planned(long bytes);

        /**
         * The weight of a query on a field was dropped.
         */
        void unplanned(long bytes);

        /**
         * The matcher of a query on a field was opened.
         */
        void opened(long bytes);

        /**
         * The matcher of a query on a field was released.
         */
        void released(long bytes);

        /**
         * @return whether the members of conjunctions, disjunctions and exclusions are to be closed after each use
         */
        boolean isFull();

        /**
         * A plan that is opened many times built a set of documents that it could not keep: it builds it again each
         * time.
         *
         * @param documents about how many the set has
         */
        void setNotKept(long documents);

        /**
         * A member was closed after its use, or its plan dropped once costed, because the tracker was full.
         */
        void closedAfterUse();

        /**
         * Asked before a query on a field is planned, costed or opened, so also each time a member closed after its
         * use is opened again.
         *
         * @throws OperationStoppedException once the stop signal of the read answers true
         */
        void check();
    }

    /**
     * Makes the weight of a query on a field.
     */
    interface WeightMaker
    {
        Weight make() throws IOException;
    }

    /**
     * A matcher before its iterators are made. Its cost, the candidates it would give when it leads, decides which
     * member of a conjunction leads.
     */
    abstract static class Plan
    {
        abstract long cost() throws IOException;

        /**
         * @param leadCost the most candidates that the matcher is expected to be asked about: a clause that verifies
         * them can then read the values per document instead of finding all its documents first
         */
        abstract SegmentMatcher open(long leadCost) throws IOException;

        /**
         * Releases what the plan keeps, the weights and the plans of its members included; its matchers have been
         * released. The plan is not used afterwards. It can be called more than once.
         */
        abstract void drop();
    }

    /**
     * The members of a conjunction, a disjunction or an exclusion, whose plans are made when they are first needed,
     * and dropped by a member closed while the tracker is full.
     */
    abstract static class Members
    {
        private final Plan[] plans;
        private final Tracker tracker;
        private boolean dropped;

        Members(int size, Tracker tracker)
        {
            this.plans = new Plan[size];
            this.tracker = tracker;
            tracker.charged(bytes());
        }

        private long bytes()
        {
            return 16 + 8L * plans.length;
        }

        final int size()
        {
            return plans.length;
        }

        final Plan get(int member) throws IOException
        {
            if (plans[member] == null)
                plans[member] = make(member);
            return plans[member];
        }

        abstract Plan make(int member) throws IOException;

        /**
         * Drops the plan of a member, which is made again when it is needed.
         */
        final void drop(int member)
        {
            Plan plan = plans[member];
            if (plan != null)
            {
                plans[member] = null;
                plan.drop();
            }
        }

        final void dropAll()
        {
            if (dropped)
                return;
            dropped = true;
            for (int member = 0; member < plans.length; member++)
                drop(member);
            tracker.charged(-bytes());
        }
    }

    static final Plan NONE = new Plan()
    {
        @Override
        long cost()
        {
            return 0;
        }

        @Override
        SegmentMatcher open(long leadCost)
        {
            return nothing();
        }

        @Override
        void drop()
        {
        }
    };

    private static SegmentMatcher nothing()
    {
        return new SegmentMatcher()
        {
            @Override
            int docID()
            {
                return END;
            }

            @Override
            int advance(int target)
            {
                return END;
            }

            @Override
            int confirm()
            {
                return END;
            }

            @Override
            int check(int document)
            {
                return END;
            }

            @Override
            void release()
            {
            }
        };
    }

    /**
     * @return the bytes that a query on a field that Lucene builds over a segment can keep beyond its scorer
     */
    private static long builtBytes(int documents)
    {
        return SET_BYTES + documents / 8 + 64;
    }

    /**
     * @param weight makes the weight of a query on a field for the reader of the segment
     * @param isReopened whether the plan is opened many times: it then keeps the set of documents that a query builds
     * over the segment, unless the tracker is full
     */
    static Plan leaf(WeightMaker weight, LeafReaderContext segment, boolean isReopened, Tracker tracker)
    {
        return new LeafPlan(weight, segment, isReopened, tracker);
    }

    static Plan all(int documents, Tracker tracker)
    {
        return new AllPlan(documents, tracker);
    }

    /**
     * @param cheap a cost at which a member leads without costing the following ones
     */
    static Plan and(Members members, long cheap, Tracker tracker)
    {
        return new AndPlan(members, cheap, tracker);
    }

    static Plan or(Members members, Tracker tracker)
    {
        return new OrPlan(members, tracker);
    }

    /**
     * @param members the included query, then the excluded one
     */
    static Plan andNot(Members members, Tracker tracker)
    {
        return new AndNotPlan(members, tracker);
    }

    /**
     * Makes the weight of the query at the first call that needs it, and keeps its cost, which for most queries is
     * found by looking up their terms; its iterators are made again each time it is opened, those of a set of documents
     * that it keeps from the set.
     */
    private static final class LeafPlan extends Plan
    {
        private final WeightMaker maker;
        private final LeafReaderContext segment;
        private final boolean isReopened;
        private final Tracker tracker;
        @Nullable
        private Weight weight;
        private long cost = -1;
        private boolean wasOpened;
        /** The documents of the query. */
        @Nullable
        private DocIdSet kept;
        private boolean dropped;

        private LeafPlan(WeightMaker maker, LeafReaderContext segment, boolean isReopened, Tracker tracker)
        {
            this.maker = maker;
            this.segment = segment;
            this.isReopened = isReopened;
            this.tracker = tracker;
            tracker.charged(LEAF_PLAN_BYTES);
        }

        private Weight weight() throws IOException
        {
            if (weight == null)
            {
                tracker.check();
                weight = maker.make();
                tracker.planned(WEIGHT_BYTES);
            }
            return weight;
        }

        @Override
        long cost() throws IOException
        {
            if (cost < 0)
            {
                tracker.check();
                ScorerSupplier supplier = weight().scorerSupplier(segment);
                cost = supplier == null ? 0 : supplier.cost();
            }
            return cost;
        }

        /**
         * A term keeps only its postings; a set or a range of terms of this index, and a set read in doc values, tell
         * what they keep; any other query is taken to keep the most that a query of Lucene builds over a segment: a
         * set of documents and a set of values.
         */
        @Override
        SegmentMatcher open(long leadCost) throws IOException
        {
            tracker.check();
            if (kept != null)
                return open(kept, LEAF_BYTES);
            ScorerSupplier supplier = weight().scorerSupplier(segment);
            if (supplier == null)
                return nothing();
            Scorer scorer = supplier.get(leadCost);
            if (isReopened)
            {
                DocIdSet set = setOf(scorer);
                wasOpened = true;
                if (set != null)
                    return keep(set);
            }
            long bytes = LEAF_BYTES;
            if (scorer instanceof CountedTermsQuery.TermsScorer)
                bytes += ((CountedTermsQuery.TermsScorer) scorer).bytes();
            else if (scorer instanceof DocValuesSetQuery.SetScorer)
                bytes += ((DocValuesSetQuery.SetScorer) scorer).bytes();
            else if (!(scorer instanceof TermScorer))
                bytes += builtBytes(segment.reader().maxDoc());
            tracker.opened(bytes);
            TwoPhaseIterator verification = scorer.twoPhaseIterator();
            return new LeafMatcher(verification == null ? scorer.iterator() : verification.approximation(),
                                   verification, tracker, bytes);
        }

        /**
         * @return the documents of the scorer when finding them again is to be avoided, otherwise null
         */
        @Nullable
        private DocIdSet setOf(Scorer scorer) throws IOException
        {
            if (scorer instanceof CountedTermsQuery.TermsScorer)
            {
                CountedTermsQuery.TermsScorer terms = (CountedTermsQuery.TermsScorer) scorer;
                if (terms.set() != null || !wasOpened || !terms.areOfWildcard())
                    return terms.set();
                // the few terms that a wildcard matches are found among all those of its range
                DocIdSetBuilder builder = new DocIdSetBuilder(segment.reader().maxDoc());
                builder.add(scorer.iterator());
                return builder.build();
            }
            if (scorer.twoPhaseIterator() != null)
                return null;
            // the documents of a range or a set of points
            DocIdSetIterator documents = scorer.iterator();
            FixedBitSet bits = BitSetIterator.getFixedBitSetOrNull(documents);
            return bits == null ? null : new BitDocIdSet(bits, documents.cost());
        }

        private SegmentMatcher keep(DocIdSet set) throws IOException
        {
            long bytes = set.ramBytesUsed();
            tracker.charged(bytes);
            if (!tracker.isFull())
            {
                kept = set;
                return open(set, LEAF_BYTES);
            }
            tracker.charged(-bytes);
            tracker.setNotKept(set.iterator().cost());
            return open(set, LEAF_BYTES + bytes);
        }

        private SegmentMatcher open(DocIdSet set, long bytes) throws IOException
        {
            DocIdSetIterator documents = set.iterator();
            tracker.opened(bytes);
            return new LeafMatcher(documents, null, tracker, bytes);
        }

        @Override
        void drop()
        {
            if (dropped)
                return;
            dropped = true;
            if (weight != null)
            {
                weight = null;
                tracker.unplanned(WEIGHT_BYTES);
            }
            if (kept != null)
            {
                tracker.charged(-kept.ramBytesUsed());
                kept = null;
            }
            tracker.charged(-LEAF_PLAN_BYTES);
        }
    }

    private static final class AllPlan extends Plan
    {
        private final int documents;
        private final Tracker tracker;
        private boolean dropped;

        private AllPlan(int documents, Tracker tracker)
        {
            this.documents = documents;
            this.tracker = tracker;
            tracker.charged(PLAN_BYTES);
        }

        @Override
        long cost()
        {
            return documents;
        }

        @Override
        SegmentMatcher open(long leadCost)
        {
            return new AllMatcher(documents, tracker);
        }

        @Override
        void drop()
        {
            if (!dropped)
            {
                dropped = true;
                tracker.charged(-PLAN_BYTES);
            }
        }
    }

    /**
     * The members are costed in their order until one costs at most {@code cheap}, or {@link #MAX_COSTED} of them are;
     * the cheapest of those leads. The members that verify follow it, those costed by ascending cost, then the others
     * in their order, whose plans are made only when they verify a candidate. While the tracker is full, a member
     * keeps only its cost: its plan is dropped once costed.
     */
    private static final class AndPlan extends Plan
    {
        /** The most members of a conjunction that are costed to choose the one that leads. */
        private static final int MAX_COSTED = 64;

        private final Members members;
        private final long cheap;
        private final Tracker tracker;
        /** The members in the order in which they are opened, null until the lead is chosen. */
        @Nullable
        private int[] order;
        private long cost;
        private boolean dropped;

        private AndPlan(Members members, long cheap, Tracker tracker)
        {
            this.members = members;
            this.cheap = cheap;
            this.tracker = tracker;
            tracker.charged(PLAN_BYTES);
        }

        private int[] order() throws IOException
        {
            if (order != null)
                return order;
            int size = members.size();
            long[] costs = new long[Math.min(size, MAX_COSTED)];
            int costed = 0;
            while (costed < costs.length)
            {
                costs[costed] = members.get(costed).cost();
                if (tracker.isFull())
                {
                    members.drop(costed);
                    tracker.closedAfterUse();
                }
                if (costs[costed++] <= cheap)
                    break;
            }
            Integer[] sorted = new Integer[costed];
            for (int i = 0; i < costed; i++)
                sorted[i] = i;
            Arrays.sort(sorted, Comparator.comparingLong(member -> costs[member]));
            int[] ordered = new int[size];
            for (int i = 0; i < costed; i++)
                ordered[i] = sorted[i];
            for (int i = costed; i < size; i++)
                ordered[i] = i;
            cost = costs[ordered[0]];
            order = ordered;
            tracker.charged(orderBytes());
            return order;
        }

        private long orderBytes()
        {
            return 16 + 4L * members.size();
        }

        @Override
        long cost() throws IOException
        {
            order();
            return cost;
        }

        @Override
        SegmentMatcher open(long leadCost) throws IOException
        {
            int[] ordered = order();
            return new AndMatcher(members, ordered, Math.min(leadCost, cost), tracker);
        }

        @Override
        void drop()
        {
            if (dropped)
                return;
            dropped = true;
            members.dropAll();
            if (order != null)
                tracker.charged(-orderBytes());
            tracker.charged(-PLAN_BYTES);
        }
    }

    /**
     * Costs all its members; while the tracker is full, a member keeps only its cost: its plan is dropped once costed.
     */
    private static final class OrPlan extends Plan
    {
        private final Members members;
        private final Tracker tracker;
        private long cost = -1;
        private boolean dropped;

        private OrPlan(Members members, Tracker tracker)
        {
            this.members = members;
            this.tracker = tracker;
            tracker.charged(PLAN_BYTES);
        }

        @Override
        long cost() throws IOException
        {
            if (cost < 0)
            {
                long sum = 0;
                for (int member = 0; member < members.size(); member++)
                {
                    sum += members.get(member).cost();
                    if (tracker.isFull())
                    {
                        members.drop(member);
                        tracker.closedAfterUse();
                    }
                    if (sum < 0)
                        sum = Long.MAX_VALUE;
                }
                cost = sum;
            }
            return cost;
        }

        @Override
        SegmentMatcher open(long leadCost)
        {
            return new OrMatcher(members, leadCost, tracker);
        }

        @Override
        void drop()
        {
            if (dropped)
                return;
            dropped = true;
            members.dropAll();
            tracker.charged(-PLAN_BYTES);
        }
    }

    private static final class AndNotPlan extends Plan
    {
        private final Members members;
        private final Tracker tracker;
        private boolean dropped;

        private AndNotPlan(Members members, Tracker tracker)
        {
            this.members = members;
            this.tracker = tracker;
            tracker.charged(PLAN_BYTES);
        }

        @Override
        long cost() throws IOException
        {
            return members.get(0).cost();
        }

        @Override
        SegmentMatcher open(long leadCost)
        {
            return new AndNotMatcher(members, leadCost, tracker);
        }

        @Override
        void drop()
        {
            if (dropped)
                return;
            dropped = true;
            members.dropAll();
            tracker.charged(-PLAN_BYTES);
        }
    }

    /**
     * A member of a conjunction, a disjunction or an exclusion. Its matcher is opened at its first use. While the
     * tracker is full, it is closed after each use, with the plan of the member, and opened again at its next use,
     * moved to the candidate where it was: a matcher gives the same candidates whenever it is opened.
     */
    private static final class Member
    {
        private final Members plans;
        private final int index;
        private final long leadCost;
        private final Tracker tracker;
        @Nullable
        private SegmentMatcher matcher;
        /** The candidate of the matcher when it was closed, -1 when it had none. */
        private int document = -1;

        private Member(Members plans, int index, long leadCost, Tracker tracker)
        {
            this.plans = plans;
            this.index = index;
            this.leadCost = leadCost;
            this.tracker = tracker;
        }

        private SegmentMatcher get() throws IOException
        {
            if (matcher == null)
            {
                SegmentMatcher opened = plans.get(index).open(leadCost);
                if (document >= 0)
                {
                    try
                    {
                        opened.advance(document);
                    }
                    catch (IOException | RuntimeException | Error e)
                    {
                        opened.release();
                        throw e;
                    }
                }
                matcher = opened;
            }
            return matcher;
        }

        /**
         * Closes the matcher, and drops the plan of the member, when the tracker is full.
         */
        private void used()
        {
            if (matcher != null && tracker.isFull())
            {
                document = matcher.docID();
                close();
                plans.drop(index);
                tracker.closedAfterUse();
            }
        }

        /**
         * Closes the matcher and drops the plan of a member that is not used again.
         */
        private void done()
        {
            close();
            plans.drop(index);
        }

        private void close()
        {
            if (matcher != null)
            {
                SegmentMatcher closed = matcher;
                matcher = null;
                closed.release();
            }
        }
    }

    /**
     * The documents of a query of Lucene: its approximation gives the candidates, and its two-phase iterator, when it
     * has one, verifies them.
     */
    private static final class LeafMatcher extends SegmentMatcher
    {
        private final DocIdSetIterator approximation;
        @Nullable
        private final TwoPhaseIterator verification;
        private final Tracker tracker;
        private final long bytes;
        private int verified = -1;
        private boolean matches;
        private boolean released;

        private LeafMatcher(DocIdSetIterator approximation,
                            @Nullable TwoPhaseIterator verification,
                            Tracker tracker,
                            long bytes)
        {
            this.approximation = approximation;
            this.verification = verification;
            this.tracker = tracker;
            this.bytes = bytes;
        }

        @Override
        void release()
        {
            if (!released)
            {
                released = true;
                tracker.released(bytes);
            }
        }

        private boolean matches(int document) throws IOException
        {
            if (verification == null)
                return true;
            if (verified != document)
            {
                matches = verification.matches();
                verified = document;
            }
            return matches;
        }

        @Override
        int docID()
        {
            return approximation.docID();
        }

        @Override
        int advance(int target) throws IOException
        {
            int document = approximation.docID();
            return document >= target ? document : approximation.advance(target);
        }

        @Override
        int confirm() throws IOException
        {
            int document = approximation.docID();
            return matches(document) ? document : document + 1;
        }

        @Override
        int check(int document) throws IOException
        {
            int candidate = advance(document);
            return candidate == document && !matches(document) ? document + 1 : candidate;
        }
    }

    /**
     * Charges its bytes to the tracker until it is released.
     */
    private abstract static class NodeMatcher extends SegmentMatcher
    {
        private final Tracker tracker;
        private final long bytes;
        private boolean released;

        private NodeMatcher(Tracker tracker, long bytes)
        {
            this.tracker = tracker;
            this.bytes = bytes;
            tracker.charged(bytes);
        }

        abstract void releaseMembers();

        @Override
        final void release()
        {
            if (released)
                return;
            released = true;
            try
            {
                releaseMembers();
            }
            finally
            {
                tracker.charged(-bytes);
            }
        }
    }

    private static final class AllMatcher extends NodeMatcher
    {
        private final int documents;
        private int document = -1;

        private AllMatcher(int documents, Tracker tracker)
        {
            super(tracker, NODE_BYTES);
            this.documents = documents;
        }

        @Override
        void releaseMembers()
        {
        }

        @Override
        int docID()
        {
            return document;
        }

        @Override
        int advance(int target)
        {
            if (document < target)
                document = target < documents ? target : END;
            return document;
        }

        @Override
        int confirm()
        {
            return document;
        }

        @Override
        int check(int document)
        {
            return document < documents ? document : END;
        }
    }

    /**
     * The first member leads; the others are opened at the first candidate that they verify.
     */
    private static final class AndMatcher extends NodeMatcher
    {
        private final Members plans;
        /** The members by their order of opening. */
        private final int[] order;
        private final long leadCost;
        private final Tracker tracker;
        private final Member[] members;

        private AndMatcher(Members plans, int[] order, long leadCost, Tracker tracker)
        {
            super(tracker, NODE_BYTES + MEMBER_BYTES * order.length);
            this.plans = plans;
            this.order = order;
            this.leadCost = leadCost;
            this.tracker = tracker;
            this.members = new Member[order.length];
            members[0] = new Member(plans, order[0], leadCost, tracker);
        }

        @Override
        int docID()
        {
            Member lead = members[0];
            return lead.matcher != null ? lead.matcher.docID() : lead.document;
        }

        @Override
        int advance(int target) throws IOException
        {
            int document = members[0].get().advance(target);
            members[0].used();
            return document;
        }

        @Override
        int confirm() throws IOException
        {
            SegmentMatcher lead = members[0].get();
            int document = lead.docID();
            int next = lead.confirm();
            members[0].used();
            return next == document ? checkOthers(document) : next;
        }

        @Override
        int check(int document) throws IOException
        {
            int next = members[0].get().check(document);
            members[0].used();
            return next == document ? checkOthers(document) : next;
        }

        private int checkOthers(int document) throws IOException
        {
            for (int i = 1; i < members.length; i++)
            {
                if (members[i] == null)
                    members[i] = new Member(plans, order[i], leadCost, tracker);
                int next = members[i].get().check(document);
                members[i].used();
                if (next != document)
                    return next;
            }
            return document;
        }

        @Override
        void releaseMembers()
        {
            for (Member member : members)
            {
                if (member != null)
                    member.close();
            }
        }
    }

    /**
     * Keeps its members in a heap by a document: when it leads, the candidate of each member; when it verifies, the
     * document before which the member matches nothing. Its members are opened at its first call; one that has no
     * candidate left is released, with its plan.
     */
    private static final class OrMatcher extends NodeMatcher
    {
        private final Members plans;
        private final long leadCost;
        private final Tracker tracker;
        /** The members that have candidates left, null for the others. */
        private final Member[] members;
        private final int[] keys;
        /** For each member, the document that it was verified to match, -1 when there is none. */
        private final int[] matched;
        /** The members that have candidates left, as a binary heap by their keys. */
        private final int[] heap;
        private int size;
        private boolean opened;

        private OrMatcher(Members plans, long leadCost, Tracker tracker)
        {
            super(tracker, NODE_BYTES + MEMBER_BYTES * plans.size());
            this.plans = plans;
            this.leadCost = leadCost;
            this.tracker = tracker;
            this.members = new Member[plans.size()];
            this.keys = new int[plans.size()];
            this.matched = new int[plans.size()];
            this.heap = new int[plans.size()];
        }

        /**
         * Opens every member at a document.
         */
        private void open(int from) throws IOException
        {
            opened = true;
            for (int index = 0; index < members.length; index++)
            {
                Member member = new Member(plans, index, leadCost, tracker);
                members[index] = member;
                int first = member.get().advance(from);
                if (first == END)
                {
                    members[index] = null;
                    member.done();
                    continue;
                }
                member.used();
                keys[index] = first;
                matched[index] = -1;
                heap[size++] = index;
            }
            for (int i = size / 2 - 1; i >= 0; i--)
                siftDown(i);
        }

        private void siftDown(int position)
        {
            int member = heap[position];
            while (true)
            {
                int child = 2 * position + 1;
                if (child >= size)
                    break;
                if (child + 1 < size && keys[heap[child + 1]] < keys[heap[child]])
                    child++;
                if (keys[heap[child]] >= keys[member])
                    break;
                heap[position] = heap[child];
                position = child;
            }
            heap[position] = member;
        }

        /**
         * Removes the member at the top of the heap, which has no candidate left.
         */
        private void removeTop()
        {
            int member = heap[0];
            Member removed = members[member];
            members[member] = null;
            heap[0] = heap[--size];
            if (size > 0)
                siftDown(0);
            removed.done();
        }

        private int top()
        {
            return size == 0 ? END : keys[heap[0]];
        }

        @Override
        int docID()
        {
            return opened ? top() : -1;
        }

        @Override
        int advance(int target) throws IOException
        {
            if (!opened)
                open(target);
            while (size > 0 && keys[heap[0]] < target)
            {
                Member member = members[heap[0]];
                int key = member.get().advance(target);
                if (key == END)
                {
                    removeTop();
                }
                else
                {
                    member.used();
                    keys[heap[0]] = key;
                    siftDown(0);
                }
            }
            return top();
        }

        @Override
        int confirm() throws IOException
        {
            return confirm(0, keys[heap[0]]);
        }

        /**
         * Confirms the members at the document in the part of the heap under a position, which they do not leave.
         */
        private int confirm(int position, int document) throws IOException
        {
            if (position >= size)
                return END;
            int index = heap[position];
            if (keys[index] != document)
                return keys[index];
            Member member = members[index];
            int next = member.get().confirm();
            member.used();
            if (next == document)
                return document;
            next = Math.min(next, confirm(2 * position + 1, document));
            return next == document ? document : Math.min(next, confirm(2 * position + 2, document));
        }

        @Override
        int check(int document) throws IOException
        {
            if (!opened)
                open(document);
            while (size > 0 && keys[heap[0]] <= document && matched[heap[0]] != document)
            {
                int index = heap[0];
                Member member = members[index];
                int next = member.get().check(document);
                if (next == END)
                {
                    removeTop();
                }
                else
                {
                    member.used();
                    keys[index] = next;
                    matched[index] = next == document ? document : -1;
                    siftDown(0);
                }
            }
            return top();
        }

        @Override
        void releaseMembers()
        {
            for (int index = 0; index < members.length; index++)
            {
                if (members[index] != null)
                {
                    members[index].close();
                    members[index] = null;
                }
            }
            size = 0;
        }
    }

    /**
     * The included query leads; the excluded one is opened at the first candidate that it checks.
     */
    private static final class AndNotMatcher extends NodeMatcher
    {
        private final Member included;
        private final Member excluded;

        private AndNotMatcher(Members members, long leadCost, Tracker tracker)
        {
            super(tracker, NODE_BYTES + 2 * MEMBER_BYTES);
            this.included = new Member(members, 0, leadCost, tracker);
            this.excluded = new Member(members, 1, leadCost, tracker);
        }

        @Override
        int docID()
        {
            return included.matcher != null ? included.matcher.docID() : included.document;
        }

        @Override
        int advance(int target) throws IOException
        {
            int document = included.get().advance(target);
            included.used();
            return document;
        }

        @Override
        int confirm() throws IOException
        {
            SegmentMatcher lead = included.get();
            int document = lead.docID();
            int next = lead.confirm();
            included.used();
            return next == document ? exclude(document) : next;
        }

        @Override
        int check(int document) throws IOException
        {
            int next = included.get().check(document);
            included.used();
            return next == document ? exclude(document) : next;
        }

        private int exclude(int document) throws IOException
        {
            int next = excluded.get().check(document);
            excluded.used();
            return next == document ? document + 1 : document;
        }

        @Override
        void releaseMembers()
        {
            try
            {
                included.close();
            }
            finally
            {
                excluded.close();
            }
        }
    }
}
