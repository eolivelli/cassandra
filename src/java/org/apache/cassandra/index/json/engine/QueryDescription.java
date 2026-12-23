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

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.SortedSet;
import java.util.TreeSet;
import javax.annotation.Nullable;

import com.google.common.base.Preconditions;

/**
 * Which documents a search wants. A description says nothing about how the documents are found: the choice of the
 * clause that leads, the use of the values per document and the cost of a clause are the engine's.
 * <p>
 * A field is given with the type under which it is written. A document without a value of the field does not match, and
 * one with several values matches when one of them does. A range whose lower bound is above the upper one matches
 * nothing.
 * <p>
 * The text of a description names the fields and leaves out the values, which are user data.
 */
public abstract class QueryDescription
{
    /** The largest number of members of a conjunction or a disjunction. There is no limit on a whole query. */
    public static final int MAX_CLAUSES = 1024;

    /**
     * One method for each kind of query.
     */
    public interface Visitor<R, E extends Exception>
    {
        R visitEveryDocument() throws E;

        R visitNoDocument() throws E;

        R visitTerms(Terms query) throws E;

        R visitTermRange(TermRange query) throws E;

        R visitLongs(Longs query) throws E;

        R visitLongRange(LongRange query) throws E;

        R visitDoubles(Doubles query) throws E;

        R visitDoubleRange(DoubleRange query) throws E;

        R visitPointRange(PointRange query) throws E;

        R visitAnd(And query) throws E;

        R visitOr(Or query) throws E;

        R visitAndNot(AndNot query) throws E;
    }

    private static final QueryDescription EVERY_DOCUMENT = new QueryDescription()
    {
        @Override
        public <R, E extends Exception> R accept(Visitor<R, E> visitor) throws E
        {
            return visitor.visitEveryDocument();
        }

        @Override
        public String toString()
        {
            return "every document";
        }
    };

    private static final QueryDescription NO_DOCUMENT = new QueryDescription()
    {
        @Override
        public <R, E extends Exception> R accept(Visitor<R, E> visitor) throws E
        {
            return visitor.visitNoDocument();
        }

        @Override
        public String toString()
        {
            return "no document";
        }
    };

    private QueryDescription()
    {
    }

    public abstract <R, E extends Exception> R accept(Visitor<R, E> visitor) throws E;

    public static QueryDescription everyDocument()
    {
        return EVERY_DOCUMENT;
    }

    public static QueryDescription noDocument()
    {
        return NO_DOCUMENT;
    }

    /**
     * The documents with a mark.
     *
     * @param field of type {@link FieldType#MARK}
     */
    public static QueryDescription marked(FieldDescription field)
    {
        FieldValue.checkType(field, field.type() == FieldType.MARK);
        return term(field, FieldValue.ONE);
    }

    public static QueryDescription term(FieldDescription field, Bytes term)
    {
        return terms(field, Collections.singletonList(term));
    }

    /**
     * The documents with at least one of the terms.
     *
     * @param field of a type {@link FieldType#hasTerms with terms}
     * @param terms not empty
     */
    public static QueryDescription terms(FieldDescription field, Collection<Bytes> terms)
    {
        FieldValue.checkType(field, field.type().hasTerms());
        return new Terms(field, sorted(field, terms));
    }

    /**
     * The documents with a term in a range, in the order of unsigned bytes.
     *
     * @param field of a type {@link FieldType#hasTerms with terms}
     * @param lower null when there is no lower bound
     * @param upper null when there is no upper bound
     */
    public static QueryDescription termRange(FieldDescription field, @Nullable Bytes lower, boolean lowerInclusive,
                                             @Nullable Bytes upper, boolean upperInclusive)
    {
        FieldValue.checkType(field, field.type().hasTerms());
        return new TermRange(field, lower, lower != null && lowerInclusive, upper, upper != null && upperInclusive);
    }

    /**
     * The documents with at least one of the values.
     *
     * @param field of type {@link FieldType#LONG}, {@link FieldType#INT} or {@link FieldType#INDEXED_LONG_VALUE}
     * @param values not empty
     */
    public static QueryDescription longs(FieldDescription field, Collection<Long> values)
    {
        checkIndexedLong(field);
        for (Long value : values)
            FieldValue.checkIntRange(field, value);
        return new Longs(field, sorted(field, values));
    }

    /**
     * The documents with a value in a range. An exclusive bound is written as the next value, so a bound that has none
     * is {@link #noDocument}.
     *
     * @param field of type {@link FieldType#LONG}, {@link FieldType#INT} or {@link FieldType#INDEXED_LONG_VALUE}
     * @param lower inclusive
     * @param upper inclusive
     */
    public static QueryDescription longRange(FieldDescription field, long lower, long upper)
    {
        checkIndexedLong(field);
        FieldValue.checkIntRange(field, lower);
        FieldValue.checkIntRange(field, upper);
        return new LongRange(field, lower, upper);
    }

    /**
     * The documents with at least one of the values.
     *
     * @param field of type {@link FieldType#DOUBLE}
     * @param values not empty
     */
    public static QueryDescription doubles(FieldDescription field, Collection<Double> values)
    {
        FieldValue.checkType(field, field.type() == FieldType.DOUBLE);
        for (Double value : values)
            checkBound(field, value);
        return new Doubles(field, sorted(field, values));
    }

    /**
     * The documents with a value in a range. The order is that of {@link Double#compare}: -0.0 is below 0.0. An
     * exclusive bound is written as the next value, an open end as an infinity.
     *
     * @param field of type {@link FieldType#DOUBLE}
     * @param lower inclusive
     * @param upper inclusive
     */
    public static QueryDescription doubleRange(FieldDescription field, double lower, double upper)
    {
        FieldValue.checkType(field, field.type() == FieldType.DOUBLE);
        checkBound(field, lower);
        checkBound(field, upper);
        return new DoubleRange(field, lower, upper);
    }

    /**
     * The documents with a point in a range, in the order of unsigned bytes.
     *
     * @param field of type {@link FieldType#BYTES_POINT}
     * @param lower inclusive
     * @param upper inclusive
     */
    public static QueryDescription pointRange(FieldDescription field, Bytes lower, Bytes upper)
    {
        FieldValue.checkType(field, field.type() == FieldType.BYTES_POINT);
        Preconditions.checkArgument(lower.length() == FieldType.POINT_LENGTH
                                    && upper.length() == FieldType.POINT_LENGTH,
                                    "A bound of %s has not the length of its points", field);
        return new PointRange(field, lower, upper);
    }

    /**
     * The documents that match all the members.
     *
     * @param members at least one and at most {@link #MAX_CLAUSES}
     */
    public static QueryDescription and(List<QueryDescription> members)
    {
        return new And(checkMembers(members));
    }

    /**
     * The documents that match at least one of the members.
     *
     * @param members at least one and at most {@link #MAX_CLAUSES}
     */
    public static QueryDescription or(List<QueryDescription> members)
    {
        return new Or(checkMembers(members));
    }

    /**
     * The documents that match one query and not another.
     */
    public static QueryDescription andNot(QueryDescription included, QueryDescription excluded)
    {
        return new AndNot(included, excluded);
    }

    private static List<QueryDescription> checkMembers(List<QueryDescription> members)
    {
        Preconditions.checkArgument(!members.isEmpty() && members.size() <= MAX_CLAUSES,
                                    "A query of %s members", members.size());
        return List.copyOf(members);
    }

    private static void checkIndexedLong(FieldDescription field)
    {
        FieldType type = field.type();
        FieldValue.checkType(field, type == FieldType.LONG
                                    || type == FieldType.INT
                                    || type == FieldType.INDEXED_LONG_VALUE);
    }

    private static void checkBound(FieldDescription field, double value)
    {
        Preconditions.checkArgument(!Double.isNaN(value), "NaN in a query on %s", field);
    }

    private static <T extends Comparable<T>> SortedSet<T> sorted(FieldDescription field, Collection<T> values)
    {
        Preconditions.checkArgument(!values.isEmpty(), "A query on %s without a value", field);
        return Collections.unmodifiableSortedSet(new TreeSet<>(values));
    }

    private static abstract class FieldQuery extends QueryDescription
    {
        private final FieldDescription field;

        private FieldQuery(FieldDescription field)
        {
            this.field = field;
        }

        public FieldDescription field()
        {
            return field;
        }
    }

    private static abstract class SetQuery<T> extends FieldQuery
    {
        private final SortedSet<T> values;

        private SetQuery(FieldDescription field, SortedSet<T> values)
        {
            super(field);
            this.values = values;
        }

        /**
         * @return the values in ascending order, without duplicates
         */
        public SortedSet<T> values()
        {
            return values;
        }

        @Override
        public boolean equals(Object other)
        {
            return other != null
                   && getClass() == other.getClass()
                   && field().equals(((SetQuery<?>) other).field())
                   && values.equals(((SetQuery<?>) other).values);
        }

        @Override
        public int hashCode()
        {
            return 31 * field().hashCode() + values.hashCode();
        }

        @Override
        public String toString()
        {
            return field() + " in " + values.size() + " values";
        }
    }

    public static final class Terms extends SetQuery<Bytes>
    {
        private Terms(FieldDescription field, SortedSet<Bytes> terms)
        {
            super(field, terms);
        }

        @Override
        public <R, E extends Exception> R accept(Visitor<R, E> visitor) throws E
        {
            return visitor.visitTerms(this);
        }
    }

    public static final class Longs extends SetQuery<Long>
    {
        private Longs(FieldDescription field, SortedSet<Long> values)
        {
            super(field, values);
        }

        @Override
        public <R, E extends Exception> R accept(Visitor<R, E> visitor) throws E
        {
            return visitor.visitLongs(this);
        }
    }

    public static final class Doubles extends SetQuery<Double>
    {
        private Doubles(FieldDescription field, SortedSet<Double> values)
        {
            super(field, values);
        }

        @Override
        public <R, E extends Exception> R accept(Visitor<R, E> visitor) throws E
        {
            return visitor.visitDoubles(this);
        }
    }

    private static abstract class RangeQuery<T> extends FieldQuery
    {
        private final T lower;
        private final T upper;

        private RangeQuery(FieldDescription field, T lower, T upper)
        {
            super(field);
            this.lower = lower;
            this.upper = upper;
        }

        public T lower()
        {
            return lower;
        }

        public T upper()
        {
            return upper;
        }

        public boolean isLowerInclusive()
        {
            return true;
        }

        public boolean isUpperInclusive()
        {
            return true;
        }

        @Override
        public boolean equals(Object other)
        {
            return other != null
                   && getClass() == other.getClass()
                   && field().equals(((RangeQuery<?>) other).field())
                   && Objects.equals(lower, ((RangeQuery<?>) other).lower)
                   && Objects.equals(upper, ((RangeQuery<?>) other).upper)
                   && isLowerInclusive() == ((RangeQuery<?>) other).isLowerInclusive()
                   && isUpperInclusive() == ((RangeQuery<?>) other).isUpperInclusive();
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(field(), lower, upper, isLowerInclusive(), isUpperInclusive());
        }

        @Override
        public String toString()
        {
            return field() + " in a range";
        }
    }

    /**
     * A bound that is null is open, and not inclusive.
     */
    public static final class TermRange extends RangeQuery<Bytes>
    {
        private final boolean lowerInclusive;
        private final boolean upperInclusive;

        private TermRange(FieldDescription field, @Nullable Bytes lower, boolean lowerInclusive,
                          @Nullable Bytes upper, boolean upperInclusive)
        {
            super(field, lower, upper);
            this.lowerInclusive = lowerInclusive;
            this.upperInclusive = upperInclusive;
        }

        @Override
        public boolean isLowerInclusive()
        {
            return lowerInclusive;
        }

        @Override
        public boolean isUpperInclusive()
        {
            return upperInclusive;
        }

        @Override
        public <R, E extends Exception> R accept(Visitor<R, E> visitor) throws E
        {
            return visitor.visitTermRange(this);
        }
    }

    public static final class LongRange extends RangeQuery<Long>
    {
        private LongRange(FieldDescription field, long lower, long upper)
        {
            super(field, lower, upper);
        }

        @Override
        public <R, E extends Exception> R accept(Visitor<R, E> visitor) throws E
        {
            return visitor.visitLongRange(this);
        }
    }

    public static final class DoubleRange extends RangeQuery<Double>
    {
        private DoubleRange(FieldDescription field, double lower, double upper)
        {
            super(field, lower, upper);
        }

        @Override
        public <R, E extends Exception> R accept(Visitor<R, E> visitor) throws E
        {
            return visitor.visitDoubleRange(this);
        }
    }

    public static final class PointRange extends RangeQuery<Bytes>
    {
        private PointRange(FieldDescription field, Bytes lower, Bytes upper)
        {
            super(field, lower, upper);
        }

        @Override
        public <R, E extends Exception> R accept(Visitor<R, E> visitor) throws E
        {
            return visitor.visitPointRange(this);
        }
    }

    private static abstract class CompoundQuery extends QueryDescription
    {
        private final List<QueryDescription> members;

        private CompoundQuery(List<QueryDescription> members)
        {
            this.members = members;
        }

        public List<QueryDescription> members()
        {
            return members;
        }

        @Override
        public boolean equals(Object other)
        {
            return other != null && getClass() == other.getClass() && members.equals(((CompoundQuery) other).members);
        }

        @Override
        public int hashCode()
        {
            return 31 * getClass().hashCode() + members.hashCode();
        }

        @Override
        public String toString()
        {
            return getClass().getSimpleName() + members;
        }
    }

    public static final class And extends CompoundQuery
    {
        private And(List<QueryDescription> members)
        {
            super(members);
        }

        @Override
        public <R, E extends Exception> R accept(Visitor<R, E> visitor) throws E
        {
            return visitor.visitAnd(this);
        }
    }

    public static final class Or extends CompoundQuery
    {
        private Or(List<QueryDescription> members)
        {
            super(members);
        }

        @Override
        public <R, E extends Exception> R accept(Visitor<R, E> visitor) throws E
        {
            return visitor.visitOr(this);
        }
    }

    public static final class AndNot extends QueryDescription
    {
        private final QueryDescription included;
        private final QueryDescription excluded;

        private AndNot(QueryDescription included, QueryDescription excluded)
        {
            this.included = included;
            this.excluded = excluded;
        }

        public QueryDescription included()
        {
            return included;
        }

        public QueryDescription excluded()
        {
            return excluded;
        }

        @Override
        public <R, E extends Exception> R accept(Visitor<R, E> visitor) throws E
        {
            return visitor.visitAndNot(this);
        }

        @Override
        public boolean equals(Object other)
        {
            return other instanceof AndNot
                   && included.equals(((AndNot) other).included)
                   && excluded.equals(((AndNot) other).excluded);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(included, excluded);
        }

        @Override
        public String toString()
        {
            return "AndNot[" + included + ", " + excluded + ']';
        }
    }
}
