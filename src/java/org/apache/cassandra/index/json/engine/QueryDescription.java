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

import java.util.Arrays;
import java.util.BitSet;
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

        R visitWildcard(Wildcard query) throws E;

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

    /**
     * @return whether a conjunction in the query has a member that may be left out, see {@link And#mayBeLeftOut}
     */
    boolean hasMembersToLeaveOut()
    {
        return false;
    }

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
     * The documents with a term that begins with some bytes.
     *
     * @param field of a type {@link FieldType#hasTerms with terms}
     * @param start empty for every term
     */
    public static QueryDescription termsFrom(FieldDescription field, Bytes start)
    {
        return rangeFrom(field, start);
    }

    private static TermRange rangeFrom(FieldDescription field, Bytes start)
    {
        FieldValue.checkType(field, field.type().hasTerms());
        byte[] next = start.array();
        int length = next.length;
        // no byte is above FF, so the first term after the range is shorter
        while (length > 0 && next[length - 1] == (byte) 0xFF)
            length--;
        if (length == 0)
            return new TermRange(field, start, true, null, false);
        next = Arrays.copyOf(next, length);
        next[length - 1]++;
        return new TermRange(field, start, true, Bytes.wrap(next), false);
    }

    /**
     * The documents with a string that matches a pattern, or that may match it when its term does not tell.
     *
     * @param field of type {@link FieldType#KEYWORD} or {@link FieldType#TERMS}
     * @param prefix the bytes before the string in the terms of the strings, empty for none
     * @param maxStringBytes the bytes of a string that a term holds, at least 1: a string of that many bytes in a term
     * may be the beginning of a longer one
     * @param certain whether to leave out the terms that do not decide: the pattern matches some of the strings that
     * begin with them and not others
     */
    public static QueryDescription wildcard(FieldDescription field, Bytes prefix, WildcardPattern pattern,
                                            int maxStringBytes, boolean certain)
    {
        FieldValue.checkType(field, field.type() == FieldType.KEYWORD || field.type() == FieldType.TERMS);
        Preconditions.checkArgument(maxStringBytes > 0, "Strings of %s bytes", maxStringBytes);
        return new Wildcard(field, Preconditions.checkNotNull(prefix), Preconditions.checkNotNull(pattern),
                            maxStringBytes, certain);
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
        return and(members, new BitSet());
    }

    /**
     * The documents that match all the members, some of which may be left out of a search.
     *
     * @param members at least one and at most {@link #MAX_CLAUSES}
     * @param mayBeLeftOut the positions of the members for which {@link And#mayBeLeftOut} is true, not of all of them
     */
    public static QueryDescription and(List<QueryDescription> members, BitSet mayBeLeftOut)
    {
        Preconditions.checkArgument(mayBeLeftOut.length() <= members.size(),
                                    "Member %s of %s may not be left out", mayBeLeftOut.length() - 1, members.size());
        List<QueryDescription> checked = checkMembers(members);
        Preconditions.checkArgument(mayBeLeftOut.cardinality() < checked.size(),
                                    "All the %s members may not be left out", checked.size());
        return new And(checked, (BitSet) mayBeLeftOut.clone());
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
     *
     * @param excluded no conjunction in it has a member that {@link And#mayBeLeftOut may be left out}: it would exclude
     * documents that do not match it
     */
    public static QueryDescription andNot(QueryDescription included, QueryDescription excluded)
    {
        Preconditions.checkArgument(!excluded.hasMembersToLeaveOut(),
                                    "A member of an excluded query may not be left out");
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

    /**
     * The strings that a pattern accepts. The term of a string is a prefix and the first bytes of the string.
     */
    public static final class Wildcard extends FieldQuery
    {
        private final Bytes prefix;
        private final WildcardPattern pattern;
        private final int maxStringBytes;
        private final boolean certain;

        private Wildcard(FieldDescription field, Bytes prefix, WildcardPattern pattern, int maxStringBytes,
                         boolean certain)
        {
            super(field);
            this.prefix = prefix;
            this.pattern = pattern;
            this.maxStringBytes = maxStringBytes;
            this.certain = certain;
        }

        /**
         * @return the terms among which the accepted ones are: those that begin with the prefix and with as much of the
         * literal start of the pattern as a term holds
         */
        public TermRange range()
        {
            byte[] literal = pattern.literalStart().array();
            int length = Math.min(literal.length, maxStringBytes);
            byte[] start = Arrays.copyOf(prefix.array(), prefix.length() + length);
            System.arraycopy(literal, 0, start, prefix.length(), length);
            return rangeFrom(field(), Bytes.wrap(start));
        }

        /**
         * @param term holds a term of the field at the offset, with that length
         * @return whether the pattern matches the string of the term, or can match one that begins with it when the
         * term holds only the beginning, unless the terms that do not decide are left out
         */
        public boolean accepts(byte[] term, int offset, int length)
        {
            WildcardPattern.Steps steps = new WildcardPattern.Steps(() -> false);
            return accepts(term, offset, length, steps) && (!certain || isDecided(term, offset, length, steps));
        }

        /**
         * As {@link #accepts(byte[], int, int)}, but the terms that do not decide are never left out.
         */
        boolean accepts(byte[] term, int offset, int length, WildcardPattern.Steps steps)
        {
            int start = offset + prefix.length();
            int end = offset + length;
            if (length < prefix.length() || !Arrays.equals(term, offset, start, prefix.array(), 0, prefix.length()))
                return false;
            return isWhole(length) ? pattern.matches(term, start, end - start, steps)
                                   : pattern.canMatchAfter(term, start, end - start);
        }

        /**
         * @return whether the pattern matches the string of an accepted term, also when the term holds only the
         * beginning
         */
        boolean isDecided(byte[] term, int offset, int length, WildcardPattern.Steps steps)
        {
            return isWhole(length)
                   || pattern.matchesAllAfter(term, offset + prefix.length(), length - prefix.length(), steps);
        }

        /**
         * @param length of a term
         * @return whether it holds a whole string for certain
         */
        private boolean isWhole(int length)
        {
            return length - prefix.length() < maxStringBytes;
        }

        boolean isCertain()
        {
            return certain;
        }

        /**
         * @return whether both accept the same terms, but for those that do not decide
         */
        boolean hasTermsOf(Wildcard that)
        {
            return field().equals(that.field())
                   && prefix.equals(that.prefix)
                   && pattern.equals(that.pattern)
                   && maxStringBytes == that.maxStringBytes;
        }

        int hashOfTerms()
        {
            return Objects.hash(field(), prefix, pattern, maxStringBytes);
        }

        @Override
        public <R, E extends Exception> R accept(Visitor<R, E> visitor) throws E
        {
            return visitor.visitWildcard(this);
        }

        @Override
        public boolean equals(Object other)
        {
            if (!(other instanceof Wildcard))
                return false;
            Wildcard that = (Wildcard) other;
            return certain == that.certain && hasTermsOf(that);
        }

        @Override
        public int hashCode()
        {
            return 31 * hashOfTerms() + Boolean.hashCode(certain);
        }

        @Override
        public String toString()
        {
            return field() + " like " + pattern;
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
        boolean hasMembersToLeaveOut()
        {
            for (QueryDescription member : members)
            {
                if (member.hasMembersToLeaveOut())
                    return true;
            }
            return false;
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
        private final BitSet mayBeLeftOut;

        private And(List<QueryDescription> members, BitSet mayBeLeftOut)
        {
            super(members);
            this.mayBeLeftOut = mayBeLeftOut;
        }

        /**
         * @param member its position
         * @return whether a search that {@link SearchRequest#mayLeaveMembersOut allows it} may take the documents that
         * match the other members, because this one costs too much to read. At least one member is always searched:
         * it is false for one of them.
         */
        public boolean mayBeLeftOut(int member)
        {
            return mayBeLeftOut.get(member);
        }

        @Override
        boolean hasMembersToLeaveOut()
        {
            return !mayBeLeftOut.isEmpty() || super.hasMembersToLeaveOut();
        }

        @Override
        public boolean equals(Object other)
        {
            return super.equals(other) && mayBeLeftOut.equals(((And) other).mayBeLeftOut);
        }

        @Override
        public int hashCode()
        {
            return 31 * super.hashCode() + mayBeLeftOut.hashCode();
        }

        @Override
        public String toString()
        {
            return mayBeLeftOut.isEmpty() ? super.toString() : super.toString() + ", may leave out " + mayBeLeftOut;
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

        @Override
        boolean hasMembersToLeaveOut()
        {
            return included.hasMembersToLeaveOut();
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
