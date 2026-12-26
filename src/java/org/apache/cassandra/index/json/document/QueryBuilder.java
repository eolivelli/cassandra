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

package org.apache.cassandra.index.json.document;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReferenceArray;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.FieldValue;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.model.Cut;
import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.DateValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.Numbers;
import org.apache.cassandra.index.json.model.SpecialNames;
import org.apache.cassandra.index.json.model.TypedValueEncoder;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.query.IdConditions;
import org.apache.cassandra.index.json.query.IdValue;
import org.apache.cassandra.index.json.query.Operator;

/**
 * Makes the description of the query of a filter, in the fields that {@link DocumentBuilder} writes. Its candidates
 * contain every document whose JSON the matcher accepts; the matcher decides on the others.
 * <p>
 * The candidates of an operator on a path read the dedicated fields of the path, the catch-all ones, or both, by the
 * set of dedicated paths of the shard. A positive operator also takes the documents in which the value at the path may
 * not be indexed, by their marks; a negation takes every valid document but those that a field present shows to be
 * accepted by the operator. The documents that every query must look at are added once, at the root.
 * <p>
 * A filter is prepared once, then bound to each shard: what does not depend on the shard is computed once.
 * <p>
 * Immutable, and safe to share.
 */
public final class QueryBuilder
{
    private static final double TWO_TO_63 = 0x1p63;
    private static final long TWO_TO_53 = 1L << 53;

    private static final QueryDescription VALID_DOCUMENTS = QueryDescription.marked(Fields.DOCUMENT);
    private static final QueryDescription RECHECKED_DOCUMENTS = QueryDescription.marked(Fields.RECHECK);
    /**
     * The documents whose sort keys say nothing about their row: those without sort keys that every query must look at,
     * and those that were not parsed, which have the sort key of a missing value for each path. A sort leaves them out,
     * and their rows are read apart.
     */
    public static final QueryDescription UNSORTED_DOCUMENTS;
    /** Those of {@link #UNSORTED_DOCUMENTS} without the sort key of {@code _id}. The documents not parsed have it. */
    public static final QueryDescription DOCUMENTS_WITHOUT_ID =
    QueryDescription.andNot(RECHECKED_DOCUMENTS, VALID_DOCUMENTS);

    static
    {
        Bytes atRoot = Bytes.wrap(Encodings.cutTerm(Cut.AT_ROOT));
        UNSORTED_DOCUMENTS = QueryDescription.or(List.of(QueryDescription.term(Fields.CUTS, atRoot),
                                                         DOCUMENTS_WITHOUT_ID));
    }

    /** The ways a shard can hold the values of a path, as indexes of {@link PathNode#queries}. */
    private static final int CATCH_ALL = 0;
    private static final int DEDICATED = 1;
    private static final int BOTH = 2;

    private final int maxExactBytes;
    private final int maxDepth;
    private final TypedValueEncoder encoder;

    public QueryBuilder(DocumentSettings settings)
    {
        this.maxExactBytes = settings.maxExactBytes;
        this.maxDepth = settings.limits.maxDepth;
        this.encoder = new TypedValueEncoder(settings.maxExactBytes);
    }

    /**
     * @param filter of the expression of {@code ids}
     * @param ids the conditions on {@code _id} of the expression
     */
    public PreparedQuery prepare(Filter filter, IdConditions ids)
    {
        switch (filter.kind())
        {
            case NOTHING:
                // nor the documents to recheck
                return new PreparedQuery(new Fixed(QueryDescription.noDocument()), false);
            case EVERY_DOCUMENT:
                return new PreparedQuery(new Fixed(VALID_DOCUMENTS), true);
            default:
                return new PreparedQuery(node(filter, ids), true);
        }
    }

    /**
     * The query of a filter, to bind to the set of dedicated paths of each shard. Safe to share between threads.
     * <p>
     * It lives for one execution of a query on one replica, and is never cached across queries: it keeps the query of
     * each condition for each way a shard holds its path, up to about 21 MB for the largest legal filter bound to the
     * three kinds of shard.
     */
    public static final class PreparedQuery
    {
        private final Node filter;
        private final boolean withRechecked;

        private PreparedQuery(Node filter, boolean withRechecked)
        {
            this.filter = filter;
            this.withRechecked = withRechecked;
        }

        /**
         * @param paths of the shard, read after the reader of the shard was taken, so that they cover all its documents
         */
        public QueryDescription bind(DedicatedPaths paths)
        {
            QueryDescription accepted = filter.bind(paths);
            return withRechecked ? QueryDescription.or(List.of(accepted, RECHECKED_DOCUMENTS)) : accepted;
        }
    }

    /**
     * Recursive: a filter has at most 99 levels of groups.
     */
    private Node node(Filter filter, IdConditions ids)
    {
        switch (filter.kind())
        {
            case AND:
            case OR:
            {
                List<Filter> members = ((Filter.Group) filter).members();
                List<Node> nodes = new ArrayList<>(members.size());
                for (Filter member : members)
                    nodes.add(node(member, ids));
                return new Group(filter.kind() == Filter.Kind.AND, nodes);
            }
            case CONDITION:
            {
                Filter.Condition condition = (Filter.Condition) filter;
                return isId(condition) ? new Fixed(idCondition(condition, ids)) : new PathNode(condition);
            }
            default:
                throw new IllegalArgumentException("A constant inside a filter: " + filter);
        }
    }

    private abstract static class Node
    {
        abstract QueryDescription bind(DedicatedPaths paths);
    }

    /**
     * A query that is the same in every shard.
     */
    private static final class Fixed extends Node
    {
        private final QueryDescription query;

        private Fixed(QueryDescription query)
        {
            this.query = query;
        }

        @Override
        QueryDescription bind(DedicatedPaths paths)
        {
            return query;
        }
    }

    private static final class Group extends Node
    {
        private final boolean isAnd;
        private final List<Node> members;

        private Group(boolean isAnd, List<Node> members)
        {
            this.isAnd = isAnd;
            this.members = members;
        }

        @Override
        QueryDescription bind(DedicatedPaths paths)
        {
            List<QueryDescription> queries = new ArrayList<>(members.size());
            for (Node member : members)
                queries.add(member.bind(paths));
            return isAnd ? QueryDescription.and(queries) : QueryDescription.or(queries);
        }
    }

    /**
     * A condition on a path: its query for each way a shard holds the path, made at the first shard that needs it. The
     * query depends on the dedicated path only through {@link DedicatedPath#isBoth}: an attribute that changes it must
     * become part of the key of {@link #queries}.
     */
    private final class PathNode extends Node
    {
        private final Filter.Condition condition;
        /** Whether a shard can have the path among its dedicated ones. */
        private final boolean mayBeDedicated;
        /** {@code null} when the operator reads no mark. */
        @Nullable
        private final QueryDescription cuts;
        private final AtomicReferenceArray<QueryDescription> queries = new AtomicReferenceArray<>(3);
        private volatile byte[] hash;

        private PathNode(Filter.Condition condition)
        {
            this.condition = condition;
            // as in the document builder: such a path is never dedicated
            this.mayBeDedicated = !hasAllDigitSegment(condition.segments());
            this.cuts = cuts(condition);
        }

        @Override
        QueryDescription bind(DedicatedPaths paths)
        {
            DedicatedPath dedicated = mayBeDedicated ? paths.find(condition.path()) : null;
            int way = dedicated == null ? CATCH_ALL : dedicated.isBoth() ? BOTH : DEDICATED;
            QueryDescription query = queries.get(way);
            if (query == null)
            {
                query = condition(new Target(this, dedicated));
                // the copy of another thread may have been kept first
                if (!queries.compareAndSet(way, null, query))
                    query = queries.get(way);
            }
            return query;
        }

        private byte[] hash()
        {
            byte[] hash = this.hash;
            if (hash == null)
            {
                hash = Encodings.pathHash(condition.path());
                this.hash = hash;
            }
            return hash;
        }
    }

    /**
     * A condition on a path, and where its values are in a shard.
     */
    private static final class Target
    {
        private final PathNode node;
        private final Filter.Condition condition;
        private final String path;
        /** {@code null} when the values are only in the catch-all fields. */
        @Nullable
        private final DedicatedPath dedicated;
        private final boolean isCatchAll;

        private Target(PathNode node, @Nullable DedicatedPath dedicated)
        {
            this.node = node;
            this.condition = node.condition;
            this.path = condition.path();
            this.dedicated = dedicated;
            this.isCatchAll = dedicated == null || dedicated.isBoth();
        }

        private byte[] hash()
        {
            return node.hash();
        }

        private QueryDescription cuts()
        {
            return node.cuts;
        }
    }

    private QueryDescription condition(Target target)
    {
        Filter.Condition condition = target.condition;
        List<JsonValue> literals = condition.literals();
        switch (condition.operator())
        {
            case EQ:
            {
                Union union = new Union();
                addEquality(union, target, literals.get(0), false);
                union.add(target.cuts());
                return union.build();
            }
            case IN:
            {
                Union union = new Union();
                for (JsonValue literal : literals)
                    addEquality(union, target, literal, true);
                union.add(target.cuts());
                return union.build();
            }
            case ALL:
                return QueryDescription.or(List.of(all(target, literals), target.cuts()));
            case GT:
            case GTE:
            case LT:
            case LTE:
            {
                Union union = new Union();
                if (!addRange(union, target, condition.operator(), literals.get(0)))
                    return QueryDescription.noDocument();
                union.add(target.cuts());
                return union.build();
            }
            case EXISTS:
                return QueryDescription.or(List.of(exists(target), target.cuts()));
            case SIZE:
            {
                if (condition.size() > Integer.MAX_VALUE)
                    return QueryDescription.noDocument();
                Union union = new Union();
                addLength(union, target, (int) condition.size());
                union.add(target.cuts());
                return union.build();
            }
            case NE:
            {
                JsonValue literal = literals.get(0);
                if (isCapped(literal))
                    return VALID_DOCUMENTS;
                Union union = new Union();
                addEquality(union, target, literal, false);
                return validExcept(union.build());
            }
            case NOT_IN:
            {
                // a capped string is not certain, so it excludes nothing
                Union union = new Union();
                for (JsonValue literal : literals)
                {
                    if (!isCapped(literal))
                        addEquality(union, target, literal, true);
                }
                return union.isEmpty() ? VALID_DOCUMENTS : validExcept(union.build());
            }
            case NOT_ALL:
                for (JsonValue literal : literals)
                {
                    if (isCapped(literal))
                        return VALID_DOCUMENTS;
                }
                return validExcept(all(target, literals));
            case NOT_EXISTS:
                return validExcept(exists(target));
            case NOT_SIZE:
            {
                if (condition.size() > Integer.MAX_VALUE)
                    return VALID_DOCUMENTS;
                Union union = new Union();
                addLength(union, target, (int) condition.size());
                return validExcept(union.build());
            }
            default:
                throw new IllegalArgumentException("Unknown operator " + condition.operator());
        }
    }

    /**
     * The documents that have each value: as the value or as an element of the array, and only as an element for an
     * array or an object.
     */
    private QueryDescription all(Target target, List<JsonValue> literals)
    {
        // equal literals give equal queries
        Set<QueryDescription> members = new LinkedHashSet<>();
        for (JsonValue literal : literals)
        {
            Union union = new Union();
            if (literal.isContainer())
                addElement(union, target, literal);
            else
                addEquality(union, target, literal, true);
            members.add(union.build());
        }
        return members.size() == 1 ? members.iterator().next() : QueryDescription.and(new ArrayList<>(members));
    }

    /**
     * The value, and the element of a scalar; of {@code null} only when {@code withNullElement}.
     */
    private void addEquality(Union union, Target target, JsonValue literal, boolean withNullElement)
    {
        addValue(union, target, literal);
        if (isScalar(literal) || (literal.kind() == Kind.NULL && withNullElement))
            addElement(union, target, literal);
    }

    private void addValue(Union union, Target target, JsonValue literal)
    {
        if (literal.kind() == Kind.NULL)
        {
            // the same field for both kinds of path
            union.addTerm(Fields.NULLS, Encodings.pathTerm(target.path));
            return;
        }
        DedicatedPath dedicated = target.dedicated;
        if (dedicated != null)
        {
            switch (literal.kind())
            {
                case BOOLEAN:
                    union.addTerm(dedicated.booleans, ((BooleanValue) literal).value() ? FieldValue.ONE
                                                                                        : FieldValue.ZERO);
                    break;
                case NUMBER:
                    addNumber(union, dedicated.numbers, dedicated.largeLongs, ((NumberValue) literal).canonical());
                    break;
                case DATE:
                    union.addLong(dedicated.dates, ((DateValue) literal).millis());
                    break;
                case STRING:
                case UUID:
                case OBJECT_ID:
                    union.addTerm(dedicated.strings, Encodings.stringTerm(((TextValue) literal).text(), maxExactBytes));
                    break;
                case ARRAY:
                case OBJECT:
                    union.addTerm(dedicated.containers, encoder.typedValue(literal));
                    break;
                default:
                    throw new IllegalArgumentException("No literal of the kind " + literal.kind());
            }
        }
        if (target.isCatchAll)
            union.addTerm(Fields.CATCH_ALL, encoder.catchAllValue(target.hash(), literal));
    }

    private void addElement(Union union, Target target, JsonValue literal)
    {
        if (target.dedicated != null)
            union.addTerm(target.dedicated.elements, encoder.typedValue(literal));
        if (target.isCatchAll)
            union.addTerm(Fields.CATCH_ALL, encoder.catchAllElement(target.hash(), literal));
    }

    private static void addLength(Union union, Target target, int length)
    {
        if (target.dedicated != null)
            union.addLong(target.dedicated.lengths, length);
        if (target.isCatchAll)
            union.addTerm(Fields.CATCH_ALL, TypedValueEncoder.catchAllLength(target.hash(), length));
    }

    private static QueryDescription exists(Target target)
    {
        return QueryDescription.term(Fields.EXISTS, Bytes.wrap(Encodings.pathTerm(target.path)));
    }

    /**
     * @return false when the range has no value at all
     */
    private boolean addRange(Union union, Target target, Operator operator, JsonValue literal)
    {
        DedicatedPath dedicated = target.dedicated;
        switch (literal.kind())
        {
            case NUMBER:
            {
                NumberRange range = new NumberRange(operator, ((NumberValue) literal).canonical());
                if (dedicated != null)
                    union.add(range.on(dedicated.numbers, dedicated.largeLongs));
                if (target.isCatchAll)
                {
                    // two paths can have the same prefix: the points of the other are false candidates
                    byte[] hash = target.hash();
                    Bytes lower = point(Encodings.numberPoint(hash, range.lower));
                    Bytes upper = point(Encodings.numberPoint(hash, range.upper));
                    QueryDescription points = QueryDescription.pointRange(Fields.CATCH_ALL_POINTS, lower, upper);
                    if (range.excludesBound)
                        points = QueryDescription.andNot(points, term(Fields.CATCH_ALL,
                                                                      encoder.catchAllValue(hash, literal)));
                    union.add(points);
                }
                return true;
            }
            case DATE:
            {
                LongRange range = LongRange.of(operator, ((DateValue) literal).millis());
                if (range == null)
                    return false;
                if (dedicated != null)
                    union.add(QueryDescription.longRange(dedicated.dates, range.lower, range.upper));
                if (target.isCatchAll)
                {
                    byte[] hash = target.hash();
                    union.add(QueryDescription.pointRange(Fields.CATCH_ALL_POINTS,
                                                          point(Encodings.datePoint(hash, range.lower)),
                                                          point(Encodings.datePoint(hash, range.upper))));
                }
                return true;
            }
            case STRING:
            case UUID:
            case OBJECT_ID:
            {
                String text = ((TextValue) literal).text();
                boolean isCapped = isCapped(literal);
                if (dedicated != null)
                    union.add(stringRange(dedicated.strings, operator, Encodings.stringTerm(text, maxExactBytes),
                                          isCapped));
                if (target.isCatchAll)
                {
                    byte[] term = encoder.catchAllValue(target.hash(), literal);
                    union.add(catchAllStringRange(target.hash(), operator, term, isCapped));
                }
                return true;
            }
            case BOOLEAN:
            {
                List<Boolean> values = booleans(operator, ((BooleanValue) literal).value());
                if (values.isEmpty())
                    return false;
                if (dedicated != null)
                {
                    for (boolean value : values)
                        union.addTerm(dedicated.booleans, value ? FieldValue.ONE : FieldValue.ZERO);
                }
                if (target.isCatchAll)
                {
                    for (boolean value : values)
                        union.addTerm(Fields.CATCH_ALL, TypedValueEncoder.catchAllBoolean(target.hash(), value));
                }
                return true;
            }
            default:
                throw new IllegalArgumentException("No range on a value of the kind " + literal.kind());
        }
    }

    /**
     * The marks of the documents in which the value at the path may not be indexed, for the operator of the condition.
     *
     * @return {@code null} when the operator reads none
     */
    @Nullable
    private QueryDescription cuts(Filter.Condition condition)
    {
        boolean withBelow;
        switch (condition.operator())
        {
            case EQ:
                // the elements of the array at the path are read too
                withBelow = isScalar(condition.literals().get(0));
                break;
            case IN:
            case ALL:
                withBelow = true;
                break;
            case GT:
            case GTE:
            case LT:
            case LTE:
            case EXISTS:
            case SIZE:
                withBelow = false;
                break;
            default:
                return null;
        }
        List<String> segments = condition.segments();
        // the walk visits no value of more segments, so no mark names a longer path
        int ancestors = Math.min(segments.size() - 1, maxDepth);
        List<Bytes> terms = new ArrayList<>(2 * ancestors + 4);
        StringBuilder ancestor = new StringBuilder();
        for (int i = 0; i <= ancestors; i++)
        {
            if (i > 0)
            {
                if (i > 1)
                    ancestor.append('.');
                ancestor.append(EscapedPaths.escape(segments.get(i - 1)));
            }
            terms.add(cut(Cut.at(ancestor.toString())));
            terms.add(cut(Cut.below(ancestor.toString())));
        }
        if (segments.size() <= maxDepth)
        {
            terms.add(cut(Cut.at(condition.path())));
            if (withBelow)
                terms.add(cut(Cut.below(condition.path())));
        }
        return QueryDescription.terms(Fields.CUTS, terms);
    }

    private QueryDescription idCondition(Filter.Condition condition, IdConditions ids)
    {
        switch (condition.operator())
        {
            case EQ:
            case IN:
            {
                Set<ByteBuffer> keys = ids.keys(condition);
                return keys.isEmpty() ? QueryDescription.noDocument()
                                      : QueryDescription.and(List.of(VALID_DOCUMENTS, keyTerms(keys)));
            }
            case NE:
            case NOT_IN:
            {
                Set<ByteBuffer> keys = ids.keys(condition);
                return keys.isEmpty() ? VALID_DOCUMENTS
                                      : validExcept(excludedKeys(keys, ids.excludedNumbers(condition)));
            }
            case GT:
            case GTE:
            case LT:
            case LTE:
                return idRange(condition.operator(), ids.bound(condition));
            default:
                throw new IllegalArgumentException("No operator " + condition.operator() + " on _id");
        }
    }

    private QueryDescription idRange(Operator operator, IdValue bound)
    {
        switch (bound.kind())
        {
            case STRING:
            {
                byte[] key = bound.utf8();
                return stringRange(Fields.ID_STRING, operator, Encodings.stringTerm(key, maxExactBytes),
                                   key.length >= maxExactBytes);
            }
            case NUMBER:
                return new NumberRange(operator, bound.number()).on(Fields.ID_NUMBER, Fields.ID_LARGE_LONG);
            case BOOLEAN:
            {
                List<Boolean> values = booleans(operator, bound.bool());
                if (values.isEmpty())
                    return QueryDescription.noDocument();
                List<Bytes> terms = new ArrayList<>(values.size());
                for (boolean value : values)
                    terms.add(value ? FieldValue.ONE : FieldValue.ZERO);
                return QueryDescription.terms(Fields.ID_BOOLEAN, terms);
            }
            case DATE:
            {
                LongRange range = LongRange.of(operator, bound.millis());
                return range == null ? QueryDescription.noDocument()
                                     : QueryDescription.longRange(Fields.ID_DATE, range.lower, range.upper);
            }
            default:
                throw new IllegalArgumentException("No range on a key of the kind " + bound.kind());
        }
    }

    private static QueryDescription excludedKeys(Set<ByteBuffer> keys, List<Number> numbers)
    {
        if (numbers.isEmpty())
            return keyTerms(keys);
        Union union = new Union();
        union.add(keyTerms(keys));
        for (Number number : numbers)
            addNumber(union, Fields.ID_NUMBER, Fields.ID_LARGE_LONG, number);
        return union.build();
    }

    private static QueryDescription keyTerms(Set<ByteBuffer> keys)
    {
        List<Bytes> terms = new ArrayList<>(keys.size());
        for (ByteBuffer key : keys)
            terms.add(Bytes.wrap(Encodings.keyTerm(key.duplicate())));
        return QueryDescription.terms(FieldDescription.KEY, terms);
    }

    /**
     * A number in a range, by the bounds of {@link Numbers}: the {@code double} nearest to the bound when it is exact,
     * else an inclusive bound that loses nothing.
     */
    private static final class NumberRange
    {
        private final double lower;
        private final double upper;
        /** For a large {@code long} as an exclusive bound: the values equal to it are left out. */
        private final boolean excludesBound;
        private final long bound;

        private NumberRange(Operator operator, Number canonical)
        {
            double nearest = canonical.doubleValue();
            boolean isLargeLong = Numbers.isLargeLong(canonical);
            boolean isInclusive = operator == Operator.GTE || operator == Operator.LTE;
            // the 512 largest longs are rounded to 2^63, and a large long to a double that others have too
            boolean isRounded = isLargeLong || (canonical instanceof Double && nearest == TWO_TO_63);
            boolean isLower = operator == Operator.GT || operator == Operator.GTE;
            double atBound = isRounded || isInclusive ? nearest
                                                      : isLower ? Math.nextUp(nearest) : Math.nextDown(nearest);
            lower = isLower ? atBound : Double.NEGATIVE_INFINITY;
            upper = isLower ? Double.POSITIVE_INFINITY : atBound;
            excludesBound = isLargeLong && !isInclusive;
            bound = isLargeLong ? canonical.longValue() : 0;
        }

        private QueryDescription on(FieldDescription numbers, FieldDescription largeLongs)
        {
            QueryDescription range = QueryDescription.doubleRange(numbers, lower, upper);
            return excludesBound ? QueryDescription.andNot(range, QueryDescription.longs(largeLongs, List.of(bound)))
                                 : range;
        }
    }

    private static QueryDescription validExcept(QueryDescription accepted)
    {
        return QueryDescription.andNot(VALID_DOCUMENTS, accepted);
    }

    /**
     * @return whether the literal is a string whose term longer strings have too
     */
    private boolean isCapped(JsonValue literal)
    {
        switch (literal.kind())
        {
            case STRING:
            case UUID:
            case OBJECT_ID:
                return Encodings.isCapped(((TextValue) literal).text(), maxExactBytes);
            default:
                return false;
        }
    }

    private static boolean isId(Filter.Condition condition)
    {
        List<String> segments = condition.segments();
        return segments.size() == 1 && segments.get(0).equals(SpecialNames.ID);
    }

    private static boolean hasAllDigitSegment(List<String> segments)
    {
        for (String segment : segments)
        {
            if (EscapedPaths.isAllDigits(segment))
                return true;
        }
        return false;
    }

    /**
     * Whether the value is a scalar that a filter can name: not {@code null}.
     */
    private static boolean isScalar(JsonValue literal)
    {
        return literal.kind() != Kind.NULL && !literal.isContainer();
    }

    /**
     * The value at a dedicated path that equals a number.
     */
    private static void addNumber(Union union, FieldDescription numbers, FieldDescription largeLongs, Number canonical)
    {
        if (canonical instanceof Double && canonical.doubleValue() == TWO_TO_63)
        {
            // the large positive longs are rounded to it too
            union.add(QueryDescription.andNot(QueryDescription.doubles(numbers, List.of(TWO_TO_63)),
                                              QueryDescription.longRange(largeLongs, TWO_TO_53, Long.MAX_VALUE)));
        }
        else if (Numbers.isLargeLong(canonical))
        {
            union.addLong(largeLongs, canonical.longValue());
        }
        else
        {
            union.addDouble(numbers, canonical.doubleValue());
        }
    }

    /**
     * @param isCapped whether longer strings have the term too, so that the bound must be inclusive
     */
    private static QueryDescription stringRange(FieldDescription field,
                                                Operator operator,
                                                byte[] term,
                                                boolean isCapped)
    {
        Bytes bound = Bytes.wrap(term);
        boolean isInclusive = isCapped || operator == Operator.GTE || operator == Operator.LTE;
        boolean isLower = operator == Operator.GT || operator == Operator.GTE;
        return isLower ? QueryDescription.termRange(field, bound, isInclusive, null, false)
                       : QueryDescription.termRange(field, null, false, bound, isInclusive);
    }

    /**
     * Inside the terms of the strings of the path, which come one after the other.
     */
    private static QueryDescription catchAllStringRange(byte[] pathHash,
                                                        Operator operator,
                                                        byte[] term,
                                                        boolean isCapped)
    {
        Bytes bound = Bytes.wrap(term);
        boolean isInclusive = isCapped || operator == Operator.GTE || operator == Operator.LTE;
        boolean isLower = operator == Operator.GT || operator == Operator.GTE;
        return isLower ? QueryDescription.termRange(Fields.CATCH_ALL, bound, isInclusive,
                                                    Bytes.wrap(TypedValueEncoder.catchAllStringsEnd(pathHash)), false)
                       : QueryDescription.termRange(Fields.CATCH_ALL,
                                                    Bytes.wrap(TypedValueEncoder.catchAllStringsStart(pathHash)), true,
                                                    bound, isInclusive);
    }

    /**
     * The documents with a string that begins with a literal. When the literal is at least as long as the strings in
     * the terms, they are those with a string that has its term.
     *
     * @param prefix the bytes before a string in the terms of the strings
     */
    @VisibleForTesting
    static QueryDescription stringsFrom(FieldDescription field, byte[] prefix, String literal, int maxExactBytes)
    {
        byte[] string = Encodings.stringTerm(literal, maxExactBytes);
        byte[] start = Arrays.copyOf(prefix, prefix.length + string.length);
        System.arraycopy(string, 0, start, prefix.length, string.length);
        return QueryDescription.termsFrom(field, Bytes.wrap(start));
    }

    /**
     * @return the booleans in the range, false before true
     */
    private static List<Boolean> booleans(Operator operator, boolean bound)
    {
        List<Boolean> values = new ArrayList<>(2);
        for (boolean value : new boolean[]{ false, true })
        {
            int order = Boolean.compare(value, bound);
            if (operator == Operator.GT ? order > 0
                                        : operator == Operator.GTE ? order >= 0
                                                                   : operator == Operator.LT ? order < 0 : order <= 0)
                values.add(value);
        }
        return values;
    }

    private static Bytes cut(Cut cut)
    {
        return Bytes.wrap(Encodings.cutTerm(cut));
    }

    private static Bytes point(byte[] point)
    {
        return Bytes.wrap(point);
    }

    private static QueryDescription term(FieldDescription field, byte[] term)
    {
        return QueryDescription.term(field, Bytes.wrap(term));
    }

    /**
     * An inclusive range of {@code long}s.
     */
    private static final class LongRange
    {
        private final long lower;
        private final long upper;

        private LongRange(long lower, long upper)
        {
            this.lower = lower;
            this.upper = upper;
        }

        /**
         * @return {@code null} when no value is in the range: above {@code Long.MAX_VALUE} or below
         * {@code Long.MIN_VALUE}
         */
        @Nullable
        private static LongRange of(Operator operator, long bound)
        {
            switch (operator)
            {
                case GT:
                    return bound == Long.MAX_VALUE ? null : new LongRange(bound + 1, Long.MAX_VALUE);
                case GTE:
                    return new LongRange(bound, Long.MAX_VALUE);
                case LT:
                    return bound == Long.MIN_VALUE ? null : new LongRange(Long.MIN_VALUE, bound - 1);
                case LTE:
                    return new LongRange(Long.MIN_VALUE, bound);
                default:
                    throw new IllegalArgumentException("Not a range: " + operator);
            }
        }
    }

    /**
     * A disjunction in which the values of one field are one set query.
     */
    private static final class Union
    {
        private final Map<FieldDescription, List<Bytes>> terms = new LinkedHashMap<>();
        private final Map<FieldDescription, List<Long>> longs = new LinkedHashMap<>();
        private final Map<FieldDescription, List<Double>> doubles = new LinkedHashMap<>();
        /** Equal queries, such as those of 2^63 written in several ways, are one member. */
        private final Set<QueryDescription> others = new LinkedHashSet<>();

        private void addTerm(FieldDescription field, byte[] term)
        {
            addTerm(field, Bytes.wrap(term));
        }

        private void addTerm(FieldDescription field, Bytes term)
        {
            terms.computeIfAbsent(field, f -> new ArrayList<>()).add(term);
        }

        private void addLong(FieldDescription field, long value)
        {
            longs.computeIfAbsent(field, f -> new ArrayList<>()).add(value);
        }

        private void addDouble(FieldDescription field, double value)
        {
            doubles.computeIfAbsent(field, f -> new ArrayList<>()).add(value);
        }

        private void add(QueryDescription query)
        {
            others.add(query);
        }

        private boolean isEmpty()
        {
            return terms.isEmpty() && longs.isEmpty() && doubles.isEmpty() && others.isEmpty();
        }

        private QueryDescription build()
        {
            List<QueryDescription> members = new ArrayList<>();
            for (Map.Entry<FieldDescription, List<Bytes>> entry : terms.entrySet())
                members.add(QueryDescription.terms(entry.getKey(), entry.getValue()));
            for (Map.Entry<FieldDescription, List<Long>> entry : longs.entrySet())
                members.add(QueryDescription.longs(entry.getKey(), entry.getValue()));
            for (Map.Entry<FieldDescription, List<Double>> entry : doubles.entrySet())
                members.add(QueryDescription.doubles(entry.getKey(), entry.getValue()));
            members.addAll(others);
            if (members.isEmpty())
                return QueryDescription.noDocument();
            return members.size() == 1 ? members.get(0) : QueryDescription.or(members);
        }
    }
}
