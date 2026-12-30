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
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReferenceArray;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.engine.Bytes;
import org.apache.cassandra.index.json.engine.FieldDescription;
import org.apache.cassandra.index.json.engine.FieldValue;
import org.apache.cassandra.index.json.engine.QueryDescription;
import org.apache.cassandra.index.json.engine.WildcardPattern;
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
import org.apache.cassandra.index.json.query.Operator;
import org.apache.cassandra.index.json.query.TextIndex;
import org.apache.cassandra.index.json.query.TextQuery;

/**
 * Makes the description of the query of a filter, in the fields that {@link DocumentBuilder} writes. Its candidates
 * contain every document whose JSON the matcher accepts; the matcher decides on the others.
 * <p>
 * The candidates of an operator on a path read the dedicated fields of the path, the catch-all ones, or both, by the
 * set of dedicated paths of the shard. A positive operator also takes the documents in which the value at the path may
 * not be indexed, by their marks; a negation takes every valid document but those that a field present shows to be
 * accepted by the operator. The documents that every query must look at are added once, at the root.
 * <p>
 * Some candidates are {@link PreparedQuery#bindUndecided undecided}: only the row tells whether they match.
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
     * and their rows are read apart. They have no indexed text either, whatever analyzers there are.
     */
    public static final QueryDescription UNSORTED_DOCUMENTS;
    /** Those of {@link #UNSORTED_DOCUMENTS} without the sort key of {@code _id}. The documents not parsed have it. */
    public static final QueryDescription DOCUMENTS_WITHOUT_ID =
    QueryDescription.andNot(RECHECKED_DOCUMENTS, VALID_DOCUMENTS);

    /** The documents that a filter can match and that are none of {@link #UNSORTED_DOCUMENTS}. */
    static final QueryDescription SORTABLE_DOCUMENTS;
    /** Those that a filter can match and that are none of {@link #DOCUMENTS_WITHOUT_ID}. */
    static final QueryDescription DOCUMENTS_WITH_ID = VALID_DOCUMENTS;

    private static final Bytes CUT_AT_ROOT = cut(Cut.AT_ROOT);

    static
    {
        QueryDescription notParsed = QueryDescription.term(Fields.CUTS, CUT_AT_ROOT);
        UNSORTED_DOCUMENTS = QueryDescription.or(List.of(notParsed, DOCUMENTS_WITHOUT_ID));
        SORTABLE_DOCUMENTS = QueryDescription.andNot(VALID_DOCUMENTS, notParsed);
    }

    /** Whatever their other fields say. */
    private static final QueryDescription NEVER_DECIDED =
    QueryDescription.or(List.of(RECHECKED_DOCUMENTS, QueryDescription.term(Fields.CUTS, CUT_AT_ROOT)));

    /** The ways a shard can hold the values of a path, as indexes of {@link PathNode#queries}. */
    private static final int CATCH_ALL = 0;
    private static final int DEDICATED = 1;
    private static final int BOTH = 2;
    private static final int WAYS = 3;

    private final int maxExactBytes;
    private final int maxDepth;
    private final Set<String> valuePaths;
    private final TypedValueEncoder encoder;

    public QueryBuilder(DocumentSettings settings)
    {
        this.maxExactBytes = settings.maxExactBytes;
        this.maxDepth = settings.limits.maxDepth;
        this.valuePaths = settings.valuePaths;
        this.encoder = new TypedValueEncoder(settings.maxExactBytes);
    }

    /**
     * @return the documents with a text that is indexed in part, for the path index with this nonce
     */
    public static QueryDescription documentsWithCutText(String nonce)
    {
        return QueryDescription.term(Fields.CUTS, DocumentSettings.analysisCut(nonce));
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
     * three kinds of shard, and twice as much once {@link #bindUndecided} is used.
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
            QueryDescription accepted = filter.bind(paths, true);
            return withRechecked ? QueryDescription.or(List.of(accepted, RECHECKED_DOCUMENTS)) : accepted;
        }

        /**
         * The documents of {@link #bind}, for a search whose matches the matcher verifies. The members of conjunctions
         * that read patterns may be left out of it, but for one member of each.
         *
         * @param paths as for {@link #bind}
         */
        public QueryDescription bindForMatcher(DedicatedPaths paths)
        {
            QueryDescription accepted = filter.bind(paths, true);
            if (!readsPattern(accepted))
                return bind(paths);
            QueryDescription marked = withPatternsToLeaveOut(accepted);
            // the disjunction of the documents that match and of those that every query must look at
            if (!(accepted instanceof QueryDescription.And))
                marked = conjunction(List.of(marked));
            return QueryDescription.or(List.of(marked, RECHECKED_DOCUMENTS));
        }

        private static boolean readsPattern(QueryDescription query)
        {
            if (query instanceof QueryDescription.AndNot)
            {
                QueryDescription.AndNot andNot = (QueryDescription.AndNot) query;
                return readsPattern(andNot.included()) || readsPattern(andNot.excluded());
            }
            List<QueryDescription> members = query instanceof QueryDescription.And
                                             ? ((QueryDescription.And) query).members()
                                             : query instanceof QueryDescription.Or
                                               ? ((QueryDescription.Or) query).members()
                                               : List.of();
            for (QueryDescription member : members)
            {
                if (readsPattern(member))
                    return true;
            }
            return query instanceof QueryDescription.Wildcard;
        }

        private static QueryDescription withPatternsToLeaveOut(QueryDescription query)
        {
            boolean isAnd = query instanceof QueryDescription.And;
            if (!isAnd && !(query instanceof QueryDescription.Or))
                return query;
            List<QueryDescription> members = isAnd ? ((QueryDescription.And) query).members()
                                                   : ((QueryDescription.Or) query).members();
            List<QueryDescription> marked = new ArrayList<>(members.size());
            for (QueryDescription member : members)
                marked.add(withPatternsToLeaveOut(member));
            return isAnd ? conjunction(marked) : QueryDescription.or(marked);
        }

        /**
         * With the valid documents as one more member when the others may all be left out.
         */
        private static QueryDescription conjunction(List<QueryDescription> members)
        {
            BitSet mayBeLeftOut = new BitSet();
            for (int i = 0; i < members.size(); i++)
                mayBeLeftOut.set(i, readsPattern(members.get(i)));
            if (mayBeLeftOut.cardinality() == members.size())
            {
                members = new ArrayList<>(members);
                members.add(VALID_DOCUMENTS);
            }
            return QueryDescription.and(members, mayBeLeftOut);
        }

        /**
         * The documents of {@link #bind} for which the index does not have what the filter asks: those that every query
         * must look at, those that were not parsed, and those that match or not by a value that was cut, by a long
         * string, of which the index has the first bytes, or by the members of an object that is not at a value path.
         * For a pattern it finds the documents by its terms. The matcher accepts the others, but for a number or a
         * date at a path whose hash starts as that of the path in the filter.
         *
         * @param paths as for {@link #bind}
         */
        public QueryDescription bindUndecided(DedicatedPaths paths)
        {
            if (!withRechecked)
                return QueryDescription.noDocument();
            Union union = new Union();
            union.add(RECHECKED_DOCUMENTS);
            union.addTerm(Fields.CUTS, CUT_AT_ROOT);
            filter.addMarked(union, paths);
            QueryDescription marked = union.build();
            // they are few in general, so the search starts from them
            QueryDescription candidates = QueryDescription.and(List.of(marked, bind(paths)));
            QueryDescription decided = QueryDescription.andNot(filter.bind(paths, false), NEVER_DECIDED);
            return QueryDescription.andNot(candidates, decided);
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
                return conjunction(((Filter.Group) filter).members(), ids);
            case OR:
            {
                List<Filter> members = ((Filter.Group) filter).members();
                List<Node> nodes = new ArrayList<>(members.size());
                for (Filter member : members)
                    nodes.add(node(member, ids));
                return new Group(false, nodes);
            }
            case CONDITION:
            {
                Filter.Condition condition = (Filter.Condition) filter;
                if (condition.operator().isText())
                    return textNode(condition);
                return isId(condition) ? idNode(condition, ids)
                                       : new PathNode(Collections.singletonList(condition));
            }
            default:
                throw new IllegalArgumentException("A constant inside a filter: " + filter);
        }
    }

    /**
     * The ranges on one path with bounds of one type are one range, the intersection of theirs. No match is lost: a
     * document has one value at a path, and a range compares that value and never the elements of an array, so what
     * all of them accept is one value that is in each. Bounds of two types stay apart.
     */
    private Node conjunction(List<Filter> members, IdConditions ids)
    {
        List<Node> nodes = new ArrayList<>(members.size());
        // by path and type; the position of the first one is kept
        Map<List<Object>, List<Filter.Condition>> ranges = new HashMap<>();
        Map<List<Object>, Integer> positions = new HashMap<>();
        for (Filter member : members)
        {
            if (!isRange(member))
            {
                nodes.add(node(member, ids));
                continue;
            }
            Filter.Condition condition = (Filter.Condition) member;
            List<Object> key = List.of(condition.path(), boundType(condition, ids));
            List<Filter.Condition> same = ranges.computeIfAbsent(key, k -> new ArrayList<>(2));
            same.add(condition);
            if (same.size() == 1)
            {
                positions.put(key, nodes.size());
                nodes.add(null);
            }
        }
        for (Map.Entry<List<Object>, List<Filter.Condition>> entry : ranges.entrySet())
        {
            List<Filter.Condition> same = entry.getValue();
            nodes.set(positions.get(entry.getKey()), isId(same.get(0)) ? idRange(same, ids) : new PathNode(same));
        }
        return nodes.size() == 1 ? nodes.get(0) : new Group(true, nodes);
    }

    private static boolean isRange(Filter filter)
    {
        if (filter.kind() != Filter.Kind.CONDITION)
            return false;
        switch (((Filter.Condition) filter).operator())
        {
            case GT:
            case GTE:
            case LT:
            case LTE:
                return true;
            default:
                return false;
        }
    }

    /**
     * @return what tells the types of the bounds of ranges apart
     */
    private static Object boundType(Filter.Condition condition, IdConditions ids)
    {
        if (isId(condition))
            return ids.bound(condition).kind();
        Kind kind = condition.literals().get(0).kind();
        return kind == Kind.UUID || kind == Kind.OBJECT_ID ? Kind.STRING : kind;
    }

    /**
     * The documents with every word, where a word with alternatives is found by any of them. Of a document whose
     * analysis was cut only the tokens that it has are certain.
     */
    private static Node textNode(Filter.Condition condition)
    {
        TextQuery text = condition.text();
        boolean isNegated = condition.operator() == Operator.NOT_MATCH;
        if (text.words().isEmpty())
            return new Fixed(isNegated ? VALID_DOCUMENTS : QueryDescription.noDocument());

        String nonce = text.index().nonce();
        boolean isByPath = text.path() != TextIndex.EVERY_PATH;
        FieldDescription field = isByPath ? Fields.textByPath(nonce) : Fields.text(nonce);
        List<QueryDescription> words = new ArrayList<>(text.words().size());
        for (Set<Bytes> word : text.words())
        {
            List<Bytes> terms = new ArrayList<>(word.size());
            for (Bytes token : word)
                terms.add(isByPath ? Bytes.wrap(Encodings.pathTokenTerm(text.path(), token.array())) : token);
            words.add(QueryDescription.terms(field, terms));
        }
        QueryDescription found = words.size() == 1 ? words.get(0) : QueryDescription.and(words);
        Bytes analysisCut = DocumentSettings.analysisCut(nonce);
        QueryDescription cut = QueryDescription.term(Fields.CUTS, analysisCut);
        if (isNegated)
            return new Fixed(validExcept(found), validExcept(QueryDescription.or(List.of(found, cut))), cut);
        QueryDescription notAnalyzed = QueryDescription.terms(Fields.CUTS, List.of(CUT_AT_ROOT, analysisCut));
        return new Fixed(QueryDescription.or(List.of(found, notAnalyzed)), found, cut);
    }

    private abstract static class Node
    {
        /**
         * @param withUndecided whether the documents are among them that match or not by a value of which the index may
         * not have all
         */
        abstract QueryDescription bind(DedicatedPaths paths, boolean withUndecided);

        /** Adds those documents, and maybe others. */
        abstract void addMarked(Union union, DedicatedPaths paths);
    }

    /**
     * A query that is the same in every shard.
     */
    private static final class Fixed extends Node
    {
        private final QueryDescription query;
        /** The same without the undecided documents. */
        private final QueryDescription decided;
        /** {@code null} when all are decided. */
        @Nullable
        private final QueryDescription marked;

        private Fixed(QueryDescription query)
        {
            this(query, query, null);
        }

        private Fixed(QueryDescription query, QueryDescription decided, @Nullable QueryDescription marked)
        {
            this.query = query;
            this.decided = decided;
            this.marked = marked;
        }

        @Override
        QueryDescription bind(DedicatedPaths paths, boolean withUndecided)
        {
            return withUndecided ? query : decided;
        }

        @Override
        void addMarked(Union union, DedicatedPaths paths)
        {
            if (marked != null)
                union.add(marked);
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
        QueryDescription bind(DedicatedPaths paths, boolean withUndecided)
        {
            List<QueryDescription> queries = new ArrayList<>(members.size());
            for (Node member : members)
                queries.add(member.bind(paths, withUndecided));
            return isAnd ? QueryDescription.and(queries) : QueryDescription.or(queries);
        }

        @Override
        void addMarked(Union union, DedicatedPaths paths)
        {
            for (Node member : members)
                member.addMarked(union, paths);
        }
    }

    /**
     * A condition on a path, or several ranges with bounds of one type: its query for each way a shard holds the path,
     * made at the first shard that needs it. The query depends on the dedicated path only through
     * {@link DedicatedPath#isBoth}: an attribute that changes it must become part of the key of {@link #queries}.
     */
    private final class PathNode extends Node
    {
        /** The first of {@link #conditions}. */
        private final Filter.Condition condition;
        /** More than one only when all are ranges. */
        private final List<Filter.Condition> conditions;
        /** Whether a shard can have the path among its dedicated ones. */
        private final boolean mayBeDedicated;
        private final List<Bytes> cuts;
        /** Then the same without the undecided documents. */
        private final AtomicReferenceArray<QueryDescription> queries = new AtomicReferenceArray<>(2 * WAYS);
        private volatile byte[] hash;

        private PathNode(List<Filter.Condition> conditions)
        {
            this.condition = conditions.get(0);
            this.conditions = conditions;
            // as in the document builder: such a path is never dedicated
            this.mayBeDedicated = !hasAllDigitSegment(condition.segments());
            this.cuts = cuts(condition);
        }

        @Override
        void addMarked(Union union, DedicatedPaths paths)
        {
            for (Bytes cut : cuts)
                union.addTerm(Fields.CUTS, cut);
            Target target = new Target(this, dedicated(paths), true);
            if (condition.operator().isPattern())
            {
                addMatches(union, target, false);
                return;
            }
            if (condition.operator().isHasValue())
            {
                if (!valuePaths.contains(condition.path()))
                    union.add(exists(target));
                return;
            }
            for (Filter.Condition condition : conditions)
            {
                for (JsonValue literal : condition.literals())
                {
                    if (isCapped(literal))
                        addEquality(union, target, literal, true);
                }
            }
        }

        @Nullable
        private DedicatedPath dedicated(DedicatedPaths paths)
        {
            return mayBeDedicated ? paths.find(condition.path()) : null;
        }

        @Override
        QueryDescription bind(DedicatedPaths paths, boolean withUndecided)
        {
            DedicatedPath dedicated = dedicated(paths);
            int way = (dedicated == null ? CATCH_ALL : dedicated.isBoth() ? BOTH : DEDICATED)
                      + (withUndecided ? 0 : WAYS);
            QueryDescription query = queries.get(way);
            if (query == null)
            {
                query = condition(new Target(this, dedicated, withUndecided));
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
        private final boolean withUndecided;

        private Target(PathNode node, @Nullable DedicatedPath dedicated, boolean withUndecided)
        {
            this.withUndecided = withUndecided;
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
            return QueryDescription.terms(Fields.CUTS, node.cuts);
        }

        private void addCuts(Union union)
        {
            if (withUndecided)
                union.add(cuts());
        }

        /** The documents that a positive operator accepts. */
        private QueryDescription accepted(QueryDescription shown)
        {
            return withUndecided ? QueryDescription.or(List.of(shown, cuts())) : shown;
        }

        /** The documents that a negation accepts: it needs no mark to take those that may not have the value. */
        private QueryDescription validExcept(QueryDescription excluded)
        {
            return withoutCut(QueryDescription.andNot(VALID_DOCUMENTS, excluded));
        }

        private QueryDescription validDocuments()
        {
            return withoutCut(VALID_DOCUMENTS);
        }

        private QueryDescription withoutCut(QueryDescription valid)
        {
            return withUndecided ? valid : QueryDescription.andNot(valid, cuts());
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
                if (target.withUndecided || !isCapped(literals.get(0)))
                    addEquality(union, target, literals.get(0), false);
                target.addCuts(union);
                return union.build();
            }
            case IN:
            {
                Union union = new Union();
                for (JsonValue literal : literals)
                {
                    if (target.withUndecided || !isCapped(literal))
                        addEquality(union, target, literal, true);
                }
                target.addCuts(union);
                return union.build();
            }
            case ALL:
                if (!target.withUndecided && isAnyCapped(literals))
                    return QueryDescription.noDocument();
                return target.accepted(all(target, literals));
            case GT:
            case GTE:
            case LT:
            case LTE:
            {
                Union union = new Union();
                if (!addRange(union, target, target.node.conditions))
                    return QueryDescription.noDocument();
                target.addCuts(union);
                return union.build();
            }
            case EXISTS:
                return target.accepted(exists(target));
            case SIZE:
            {
                if (condition.size() > Integer.MAX_VALUE)
                    return QueryDescription.noDocument();
                Union union = new Union();
                addLength(union, target, (int) condition.size());
                target.addCuts(union);
                return union.build();
            }
            case NE:
            {
                // a capped string is not certain, so it excludes nothing; those that have it are undecided
                JsonValue literal = literals.get(0);
                if (target.withUndecided && isCapped(literal))
                    return target.validDocuments();
                Union union = new Union();
                addEquality(union, target, literal, false);
                return target.validExcept(union.build());
            }
            case NOT_IN:
            {
                Union union = new Union();
                for (JsonValue literal : literals)
                {
                    if (!target.withUndecided || !isCapped(literal))
                        addEquality(union, target, literal, true);
                }
                return union.isEmpty() ? target.validDocuments() : target.validExcept(union.build());
            }
            case NOT_ALL:
                if (target.withUndecided && isAnyCapped(literals))
                    return target.validDocuments();
                return target.validExcept(all(target, literals));
            case NOT_EXISTS:
                return target.validExcept(exists(target));
            case WILDCARD:
            {
                Union union = new Union();
                addMatches(union, target, !target.withUndecided);
                target.addCuts(union);
                return union.build();
            }
            case NOT_WILDCARD:
            {
                Union union = new Union();
                addMatches(union, target, target.withUndecided);
                return union.isEmpty() ? target.validDocuments() : target.validExcept(union.build());
            }
            case HAS_VALUE:
            {
                Union union = new Union();
                if (valuePaths.contains(target.path))
                    addMember(union, target, literals.get(0));
                else if (target.withUndecided)
                    union.add(exists(target));
                target.addCuts(union);
                return union.build();
            }
            case NOT_HAS_VALUE:
            {
                if (!valuePaths.contains(target.path))
                    return target.withUndecided ? target.validDocuments() : target.validExcept(exists(target));
                Union union = new Union();
                addMember(union, target, literals.get(0));
                return target.validExcept(union.build());
            }
            case NOT_SIZE:
            {
                if (condition.size() > Integer.MAX_VALUE)
                    return target.validDocuments();
                Union union = new Union();
                addLength(union, target, (int) condition.size());
                return target.validExcept(union.build());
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

    private void addMember(Union union, Target target, JsonValue literal)
    {
        union.addTerm(Fields.CATCH_ALL, encoder.memberValue(target.hash(), literal));
    }

    private void addElement(Union union, Target target, JsonValue literal)
    {
        if (target.dedicated != null)
            union.addTerm(target.dedicated.elements, encoder.typedValue(literal));
        if (target.isCatchAll)
            union.addTerm(Fields.CATCH_ALL, encoder.catchAllElement(target.hash(), literal));
    }

    /**
     * The strings that the pattern of the condition matches, as values and as elements.
     *
     * @param certain whether to leave out the strings of which a term has only the beginning, when it does not tell
     * whether they match, rather than to take those that can match
     */
    private void addMatches(Union union, Target target, boolean certain)
    {
        if (target.dedicated != null)
        {
            addMatches(union, target, target.dedicated.strings, new byte[0], certain);
            addMatches(union, target, target.dedicated.elements, TypedValueEncoder.stringsStart(), certain);
        }
        if (target.isCatchAll)
        {
            addMatches(union, target, Fields.CATCH_ALL, TypedValueEncoder.catchAllStringsStart(target.hash()), certain);
            addMatches(union, target, Fields.CATCH_ALL, TypedValueEncoder.catchAllStringElementsStart(target.hash()),
                       certain);
        }
    }

    /**
     * @param prefix the bytes before a string in the terms of the strings
     */
    private void addMatches(Union union, Target target, FieldDescription field, byte[] prefix, boolean certain)
    {
        WildcardPattern pattern = target.condition.pattern();
        if (!pattern.isPrefix())
        {
            union.add(QueryDescription.wildcard(field, Bytes.wrap(prefix), pattern, maxExactBytes, certain));
            return;
        }
        // a string that begins with the whole literal matches, also when its term has only its beginning
        Bytes literal = pattern.literalStart();
        if (!certain || literal.length() <= maxExactBytes)
            union.add(stringsFrom(field, prefix, new String(literal.array(), StandardCharsets.UTF_8), maxExactBytes));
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
     * The values in all the ranges.
     *
     * @param ranges with bounds of one type
     * @return false when there is no value in all of them
     */
    private boolean addRange(Union union, Target target, List<Filter.Condition> ranges)
    {
        DedicatedPath dedicated = target.dedicated;
        switch (ranges.get(0).literals().get(0).kind())
        {
            case NUMBER:
            {
                NumberRange range = new NumberRange();
                for (Filter.Condition condition : ranges)
                    range.restrict(condition.operator(), ((NumberValue) condition.literals().get(0)).canonical());
                if (range.isEmpty())
                    return false;
                if (dedicated != null)
                    union.add(range.on(dedicated.numbers, dedicated.largeLongs));
                if (target.isCatchAll)
                    union.add(range.onCatchAll(target.hash()));
                return true;
            }
            case DATE:
            {
                LongRange range = new LongRange();
                for (Filter.Condition condition : ranges)
                    range.restrict(condition.operator(), ((DateValue) condition.literals().get(0)).millis());
                if (range.isEmpty())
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
                TermRange range = new TermRange(null, null, target.withUndecided);
                for (Filter.Condition condition : ranges)
                {
                    JsonValue literal = condition.literals().get(0);
                    range.restrict(condition.operator(),
                                   Encodings.stringTerm(((TextValue) literal).text(), maxExactBytes),
                                   isCapped(literal));
                }
                if (range.isEmpty())
                    return false;
                if (dedicated != null)
                    union.add(range.on(dedicated.strings));
                if (target.isCatchAll)
                {
                    // inside the terms of the strings of the path, which come one after the other
                    byte[] hash = target.hash();
                    TermRange terms = new TermRange(TypedValueEncoder.catchAllStringsStart(hash),
                                                    TypedValueEncoder.catchAllStringsEnd(hash),
                                                    target.withUndecided);
                    for (Filter.Condition condition : ranges)
                    {
                        JsonValue literal = condition.literals().get(0);
                        terms.restrict(condition.operator(), encoder.catchAllValue(hash, literal), isCapped(literal));
                    }
                    union.add(terms.on(Fields.CATCH_ALL));
                }
                return true;
            }
            case BOOLEAN:
            {
                List<Boolean> values = booleans();
                for (Filter.Condition condition : ranges)
                    restrict(values, condition.operator(), ((BooleanValue) condition.literals().get(0)).value());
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
                throw new IllegalArgumentException("No range on a value of the kind "
                                                   + ranges.get(0).literals().get(0).kind());
        }
    }

    /**
     * The marks of the documents in which the value at the path may not be indexed, for the operator of the condition
     * or the one that it negates.
     */
    private List<Bytes> cuts(Filter.Condition condition)
    {
        boolean withBelow;
        switch (condition.operator())
        {
            case EQ:
            case NE:
                // the elements of the array at the path are read too
                withBelow = isScalar(condition.literals().get(0));
                break;
            case IN:
            case NOT_IN:
            case ALL:
            case NOT_ALL:
            case WILDCARD:
            case NOT_WILDCARD:
                withBelow = true;
                break;
            case HAS_VALUE:
            case NOT_HAS_VALUE:
                // the members of the object
                withBelow = valuePaths.contains(condition.path());
                break;
            case GT:
            case GTE:
            case LT:
            case LTE:
            case EXISTS:
            case NOT_EXISTS:
            case SIZE:
            case NOT_SIZE:
                withBelow = false;
                break;
            default:
                throw new IllegalArgumentException("Unknown operator " + condition.operator());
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
        return terms;
    }

    private Node idNode(Filter.Condition condition, IdConditions ids)
    {
        switch (condition.operator())
        {
            case EQ:
            case IN:
            {
                Set<ByteBuffer> keys = ids.keys(condition);
                return new Fixed(keys.isEmpty() ? QueryDescription.noDocument()
                                                : QueryDescription.and(List.of(VALID_DOCUMENTS, keyTerms(keys))));
            }
            case NE:
            case NOT_IN:
            {
                Set<ByteBuffer> keys = ids.keys(condition);
                return new Fixed(keys.isEmpty() ? VALID_DOCUMENTS
                                                : validExcept(excludedKeys(keys, ids.excludedNumbers(condition))));
            }
            case GT:
            case GTE:
            case LT:
            case LTE:
                return idRange(Collections.singletonList(condition), ids);
            default:
                throw new IllegalArgumentException("No operator " + condition.operator() + " on _id");
        }
    }

    /**
     * The keys in all the ranges.
     *
     * @param ranges with bounds of one type
     */
    private Node idRange(List<Filter.Condition> ranges, IdConditions ids)
    {
        QueryDescription query = idRange(ranges, ids, true);
        if (ids.bound(ranges.get(0)).kind() != Kind.STRING)
            return new Fixed(query);
        List<Bytes> capped = new ArrayList<>(ranges.size());
        for (Filter.Condition condition : ranges)
        {
            byte[] key = ids.bound(condition).utf8();
            if (key.length >= maxExactBytes)
                capped.add(Bytes.wrap(Encodings.stringTerm(key, maxExactBytes)));
        }
        return capped.isEmpty() ? new Fixed(query)
                                : new Fixed(query, idRange(ranges, ids, false),
                                            QueryDescription.terms(Fields.ID_STRING, capped));
    }

    private QueryDescription idRange(List<Filter.Condition> ranges, IdConditions ids, boolean withUndecided)
    {
        Kind kind = ids.bound(ranges.get(0)).kind();
        switch (kind)
        {
            case STRING:
            {
                TermRange range = new TermRange(null, null, withUndecided);
                for (Filter.Condition condition : ranges)
                {
                    byte[] key = ids.bound(condition).utf8();
                    range.restrict(condition.operator(), Encodings.stringTerm(key, maxExactBytes),
                                   key.length >= maxExactBytes);
                }
                return range.isEmpty() ? QueryDescription.noDocument() : range.on(Fields.ID_STRING);
            }
            case NUMBER:
            {
                NumberRange range = new NumberRange();
                for (Filter.Condition condition : ranges)
                    range.restrict(condition.operator(), ids.bound(condition).number());
                return range.isEmpty() ? QueryDescription.noDocument()
                                       : range.on(Fields.ID_NUMBER, Fields.ID_LARGE_LONG);
            }
            case BOOLEAN:
            {
                List<Boolean> values = booleans();
                for (Filter.Condition condition : ranges)
                    restrict(values, condition.operator(), ids.bound(condition).bool());
                if (values.isEmpty())
                    return QueryDescription.noDocument();
                List<Bytes> terms = new ArrayList<>(values.size());
                for (boolean value : values)
                    terms.add(value ? FieldValue.ONE : FieldValue.ZERO);
                return QueryDescription.terms(Fields.ID_BOOLEAN, terms);
            }
            case DATE:
            {
                LongRange range = new LongRange();
                for (Filter.Condition condition : ranges)
                    range.restrict(condition.operator(), ids.bound(condition).millis());
                return range.isEmpty() ? QueryDescription.noDocument()
                                       : QueryDescription.longRange(Fields.ID_DATE, range.lower, range.upper);
            }
            default:
                throw new IllegalArgumentException("No range on a key of the kind " + kind);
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
     * The numbers in one or more ranges. The index has the nearest {@code double} of each, and the large
     * {@code long}s, which can share it, apart. So a bound that is one of those takes in all that have its nearest
     * {@code double}, and those outside are left out by their exact value.
     */
    private static final class NumberRange
    {
        /** The query of the {@code long}s between two, both included. */
        private interface Longs
        {
            QueryDescription between(long first, long last);
        }

        /** The tightest bounds, {@code null} when there is none. */
        @Nullable
        private Number lower;
        private boolean lowerInclusive;
        @Nullable
        private Number upper;
        private boolean upperInclusive;

        private void restrict(Operator operator, Number canonical)
        {
            boolean isInclusive = operator == Operator.GTE || operator == Operator.LTE;
            if (operator == Operator.GT || operator == Operator.GTE)
            {
                int order = lower == null ? 1 : Numbers.compare(canonical, lower);
                lowerInclusive = order > 0 ? isInclusive : lowerInclusive && (isInclusive || order < 0);
                lower = order > 0 ? canonical : lower;
            }
            else
            {
                int order = upper == null ? -1 : Numbers.compare(canonical, upper);
                upperInclusive = order < 0 ? isInclusive : upperInclusive && (isInclusive || order > 0);
                upper = order < 0 ? canonical : upper;
            }
        }

        /** The {@code double} of the first values. */
        private double first()
        {
            if (lower == null)
                return Double.NEGATIVE_INFINITY;
            double nearest = lower.doubleValue();
            return lowerInclusive || Numbers.isLargeLong(lower) ? nearest : Math.nextUp(nearest);
        }

        /** The {@code double} of the last values, but for the {@code long}s that are rounded to 2^63. */
        private double last()
        {
            if (upper == null)
                return Double.POSITIVE_INFINITY;
            double nearest = upper.doubleValue();
            boolean isWhole = (upperInclusive || Numbers.isLargeLong(upper)) && !endsBeforeTwoTo63();
            return isWhole ? nearest : Math.nextDown(nearest);
        }

        /** Whether the range ends among the {@code long}s that are rounded to 2^63, or after them and before 2^63. */
        private boolean endsBeforeTwoTo63()
        {
            return upper != null && upper.doubleValue() == TWO_TO_63 && (upper instanceof Long || !upperInclusive);
        }

        private boolean isEmpty()
        {
            if (lower == null || upper == null)
                return false;
            int order = Numbers.compare(lower, upper);
            return order > 0 || order == 0 && !(lowerInclusive && upperInclusive)
                   || first() > last() && !endsBeforeTwoTo63();
        }

        private QueryDescription on(FieldDescription numbers, FieldDescription largeLongs)
        {
            return with(first() > last() ? null : QueryDescription.doubleRange(numbers, first(), last()),
                        (first, last) -> QueryDescription.longRange(largeLongs, first, last));
        }

        /** Two paths can have the same prefix: the points of the other are false candidates. */
        private QueryDescription onCatchAll(byte[] hash)
        {
            QueryDescription points =
                first() > last() ? null
                                 : QueryDescription.pointRange(Fields.CATCH_ALL_POINTS,
                                                               point(Encodings.numberPoint(hash, first())),
                                                               point(Encodings.numberPoint(hash, last())));
            return with(points, (first, last) -> {
                Bytes firstTerm = Bytes.wrap(TypedValueEncoder.catchAllLong(hash, first));
                Bytes lastTerm = Bytes.wrap(TypedValueEncoder.catchAllLong(hash, last));
                return QueryDescription.termRange(Fields.CATCH_ALL, firstTerm, true, lastTerm, true);
            });
        }

        /**
         * @param doubles the query of the nearest {@code double}s, null for none
         */
        private QueryDescription with(@Nullable QueryDescription doubles, Longs longs)
        {
            Union inside = new Union();
            if (doubles != null)
                inside.add(doubles);
            Union outside = new Union();
            if (lower != null && (Numbers.isLargeLong(lower) || isTwoTo63(lower) && lowerInclusive))
            {
                long first = Numbers.firstRoundedTo(lower.doubleValue());
                long bound = lower.longValue();
                if (!lowerInclusive || isTwoTo63(lower))
                    outside.add(longs.between(first, bound));
                else if (first < bound)
                    outside.add(longs.between(first, bound - 1));
            }
            if (endsBeforeTwoTo63())
            {
                long first = Numbers.firstRoundedTo(TWO_TO_63);
                long bound = upper.longValue();
                if (upperInclusive || isTwoTo63(upper))
                    inside.add(longs.between(first, bound));
                else if (first < bound)
                    inside.add(longs.between(first, bound - 1));
            }
            else if (upper != null && Numbers.isLargeLong(upper))
            {
                long last = Numbers.lastRoundedTo(upper.doubleValue());
                long bound = upper.longValue();
                if (!upperInclusive)
                    outside.add(longs.between(bound, last));
                else if (bound < last)
                    outside.add(longs.between(bound + 1, last));
            }
            return outside.isEmpty() ? inside.build() : QueryDescription.andNot(inside.build(), outside.build());
        }

        private static boolean isTwoTo63(Number canonical)
        {
            return canonical instanceof Double && canonical.doubleValue() == TWO_TO_63;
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

    private boolean isAnyCapped(List<JsonValue> literals)
    {
        for (JsonValue literal : literals)
        {
            if (isCapped(literal))
                return true;
        }
        return false;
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
     * The documents with a string that begins with a literal. When the literal is at least as long as the strings in
     * the terms, they are those with a string that has its term.
     *
     * @param prefix the bytes before a string in the terms of the strings
     */
    static QueryDescription stringsFrom(FieldDescription field, byte[] prefix, String literal, int maxExactBytes)
    {
        byte[] string = Encodings.stringTerm(literal, maxExactBytes);
        byte[] start = Arrays.copyOf(prefix, prefix.length + string.length);
        System.arraycopy(string, 0, start, prefix.length, string.length);
        return QueryDescription.termsFrom(field, Bytes.wrap(start));
    }

    /**
     * @return both, false before true, in a list to {@link #restrict}
     */
    private static List<Boolean> booleans()
    {
        return new ArrayList<>(List.of(false, true));
    }

    /**
     * Leaves in the list the booleans in the range.
     */
    private static void restrict(List<Boolean> values, Operator operator, boolean bound)
    {
        values.removeIf(value -> {
            int order = Boolean.compare(value, bound);
            return operator == Operator.GT ? order <= 0
                                           : operator == Operator.GTE ? order < 0
                                                                      : operator == Operator.LT ? order >= 0
                                                                                                : order > 0;
        });
    }

    private static Bytes cut(Cut cut)
    {
        return Bytes.wrap(Encodings.cutTerm(cut));
    }

    private static Bytes point(byte[] point)
    {
        return Bytes.wrap(point);
    }

    /**
     * The terms of the strings in one or more ranges.
     */
    private static final class TermRange
    {
        /** {@code null} when there is no lower bound. */
        @Nullable
        private Bytes lower;
        private boolean lowerInclusive;
        /** {@code null} when there is no upper bound. */
        @Nullable
        private Bytes upper;
        private boolean upperInclusive;
        private final boolean withCapped;

        /**
         * @param start the lowest term, or {@code null}
         * @param end above every term, or {@code null}
         * @param withCapped whether the strings that share the term of a capped bound are inside
         */
        private TermRange(@Nullable byte[] start, @Nullable byte[] end, boolean withCapped)
        {
            this.withCapped = withCapped;
            this.lower = start == null ? null : Bytes.wrap(start);
            this.lowerInclusive = start != null;
            this.upper = end == null ? null : Bytes.wrap(end);
        }

        /**
         * @param isCapped whether longer strings have the term too
         */
        private void restrict(Operator operator, byte[] term, boolean isCapped)
        {
            Bytes bound = Bytes.wrap(term);
            boolean isInclusive = isCapped ? withCapped : operator == Operator.GTE || operator == Operator.LTE;
            if (operator == Operator.GT || operator == Operator.GTE)
            {
                int order = lower == null ? 1 : bound.compareTo(lower);
                // of two equal bounds the exclusive one is narrower
                lowerInclusive = order > 0 ? isInclusive : order < 0 ? lowerInclusive : lowerInclusive && isInclusive;
                lower = order > 0 ? bound : lower;
            }
            else
            {
                int order = upper == null ? -1 : bound.compareTo(upper);
                upperInclusive = order < 0 ? isInclusive : order > 0 ? upperInclusive : upperInclusive && isInclusive;
                upper = order < 0 ? bound : upper;
            }
        }

        private boolean isEmpty()
        {
            if (lower == null || upper == null)
                return false;
            int order = lower.compareTo(upper);
            return order > 0 || (order == 0 && !(lowerInclusive && upperInclusive));
        }

        private QueryDescription on(FieldDescription field)
        {
            return QueryDescription.termRange(field, lower, lowerInclusive, upper, upperInclusive);
        }
    }

    /**
     * The {@code long}s in one or more ranges, by inclusive bounds.
     */
    private static final class LongRange
    {
        private long lower = Long.MIN_VALUE;
        private long upper = Long.MAX_VALUE;

        /**
         * No value is above {@code Long.MAX_VALUE} or below {@code Long.MIN_VALUE}: such a range is empty.
         */
        private void restrict(Operator operator, long bound)
        {
            if (bound == (operator == Operator.GT ? Long.MAX_VALUE : Long.MIN_VALUE)
                && (operator == Operator.GT || operator == Operator.LT))
            {
                lower = Long.MAX_VALUE;
                upper = Long.MIN_VALUE;
                return;
            }
            switch (operator)
            {
                case GT:
                    lower = Math.max(lower, bound + 1);
                    break;
                case GTE:
                    lower = Math.max(lower, bound);
                    break;
                case LT:
                    upper = Math.min(upper, bound - 1);
                    break;
                case LTE:
                    upper = Math.min(upper, bound);
                    break;
                default:
                    throw new IllegalArgumentException("Not a range: " + operator);
            }
        }

        private boolean isEmpty()
        {
            return lower > upper;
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
