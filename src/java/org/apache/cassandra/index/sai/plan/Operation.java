/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index.sai.plan;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.Iterables;
import com.google.common.collect.ListMultimap;

import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.analyzer.AbstractAnalyzer;
import org.apache.cassandra.index.sai.utils.TreeFormatter;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.serializers.ListSerializer;

public class Operation
{
    public enum OperationType
    {
        AND, OR;

        public boolean apply(boolean a, boolean b)
        {
            switch (this)
            {
                case OR:
                    return a | b;

                case AND:
                    return a & b;

                default:
                    throw new AssertionError();
            }
        }
    }

    /**
     * The key used to group {@link RowFilter.Expression}s during analysis and filtering. Expressions are grouped
     * by the indexed target they address: the column plus, for {@link RowFilter.FieldPathExpression}s, the UDT
     * field path. Keying by column alone would wrongly merge predicates on two different field paths of the same
     * UDT column (e.g. {@code address.city} and {@code address.zip}) into a single range/equality group.
     */
    public static final class ExpressionKey
    {
        public final ColumnMetadata column;
        @Nullable
        public final int[] fieldPath;

        private ExpressionKey(ColumnMetadata column, @Nullable int[] fieldPath)
        {
            this.column = column;
            this.fieldPath = fieldPath;
        }

        public static ExpressionKey of(ColumnMetadata column)
        {
            return new ExpressionKey(column, null);
        }

        public static ExpressionKey of(RowFilter.Expression expression)
        {
            return new ExpressionKey(expression.column(),
                                     expression instanceof RowFilter.FieldPathExpression
                                     ? ((RowFilter.FieldPathExpression) expression).path()
                                     : null);
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o)
                return true;
            if (!(o instanceof ExpressionKey))
                return false;
            ExpressionKey that = (ExpressionKey) o;
            return column.equals(that.column) && Arrays.equals(fieldPath, that.fieldPath);
        }

        @Override
        public int hashCode()
        {
            return column.hashCode() * 31 + Arrays.hashCode(fieldPath);
        }

        @Override
        public String toString()
        {
            return column + (fieldPath == null ? "" : Arrays.toString(fieldPath));
        }
    }

    private static int comparePaths(@Nullable int[] a, @Nullable int[] b)
    {
        if (a == null)
            return b == null ? 0 : -1;
        if (b == null)
            return 1;
        return Arrays.compare(a, b);
    }

    @VisibleForTesting
    protected static ListMultimap<ExpressionKey, Expression> analyzeGroup(QueryController controller,
                                                                          OperationType op,
                                                                          List<RowFilter.Expression> expressions)
    {
        ListMultimap<ExpressionKey, Expression> analyzed = ArrayListMultimap.create();
        Map<ExpressionKey, Boolean> columnIsMultiExpression = new HashMap<>();

        // sort all of the expressions in the operation by name (and field path) and priority of the logical
        // operator; this gives us an efficient way to handle inequality and combining into ranges without extra
        // processing and converting expressions from one type to another.
        expressions.sort((a, b) -> {
            int cmp = a.column().compareTo(b.column());
            if (cmp != 0)
                return cmp;
            cmp = comparePaths(ExpressionKey.of(a).fieldPath, ExpressionKey.of(b).fieldPath);
            return cmp == 0 ? -Integer.compare(getPriority(a.operator()), getPriority(b.operator())) : cmp;
        });

        for (final RowFilter.Expression e : expressions)
        {
            ExpressionKey key = ExpressionKey.of(e);
            IndexContext indexContext = controller.getContext(e);
            List<Expression> perColumn = analyzed.get(key);

            AbstractAnalyzer.AnalyzerFactory analyzerFactory = indexContext.getQueryAnalyzerFactory();
            AbstractAnalyzer analyzer = analyzerFactory.create();
            try
            {
                analyzer.reset(e.getIndexValue());

                // PHRASE (col : phrase('...'), opensearch-catchup W3-phrase) is deliberately NOT token-split:
                // a single Op.PHRASE expression carries the whole ordered query-analyzed phrase (tokens plus
                // their positions, accumulated from the analyzer's position increments so that token-removing
                // filters, e.g. stopwords, leave gaps), because the index-side evaluation intersects the
                // per-token postings AND verifies token adjacency as one unit.
                if (e.operator() == Operator.PHRASE)
                {
                    List<ByteBuffer> tokens = new ArrayList<>();
                    List<Integer> tokenPositions = new ArrayList<>();
                    int position = -1;
                    while (analyzer.hasNext())
                    {
                        ByteBuffer token = analyzer.next();
                        tokens.add(token.duplicate());
                        // guard against a (technically invalid) leading zero increment, mirroring
                        // ByteLimitedMaterializer#materializeTokensWithPositions on the write path
                        position = Math.max(0, position + analyzer.getPositionIncrement());
                        tokenPositions.add(position);
                    }
                    int[] positions = new int[tokenPositions.size()];
                    for (int i = 0; i < positions.length; i++)
                        positions[i] = tokenPositions.get(i);
                    perColumn.add(new Expression(indexContext).phrase(e.getIndexValue().duplicate(), tokens, positions));
                    continue;
                }

                // EQ/LIKE_*/NOT_EQ can have multiple expressions e.g. text = "Hello World",
                // becomes text = "Hello" AND text = "World" because "space" is always interpreted as a split point (by analyzer),
                // CONTAINS/CONTAINS_KEY are always treated as multiple expressions since they currently only targetting
                // collections, NOT_EQ is made an independent expression only in case of pre-existing multiple EQ expressions, or
                // if there is no EQ operations and NOT_EQ is met or a single NOT_EQ expression present,
                // in such case we know exactly that there would be no more EQ/RANGE expressions for given column
                // since NOT_EQ has the lowest priority.
                boolean isMultiExpression = columnIsMultiExpression.getOrDefault(key, Boolean.FALSE);
                switch (e.operator())
                {
                    // case BM25: leave it at the default of `false`
                    case EQ:
                        // EQ operator will always be a multiple expression because it is being used by map entries
                        isMultiExpression = indexContext.isNonFrozenCollection();

                        // EQ wil behave like ANALYZER_MATCHES for analyzed columns if the analyzer supports EQ queries
                        isMultiExpression |= indexContext.isAnalyzed() && analyzerFactory.supportsEquals();
                        break;
                    case CONTAINS:
                    case CONTAINS_KEY:
                    case NOT_CONTAINS:
                    case NOT_CONTAINS_KEY:
                    case LIKE_PREFIX:
                    case LIKE_MATCHES:
                    // The automaton-served pattern operators (opensearch-catchup W3-T8, text-queries Area 3) only
                    // apply to non-tokenizing indexes, so this "analyzed" path produces exactly one expression
                    // carrying the (possibly normalized, e.g. lowercased) pattern. The fuzzy/regexp/wildcard
                    // pseudo-functions additionally require a non-analyzed index, so their pattern (which for
                    // FUZZY includes the leading maxEdits byte) passes through the NoOp analyzer untouched.
                    case LIKE_SUFFIX:
                    case LIKE_CONTAINS:
                    case FUZZY:
                    case REGEXP:
                    case WILDCARD:
                    case ANALYZER_MATCHES:
                    // MATCH_ANY (col : any('...'), opensearch-catchup W3-T5) splits into one expression per
                    // analyzed token exactly like ANALYZER_MATCHES; the OR-of-tokens semantics comes from the
                    // OrNode this expression is guaranteed to live under (see buildExpression).
                    case MATCH_ANY:
                        isMultiExpression = true;
                        break;
                    case NEQ:
                        // NEQ operator will always be a multiple expression if it is the only operator
                        // (e.g. multiple NEQ expressions)
                        isMultiExpression = isMultiExpression || perColumn.isEmpty();
                        break;
                }
                columnIsMultiExpression.put(key, isMultiExpression);

                if (isMultiExpression)
                {
                    int before = perColumn.size();
                    if (!analyzer.hasNext())
                    {
                        perColumn.add(new Expression(indexContext).add(e.operator(), ByteBuffer.allocate(0)));
                    }
                    else
                    {
                        // The hasNext implementation has a side effect, so we need to call next before calling hasNext
                        do
                        {
                            final ByteBuffer token = analyzer.next();
                            perColumn.add(new Expression(indexContext).add(e.operator(), token.duplicate()));
                        }
                        while (analyzer.hasNext());
                    }

                    // Ngram-sibling-accelerated infix pattern matching (opensearch-catchup PERF-FU6): when an
                    // eligible ngram sibling index exists, candidate generation moves to the intersection of the
                    // pattern's literal-run gram postings (PLAN_ONLY expressions on the sibling), and the
                    // pattern expression itself stays as the row post-filter only (FILTER_ONLY) instead of
                    // linearly scanning the primary's terms dictionary. See NgramSiblingRewrite for the
                    // eligibility restrictions and the no-false-negatives argument.
                    if (NgramSiblingRewrite.applies(e.operator()) && perColumn.size() == before + 1
                        && perColumn.get(before).getOp() == Expression.Op.AUTOMATON)
                    {
                        List<Expression> grams = NgramSiblingRewrite.tryRewrite(controller, e, indexContext);
                        if (grams != null)
                        {
                            perColumn.get(before).routing(Expression.Routing.FILTER_ONLY);
                            perColumn.addAll(grams);
                        }
                    }
                }
                else if (e instanceof RowFilter.GeoDistanceExpression)
                {
                    RowFilter.GeoDistanceExpression distance = ((RowFilter.GeoDistanceExpression) e);
                    Expression expression = new Expression(indexContext)
                                     .add(distance.getDistanceOperator(), distance.getDistance().duplicate())
                                     .add(Operator.BOUNDED_ANN, e.getIndexValue().duplicate());
                    perColumn.add(expression);
                }
                else
                // "range" or not-equals operator, combines both bounds together into the single expression,
                // if operation of the group is AND, otherwise we are forced to create separate expressions,
                // not-equals is combined with the range iff operator is AND.
                {
                    Expression range;
                    if (perColumn.size() == 0 || op != OperationType.AND || e instanceof RowFilter.MapComparisonExpression)
                    {
                        range = new Expression(indexContext);
                        perColumn.add(range);
                    }
                    else
                    {
                        range = Iterables.getLast(perColumn);
                    }

                    if (!TypeUtil.isLiteral(indexContext.getValidator()))
                    {
                        range.add(e.operator(), e.getIndexValue().duplicate());
                    }
                    else if (e instanceof RowFilter.MapComparisonExpression)
                    {
                        var map = (RowFilter.MapComparisonExpression) e;
                        var operator = map.operator();
                        switch (operator) {
                            case EQ:
                            case NEQ:
                                range.add(operator, map.getIndexValue().duplicate());
                                break;
                            case GT:
                            case GTE:
                                range.add(operator, map.getLowerBound().duplicate());
                                range.add(Operator.LTE, map.getUpperBound().duplicate());
                                break;
                            case LT:
                            case LTE:
                                range.add(Operator.GTE, map.getLowerBound().duplicate());
                                range.add(operator, map.getUpperBound().duplicate());
                                break;
                            default:
                                throw new InvalidRequestException("Unexpected operator: " + operator);
                        }
                    }
                    else
                    {
                        // Non-tokenizing indexes (IndexContext#supports rejects range operators for tokenizing
                        // ones) produce at most a single, possibly normalized, term here, so this builds a RANGE
                        // expression combining both bounds exactly as the non-literal path above does.
                        boolean added = false;
                        while (analyzer.hasNext())
                        {
                            ByteBuffer term = analyzer.next();
                            range.add(e.operator(), term.duplicate());
                            added = true;
                        }
                        // If the analyzer didn't produce any tokens (e.g. an empty string), fall back to the raw
                        // value so that the expression has an operation and a bound.
                        if (!added)
                            range.add(e.operator(), e.getIndexValue().duplicate());
                    }
                }
            }
            finally
            {
                analyzer.end();
            }
        }

        return analyzed;
    }

    private static int getPriority(org.apache.cassandra.cql3.Operator op)
    {
        switch (op)
        {
            case EQ:
                return 7;

            case CONTAINS:
            case CONTAINS_KEY:
                return 6;

            case LIKE_PREFIX:
            case LIKE_SUFFIX:
            case LIKE_CONTAINS:
            case LIKE_MATCHES:
            case FUZZY:
            case REGEXP:
            case WILDCARD:
                return 5;

            case GTE:
            case GT:
                return 4;

            case LTE:
            case LT:
                return 3;

            case NOT_CONTAINS:
            case NOT_CONTAINS_KEY:
                return 2;

            case NEQ:
                return 1;

            default:
                return 0;
        }
    }

    public static abstract class Node
    {
        ListMultimap<ExpressionKey, Expression> expressionMap;

        boolean canFilter()
        {
            return (expressionMap != null && !expressionMap.isEmpty()) || !children().isEmpty() ;
        }

        List<Node> children()
        {
            return Collections.emptyList();
        }

        void add(Node child)
        {
            throw new UnsupportedOperationException();
        }

        RowFilter.Expression expression()
        {
            throw new UnsupportedOperationException();
        }

        /**
         * Analyze the tree, potentially flattening it and storing the result in expressionMap.
         */
        abstract void analyze(QueryController controller);

        abstract FilterTree filterTree();

        abstract Plan.KeysIteration plan(QueryController controller);

        static Node buildTree(QueryController controller, List<RowFilter.Expression> expressions, List<RowFilter.FilterElement> children, boolean isDisjunction)
        {
            OperatorNode node = isDisjunction ? new OrNode() : new AndNode();
            for (RowFilter.Expression expression : expressions)
                node.add(buildExpression(controller, expression, isDisjunction));
            for (RowFilter.FilterElement child : children)
                node.add(buildTree(controller, child));
            return node;
        }

        static Node buildTree(QueryController controller, RowFilter.FilterElement filterOperation)
        {
            return buildTree(controller, filterOperation.expressions(), filterOperation.children(), filterOperation.isDisjunction());
        }

        static Node buildExpression(QueryController controller, RowFilter.Expression expression, boolean isDisjunction)
        {
            // A nested element group (col CONTAINS ELEMENT (...), opensearch-catchup W2-T7) gets its own node:
            // index-side it contributes the row-level AND of the sub-predicates served by values(col).path
            // indexes; filter-side it contributes a single per-element evaluation of the whole group.
            if (expression instanceof RowFilter.NestedExpression)
                return new NestedNode((RowFilter.NestedExpression) expression);

            if (expression.operator() == Operator.IN)
            {
                OperatorNode node = new OrNode();
                int size = ListSerializer.readCollectionSize(expression.getIndexValue(), ByteBufferAccessor.instance);
                int offset = ListSerializer.sizeOfCollectionSize();
                for (int index = 0; index < size; index++)
                {
                    node.add(new ExpressionNode(new RowFilter.SimpleExpression(expression.column(),
                                                                               Operator.EQ,
                                                                               ListSerializer.readValue(expression.getIndexValue(),
                                                                                                        ByteBufferAccessor.instance,
                                                                                                        offset),
                                                                               expression.analyzer(),
                                                                               expression.annOptions())));
                    offset += TypeSizes.INT_SIZE + ByteBufferAccessor.instance.getInt(expression.getIndexValue(), offset);
                }
                if (node.children().size() == 1)
                    return node.children().get(0);
                if (node.children().isEmpty())
                    return new EmptyNode();
                return node;
            }
            else if (isDisjunction && (expression.operator() == Operator.ANALYZER_MATCHES ||
                                       expression.operator() == Operator.EQ && controller.getContext(expression).isAnalyzed() ||
                                       // The ngram-sibling infix rewrite (opensearch-catchup PERF-FU6, see
                                       // NgramSiblingRewrite) may split a pattern expression into a post-filter
                                       // plus several gram expressions that must be INTERSECTED, so under an OR
                                       // the pattern gets its own AND node (exactly like the tokenizing
                                       // ANALYZER_MATCHES case above; a non-rewritten single expression is
                                       // collapsed by Plan.Factory#intersection()).
                                       NgramSiblingRewrite.applies(expression.operator())))
            {
                // In case of having a tokenizing query_analyzer (such as NGram) with OR, we need to split the
                // expression into multiple expressions and intersect them.
                // The additional node in case of no tokenization will be taken care of in Plan.Factory#intersection()
                OperatorNode node = new AndNode();
                node.add(new ExpressionNode(expression));
                return node;
            }
            else if (!isDisjunction && expression.operator() == Operator.MATCH_ANY)
            {
                // The dual of the ANALYZER_MATCHES-in-OR case above (opensearch-catchup W3-T5): MATCH_ANY
                // (col : any('...')) splits into one expression per analyzed token, and the tokens must be
                // unioned, so in an AND context the expression gets its own OrNode. In an OR context the parent
                // OrNode already unions the split tokens, so no wrapping is needed there.
                // The additional node in case of a single token is collapsed by Plan.Factory#union().
                OperatorNode node = new OrNode();
                node.add(new ExpressionNode(expression));
                return node;
            }
            else
                return new ExpressionNode(expression);
        }

        Node analyzeTree(QueryController controller)
        {
            analyze(controller);
            return this;
        }

        @VisibleForTesting
        FilterTree buildFilter(QueryController controller)
        {
            analyze(controller);
            return filterTree();
        }

        /**
         * Formats the whole operation tree as a pretty tree.
         */
        public final String toStringRecursive()
        {
            TreeFormatter<Node> formatter = new TreeFormatter<>(Node::toString, Node::children);
            return formatter.format(this);
        }
    }

    static abstract class OperatorNode extends Node
    {
        List<Node> children = new ArrayList<>();

        @Override
        public List<Node> children()
        {
            return children;
        }

        @Override
        public void add(Node child)
        {
            children.add(child);
        }

        abstract protected OperationType operationType();
        abstract protected Plan.Builder planBuilder(QueryController controller);

        // expression list is the children that are leaf nodes... we could figure that out here...
        @Override
        public void analyze(QueryController controller)
        {
            // This operation flattens the tree where possible and stores the result in expressionMap
            List<RowFilter.Expression> expressionList = new ArrayList<>();
            for (Node child : children)
            {
                if (child instanceof ExpressionNode)
                    expressionList.add(child.expression());
                else
                    child.analyze(controller);
            }
            expressionMap = analyzeGroup(controller, operationType(), expressionList);
        }

        @Override
        FilterTree filterTree()
        {
            assert expressionMap != null;
            var tree = new FilterTree(operationType(), expressionMap);
            for (Node child : children())
                if (child.canFilter())
                    tree.addChild(child.filterTree());
            return tree;
        }

        @Override
        Plan.KeysIteration plan(QueryController controller)
        {
            var builder = planBuilder(controller);
            if (!expressionMap.isEmpty())
                controller.buildPlanForExpressions(builder, expressionMap.values());
            for (Node child : children)
                if (child.canFilter())
                    builder.add(child.plan(controller));
            return builder.build();
        }
    }

    public static class AndNode extends OperatorNode
    {
        @Override
        protected OperationType operationType()
        {
            return OperationType.AND;
        }

        @Override
        protected Plan.Builder planBuilder(QueryController controller)
        {
            return controller.planFactory.intersectionBuilder();
        }

        @Override
        public String toString()
        {
            return "AndNode";
        }
    }

    public static class OrNode extends OperatorNode
    {
        @Override
        protected OperationType operationType()
        {
            return OperationType.OR;
        }

        @Override
        protected Plan.Builder planBuilder(QueryController controller)
        {
            return controller.planFactory.unionBuilder();
        }

        @Override
        public String toString()
        {
            return "OrNode";
        }
    }

    public static class ExpressionNode extends Node
    {
        RowFilter.Expression expression;

        @Override
        public void analyze(QueryController controller)
        {
            expressionMap = analyzeGroup(controller, OperationType.AND, Collections.singletonList(expression));
        }

        @Override
        FilterTree filterTree()
        {
            assert expressionMap != null;
            return new FilterTree(OperationType.AND, expressionMap);
        }

        public ExpressionNode(RowFilter.Expression expression)
        {
            this.expression = expression;
        }

        @Override
        public RowFilter.Expression expression()
        {
            return expression;
        }

        @Override
        Plan.KeysIteration plan(QueryController controller)
        {
            assert canFilter() : "Cannot process query with no expressions";
            Plan.Builder builder = controller.planFactory.intersectionBuilder();
            controller.buildPlanForExpressions(builder, expressionMap.values());
            return builder.build();
        }

        @Override
        public String toString()
        {
            return "ExpressionNode{expression=" + expression + '}';
        }
    }

    /**
     * A node for a nested element group (a {@link RowFilter.NestedExpression},
     * {@code col CONTAINS ELEMENT (field OP value AND ...)}, opensearch-catchup W2-T7/T8, stage N3a).
     * <p>
     * Filter-side the node contributes a single {@link FilterTree} evaluation of the whole group against the
     * merged row: one element must satisfy ALL sub-predicates (see {@link RowFilter.NestedExpression#isSatisfiedBy}).
     * That evaluation alone guarantees correctness.
     * <p>
     * Index-side the node contributes the row-level AND of those sub-predicates that are served by a
     * {@code values(col).path} index: EQ sub-predicates run as CONTAINS-style matches over the per-element field
     * values, slice sub-predicates on numeric fields as range scans (both bounds of the same field merge into a
     * single range expression). The resulting intersection is a superset of the true per-element matches
     * (cross-element combinations are candidates too) which the filter-side evaluation then rejects. Sub-predicates
     * without an index contribute nothing index-side; if none is indexed the node contributes a full scan
     * (such queries then require ALLOW FILTERING or must ride other indexed predicates).
     */
    public static class NestedNode extends Node
    {
        private final RowFilter.NestedExpression expression;
        private List<Expression> indexExpressions = Collections.emptyList();

        NestedNode(RowFilter.NestedExpression expression)
        {
            this.expression = expression;
        }

        @Override
        boolean canFilter()
        {
            return true;
        }

        @Override
        public RowFilter.Expression expression()
        {
            return expression;
        }

        @Override
        void analyze(QueryController controller)
        {
            List<Expression> analyzed = new ArrayList<>();
            Map<ExpressionKey, Expression> rangesByPath = new HashMap<>();

            for (RowFilter.NestedExpression.SubPredicate subPredicate : expression.subPredicates())
            {
                // Route each sub-predicate to its own values(col).path index via a single-sub-predicate probe;
                // an unindexed sub-predicate yields a "fake" context and contributes nothing index-side.
                IndexContext context = controller.getContext(expression.probe(subPredicate));
                // The queryability check is defense in depth: the query plan registers every serving index
                // (StorageAttachedIndexQueryPlan#selectedIndexes) so ReadCommand's queryability gate normally
                // rejects the query first; this guards the DDL race between that gate and analysis. Skipping a
                // non-queryable context only drops index-side precision — the nested FilterTree post-filter
                // preserves correctness.
                if (!context.isIndexed() || !context.matchesFieldPath(subPredicate.path())
                    || !controller.isIndexQueryable(context))
                    continue;

                if (subPredicate.operator() == Operator.EQ)
                {
                    // EQ over a multi-valued (per-element) target behaves exactly like CONTAINS
                    analyzed.add(new Expression(context).add(Operator.CONTAINS, subPredicate.value().duplicate()));
                }
                else if (subPredicate.operator().isSlice())
                {
                    // merge both bounds on the same field into a single range expression
                    ExpressionKey key = new ExpressionKey(expression.column(), subPredicate.path());
                    Expression range = rangesByPath.computeIfAbsent(key, k -> {
                        Expression e = new Expression(context);
                        analyzed.add(e);
                        return e;
                    });
                    range.add(subPredicate.operator(), subPredicate.value().duplicate());
                }
            }
            indexExpressions = analyzed;
        }

        @Override
        FilterTree filterTree()
        {
            // The per-sub-predicate index scans are passed as index-only expressions so the referenced-indexes
            // guardrail counts them; row evaluation goes exclusively through the nested expression itself.
            return new FilterTree(OperationType.AND, ArrayListMultimap.create(),
                                  Collections.singletonList(expression), indexExpressions);
        }

        @Override
        Plan.KeysIteration plan(QueryController controller)
        {
            if (indexExpressions.isEmpty())
                return controller.planFactory.everything;

            // Per-element precision layer (stage N3b, opensearch-catchup W2-N3b): the equality sub-predicates
            // served by ordinal-carrying literal values(col).path indexes are fused into a single NESTED leaf,
            // executed as a per-sstable (rowId, elementOrdinal) intersection with per-sstable row-level fallback
            // for pre-GA index builds (see QueryController#buildNestedIterator). This shrinks the candidate set
            // from "rows where the sub-terms occur in ANY elements" to "rows where ONE element matches all fused
            // sub-predicates within one sstable/memtable". Range sub-predicates (numeric/BKD — KD-tree ordinals
            // are a later task) and everything else stay row-level leaves of the same intersection; the
            // per-element FilterTree post-filter remains on unconditionally either way.
            List<Expression> nestedSubs = new ArrayList<>();
            List<Expression> rowLevel = new ArrayList<>();
            for (Expression e : indexExpressions)
            {
                if (e.getOp() == Expression.Op.CONTAINS_VALUE && e.context.hasElementOrdinals())
                    nestedSubs.add(e);
                else
                    rowLevel.add(e);
            }

            Plan.Builder builder = controller.planFactory.intersectionBuilder();
            if (nestedSubs.size() >= 2)
                controller.buildPlanForNestedExpression(builder, Expression.nested(nestedSubs));
            else
                rowLevel = indexExpressions;

            if (!rowLevel.isEmpty())
                controller.buildPlanForExpressions(builder, rowLevel);
            return builder.build();
        }

        @Override
        public String toString()
        {
            return "NestedNode{expression=" + expression + ", indexedSubPredicates=" + indexExpressions.size() + '}';
        }
    }

    public static class EmptyNode extends Node
    {
        // A FilterTree that filters out all rows
        private static final FilterTree EMPTY_TREE = new FilterTree(OperationType.OR, ArrayListMultimap.create());

        @Override
        boolean canFilter()
        {
            return true;
        }

        @Override
        void analyze(QueryController controller)
        {
        }

        @Override
        FilterTree filterTree()
        {
            return EMPTY_TREE;
        }

        @Override
        Plan.KeysIteration plan(QueryController controller)
        {
            return controller.planFactory.nothing;
        }

        @Override
        public String toString()
        {
            return "EmptyNode";
        }
    }

}
