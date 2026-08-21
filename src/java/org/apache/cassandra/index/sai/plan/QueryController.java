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
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.Lists;
import com.google.common.collect.Multimap;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.index.FeatureNeedsIndexRebuildException;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.MultiRangeReadCommand;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ClusteringIndexNamesFilter;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.CollectionType;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.rows.BaseRowIterator;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.format.IndexFeatureSet;
import org.apache.cassandra.index.sai.disk.v1.InvertedIndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.vector.VectorCompression;
import org.apache.cassandra.index.sai.disk.vector.VectorMemtableIndex;
import org.apache.cassandra.index.sai.iterators.KeyRangeIntersectionIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeTermIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeUnionIterator;
import org.apache.cassandra.index.sai.iterators.NestedIntersectionIterator;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.RowWithSourceTable;
import org.apache.cassandra.index.sai.utils.RangeUtil;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.InsertionOrderedNavigableSet;
import org.apache.cassandra.utils.MergeIterator;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.Throwables;

import static java.lang.Math.max;
import org.apache.cassandra.config.CassandraRelevantProperties;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_QUERY_OPT_LEVEL;
import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

public class QueryController implements Plan.Executor, Plan.CostEstimator
{
    public static final String INDEX_MAY_HAVE_BEEN_DROPPED = "An index may have been dropped. " +
                                                             StatementRestrictions.REQUIRES_ALLOW_FILTERING_MESSAGE;
    public static final String INDEX_VERSION_DOES_NOT_SUPPORT_BM25 = "%s does not support BM25 scoring until it is rebuilt";
    private static final Logger logger = LoggerFactory.getLogger(QueryController.class);

    /**
     * Controls whether we optimize query plans.
     * 0 disables the optimizer. As a side effect, hybrid ANN queries will default to FilterSortOrder.SCAN_THEN_FILTER.
     * 1 enables the optimizer.
     * Note: the config is not final to simplify testing.
     */
    @VisibleForTesting
    public static int QUERY_OPT_LEVEL = SAI_QUERY_OPT_LEVEL.getInt();

    public static volatile boolean QUERY_OPT_USE_TERM_STATS = CassandraRelevantProperties.SAI_QUERY_OPTIMIZATION_USE_TERM_STATISTICS.getBoolean();

    private final ColumnFamilyStore cfs;
    private final ReadCommand command;
    private final Orderer orderer;
    private final QueryContext queryContext;
    private final TableQueryMetrics tableQueryMetrics;
    private final IndexFeatureSet indexFeatureSet;
    private final List<DataRange> ranges;
    private final AbstractBounds<PartitionPosition> mergeRange;

    private final PrimaryKey.Factory keyFactory;
    private final PrimaryKey firstPrimaryKey;

    private final NavigableSet<Clustering<?>> nextClusterings;

    final Plan.Factory planFactory;

    /**
     * Holds the primary key iterators for indexed expressions in the query (i.e. leaves of the expression tree).
     * We will construct the final iterator from those.
     * We need a MultiMap because the same Expression can occur more than once in a query.
     * <p>
     * Longer explanation why this is needed:
     * In order to construct a Plan for a query, we need predicate selectivity estimates. But at the moment
     * of writing this code, the only way to estimate an index predicate selectivity is to look at the posting
     * list(s) in the index, by obtaining a {@link KeyRangeIterator} and callling {@link KeyRangeIterator#getMaxKeys()} on it.
     * Hence, we need to create the iterators before creating the Plan.
     * But later when we assemble the final key iterator according to the optimized Plan, we need those iterators
     * again. In order to avoid recreating them, which would be costly, we just keep them here in this map.
     */
    private final Multimap<Expression, KeyRangeIterator> keyIterators = ArrayListMultimap.create();

    private final Map<IndexContext, QueryView> queryViews = new HashMap<>();

    static
    {
        logger.info(String.format("Query plan optimization is %s (level = %d)",
                                  QUERY_OPT_LEVEL > 0 ? "enabled" : "disabled",
                                  QUERY_OPT_LEVEL));
    }

    @VisibleForTesting
    public QueryController(ColumnFamilyStore cfs,
                           ReadCommand command,
                           IndexFeatureSet indexFeatureSet,
                           QueryContext queryContext,
                           TableQueryMetrics tableQueryMetrics)
    {
        this(cfs, command, null, indexFeatureSet, queryContext, tableQueryMetrics);
    }

    public QueryController(ColumnFamilyStore cfs,
                           ReadCommand command,
                           Orderer orderer,
                           IndexFeatureSet indexFeatureSet,
                           QueryContext queryContext,
                           TableQueryMetrics tableQueryMetrics)
    {
        this.cfs = cfs;
        this.command = command;
        this.orderer = orderer;
        this.queryContext = queryContext;
        this.tableQueryMetrics = tableQueryMetrics;
        this.indexFeatureSet = indexFeatureSet;
        this.ranges = dataRanges(command);
        this.mergeRange = merge(ranges);

        this.keyFactory = PrimaryKey.factory(cfs.metadata().comparator, indexFeatureSet);
        this.firstPrimaryKey = keyFactory.createTokenOnly(mergeRange.left.getToken());
        this.nextClusterings = new InsertionOrderedNavigableSet<>(cfs.metadata().comparator);
        var tableMetrics = new Plan.TableMetrics(estimateTotalAvailableRows(ranges),
                                                 avgCellsPerRow(),
                                                 avgRowSizeInBytes(),
                                                 cfs.getLiveSSTables().size());
        this.planFactory = new Plan.Factory(cfs.metadata.keyspace, tableMetrics, this, command.rowFilter().indexHints);
    }

    public PrimaryKey.Factory primaryKeyFactory()
    {
        return keyFactory;
    }

    public PrimaryKey firstPrimaryKey()
    {
        return firstPrimaryKey;
    }

    public TableMetadata metadata()
    {
        return command.metadata();
    }

    public ReadCommand command()
    {
        return command;
    }

    RowFilter.FilterElement filterOperation()
    {
        // NOTE: we cannot remove the order by filter expression here yet because it is used in the FilterTree class
        // to filter out shadowed rows.
        return this.command.rowFilter().root;
    }

    /**
     * @return token ranges used in the read command
     */
    List<DataRange> dataRanges()
    {
        return ranges;
    }

    /**
     * Note: merged range may contain subrange that no longer belongs to the local node after range movement.
     * It should only be used as an optimization to reduce search space. Use {@link #dataRanges()} instead to filter data.
     *
     * @return merged token range
     */
    AbstractBounds<PartitionPosition> mergeRange()
    {
        return mergeRange;
    }

    /**
     * @return indexed {@code ColumnContext} if index is found; otherwise return non-indexed {@code ColumnContext}.
     */
    public IndexContext getContext(RowFilter.Expression expression)
    {
        StorageAttachedIndex index = getBestIndexFor(expression);

        if (index != null)
            return index.getIndexContext();

        // For an unindexed FIELD_PATH expression the "fake" context must still be path-aware so that
        // FilterTree post-filtering extracts and compares the addressed field value.
        int[] fieldPath = expression instanceof RowFilter.FieldPathExpression
                          ? ((RowFilter.FieldPathExpression) expression).path()
                          : null;

        return new IndexContext(cfs.metadata().keyspace,
                                cfs.metadata().name,
                                cfs.metadata().id,
                                cfs.metadata().partitionKeyType,
                                cfs.metadata().comparator,
                                expression.column(),
                                determineIndexTargetType(expression),
                                fieldPath,
                                null,
                                cfs);
    }

    /**
     * Determines the {@link IndexTarget.Type} for the expression. In this case we are only interested in map types and
     * the operator being used in the expression.
     */
    public static IndexTarget.Type determineIndexTargetType(RowFilter.Expression expression)
    {
        AbstractType<?> type  = expression.column().type;
        IndexTarget.Type indexTargetType = IndexTarget.Type.SIMPLE;
        if (type.isCollection() && type.isMultiCell())
        {
            CollectionType<?> collection = ((CollectionType<?>) type);
            if (collection.kind == CollectionType.Kind.MAP)
            {
                Operator operator = expression.operator();
                switch (operator)
                {
                    case EQ:
                    case NEQ:
                    case LT:
                    case LTE:
                    case GT:
                    case GTE:
                        indexTargetType = IndexTarget.Type.KEYS_AND_VALUES;
                        break;
                    case CONTAINS:
                    case NOT_CONTAINS:
                        indexTargetType = IndexTarget.Type.VALUES;
                        break;
                    case CONTAINS_KEY:
                    case NOT_CONTAINS_KEY:
                        indexTargetType = IndexTarget.Type.KEYS;
                        break;
                    default:
                        throw new InvalidRequestException("Invalid operator " + operator + " for map type");
                }
            }
        }
        return indexTargetType;
    }

    /**
     * Get an iterator over the rows for this partition key. Builds a search view that includes all memtables and all
     * {@link SSTableSet#LIVE} sstables.
     * @param keys
     * @param executionController
     * @return
     */
    public UnfilteredRowIterator getPartition(List<PrimaryKey> keys, ReadExecutionController executionController)
    {
        if (keys == null)
            throw new IllegalArgumentException("non-null keys required");
        if (keys.isEmpty())
            throw new IllegalArgumentException("At least one primary key is required!");

        SinglePartitionReadCommand partition = SinglePartitionReadCommand.create(cfs.metadata(),
                                                                                 command.nowInSec(),
                                                                                 command.columnFilter(),
                                                                                 RowFilter.NONE,
                                                                                 DataLimits.NONE,
                                                                                 keys.get(0).partitionKey(),
                                                                                 makeFilter(keys));
        return partition.queryMemtableAndDisk(cfs, executionController);
    }

    /**
     * Get an iterator over the rows for this partition key. Restrict the search to the specified view.
     * @param key
     * @param executionController
     * @return
     */
    public UnfilteredRowIterator getPartition(PrimaryKey key, ColumnFamilyStore.ViewFragment view, ReadExecutionController executionController)
    {
        if (key == null)
            throw new IllegalArgumentException("non-null key required");

        SinglePartitionReadCommand partition = getPartitionReadCommand(key, executionController);

        // Class to transform the row to include its source table.
        Function<Object, Transformation<BaseRowIterator<?>>> rowTransformer = (Object sourceTable) -> new Transformation<>()
        {
            @Override
            protected Row applyToStatic(Row row)
            {
                return new RowWithSourceTable(row, sourceTable);
            }

            @Override
            protected Row applyToRow(Row row)
            {
                return new RowWithSourceTable(row, sourceTable);
            }
        };

        return partition.queryMemtableAndDisk(cfs, view, rowTransformer, executionController);
    }

    public SinglePartitionReadCommand getPartitionReadCommand(PrimaryKey key, ReadExecutionController executionController)
    {
        if (key == null)
            throw new IllegalArgumentException("non-null key required");

        return SinglePartitionReadCommand.create(cfs.metadata(),
                                                 command.nowInSec(),
                                                 command.columnFilter(),
                                                 RowFilter.none(),
                                                 DataLimits.NONE,
                                                 key.partitionKey(),
                                                 makeFilter(key));
    }

    private void updateIndexMetricsQueriesCount(Plan plan)
    {
        HashSet<IndexContext> queriedIndexesContexts = new HashSet<>();
        plan.visitIndexesRecursive(queriedIndexesContexts::add);
        queriedIndexesContexts.forEach(indexContext ->
                                       indexContext.getIndexMetrics()
                                                   .ifPresent(m -> m.queriesCount.inc()));
    }

    Plan buildPlan()
    {
        Plan.KeysIteration keysIterationPlan = buildKeysIterationPlan();
        Plan.RowsIteration rowsIteration = planFactory.fetch(keysIterationPlan);

        rowsIteration = planFactory.recheckFilter(command.rowFilter().withoutOrderingExpressions(), rowsIteration);
        rowsIteration = planFactory.limit(rowsIteration, command.limits().rows());

        // Limit the number of intersected clauses before optimizing so we reduce the size of the
        // plan given to the optimizer and hence reduce the plan search space and speed up optimization.
        // It is possible that some index operators like ':' expand to a huge number of MATCH predicates
        // (see CNDB-10085) and could overload the optimizer.
        // The intersected subplans are ordered by selectivity in the way the best ones are at the beginning
        // of the list, therefore this limit is unlikely to remove good branches of the tree.
        // The limit here is higher than the final limit, so that the optimizer has a bit more freedom
        // in which predicates it leaves in the plan and the probability of accidentally removing a good branch
        // here is even lower.
        int intersectionClauseLimit = CassandraRelevantProperties.SAI_INTERSECTION_CLAUSE_LIMIT.getInt();
        Plan.RowsIteration origPlan = rowsIteration.limitIntersectedClauses(intersectionClauseLimit * 3);
        Plan.RowsIteration plan = origPlan;

        if (QUERY_OPT_LEVEL > 0)
            plan = origPlan.optimize();

        plan = plan.limitIntersectedClauses(intersectionClauseLimit);
        queryContext.recordQueryPlan(origPlan, plan);
        updateIndexMetricsQueriesCount(plan);

        if (logger.isTraceEnabled())
            logger.trace("Query execution plan:\n" + plan.toStringRecursive(Redaction.REDACT));

        if (Tracing.isTracing())
        {
            Tracing.trace("Query execution plan:\n" + plan.toStringRecursive(Redaction.NONE));
            List<Plan.IndexScan> origIndexScans = keysIterationPlan.nodesOfType(Plan.IndexScan.class);
            List<Plan.IndexScan> selectedIndexScans = plan.nodesOfType(Plan.IndexScan.class);
            Tracing.trace("Selecting {} {} of {} out of {} indexes",
                          selectedIndexScans.size(),
                          selectedIndexScans.size() > 1 ? "indexes with cardinalities" : "index with cardinality",
                          selectedIndexScans.stream().map(s -> "" + ((long) s.expectedKeys())).collect(Collectors.joining(", ")),
                          origIndexScans.size());
        }
        return plan;
    }

    private Plan.KeysIteration buildKeysIterationPlan()
    {
        // Remove the ORDER BY filter expression from the filter tree, as it is added below.
        var filterElement = filterOperation().filter(e -> !Orderer.isFilterExpressionOrderer(e));
        Plan.KeysIteration keysIterationPlan = Operation.Node.buildTree(this, filterElement)
                                                             .analyzeTree(this)
                                                             .plan(this);

        // Because the orderer has a specific queue view
        if (orderer != null)
            keysIterationPlan = planFactory.sort(keysIterationPlan, orderer);

        // This would mean we have no WHERE nor ANN clauses at all; this can happen in case an index was dropped after the
        // query was initiated
        if (keysIterationPlan == planFactory.everything)
            throw invalidRequest(INDEX_MAY_HAVE_BEEN_DROPPED);

        return keysIterationPlan;
    }

    public Iterator<? extends PrimaryKey> buildIterator(Plan plan)
    {
        try
        {
            Plan.KeysIteration keysIteration = plan.firstNodeOfType(Plan.KeysIteration.class);
            assert keysIteration != null : "No index scan found";
            return keysIteration.execute(this);
        }
        finally
        {
            // Because we optimize the plan, it is possible that there exist iterators that we
            // constructed but which weren't used by the final plan.
            // Let's close them here, so they don't hold the resources.
            closeUnusedIterators();
        }
    }

    /**
     * Creates an iterator over keys of rows that match the given WHERE predicate.
     * Does not cache the iterator!
     */
    private KeyRangeIterator buildIterator(Expression predicate)
    {
        if (predicate.getOp() == Expression.Op.NESTED)
            return buildNestedIterator(predicate);

        QueryView view = getQueryView(predicate.context);
        return KeyRangeTermIterator.build(predicate, view, mergeRange, queryContext, false);
    }

    /**
     * Builds the key iterator of an {@link Expression.Op#NESTED} expression — a {@code CONTAINS ELEMENT} group
     * served with index-level per-element precision (nested-data stage N3.2, opensearch-catchup W2-N3b).
     * <p>
     * Per source (memtable or sstable), the group's sub-predicates are intersected as narrowly as that source
     * allows, and the per-source results are unioned:
     * <ul>
     *   <li>sstables whose involved indexes carry element ordinals in every segment (built at
     *       {@link Version#NESTED_EARLIEST}+): per-element {@code (rowId, ordinal)} intersection via
     *       {@link NestedIntersectionIterator} — the precision layer;</li>
     *   <li>sstables lacking ordinals anywhere (pre-GA builds; no rebuild required): per-sstable row-level AND
     *       of the sub-predicates;</li>
     *   <li>memtables: row-level AND over the memtable indexes (the memtable index stores per-key ordinal sets
     *       for flushing, but its query path intentionally stays row-level — the per-element row post-filter
     *       corrects the overshoot and memtable rows are cheap to re-read).</li>
     * </ul>
     * The per-source pairing above is only sound when every sub-predicate's view covers exactly the same
     * sources: the views are built sequentially with no cross-index atomicity, so a flush or compaction landing
     * between two {@link #getQueryView} calls makes them disagree (e.g. one view sees a memtable that another
     * view only sees as its flushed sstable). A source absent from a view is NOT term-absence — view membership
     * is term-independent — so pairing across skewed views could silently drop true matches. When the views do
     * not agree ({@link #viewsAgreeOnSources}), the whole group degrades to the skew-safe row-level plan
     * ({@link #buildRowLevelNestedIterator}), where each sub-predicate is served completely by its own view.
     * All of this is a candidate generator only — the unconditional per-element post-filter
     * ({@link org.apache.cassandra.db.filter.RowFilter.NestedExpression#isSatisfiedBy}) guarantees correctness
     * by removing false positives, but it can never resurrect a dropped candidate, hence the care above.
     */
    private KeyRangeIterator buildNestedIterator(Expression nested)
    {
        List<Expression> subs = nested.getNestedSubExpressions();
        assert subs != null && subs.size() >= 2;

        List<QueryView> views = new ArrayList<>(subs.size());
        Set<SSTableIndex> referencedIndexes = new HashSet<>();
        for (Expression sub : subs)
        {
            QueryView view = getQueryView(sub.context);
            views.add(view);
            referencedIndexes.addAll(view.sstableIndexes);
        }

        // Concurrent flush/compaction between the getQueryView calls above: per-source pairing would lose
        // true matches, fall back to the row-level plan where each leaf handles its own view completely.
        if (!viewsAgreeOnSources(views))
        {
            Tracing.trace("Nested query views disagree on sources (concurrent flush or compaction); using row-level intersection");
            return buildRowLevelNestedIterator(subs, views);
        }

        List<KeyRangeIterator> parts = new ArrayList<>();
        try
        {
            // 1. Memtables: row-level AND over each sub-predicate's memtable indexes (the views agree on the
            // covered memtables, so every sub-predicate searches the same memtable set).
            KeyRangeIntersectionIterator.Builder memtableIntersection = KeyRangeIntersectionIterator.builder(subs.size());
            try
            {
                for (int i = 0; i < subs.size(); i++)
                {
                    KeyRangeIterator memtableIterator = subs.get(i).context.searchMemtable(queryContext, views.get(i).memtableIndexes, subs.get(i), mergeRange);
                    memtableIntersection.add(memtableIterator == null ? KeyRangeIterator.empty() : memtableIterator);
                }
            }
            catch (Throwable t)
            {
                // the iterators already added to the builder are not part of `parts` yet
                FileUtils.closeQuietly(memtableIntersection.ranges());
                throw t;
            }
            KeyRangeIterator memtablePart = memtableIntersection.build();
            if (memtablePart.getMaxKeys() > 0)
                parts.add(memtablePart);
            else
                FileUtils.closeQuietly(memtablePart);

            // 2. SSTables: group the involved per-path indexes by sstable (by Descriptor — SSTableReader
            // instances may differ across views for the same sstable). The views agree on the covered
            // sstables, so every descriptor gets one index per sub-predicate.
            Map<Descriptor, SSTableIndex[]> indexesBySSTable = new HashMap<>();
            for (int i = 0; i < subs.size(); i++)
                for (SSTableIndex index : views.get(i).sstableIndexes)
                    indexesBySSTable.computeIfAbsent(index.getSSTable().descriptor, s -> new SSTableIndex[subs.size()])[i] = index;

            for (Map.Entry<Descriptor, SSTableIndex[]> entry : indexesBySSTable.entrySet())
            {
                SSTableIndex[] indexes = entry.getValue();
                // guaranteed by viewsAgreeOnSources; never skip silently — that would drop true matches
                for (SSTableIndex index : indexes)
                    if (index == null)
                        throw new IllegalStateException("Nested query views unexpectedly disagree on sstable " + entry.getKey());

                queryContext.checkpoint();
                queryContext.addSstablesHit(1);

                KeyRangeIterator sstablePart = buildNestedSSTableIterator(subs, indexes);
                if (sstablePart != null && sstablePart.getMaxKeys() > 0)
                    parts.add(sstablePart);
                else
                    FileUtils.closeQuietly(sstablePart);
            }

            return KeyRangeTermIterator.wrap(KeyRangeUnionIterator.build(parts), referencedIndexes, queryContext);
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(parts);
            throw Throwables.cleaned(t);
        }
    }

    /**
     * Returns whether all views cover exactly the same sources: the same memtables (by identity) and the same
     * sstables (by {@link Descriptor} — {@link SSTableReader} does not define equality and instances may differ
     * across views for the same on-disk sstable). Only then may {@link #buildNestedIterator} pair the views'
     * indexes per source; see {@link #sourcesAgree}.
     */
    private static boolean viewsAgreeOnSources(List<QueryView> views)
    {
        List<Set<Descriptor>> perViewSSTables = new ArrayList<>(views.size());
        List<Set<Memtable>> perViewMemtables = new ArrayList<>(views.size());
        for (QueryView view : views)
        {
            Set<Descriptor> descriptors = new HashSet<>();
            for (SSTableIndex index : view.sstableIndexes)
                descriptors.add(index.getSSTable().descriptor);
            perViewSSTables.add(descriptors);

            Set<Memtable> memtables = Collections.newSetFromMap(new IdentityHashMap<>());
            for (MemtableIndex index : view.memtableIndexes)
                memtables.add(index.getMemtable());
            perViewMemtables.add(memtables);
        }
        return sourcesAgree(perViewSSTables, perViewMemtables);
    }

    /**
     * Mismatch detection for {@link #buildNestedIterator}'s per-source pairing (nested-data stage N3.2): the
     * i-th entry of each list is the set of sources covered by the i-th sub-predicate's view. Any disagreement
     * — a source present in some views but not all (flush skew: a memtable seen by an earlier view appears
     * only as its flushed sstable in a later view; compaction skew: input and output sstables split across
     * views) — means per-source pairing could silently drop true matches, and the caller must degrade to the
     * skew-safe row-level plan.
     */
    @VisibleForTesting
    static boolean sourcesAgree(List<Set<Descriptor>> perViewSSTables, List<Set<Memtable>> perViewMemtables)
    {
        assert perViewSSTables.size() == perViewMemtables.size();
        for (int i = 1; i < perViewSSTables.size(); i++)
        {
            if (!perViewSSTables.get(i).equals(perViewSSTables.get(0)))
                return false;
            if (!perViewMemtables.get(i).equals(perViewMemtables.get(0)))
                return false;
        }
        return true;
    }

    /**
     * Skew-safe row-level plan for the whole {@code CONTAINS ELEMENT} group — the pre-N3b shape: each
     * sub-predicate is served completely by its own view ({@link KeyRangeTermIterator} over the view's
     * memtables and sstables), and the sub-results are intersected on primary keys. Each leaf is complete for
     * its own view, so view skew cannot drop a true match: a row matching sub A in a memtable and sub B in
     * that memtable's flushed sstable is found by both leaves regardless of which sources their views cover.
     */
    private KeyRangeIterator buildRowLevelNestedIterator(List<Expression> subs, List<QueryView> views)
    {
        KeyRangeIntersectionIterator.Builder intersection = KeyRangeIntersectionIterator.builder(subs.size());
        try
        {
            for (int i = 0; i < subs.size(); i++)
                intersection.add(KeyRangeTermIterator.build(subs.get(i), views.get(i), mergeRange, queryContext, false));
            return intersection.build();
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(intersection.ranges());
            throw Throwables.cleaned(t);
        }
    }

    /**
     * Builds the per-element {@code (rowId, ordinal)} intersection of the group's sub-predicates over one
     * sstable, or falls back to the row-level AND of the sub-predicates over that sstable when any involved
     * index segment does not carry ordinals (see {@link InvertedIndexSearcher#searchElementOrdinalPostings}).
     */
    @SuppressWarnings("resource")
    private KeyRangeIterator buildNestedSSTableIterator(List<Expression> subs, SSTableIndex[] indexes) throws Exception
    {
        // Gather each sub-predicate's ordinal-bearing postings across the segments of its index. Any segment
        // without ordinals (pre-GA build) fails the whole sstable over to the row-level fallback.
        List<PostingList> subPostings = new ArrayList<>(subs.size());
        // the current sub-predicate's per-segment postings, tracked outside the loop so that a mid-loop throw
        // (I/O errors, AbortedOperationException from the timeout checkpoints) closes the in-progress list too
        List<PostingList> segmentPostings = null;
        try
        {
            for (int i = 0; i < subs.size(); i++)
            {
                segmentPostings = new ArrayList<>();
                List<Long> segmentOffsets = new ArrayList<>();
                for (Segment segment : indexes[i].getSegments())
                {
                    if (!segment.intersects(mergeRange))
                        continue;
                    if (!(segment.getIndexSearcher() instanceof InvertedIndexSearcher))
                        return closeAndFallBackToRowLevel(subPostings, segmentPostings, subs, indexes);
                    PostingList postings = ((InvertedIndexSearcher) segment.getIndexSearcher()).searchElementOrdinalPostings(subs.get(i), queryContext);
                    if (postings == null)
                        return closeAndFallBackToRowLevel(subPostings, segmentPostings, subs, indexes);
                    segmentPostings.add(postings);
                    segmentOffsets.add(segment.metadata.segmentRowIdOffset);
                }
                if (segmentPostings.isEmpty())
                {
                    // no segment of this sub-predicate's index intersects the key range: nothing can match here
                    FileUtils.closeQuietly(subPostings);
                    return null;
                }
                subPostings.add(NestedIntersectionIterator.SegmentOrdinalPostings.concat(segmentPostings, segmentOffsets));
                segmentPostings = null; // ownership transferred to subPostings
            }

            SSTableIndex first = indexes[0];
            PrimaryKey.Factory keyFactory = subs.get(0).context.keyFactory();
            PrimaryKey minimumKey = keyFactory.createPartitionKeyOnly(first.minKey());
            PrimaryKey maximumKey = keyFactory.createPartitionKeyOnly(first.maxKey());
            // Ordinal-bearing posting lists count (rowId, elementOrdinal) PAIRS — row ids repeat once per
            // matching element — so the min over their sizes over-reports the matching ROW count by the
            // per-row element multiplicity. Cap the estimate at the smallest index's indexed-row count; the
            // exact distinct-row count would need per-term metadata (tracked as a follow-up).
            long rowCountCap = Long.MAX_VALUE;
            for (SSTableIndex index : indexes)
                rowCountCap = Math.min(rowCountCap, index.getRowCount());
            // acquired last, right before the build call that takes ownership: nothing in between can throw
            PrimaryKeyMap primaryKeyMap = first.getSSTableContext().primaryKeyMapFactory().newPerSSTablePrimaryKeyMap();
            return NestedIntersectionIterator.build(subPostings, primaryKeyMap, minimumKey, maximumKey, rowCountCap, queryContext);
        }
        catch (Throwable t)
        {
            if (segmentPostings != null)
                FileUtils.closeQuietly(segmentPostings);
            FileUtils.closeQuietly(subPostings);
            throw t;
        }
    }

    /**
     * Row-level per-sstable fallback for {@link #buildNestedSSTableIterator}: intersects the plain per-sstable
     * search results of the sub-predicates. Used for sstables whose index builds predate element ordinals
     * ({@link Version#NESTED_EARLIEST}); such sstables never need a rebuild for correctness — {@code nodetool
     * rebuild_index} upgrades them to the per-element precision layer.
     */
    private KeyRangeIterator closeAndFallBackToRowLevel(List<PostingList> subPostings,
                                                        List<PostingList> segmentPostings,
                                                        List<Expression> subs,
                                                        SSTableIndex[] indexes) throws Exception
    {
        FileUtils.closeQuietly(subPostings);
        FileUtils.closeQuietly(segmentPostings);
        // emptied so that the caller's catch-all cleanup cannot close the postings a second time if the
        // row-level searches below throw
        subPostings.clear();
        segmentPostings.clear();

        KeyRangeIntersectionIterator.Builder intersection = KeyRangeIntersectionIterator.builder(subs.size());
        try
        {
            for (int i = 0; i < subs.size(); i++)
            {
                KeyRangeIterator keyIterator = indexes[i].search(subs.get(i), mergeRange, queryContext, false);
                intersection.add(keyIterator == null ? KeyRangeIterator.empty() : keyIterator);
            }
            return intersection.build();
        }
        catch (Throwable t)
        {
            // close the iterators a previous loop iteration already handed to the builder
            FileUtils.closeQuietly(intersection.ranges());
            throw t;
        }
    }

    /**
     * Creates a consistent view of indexes.
     * Invocations are memorized - multiple calls for the same context return the same view.
     * The views are kept for the lifetime of this {@code QueryController}.
     */
    public QueryView getQueryView(IndexContext context)
    {
        return queryViews.computeIfAbsent(context,
                                          c -> new QueryView.Builder(c, mergeRange).build());
    }

    private float avgCellsPerRow()
    {
        long cells = 0;
        long rows = 0;
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            rows += sstable.getTotalRows();
            cells += sstable.getEstimatedCellPerPartitionCount().mean() * sstable.getEstimatedCellPerPartitionCount().count();
        }
        return rows == 0 ? 0.0f : ((float) cells) / rows;
    }

    private float avgRowSizeInBytes()
    {
        long totalLength = 0;
        long rows = 0;
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            rows += sstable.getTotalRows();
            totalLength += sstable.uncompressedLength();
        }
        return rows == 0 ? 0.0f : ((float) totalLength) / rows;
    }

    public FilterTree buildFilter()
    {
        return Operation.Node.buildTree(this, filterOperation()).analyzeTree(this).filterTree();
    }

    private Plan.KeysIteration buildHalfRangeFromInequality(Expression originPredicate, Operator op)
    {
        assert originPredicate.getOp() == Expression.Op.NOT_EQ : "assumes inequality";
        assert originPredicate.lower.value == originPredicate.upper.value : "assumes lower and upper are the same in inequality";

        Expression halfRange = new Expression(originPredicate.context);
        halfRange.add(op, originPredicate.lower.value.raw);
        long matchingRowCount = Math.min(estimateMatchingRowCount(halfRange), planFactory.tableMetrics.rows);
        return planFactory.indexScan(halfRange, matchingRowCount);
    }

    /**
     * Builds a plan for a restriction with inequality. It's implemented as
     * union of two ranges, before the value and after the value.
     * If the column type is truncatable, e.g., BigInteger or BigDecimal,
     * then it returns a full index scan, since the ranges might result
     * in false negatives when a truncated value is equivalent to
     * the value to exclude.
     * @param predicate Inequality expression with indexContext
     * @return A plan on the index, which can also result false positives.
     */
    private Plan.KeysIteration buildInequalityPlan(Expression predicate)
    {
        assert predicate.getOp()== Expression.Op.NOT_EQ : "Only inequality predicate is expected";

        if (TypeUtil.supportsRounding(predicate.validator))
            return planFactory.fullIndexScan(predicate.context);
        else
        {
            Plan.KeysIteration left = buildHalfRangeFromInequality(predicate, Operator.LT);
            Plan.KeysIteration right = buildHalfRangeFromInequality(predicate, Operator.GT);
            return planFactory.union(new ArrayList<>(Arrays.asList(left, right)), true);
        }
    }

    /**
     * Build a {@link Plan} from the given list of expressions by applying given operation (OR/AND).
     * Building of such builder involves index search, results of which are persisted in the internal resources list
     *
     * @param builder The plan node builder which receives the built index scans
     * @param expressions The expressions to build the plan from
     */
    void buildPlanForExpressions(Plan.Builder builder, Collection<Expression> expressions)
    {
        Operation.OperationType op = builder.type;
        assert !expressions.isEmpty() : "expressions should not be empty for " + op + " in " + command.rowFilter().root;

        assert !expressions.stream().anyMatch(e -> e.operation == Expression.Op.ORDER_BY);

        // we cannot use indexes with OR if we have a mix of indexed and non-indexed columns (see CNDB-10142)
        if (op == Operation.OperationType.OR && !expressions.stream().allMatch(e -> e.context.isIndexed()))
        {
            builder.add(planFactory.everything);
            return;
        }

        IndexHints hints = command.rowFilter().indexHints;

        for (Expression expression : expressions)
        {
            // FILTER_ONLY expressions (the pattern post-filter of the ngram-sibling infix rewrite,
            // opensearch-catchup PERF-FU6) contribute no index scan: their candidate generation is served by
            // the PLAN_ONLY gram expressions of the same group.
            if (!expression.plannable())
                continue;

            if (expression.context.isIndexed())
            {
                // Skip the expressions using indexes that are excluded by the user-provided hints
                if (hints.excludes(expression.context.getIndexName()))
                    continue;

                if (expression.getOp() == Expression.Op.NOT_EQ)
                    builder.add(buildInequalityPlan(expression));
                else
                {
                    long expectedMatchingRowCount = Math.min(estimateMatchingRowCount(expression), planFactory.tableMetrics.rows);
                    builder.add(planFactory.indexScan(expression, expectedMatchingRowCount));
                }
            }
        }
    }

    /**
     * Adds the plan leaf of an {@link Expression.Op#NESTED} expression (a {@code CONTAINS ELEMENT} group served
     * with per-element intersection, nested-data stage N3.2) to the given builder. The matching-row estimate
     * comes from actually building the nested iterator (memorized in {@code keyIterators} for execution), like
     * the legacy index estimation path.
     */
    void buildPlanForNestedExpression(Plan.Builder builder, Expression nested)
    {
        assert nested.getOp() == Expression.Op.NESTED;
        long expectedMatchingRowCount = Math.min(estimateMatchingRowCount(nested), planFactory.tableMetrics.rows);
        builder.add(planFactory.indexScan(nested, expectedMatchingRowCount));
    }

    @Override
    public Iterator<? extends PrimaryKey> getKeysFromIndex(Expression predicate)
    {
        Collection<KeyRangeIterator> rangeIterators = keyIterators.get(predicate);
        // This will be non-empty only if we created the iterator as part of the query planning process.
        if (!rangeIterators.isEmpty())
        {
            KeyRangeIterator iterator = rangeIterators.iterator().next();
            keyIterators.remove(predicate, iterator);  // remove so we never accidentally reuse the same iterator
            return iterator;
        }

        return buildIterator(predicate);
    }

    /**
     * Use the configured {@link Orderer} to create an iterator that sorts the whole table by a specific column.
     */
    @Override
    public CloseableIterator<PrimaryKeyWithSortKey> getTopKRows(Expression predicate, int softLimit)
    {
        // Only the disk format limits the features of the index, but we also fail for in memory indexes because they
        // will fail when flushed.
        if (orderer.isBM25() && !orderer.context.version().onOrAfter(Version.BM25_EARLIEST))
        {
            throw new FeatureNeedsIndexRebuildException(String.format(INDEX_VERSION_DOES_NOT_SUPPORT_BM25,
                                                                      orderer.context.getIndexName()));
        }

        MemtableSearcher memtableSearcher = index -> index.orderBy(queryContext, orderer, predicate, mergeRange, softLimit);
        SSTableSearcher ssTableSearcher = (index, totalRows) -> index.orderBy(orderer, predicate, mergeRange, queryContext, softLimit, totalRows);
        return searchTopKRows(memtableSearcher, ssTableSearcher);
    }

    /**
     * Use the configured {@link Orderer} to sort the rows from the given source iterator.
     */
    public CloseableIterator<PrimaryKeyWithSortKey> getTopKRows(KeyRangeIterator source, int softLimit)
    {
        try
        {
            var primaryKeys = materializeKeys(source);
            if (primaryKeys.isEmpty())
            {
                FileUtils.closeQuietly(source);
                return CloseableIterator.emptyIterator();
            }
            var result = getTopKRows(primaryKeys, softLimit);
            // We cannot close the source iterator eagerly because it produces partially loaded PrimaryKeys
            // that might not be needed until a deeper search into the ordering index, which happens after
            // we exit this block.
            return CloseableIterator.withOnClose(result, source);
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(source);
            throw t;
        }
    }

    /**
     * Materialize the keys from the given source iterator. If there is a meaningful {@link #mergeRange}, the keys
     * are filtered to only include those within the range. Note: does not close the source iterator.
     * @param source The source iterator to materialize keys from.
     * @return The list of materialized keys within the {@link #mergeRange}.
     */
    private List<PrimaryKey> materializeKeys(KeyRangeIterator source)
    {
        // Skip to the first key (which is really just a token) in the range if it is not the minimum token
        if (!mergeRange.left.isMinimum())
            source.skipTo(firstPrimaryKey);

        if (!source.hasNext())
            return List.of();

        var maxToken = primaryKeyFactory().createTokenOnly(mergeRange.right.getToken());
        var hasLimitingMaxToken = !maxToken.token().isMinimum() && maxToken.compareTo(source.getMaximum()) < 0;
        List<PrimaryKey> primaryKeys = new ArrayList<>();
        while (source.hasNext())
        {
            var next = source.next();
            if (hasLimitingMaxToken && next.compareTo(maxToken) > 0)
                break;
            primaryKeys.add(next);
        }
        return primaryKeys;
    }

    private CloseableIterator<PrimaryKeyWithSortKey> getTopKRows(List<PrimaryKey> sourceKeys, int softLimit)
    {
        Tracing.logAndTrace(logger, "SAI predicates produced {} keys", sourceKeys.size());

        MemtableSearcher memtableSearcher = index -> List.of(index.orderResultsBy(queryContext,
                                                                                  sourceKeys,
                                                                                  orderer,
                                                                                  softLimit));
        SSTableSearcher ssTableSearcher = (index, totalRows) -> index.orderResultsBy(queryContext,
                                                                                     sourceKeys,
                                                                                     orderer,
                                                                                     softLimit,
                                                                                     totalRows);
        return searchTopKRows(memtableSearcher, ssTableSearcher);
    }

    private CloseableIterator<PrimaryKeyWithSortKey> searchTopKRows(MemtableSearcher memtableSearcher, SSTableSearcher ssTableSearcher)
    {
        List<CloseableIterator<PrimaryKeyWithSortKey>> memtableResults = new ArrayList<>();
        try
        {
            QueryView view = getQueryView(orderer.context);
            if (orderer.isBM25())
            {
                // Pre-calculate term expressions
                List<Pair<ByteBuffer, Expression>> termAndExpressions = new ArrayList<>();
                for (ByteBuffer term : orderer.getQueryTerms())
                {
                    Expression termExpression = new Expression(orderer.context)
                                                .add(Operator.ANALYZER_MATCHES, term);
                    termAndExpressions.add(Pair.create(term, termExpression));
                }

                for (MemtableIndex index : view.memtableIndexes)
                    orderer.bm25stats.add(index.getRowCount(),
                                          index.getApproximateTermCount(),
                                          termAndExpressions,
                                          termExpression -> index.estimateMatchingRowsCount(termExpression));
                for (SSTableIndex index : view.sstableIndexes)
                    orderer.bm25stats.add(index.getRowCount(),
                                          index.getApproximateTermCount(),
                                          termAndExpressions,
                                          termExpression -> index.getMatchingRowsCount(termExpression, mergeRange, queryContext));
                // No documents indexed, the iterator will be empty
                if (orderer.bm25stats.getDocCount() == 0)
                    return CloseableIterator.emptyIterator();
            }

            for (MemtableIndex index : view.memtableIndexes)
                memtableResults.addAll(memtableSearcher.search(index));
            List<CloseableIterator<PrimaryKeyWithSortKey>> sstableScoredPrimaryKeyIterators = searchSSTables(view, ssTableSearcher);
            sstableScoredPrimaryKeyIterators.addAll(memtableResults);
            return MergeIterator.getNonReducingCloseable(sstableScoredPrimaryKeyIterators, orderer.getComparator());
        }
        catch (QueryView.Builder.MissingIndexException e)
        {
            if (orderer.context.isDropped())
                throw invalidRequest(TopKProcessor.INDEX_MAY_HAVE_BEEN_DROPPED);
            else
                throw new IllegalStateException("Index not found but hasn't been dropped", e);
        }
        catch (Throwable t)
        {
            if (!memtableResults.isEmpty())
                FileUtils.closeQuietly(memtableResults);
            throw t;
        }
    }

    @FunctionalInterface
    interface SSTableSearcher
    {
        List<CloseableIterator<PrimaryKeyWithSortKey>> search(SSTableIndex index, long totalRows) throws Exception;
    }

    @FunctionalInterface
    interface MemtableSearcher
    {
        List<CloseableIterator<PrimaryKeyWithSortKey>> search(MemtableIndex index);
    }
    /**
     * Create the list of iterators over {@link PrimaryKeyWithSortKey} from the given {@link QueryView}.
     * @param queryView The view to use to create the iterators.
     * @return The list of iterators over {@link PrimaryKeyWithSortKey}.
     */
    private List<CloseableIterator<PrimaryKeyWithSortKey>> searchSSTables(QueryView queryView, SSTableSearcher searcher)
    {
        List<CloseableIterator<PrimaryKeyWithSortKey>> results = new ArrayList<>();
        long totalRows = queryView.getTotalSStableRows();
        for (var index : queryView.sstableIndexes)
        {
            try
            {
                var iterators = searcher.search(index, totalRows);
                results.addAll(iterators);
            }
            catch (Throwable ex)
            {
                // Close any iterators that were successfully opened before the exception
                FileUtils.closeQuietly(results);
                if (logger.isDebugEnabled() && !(ex instanceof AbortedOperationException))
                {
                    var msg = String.format("Failed search on index %s, aborting query.", index.getSSTable());
                    logger.debug(index.getIndexContext().logMessage(msg), ex);
                }
                throw Throwables.cleaned(ex);
            }
        }
        return results;
    }

    public IndexFeatureSet indexFeatureSet()
    {
        return indexFeatureSet;
    }

    public Orderer getOrderer()
    {
        return orderer;
    }

    /**
     * Returns whether this query is selecting the {@link PrimaryKey}.
     * The query selects the key if the clustering index filter for the command wants the row.
     * If the key has no clustering information, it is always selected.
     * <p>
     * Checking the clustering index filter is important in paged queries where the {@link ClusteringIndexSliceFilter}
     * for subsequent paged queries may not select rows that are returned by the index search because that is
     * initially partition based.
     *
     * @param key The {@link PrimaryKey} to be tested
     * @return true if the key is selected by the query
     */
    public boolean selects(PrimaryKey key)
    {
        return !key.hasClustering() ||
               command.clusteringIndexFilter(key.partitionKey()).selects(key.clustering());
    }

    @Nullable
    private StorageAttachedIndex getBestIndexFor(RowFilter.Expression expression)
    {
        return cfs.indexManager.getBestIndexFor(expression, command.rowFilter().indexHints, StorageAttachedIndex.class)
                               .orElse(null);
    }

    /**
     * Returns whether the index behind the given context is queryable on this node (its initial build completed
     * successfully). Reading from a non-queryable index would silently miss whatever the pending build has not
     * covered yet, so callers resolving auxiliary indexes through {@link #indexContextFor} (which bypasses the
     * regular query-plan queryability gate) must include this in their eligibility predicate.
     */
    public boolean isIndexQueryable(IndexContext context)
    {
        return cfs.indexManager.isIndexQueryable(context.getIndexName());
    }

    /**
     * Returns the {@link IndexContext} of the SAI index on the given column, used by facet scans (which read the
     * ordered term dictionaries of several indexed columns in a single query; only the first facet's column is
     * described by a filter expression/orderer). Returns {@code null} if the column has no SAI index.
     */
    @Nullable
    public IndexContext indexContextFor(ColumnMetadata column)
    {
        return indexContextFor(column, context -> true);
    }

    /**
     * Returns the {@link IndexContext} of an SAI index on the given column that satisfies the given eligibility
     * predicate, or {@code null} if the column has no eligible SAI index. A column may carry several SAI indexes
     * (e.g. a non-analyzed and an analyzed one), so callers with per-index-kind requirements must pass them here
     * instead of validating whatever index happens to be listed first. When the query's planned ordering index is
     * on the given column and eligible, it is preferred, keeping the scan aligned with the planned index.
     */
    @Nullable
    public IndexContext indexContextFor(ColumnMetadata column, java.util.function.Predicate<IndexContext> eligible)
    {
        if (orderer != null && column.equals(orderer.context.getDefinition()) && eligible.test(orderer.context))
            return orderer.context;

        for (Index index : cfs.indexManager.listIndexes())
        {
            if (index instanceof StorageAttachedIndex)
            {
                IndexContext context = ((StorageAttachedIndex) index).getIndexContext();
                if (column.equals(context.getDefinition()) && eligible.test(context))
                    return context;
            }
        }
        return null;
    }

    /**
     * Resolves an ngram-analyzed sibling SAI index of the given column that is eligible to serve as the
     * candidate generator for an infix pattern expression whose primary index is {@code primary}
     * (opensearch-catchup PERF-FU6, see {@link NgramSiblingRewrite}): a different index on the same column,
     * analyzed with an ngram tokenizer whose shape and {@code max_term_size} headroom provably rule out false
     * negatives ({@link NgramSiblingRewrite#eligibleSibling}), queryable on this node (an incomplete initial
     * build would silently miss rows) and not excluded by the query's index hints.
     *
     * @return the sibling's context, or {@code null} if the column has no eligible sibling
     */
    @Nullable
    public IndexContext ngramSiblingContextFor(ColumnMetadata column, IndexContext primary)
    {
        IndexHints hints = command.rowFilter().indexHints;
        return indexContextFor(column, context -> context != primary
                                                  && context.isAnalyzed()
                                                  && !context.isCollection()
                                                  && context.getAnalyzerFactory().isNGram()
                                                  && !hints.excludes(context.getIndexName())
                                                  && isIndexQueryable(context)
                                                  && NgramSiblingRewrite.eligibleSibling(primary, context));
    }

    // Note: This method assumes that the selects method has already been called for the
    // key to avoid having to (potentially) call selects twice
    private ClusteringIndexFilter makeFilter(PrimaryKey key)
    {
        ClusteringIndexFilter clusteringIndexFilter = command.clusteringIndexFilter(key.partitionKey());

        if (!indexFeatureSet.isRowAware() || !key.hasClustering())
            return clusteringIndexFilter;
        else
            return new ClusteringIndexNamesFilter(FBUtilities.singleton(key.clustering(), cfs.metadata().comparator),
                                                  clusteringIndexFilter.isReversed());
    }

    private ClusteringIndexFilter makeFilter(List<PrimaryKey> keys)
    {
        PrimaryKey firstKey = keys.get(0);

        assert !indexFeatureSet.isRowAware() ||
               cfs.metadata().comparator.size() == 0 && !firstKey.hasClustering() ||
               cfs.metadata().comparator.size() > 0 && (firstKey.hasClustering() || cfs.metadata().hasStaticColumns()) :
        "PrimaryKey " + firstKey + " clustering does not match table. There should be a clustering of size " + cfs.metadata().comparator.size();

        ClusteringIndexFilter clusteringIndexFilter = command.clusteringIndexFilter(firstKey.partitionKey());
        if (cfs.metadata().comparator.size() == 0 || !firstKey.hasClustering())
        {
            return clusteringIndexFilter;
        }
        else
        {
            nextClusterings.clear();
            for (PrimaryKey key : keys)
                nextClusterings.add(key.clustering());
            return new ClusteringIndexNamesFilter(nextClusterings, clusteringIndexFilter.isReversed());
        }
    }

    /**
     * Used to release all resources and record metrics when query finishes.
     */
    public void finish()
    {
        closeUnusedIterators();
        closeQueryViews();
        if (tableQueryMetrics != null)
            tableQueryMetrics.record(queryContext, command);
    }

    /**
     * Releases all resources and does not record the metrics.
     */
    public void abort()
    {
        closeUnusedIterators();
        closeQueryViews();
    }

    private void closeUnusedIterators()
    {
        Iterator<Map.Entry<Expression, KeyRangeIterator>> entries = keyIterators.entries().iterator();
        while (entries.hasNext())
        {
            FileUtils.closeQuietly(entries.next().getValue());
            entries.remove();
        }
    }

    /**
     * Try to reference all SSTableIndexes before querying on disk indexes.
     *
     * If we attempt to proceed into {@link KeyRangeTermIterator#build(Expression, Set, AbstractBounds, QueryContext, boolean, int)}
     * without first referencing all indexes, a concurrent compaction may decrement one or more of their backing
     * SSTable {@link Ref} instances. This will allow the {@link SSTableIndex} itself to be released and will fail the query.
     */
    private void closeQueryViews()
    {
        Iterator<Map.Entry<IndexContext, QueryView>> entries = queryViews.entrySet().iterator();
        while (entries.hasNext())
        {
            entries.next().getValue().close();
            entries.remove();
        }
    }

    /**
     * Returns the {@link DataRange} list covered by the specified {@link ReadCommand}.
     *
     * @param command a read command
     * @return the data ranges covered by {@code command}
     */
    private static List<DataRange> dataRanges(ReadCommand command)
    {
        if (command instanceof SinglePartitionReadCommand)
        {
            SinglePartitionReadCommand cmd = (SinglePartitionReadCommand) command;
            DecoratedKey key = cmd.partitionKey();
            return Lists.newArrayList(new DataRange(new Bounds<>(key, key), cmd.clusteringIndexFilter()));
        }
        else if (command instanceof PartitionRangeReadCommand)
        {
            return Lists.newArrayList(command.dataRange());
        }
        else if (command instanceof MultiRangeReadCommand)
        {
            MultiRangeReadCommand cmd = (MultiRangeReadCommand) command;
            return cmd.ranges();
        }
        else
        {
            throw new AssertionError("Unsupported read command type: " + command.getClass().getName());
        }
    }

    /**
     * Returns the total count of rows in the sstables which overlap with any of the given ranges
     * and the rows in the memtables restricted to the queried token ranges. Token ranges are
     * approximated to full shards, according to the way how TrieMemtableIndex shards the indexes.
     */
    private long estimateTotalAvailableRows(List<DataRange> ranges)
    {
        long rows = 0;
        for (Memtable memtable : cfs.getAllMemtables())
            rows += Memtable.estimateRowCount(memtable);

        for (SSTableReader sstable : cfs.getLiveSSTables())
            for (DataRange range : ranges)
                if (RangeUtil.intersects(sstable, range.keyRange()))
                    rows += sstable.getTotalRows();

        return rows;
    }

    private static AbstractBounds<PartitionPosition> merge(List<DataRange> ranges)
    {
        DataRange first = ranges.get(0);
        DataRange last = ranges.get(ranges.size() - 1);
        return ranges.size() == 1 ? first.keyRange() : first.keyRange().withNewRight(last.keyRange().right);
    }

    /**
     * Estimates how many rows match the predicate.
     * There are no guarantees. The returned value may come with a significant estimation error.
     * You must not rely on this except for query optimization purposes.
     */
    private long estimateMatchingRowCount(Expression predicate)
    {
        switch (predicate.getOp())
        {
            case EQ:
            case MATCH:
            case PHRASE:
            case CONTAINS_KEY:
            case CONTAINS_VALUE:
            case NOT_EQ:
            case NOT_CONTAINS_KEY:
            case NOT_CONTAINS_VALUE:
            case RANGE:
            case PREFIX:
            case AUTOMATON:
                return (indexFeatureSet.hasTermsHistogram() && QUERY_OPT_USE_TERM_STATS)
                       ? estimateMatchingRowCountUsingHistograms(predicate)
                       : estimateMatchingRowCountUsingIndex(predicate);
            default:
                return estimateMatchingRowCountUsingIndex(predicate);
        }
    }

    /**
     * Estimates the number of matching rows by consulting the terms histograms on the indexes.
     * This is faster but the histograms are not available on indexes before V6.
     */
    private long estimateMatchingRowCountUsingHistograms(Expression predicate)
    {
        assert indexFeatureSet.hasTermsHistogram();
        var queryView = getQueryView(predicate.context);

        long rowCount = 0;
        for (MemtableIndex index : queryView.memtableIndexes)
            rowCount += index.estimateMatchingRowsCount(predicate);

        for (SSTableIndex index : queryView.sstableIndexes)
            rowCount += index.estimateMatchingRowsCount(predicate);

        return rowCount;
    }

    /**
     * Legacy way of estimating predicate selectivity.
     * Runs the search on the index and returns the size of the iterator.
     * Caches the iterator for future use to avoid doing search twice.
     */
    private long estimateMatchingRowCountUsingIndex(Expression predicate)
    {
        // For older indexes we don't have histograms, so we need to construct the iterator
        // and ask for the posting list size.
        KeyRangeIterator iterator = buildIterator(predicate);

        // We're not going to consume the iterator here, so memorize it for future uses.
        // It can be used when executing the plan.
        keyIterators.put(predicate, iterator);
        return iterator.getMaxKeys();
    }

    @Override
    public double estimateAnnSearchCost(Orderer orderer, int limit, long candidates)
    {
        Preconditions.checkArgument(limit > 0, "limit must be > 0");

        QueryView queryView = getQueryView(orderer.context);

        int memoryRerankK = orderer.rerankKFor(limit, VectorCompression.NO_COMPRESSION);
        double cost = 0;
        for (MemtableIndex index : queryView.memtableIndexes)
        {
            // FIXME convert nodes visited to search cost
            int memtableCandidates = (int) Math.min(Integer.MAX_VALUE, candidates);
            cost += ((VectorMemtableIndex) index).estimateAnnNodesVisited(memoryRerankK, memtableCandidates);
        }

        long totalRows = 0;
        for (SSTableIndex index : queryView.sstableIndexes)
            totalRows += index.getSSTable().getTotalRows();

        for (SSTableIndex index : queryView.sstableIndexes)
        {
            for (Segment segment : index.getSegments())
            {
                if (!segment.intersects(mergeRange))
                    continue;
                int segmentLimit = segment.proportionalAnnLimit(limit, totalRows);
                int segmentCandidates = max(1, (int) (candidates * (double) segment.metadata.numRows / totalRows));
                cost += segment.estimateAnnSearchCost(orderer, segmentLimit, segmentCandidates);
            }
        }
        return cost;
    }
}
