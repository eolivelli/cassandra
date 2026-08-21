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
import java.util.Comparator;
import java.util.List;
import java.util.SortedMap;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import javax.annotation.Nullable;

import org.apache.commons.lang3.tuple.Triple;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BaseRowIterator;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexSearcher.ScoreOrderedResultRetriever;
import org.apache.cassandra.index.sai.utils.InMemoryPartitionIterator;
import org.apache.cassandra.index.sai.utils.InMemoryUnfilteredPartitionIterator;
import org.apache.cassandra.index.sai.utils.PartitionInfo;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.TopKSelector;

import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

/**
 * Processor applied to SAI based ORDER BY queries.
 * </p>
 * On a replica:
 * <ul>
 *     <li>filter(ScoreOrderedResultRetriever) is used to collect up to the top-K rows.</li>
 *     <li>We store any tombstones as well, to avoid losing them during coordinator reconciliation.</li>
 *     <li>The result is returned in PK order so that coordinator can merge from multiple replicas.</li>
 * </ul>
 * On a coordinator:
 * <ul>
 *     <li>reorder(PartitionIterator) is used to consume all rows from the provided partitions,
 *     compute the order based on either a column ordering or a similarity score, and keep top-K.</li>
 *     <li>The result is returned in score/sortkey order.</li>
 * </ul>
 */
public class TopKProcessor
{
    public static final String INDEX_MAY_HAVE_BEEN_DROPPED = "An index may have been dropped. Ordering on non-clustering " +
                                                             "column requires the column to be indexed";
    protected static final Logger logger = LoggerFactory.getLogger(TopKProcessor.class);
    private static final VectorTypeSupport vts = VectorizationProvider.getInstance().getVectorTypeSupport();

    private final ReadCommand command;
    private final IndexContext indexContext;
    private final RowFilter.Expression expression;
    private final ColumnMetadata scoreColumn;
    // Lazily compute this value, if needed.
    private VectorFloat<?> queryVector = null;

    private final int limit;

    /**
     * Whether the query has no top-k limit. This is exactly the index-ordered GROUP BY aggregation case (Mode R):
     * those queries stream ALL matching rows in grouped column order (the user LIMIT counts groups and is applied at
     * the coordinator fold), while bounded top-k queries (ANN/BM25/ORDER BY) always carry a LIMIT (enforced by
     * {@code StorageAttachedIndex#validate}, which only exempts the AGGREGATE_BY_INDEXED_COLUMN aggregation kind).
     * Unlimited queries have no other bound on the rows they materialize, so they (and only they) are subject to the
     * {@link Guardrails#saiGroupByRows} guardrail, both on the replica ({@link #filter}) and on the coordinator
     * ({@link #reorder}).
     */
    private final boolean unlimited;

    public TopKProcessor(ReadCommand command)
    {
        this.command = command;

        Pair<IndexContext, RowFilter.Expression> indexAndExpression = findTopKIndexContext();
        // this can happen in case an index was dropped after the query was initiated
        if (indexAndExpression == null)
            throw invalidRequest(INDEX_MAY_HAVE_BEEN_DROPPED);

        this.indexContext = indexAndExpression.left;
        this.expression = indexAndExpression.right;
        this.limit = command.limits().count();
        this.unlimited = limit == DataLimits.NO_LIMIT;
        this.scoreColumn = ColumnMetadata.syntheticScoreColumn(expression.column(), FloatType.instance);
    }

    /**
     * Sort the specified filtered rows according to the {@code ORDER BY} clause and keep the first {@link #limit} rows.
     * Called on the coordinator side.
     *
     * @param partitions the partitions collected by the coordinator. It will be closed as a side-effect.
     * @return the provided rows, sorted and trimmed to {@link #limit} rows
     */
    public PartitionIterator reorder(PartitionIterator partitions)
    {
        // We consume the partitions iterator and create a new one. Use a try-with-resources block to ensure the
        // original iterator is closed. We do not expect exceptions here, but if they happen, we want to make sure the
        // original iterator is closed to prevent leaking resources, which could compound the effect of an exception.
        try (partitions)
        {
            Comparator<Triple<PartitionInfo, Row, ?>> comparator = comparator()
                   .thenComparing(Triple::getLeft, Comparator.comparing(pi -> pi.key))
                   .thenComparing(Triple::getMiddle, command.metadata().comparator);

            // When the query does not have a top-k limit (index-ordered GROUP BY aggregations, which stream all the
            // matching rows in grouped column order), we cannot use a bounded heap: we sort all the collected rows
            // instead. That unbounded collection is guarded by the sai_group_by_rows guardrail.
            TopKSelector<Triple<PartitionInfo, Row, ?>> topK = unlimited ? null : new TopKSelector<>(comparator, limit);
            List<Triple<PartitionInfo, Row, ?>> allRows = unlimited ? new ArrayList<>() : null;
            while (partitions.hasNext())
            {
                try (BaseRowIterator<?> partitionRowIterator = partitions.next())
                {
                    if (expression.operator() == Operator.ANN || expression.operator() == Operator.BM25)
                    {
                        PartitionResults pr = processScoredPartition(partitionRowIterator);
                        if (unlimited)
                            allRows.addAll(pr.rows);
                        else
                            topK.addAll(pr.rows);
                    }
                    else
                    {
                        while (partitionRowIterator.hasNext())
                        {
                            Row row = (Row) partitionRowIterator.next();
                            Cell<?> cell = row.getCell(expression.column());
                            ByteBuffer value = cell == null ? null : cell.buffer();
                            Triple<PartitionInfo, Row, ?> triple = Triple.of(PartitionInfo.create(partitionRowIterator), row, value);
                            if (unlimited)
                                allRows.add(triple);
                            else
                                topK.add(triple);
                        }
                    }
                }

                if (unlimited && Guardrails.saiGroupByRows.failsOn(allRows.size(), null))
                    throw invalidRequest("The SAI aggregation query %s collected too many rows (%s) on the coordinator " +
                                         "but max allowed is %s; query aborted (see sai_group_by_rows_fail_threshold)",
                                         command.toRedactedCQLString(),
                                         allRows.size(),
                                         Guardrails.CONFIG_PROVIDER.getOrCreate(null).getSaiGroupByRowsFailThreshold());
            }

            // Emits a client warning (and a log message) if the row count exceeded the warning threshold. The fail
            // threshold cannot be exceeded here since it is checked, with the same comparison, on every addition
            // above; with a null state the guardrail's fail branch would only log anyway.
            if (unlimited)
                Guardrails.saiGroupByRows.guard(allRows.size(), "SAI aggregation query " + command.toRedactedCQLString(), false, null);

            // Convert the sorted results to a PartitionIterator
            Iterable<Triple<PartitionInfo, Row, ?>> sortedTriples;
            int size;
            if (unlimited)
            {
                allRows.sort(comparator);
                sortedTriples = allRows;
                size = allRows.size();
            }
            else
            {
                sortedTriples = topK.getShared();
                size = topK.size();
            }
            List<Pair<PartitionInfo, Row>> sortedRows = new ArrayList<>(size);
            for (Triple<PartitionInfo, Row, ?> triple : sortedTriples)
                sortedRows.add(Pair.create(triple.getLeft(), triple.getMiddle()));
            return InMemoryPartitionIterator.create(command, sortedRows);
        }
    }

    /**
     * Sort the specified unfiltered rows according to the {@code ORDER BY} clause, keep the first {@link #limit} rows,
     * and then order them again by primary key.
     * </p>
     * This is meant to be used on the replica-side, before reconciliation. We need to order the rows by primary key
     * after the top-k selection to avoid confusing reconciliation later, on the coordinator. Note that due to sstable
     * overlap and how the full data set of each node is queried for top-k queries we can have multiple versions of the
     * same row in the coordinator even with CL=ONE. Reconciliation should remove those duplicates, but it needs the
     * rows to be ordered by primary key to do so. See CNDB-12308 for details.
     * </p>
     * All tombstones will be kept. Caller must close the supplied iterator.
     *
     * @param partitions the partitions collected in the replica side of a query. It will be closed as a side-effect.
     * @return the provided rows, sorted by the requested {@code ORDER BY} chriteria, trimmed to {@link #limit} rows,
     * and the sorted again by primary key.
     */
    public UnfilteredPartitionIterator filter(ScoreOrderedResultRetriever partitions)
    {
        try (partitions)
        {
            TreeMap<PartitionInfo, TreeSet<Unfiltered>> unfilteredByPartition = new TreeMap<>(Comparator.comparing(pi -> pi.key));

            int rowsMatched = 0;
            // Because each “partition” from ScoreOrderedResultRetriever is actually a single row
            // or tombstone, we can simply read them until we have enough.
            while (rowsMatched < limit && partitions.hasNext())
            {
                try (BaseRowIterator<?> partitionRowIterator = partitions.next())
                {
                    rowsMatched += processSingleRowPartition(unfilteredByPartition, partitionRowIterator);
                }

                // Index-ordered GROUP BY queries have no top-k limit: every matching row is accumulated here and
                // shipped in a single response, so bound the accumulation with the sai_group_by_rows guardrail.
                // The warning threshold is applied on the coordinator (TopKProcessor#reorder), which observes at
                // least the reconciled union of the replica rows; surfacing a replica-side warning to the client
                // would need dedicated MessageParams/WarningContext plumbing that this POC does not add.
                if (unlimited && Guardrails.saiGroupByRows.failsOn(rowsMatched, null))
                {
                    String msg = String.format("The GROUP BY query %s materialized too many rows (%s) on this " +
                                               "replica but max allowed is %s; query aborted " +
                                               "(see sai_group_by_rows_fail_threshold)",
                                               command.toRedactedCQLString(),
                                               rowsMatched,
                                               Guardrails.CONFIG_PROVIDER.getOrCreate(null).getSaiGroupByRowsFailThreshold());
                    Tracing.trace(msg);
                    throw new GroupByMaterializesTooManyRowsException(msg);
                }
            }

            return new InMemoryUnfilteredPartitionIterator(command, unfilteredByPartition);
        }
    }

    /**
     * Constructs a comparator for triple (PartitionInfo, Row, X) used for top-K ranking.
     * For ANN/BM25 we compare descending by X (float score). For ORDER_BY_ASC or DESC,
     * we compare ascending/descending by the row’s relevant ByteBuffer data.
     */
    private Comparator<Triple<PartitionInfo, Row, ?>> comparator()
    {
        if (expression.operator() == Operator.ANN || expression.operator() == Operator.BM25)
        {
            // For similarity, higher is better, so reversed
            return Comparator.comparing((Triple<PartitionInfo, Row, ?> t) -> (Float) t.getRight()).reversed();
        }

        // Rows are not expected to lack a value for the ordered column (they come from the index), but be
        // defensive about it and sort possible null values first.
        Comparator<Triple<PartitionInfo, Row, ?>> comparator =
            Comparator.comparing(t -> (ByteBuffer) t.getRight(), Comparator.nullsFirst(indexContext.getValidator()));
        if (expression.operator() == Operator.ORDER_BY_DESC)
            comparator = comparator.reversed();
        return comparator;
    }

    /**
     * Simple holder for partial results of a single partition (score-based path).
     */
    private class PartitionResults
    {
        final PartitionInfo partitionInfo;
        final SortedSet<Unfiltered> tombstones = new TreeSet<>(command.metadata().comparator);
        final List<Triple<PartitionInfo, Row, Float>> rows = new ArrayList<>();

        PartitionResults(PartitionInfo partitionInfo)
        {
            this.partitionInfo = partitionInfo;
        }

        void addTombstone(Unfiltered uf)
        {
            tombstones.add(uf);
        }

        void addRow(Triple<PartitionInfo, Row, Float> triple)
        {
            rows.add(triple);
        }
    }

    /**
     * Processes all rows in a single partition to compute scores (for ANN or BM25)
     */
    private PartitionResults processScoredPartition(BaseRowIterator<?> partitionRowIterator)
    {
        // Compute key and static row score once per partition
        DecoratedKey key = partitionRowIterator.partitionKey();
        Row staticRow = partitionRowIterator.staticRow();
        PartitionInfo partitionInfo = PartitionInfo.create(partitionRowIterator);
        float keyAndStaticScore = getScoreForRow(key, staticRow);
        PartitionResults pr = new PartitionResults(partitionInfo);

        if (!partitionRowIterator.hasNext())
            pr.addRow(Triple.of(partitionInfo, BTreeRow.emptyRow(Clustering.EMPTY), keyAndStaticScore));

        while (partitionRowIterator.hasNext())
        {
            Unfiltered unfiltered = partitionRowIterator.next();
            // Always include tombstones for coordinator. It relies on ReadCommand#withMetricsRecording to throw
            // TombstoneOverwhelmingException to prevent OOM.
            if (unfiltered.isRangeTombstoneMarker())
            {
                pr.addTombstone(unfiltered);
                continue;
            }

            Row row = (Row) unfiltered;
            float rowScore = getScoreForRow(null, row);
            pr.addRow(Triple.of(partitionInfo, row, keyAndStaticScore + rowScore));
        }

        return pr;
    }

    /**
     * Processes a single partition, without scoring it.
     */
    private int processSingleRowPartition(TreeMap<PartitionInfo, TreeSet<Unfiltered>> unfilteredByPartition,
                                          BaseRowIterator<?> partitionRowIterator)
    {
        Unfiltered unfiltered = partitionRowIterator.hasNext() ? partitionRowIterator.next() : null;
        assert !partitionRowIterator.hasNext() : "Only one row should be returned";
        // Always include tombstones for coordinator. It relies on ReadCommand#withMetricsRecording to throw
        // TombstoneOverwhelmingException to prevent OOM.
        PartitionInfo partitionInfo = PartitionInfo.create(partitionRowIterator);
        addUnfiltered(unfilteredByPartition, partitionInfo, unfiltered);
        return unfiltered != null && unfiltered.isRangeTombstoneMarker() ? 0 : 1;
    }

    private void addUnfiltered(SortedMap<PartitionInfo, TreeSet<Unfiltered>> unfilteredByPartition,
                               PartitionInfo partitionInfo,
                               Unfiltered unfiltered)
    {
        var map = unfilteredByPartition.computeIfAbsent(partitionInfo, k -> new TreeSet<>(command.metadata().comparator));
        if (unfiltered != null)
            map.add(unfiltered);
    }

    private float getScoreForRow(DecoratedKey key, Row row)
    {
        ColumnMetadata column = indexContext.getDefinition();

        if (column.isPartitionKey() && key == null)
            return 0;

        if (column.isStatic() && !row.isStatic())
            return 0;

        if ((column.isClusteringColumn() || column.isRegular()) && row.isStatic())
            return 0;

        // If we have a synthetic score column, use it
        var scoreData = row.getColumnData(scoreColumn);
        if (scoreData != null)
        {
            var cell = (Cell<?>) scoreData;
            return FloatType.instance.compose(cell.buffer());
        }

        // TODO remove this once we enable Ordering.Ann.USE_SYNTHETIC_SCORE
        ByteBuffer value = indexContext.getValueOf(key, row, FBUtilities.nowInSeconds());
        if (value != null)
        {
            if (queryVector == null)
                queryVector = vts.createFloatVector(TypeUtil.decomposeVector(indexContext, expression.getIndexValue().duplicate()));
            var vector = vts.createFloatVector(TypeUtil.decomposeVector(indexContext, value));
            return indexContext.getIndexWriterConfig().getSimilarityFunction().compare(vector, queryVector);
        }
        return 0;
    }

    private Pair<IndexContext, RowFilter.Expression> findTopKIndexContext()
    {
        ColumnFamilyStore cfs = Keyspace.openAndGetStore(command.metadata());

        for (RowFilter.Expression expression : command.rowFilter().expressions())
        {
            StorageAttachedIndex sai = findOrderingIndexFor(cfs.indexManager, expression);
            if (sai != null)
                return Pair.create(sai.getIndexContext(), expression);
        }

        return null;
    }

    @Nullable
    private StorageAttachedIndex findOrderingIndexFor(SecondaryIndexManager sim, RowFilter.Expression e)
    {
        if (e.operator() != Operator.ANN
            && e.operator() != Operator.BM25
            && e.operator() != Operator.ORDER_BY_ASC
            && e.operator() != Operator.ORDER_BY_DESC)
        {
            return null;
        }

        IndexHints hints = command.rowFilter().indexHints;
        return sim.getBestIndexFor(e, hints, StorageAttachedIndex.class).orElse(null);
    }
}
