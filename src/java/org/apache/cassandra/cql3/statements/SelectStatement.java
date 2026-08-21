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
package org.apache.cassandra.cql3.statements;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.MoreObjects;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import org.apache.commons.lang3.builder.ToStringBuilder;
import org.apache.commons.lang3.builder.ToStringStyle;
import com.google.common.math.IntMath;

import org.apache.cassandra.cql3.Ordering;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.audit.AuditLogContext;
import org.apache.cassandra.audit.AuditLogEntryType;
import org.apache.cassandra.auth.Permission;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.ColumnSpecification;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QualifiedName;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.ResultSet;
import org.apache.cassandra.cql3.Term;
import org.apache.cassandra.cql3.VariableSpecifications;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.WhereClause;
import org.apache.cassandra.cql3.facets.FacetQueryPlan;
import org.apache.cassandra.cql3.facets.FacetReducer;
import org.apache.cassandra.cql3.facets.FacetSpec;
import org.apache.cassandra.cql3.restrictions.ExternalRestriction;
import org.apache.cassandra.cql3.restrictions.Restrictions;
import org.apache.cassandra.cql3.restrictions.SingleColumnRestriction;
import org.apache.cassandra.cql3.restrictions.SingleRestriction;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.db.guardrails.GuardrailsConfigProvider;
import org.apache.cassandra.cql3.selection.SortedRowsBuilder;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.sensors.SensorsCustomParams;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.cql3.Relation;
import org.apache.cassandra.cql3.functions.AggregateFcts;
import org.apache.cassandra.cql3.functions.Function;
import org.apache.cassandra.cql3.functions.FunctionName;
import org.apache.cassandra.cql3.selection.RawSelector;
import org.apache.cassandra.cql3.selection.ResultSetBuilder;
import org.apache.cassandra.cql3.selection.Selectable;
import org.apache.cassandra.cql3.selection.Selectable.WithFunction;
import org.apache.cassandra.cql3.selection.Selection;
import org.apache.cassandra.cql3.selection.Selection.Selectors;
import org.apache.cassandra.cql3.selection.Selector;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadQuery;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.SinglePartitionReadQuery;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.aggregation.AggregationSpecification;
import org.apache.cassandra.db.aggregation.GroupMaker;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ClusteringIndexNamesFilter;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.view.View;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.ReadSizeAbortException;
import org.apache.cassandra.exceptions.RequestExecutionException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.exceptions.RequestValidationException;
import org.apache.cassandra.exceptions.UnauthorizedException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.aggregation.AggregationOptions;
import org.apache.cassandra.index.sai.aggregation.AggregationPushdownPlan;
import org.apache.cassandra.index.sai.aggregation.GroupMetrics;
import org.apache.cassandra.index.sai.aggregation.GroupScanExecutor;
import org.apache.cassandra.index.sai.disk.v9.V9OnDiskFormat;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.metrics.ClientRequestSizeMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.pager.AggregationQueryPager;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.service.pager.QueryPager;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NoSpamLogger;

import static java.lang.String.format;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkFalse;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkNotNull;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkNull;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkTrue;
import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;
import static org.apache.cassandra.db.filter.DataLimits.NO_LIMIT;
import static org.apache.cassandra.utils.ByteBufferUtil.UNSET_BYTE_BUFFER;

/**
 * Encapsulates a completely parsed SELECT query, including the target
 * column family, expression, result count, and ordering clause.
 * </p>
 * A number of public methods here are only used internally. However,
 * many of these are made accessible for the benefit of custom
 * QueryHandler implementations, so before reducing their accessibility
 * due consideration should be given.
 * <p>
 * Note that select statements can be accessed by multiple threads, so we cannot rely on mutable attributes.
 */
@ThreadSafe
public class SelectStatement implements CQLStatement.SingleKeyspaceCqlStatement
{
    private static final Logger logger = LoggerFactory.getLogger(SelectStatement.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(SelectStatement.logger, 1, TimeUnit.MINUTES);
    public static final String USAGE_WARNING_PAGE_WEIGHT = "Applied page weight limit of ";
    public static final String TOPK_AGGREGATION_ERROR = "Top-K queries can not be run with aggregation";
    public static final String TOPK_CONSISTENCY_LEVEL_ERROR = "Top-K queries can only be run with consistency level ONE/LOCAL_ONE. Consistency level %s was used.";
    public static final String TOPK_CONSISTENCY_LEVEL_WARNING = "Top-K queries can only be run with consistency level ONE " +
                                                                "/ LOCAL_ONE / NODE_LOCAL. Consistency level %s was requested. " +
                                                                "Downgrading the consistency level to %s.";
    public static final String TOPK_OFFSET_ERROR = "Top-K queries cannot be run with an offset. Offset was set to %d.";

    public static final String GROUP_BY_MULTIPLE_NON_PK_COLUMNS_ERROR =
        "Group by on a non-primary-key column is only supported for a single column";
    public static final String GROUP_BY_UNSUPPORTED_INDEX_ERROR =
        "Group by on column %s is not supported: its index does not support grouping. Grouping on a non-primary-key " +
        "column requires a non-analyzed SAI index on a regular, non-collection column of a type supporting index ordering";
    public static final String GROUP_BY_NON_PK_COLUMN_WITH_ORDER_BY_ERROR =
        "Group by on a non-primary-key column cannot be combined with ORDER BY";
    public static final String GROUP_BY_NON_PK_COLUMN_WITH_DISTINCT_ERROR =
        "Group by on a non-primary-key column is not supported with SELECT DISTINCT";
    public static final String GROUP_BY_NON_PK_COLUMN_WITH_PER_PARTITION_LIMIT_ERROR =
        "PER PARTITION LIMIT is not allowed with group by on a non-primary-key column";
    public static final String GROUP_BY_NON_PK_COLUMN_INDEX_MISSING_ERROR =
        "Group by on a non-primary-key column requires a queryable SAI index on that column (the index may have " +
        "been dropped, or its initial build may still be running)";

    public static final String AGGREGATION_OPTIONS_WITHOUT_INDEXED_GROUP_BY_ERROR =
        "aggregation_options can only be used with GROUP BY on a single SAI-indexed non-primary-key column";
    public static final String AGGREGATION_PUSHDOWN_NON_LITERAL_ERROR =
        "aggregation_options mode 'index' is only supported when the grouped column %s is of a literal type " +
        "(e.g. text or ascii); use mode 'rows' for other types";
    public static final String AGGREGATION_PUSHDOWN_UNSUPPORTED_SELECTION_ERROR =
        "aggregation_options mode 'index' only supports selecting the grouped column, count(*), count(<grouped " +
        "column>), min(<grouped column>), max(<grouped column>) and sum/avg/min/max/count of a numeric SAI-indexed " +
        "column; '%s' is not supported. Use mode 'rows' for other aggregates";
    public static final String AGGREGATION_PUSHDOWN_METRIC_NOT_INDEXED_ERROR =
        "aggregation_options mode 'index' can only compute %s if column %s has a SAI index carrying the " +
        "COLUMN_VALUES forward index; create a StorageAttachedIndex on it or use mode 'rows'";
    public static final String AGGREGATION_PUSHDOWN_METRIC_TYPE_ERROR =
        "aggregation_options mode 'index' cannot compute %s: column %s of type %s is not eligible for the " +
        "COLUMN_VALUES forward index, which requires a non-collection numeric type whose index encoding fits in " +
        "8 bytes (decimal, varint, collections and analyzed columns are excluded). Use mode 'rows'";
    public static final String AGGREGATION_PUSHDOWN_METRIC_SUM_TYPE_ERROR =
        "aggregation_options mode 'index' only supports sum() and avg() over int, bigint, float and double " +
        "columns; column %s is of type %s. Use mode 'rows'";
    public static final String AGGREGATION_PUSHDOWN_METRIC_NON_REGULAR_ERROR =
        "aggregation_options mode 'index' cannot compute %s: column %s is not a regular column (static and " +
        "primary key columns are not supported as metric columns). Use mode 'rows'";
    public static final String AGGREGATION_PUSHDOWN_METRIC_NOT_QUERYABLE_ERROR =
        "aggregation_options mode 'index' cannot compute %s: the SAI index on column %s is not queryable yet " +
        "(its initial build is still running or has failed); retry once the index is built, or use mode 'rows'";
    public static final String AGGREGATION_PUSHDOWN_RESTRICTIONS_ERROR =
        "aggregation_options mode 'index' does not support WHERE restrictions other than token range restrictions " +
        "on the partition key; use mode 'rows' for restricted queries";
    public static final String AGGREGATION_PUSHDOWN_MASKED_COLUMN_ERROR =
        "aggregation_options mode 'index' is not supported on masked column %s: the pushdown path renders values " +
        "straight from the index partials, bypassing dynamic data masking. Use mode 'rows'";
    public static final String AGGREGATION_PUSHDOWN_JSON_ERROR =
        "aggregation_options mode 'index' is not supported with SELECT JSON; use mode 'rows'";
    public static final String AGGREGATION_PUSHDOWN_MAX_GROUPS_EXCEEDED_ERROR =
        "aggregation_options mode 'index' query exceeded the maximum number of distinct groups (max_groups = %d)";
    public static final String AGGREGATION_PUSHDOWN_MAX_CONFLICT_ROWS_EXCEEDED_ERROR =
        "aggregation_options mode 'index' had to verify more than max_conflict_rows = %d rows through the " +
        "reconciling read path; use aggregation_options mode 'rows' for this query, or raise max_conflict_rows";
    public static final String AGGREGATION_PUSHDOWN_CL_ERROR =
        "aggregation_options mode 'index' can only be used at consistency level ONE/LOCAL_ONE/NODE_LOCAL " +
        "(partial aggregates computed from the index cannot be reconciled across replicas). Consistency level %s " +
        "was requested; either lower the consistency level or use aggregation_options mode 'rows'.";

    public static final String FACET_WITH_GROUP_BY_ERROR = "FACET clauses cannot be combined with GROUP BY";
    public static final String FACET_WITH_ORDER_BY_ERROR = "FACET clauses cannot be combined with ORDER BY";
    public static final String FACET_WITH_DISTINCT_ERROR = "FACET clauses are not supported with SELECT DISTINCT";
    public static final String FACET_WITH_LIMIT_ERROR =
        "LIMIT is not supported with FACET clauses: the per-facet bucket count comes from the facet function " +
        "(e.g. terms(<column>, <N>))";
    public static final String FACET_WITH_PER_PARTITION_LIMIT_ERROR =
        "PER PARTITION LIMIT is not allowed with FACET clauses";
    public static final String FACET_WITH_JSON_ERROR = "SELECT JSON is not supported with FACET clauses";
    public static final String FACET_RESTRICTIONS_ERROR =
        "FACET clauses do not support WHERE restrictions other than token range restrictions on the partition key " +
        "in this version";
    public static final String FACET_MASKED_COLUMN_ERROR =
        "FACET is not supported on masked column %s: facet buckets render values straight from the index partials, " +
        "bypassing dynamic data masking";
    public static final String FACET_CL_ERROR =
        "FACET queries can only be run at consistency level ONE/LOCAL_ONE/NODE_LOCAL (partial facet buckets " +
        "computed from the index cannot be reconciled across replicas). Consistency level %s was requested.";
    public static final String FACET_INDEX_MISSING_ERROR =
        "FACET queries require a SAI index on every facet bucket column (has an index been dropped?)";

    private static final int NO_OFFSET = -1; // sentinel value meaning no offset has been explicitly requested

    private final String rawCQLStatement;
    public final VariableSpecifications bindVariables;
    public final TableMetadata table;
    public final Parameters parameters;
    private final Selection selection;
    private final Term limit;
    private final Term perPartitionLimit;
    private final Term offset;
    private final SelectOptions selectOptions;

    private final StatementRestrictions restrictions;

    private final boolean isReversed;

    /**
     * The {@code Factory} used to create the {@code AggregationSpecification}.
     */
    private final AggregationSpecification.Factory aggregationSpecFactory;

    /**
     * When this statement is a GROUP BY on a SAI-indexed non-PK column executed with partial-aggregate pushdown
     * ({@code aggregation_options = {'mode':'index'}}), describes how the selection is rendered from the per-group
     * partials returned by the replicas. {@code null} otherwise.
     */
    private final AggregationPushdownPlan aggregationPushdown;

    /**
     * When this statement carries {@code FACET} clauses, describes the facets, how the plain selection maps onto
     * the implicit root facet row, and how the result set is rendered from the per-replica facet partials.
     * {@code null} otherwise.
     */
    private final FacetQueryPlan facetPlan;

    /**
     * The comparator used to orders results when multiple keys are selected (using IN).
     */
    private final ColumnComparator<List<ByteBuffer>> orderingComparator;

    // Used by forSelection below
    private static final Parameters defaultParameters = new Parameters(Collections.emptyList(),
                                                                       Collections.emptyList(),
                                                                       false,
                                                                       false,
                                                                       false);

    public SelectStatement(String queryString,
                           TableMetadata table,
                           VariableSpecifications bindVariables,
                           Parameters parameters,
                           Selection selection,
                           StatementRestrictions restrictions,
                           boolean isReversed,
                           AggregationSpecification.Factory aggregationSpecFactory,
                           ColumnComparator<List<ByteBuffer>> orderingComparator,
                           Term limit,
                           Term perPartitionLimit,
                           Term offset,
                           SelectOptions selectOptions)
    {
        this(queryString, table, bindVariables, parameters, selection, restrictions, isReversed,
             aggregationSpecFactory, null, null, orderingComparator, limit, perPartitionLimit, offset, selectOptions);
    }

    public SelectStatement(String queryString,
                           TableMetadata table,
                           VariableSpecifications bindVariables,
                           Parameters parameters,
                           Selection selection,
                           StatementRestrictions restrictions,
                           boolean isReversed,
                           AggregationSpecification.Factory aggregationSpecFactory,
                           AggregationPushdownPlan aggregationPushdown,
                           FacetQueryPlan facetPlan,
                           ColumnComparator<List<ByteBuffer>> orderingComparator,
                           Term limit,
                           Term perPartitionLimit,
                           Term offset,
                           SelectOptions selectOptions)
    {
        this.rawCQLStatement = queryString;
        this.table = table;
        this.bindVariables = bindVariables;
        this.selection = selection;
        this.restrictions = restrictions;
        this.isReversed = isReversed;
        this.aggregationSpecFactory = aggregationSpecFactory;
        this.aggregationPushdown = aggregationPushdown;
        this.facetPlan = facetPlan;
        this.orderingComparator = orderingComparator;
        this.parameters = parameters;
        this.limit = limit;
        this.perPartitionLimit = perPartitionLimit;
        this.offset = offset;
        this.selectOptions = selectOptions;
    }

    @Override
    public String getRawCQLStatement()
    {
        return rawCQLStatement;
    }

    @Override
    public List<ColumnSpecification> getBindVariables()
    {
        return bindVariables.getBindVariables();
    }

    @Override
    public short[] getPartitionKeyBindVariableIndexes()
    {
        return bindVariables.getPartitionKeyBindVariableIndexes(table);
    }

    @Override
    public Iterable<Function> getFunctions()
    {
        List<Function> functions = new ArrayList<>();
        addFunctionsTo(functions);
        return functions;
    }

    private void addFunctionsTo(List<Function> functions)
    {
        selection.addFunctionsTo(functions);
        restrictions.addFunctionsTo(functions);

        if (aggregationSpecFactory != null)
            aggregationSpecFactory.addFunctionsTo(functions);

        if (limit != null)
            limit.addFunctionsTo(functions);

        if (perPartitionLimit != null)
            perPartitionLimit.addFunctionsTo(functions);
    }

    /**
     * The columns to fetch internally for this SELECT statement (which can be more than the one selected by the
     * user as it also include any restricted column in particular).
     */
    public ColumnFilter queriedColumns()
    {
        return selection.newSelectors(QueryOptions.DEFAULT).getColumnFilter();
    }

    // Creates a simple select based on the given selection.
    // Note that the results select statement should not be used for actual queries, but only for processing already
    // queried data through processColumnFamily.
    static SelectStatement forSelection(TableMetadata table, Selection selection)
    {
        return new SelectStatement(null,
                                   table,
                                   VariableSpecifications.empty(),
                                   defaultParameters,
                                   selection,
                                   StatementRestrictions.empty(table),
                                   false,
                                   null,
                                   null,
                                   null,
                                   null,
                                   null,
                                   SelectOptions.EMPTY);
    }

    public ResultSet.ResultMetadata getResultMetadata()
    {
        // A facet-bearing statement returns only the facet rows, with the documented facet result shape
        // (facet discriminator, bucket key and metric columns) instead of the selection's shape
        return facetPlan != null ? facetPlan.resultMetadata(table) : selection.getResultMetadata();
    }

    public void authorize(ClientState state) throws InvalidRequestException, UnauthorizedException
    {
        if (table.isView())
        {
            TableMetadataRef baseTable = View.findBaseTable(keyspace(), table());
            if (baseTable != null)
                state.ensureTablePermission(baseTable, Permission.SELECT);
        }
        else
        {
            state.ensureTablePermission(table, Permission.SELECT);
        }

        for (Function function : getFunctions())
            state.ensurePermission(Permission.EXECUTE, function);

        if (!state.hasTablePermission(table, Permission.UNMASK) &&
            !state.hasTablePermission(table, Permission.SELECT_MASKED))
        {
            List<ColumnMetadata> queriedMaskedColumns = table.columns()
                                                             .stream()
                                                             .filter(ColumnMetadata::isMasked)
                                                             .filter(restrictions::isRestricted)
                                                             .collect(Collectors.toList());

            if (!queriedMaskedColumns.isEmpty())
                throw new UnauthorizedException(format("User %s has no UNMASK nor SELECT_MASKED permission on table %s.%s, " +
                                                       "cannot query masked columns %s",
                                                       state.getUser().getName(), keyspace(), table(), queriedMaskedColumns));
        }
    }

    @Override
    public void validate(ClientState state) throws InvalidRequestException
    {
        if (parameters.allowFiltering && !SchemaConstants.isSystemKeyspace(table.keyspace))
            Guardrails.allowFilteringEnabled.ensureEnabled(state);
    }

    /**
     * Adds the specified restrictions to the index restrictions.
     *
     * @param indexRestrictions the index restrictions to add
     * @return a new {@code SelectStatement} instance with the added index restrictions
     */
    @SuppressWarnings("unused") // this is used by DSE and CNDB to add authorization restrictions
    public SelectStatement addIndexRestrictions(Restrictions indexRestrictions)
    {
        return new SelectStatement(rawCQLStatement,
                                   table,
                                   bindVariables,
                                   parameters,
                                   selection,
                                   restrictions.addIndexRestrictions(indexRestrictions),
                                   isReversed,
                                   aggregationSpecFactory,
                                   aggregationPushdown,
                                   facetPlan,
                                   orderingComparator,
                                   limit,
                                   perPartitionLimit,
                                   offset,
                                   selectOptions);
    }

    /**
     * Adds the specified external restrictions to the index restrictions.
     *
     * @param indexRestrictions the index restrictions to add
     * @return a new {@code SelectStatement} instance with the added index restrictions
     */
    public SelectStatement addIndexRestrictions(Iterable<ExternalRestriction> indexRestrictions)
    {
        return new SelectStatement(rawCQLStatement,
                                   table,
                                   bindVariables,
                                   parameters,
                                   selection,
                                   restrictions.addExternalRestrictions(indexRestrictions),
                                   isReversed,
                                   aggregationSpecFactory,
                                   aggregationPushdown,
                                   facetPlan,
                                   orderingComparator,
                                   limit,
                                   perPartitionLimit,
                                   offset,
                                   selectOptions);
    }

    private void validateQueryOptions(QueryState queryState, QueryOptions options)
    {
        if (SchemaConstants.isUserKeyspace(table.keyspace))
            Guardrails.readConsistencyLevels.guard(EnumSet.of(options.getConsistency()), queryState.getClientState());

        PageSize pageSize = options.getPageSize();
        pageSize.guard(table(), queryState.getClientState());
    }

    /**
     * Returns whether the paging can be skipped based on the user limits and the page size - that is, if the user limit
     * is provided and is lower than the page size, it means that we will only return at most one page and thus paging
     * is unnecessary in this case. That applies to the page size defined in rows - if the page size is defined in bytes
     * we cannot say anything about the relation beteween the user rows limit and the page size.
     */
    private boolean canSkipPaging(DataLimits userLimits, PageSize pageSize, boolean topK)
    {
        return !pageSize.isDefined() ||
               pageSize.getUnit() == PageSize.PageUnit.ROWS && !pageSize.isCompleted(userLimits.count(), PageSize.PageUnit.ROWS) ||
               topK;
    }

    @Override
    public ResultMessage.Rows execute(QueryState state, QueryOptions options, Dispatcher.RequestTime requestTime)
    {
        return execute(state, options, null, requestTime);
    }

    /**
     * Common implementation of {@link #execute(QueryState, QueryOptions, Dispatcher.RequestTime)} and
     * {@link #executeWithReadQuery(QueryState, QueryOptions, ReadQuery, Dispatcher.RequestTime)}: the two differ
     * only in where the {@link ReadQuery} to read comes from.
     *
     * @param externalQuery the caller-supplied query to read, or {@code null} to build one from this statement's
     *                      own restrictions with {@code getQuery(...)}
     */
    private ResultMessage.Rows execute(QueryState state,
                                       QueryOptions options,
                                       @Nullable ReadQuery externalQuery,
                                       Dispatcher.RequestTime requestTime)
    {
        ConsistencyLevel cl = options.getConsistency();
        checkNotNull(cl, "Invalid empty consistency level");

        cl.validateForRead();
        validateQueryOptions(state, options);

        long nowInSec = options.getNowInSeconds(state);
        int userLimit = getLimit(options);
        int userPerPartitionLimit = getPerPartitionLimit(options);
        int userOffset = getOffset(options);
        PageSize pageSize = options.getPageSize();
        boolean unmask = !table.hasMaskedColumns() || state.getClientState().hasTablePermission(table, Permission.UNMASK);

        Selectors selectors = selection.newSelectors(options);
        AggregationSpecification aggregationSpec = getAggregationSpec(options);
        ReadQuery query;
        if (externalQuery == null)
        {
            query = getQuery(options, state.getClientState(), selectors.getColumnFilter(),
                             nowInSec, userLimit, userPerPartitionLimit, userOffset, aggregationSpec);
        }
        else
        {
            // getQuery(...) validates the query it builds before returning it; do the same for the supplied one.
            query = externalQuery;
            query.validateSelectOptions(selectOptions, state.getClientState());
            query.maybeValidateIndexes();
        }

        if (options.isReadThresholdsEnabled())
            query.trackWarnings();
        ResultMessage.Rows rows;

        if (query.limits().isGroupByLimit() && pageSize != null && pageSize.isDefined() && pageSize.getUnit() == PageSize.PageUnit.BYTES)
            throw new InvalidRequestException("Paging in bytes cannot be specified for aggregation queries");

        // GROUP BY on an indexed non-PK column and FACET queries are always executed without paging, like other
        // top-k queries: the whole result set is computed in one go and the group limits are applied at the
        // coordinator fold/reduce.
        if ((aggregationSpec == null || isAggregationByIndexedColumn(aggregationSpec) || isFacets(aggregationSpec))
            && canSkipPaging(query.limits(), pageSize, query.isTopK()))
        {
            rows = execute(query, options, state.getClientState(), selectors, nowInSec, userLimit, userOffset, aggregationSpec, requestTime, unmask);
        }
        else
        {
            QueryPager pager = getPager(query, options);

            rows = execute(state,
                           Pager.forDistributedQuery(pager, cl, state.getClientState()),
                           options,
                           selectors,
                           pageSize,
                           nowInSec,
                           userLimit,
                           userOffset,
                           aggregationSpec,
                           requestTime,
                           unmask);
        }
        if (!SchemaConstants.isSystemKeyspace(table.keyspace))
            ClientRequestSizeMetrics.recordReadResponseMetrics(rows, restrictions, selection);

        return rows;
    }

    /**
     * Executes this {@code SELECT} against a caller-supplied {@link ReadQuery} instead of the one this
     * statement would build from its own {@code WHERE} restrictions, returning a single page of results.
     * <p>
     * This is the entry point for components that resolve <em>which</em> partitions to read (and in
     * <em>what order</em>) out of band — for example a custom {@link org.apache.cassandra.cql3.QueryHandler}
     * that obtains the matching primary keys from an external index and, in the desired order, assembles a
     * {@link org.apache.cassandra.db.SinglePartitionReadCommand.Group}. Result order is entirely the query's:
     * this method pages the supplied {@code query} through {@link #getPager(ReadQuery, QueryOptions)}, and a
     * {@link org.apache.cassandra.service.pager.MultiPartitionPager} yields partitions in the order of the
     * {@link org.apache.cassandra.db.SinglePartitionReadCommand.Group}'s commands — not token order — across
     * page boundaries.
     * <p>
     * Apart from substituting {@code query} for {@link #getQuery(QueryOptions, ClientState, ColumnFilter, long, int, int, int, AggregationSpecification)},
     * this runs the very same code as {@link #execute(QueryState, QueryOptions, Dispatcher.RequestTime)} — both
     * delegate to {@link #execute(QueryState, QueryOptions, ReadQuery, Dispatcher.RequestTime)}: consistency
     * validation, guardrails ({@link #validateQueryOptions}, {@code pageSize.guard}), the per-query validation
     * {@code getQuery} applies to the query it builds ({@link ReadQuery#validateSelectOptions(SelectOptions, ClientState)},
     * {@link ReadQuery#maybeValidateIndexes()}), read-threshold tracking
     * ({@link ReadQuery#trackWarnings()}), selection/projection, user {@code LIMIT}/{@code OFFSET}, aggregation,
     * dynamic-data masking, the single-shot fast path when paging can be skipped, read metrics/sensors, and page
     * continuation via {@link ResultSet.ResultMetadata#setHasMorePages}.
     * <p>
     * Caller contract:
     * <ul>
     *   <li>{@code query} must read partitions of this statement's {@link #table}; build it with this
     *       statement's data limits and column filter (see {@link #getQuery(QueryOptions, long)}) so
     *       storage-level and result-level limits agree. Passing a query over a different table, or one whose
     *       shape disagrees with this statement's aggregation/selection, is undefined.</li>
     *   <li>Top-K queries are not supported through this entry point.</li>
     * </ul>
     * This method holds no state across calls and reads only immutable statement fields, so — like
     * {@link #execute(QueryState, QueryOptions, Dispatcher.RequestTime)} — it is safe to call concurrently on a
     * single shared (prepared) {@code SelectStatement} instance, one {@code query} per call. It relies on the
     * same request-scoped thread-locals as the normal read path ({@link ClientWarn},
     * {@link org.apache.cassandra.sensors.RequestTracker}), so callers must invoke it on a request thread that
     * has them set up (as the native-transport dispatch path does).
     */
    public ResultMessage.Rows executeWithReadQuery(QueryState state,
                                                   QueryOptions options,
                                                   ReadQuery query,
                                                   Dispatcher.RequestTime requestTime)
    {
        Objects.requireNonNull(query, "query");
        // Top-K needs the specific validation/CL-downgrade handling in getQuery, which this entry point bypasses.
        checkFalse(query.isTopK(), "Top-K queries are not supported by executeWithReadQuery");
        // GROUP BY on an indexed non-PK column depends on the index-ordering top-k plan getQuery builds; with a
        // caller-supplied non-top-k query the group maker would silently fold rows in whatever order the query
        // yields, so fail loudly instead.
        checkFalse(isAggregationByIndexedColumn(getAggregationSpec(options)),
                   "GROUP BY on an indexed non-primary-key column is not supported by executeWithReadQuery");

        return execute(state, options, query, requestTime);
    }

    public AggregationSpecification getAggregationSpec(QueryOptions options)
    {
        return aggregationSpecFactory == null ? null : aggregationSpecFactory.newInstance(options);
    }

    /**
     * Checks whether the given aggregation specification groups rows by the value of an indexed non-PK column.
     * Such queries are executed like index-ordered (top-k) queries, but stream all the matching rows in grouped
     * column order and fold them into groups at the coordinator, in a single page.
     */
    private static boolean isAggregationByIndexedColumn(AggregationSpecification aggregationSpec)
    {
        return aggregationSpec != null && aggregationSpec.kind() == AggregationSpecification.Kind.AGGREGATE_BY_INDEXED_COLUMN;
    }

    /**
     * Checks whether the given aggregation specification is a GROUP BY on an indexed non-PK column executed with
     * partial-aggregate pushdown ("Mode P"): the replicas compute per-group partial counts directly from the index
     * structures and ship them as synthetic rows, which the coordinator reduces by group value (see
     * {@link #processPushdownAggregation}).
     */
    private static boolean isAggregationPushdown(AggregationSpecification aggregationSpec)
    {
        return isAggregationByIndexedColumn(aggregationSpec) && aggregationSpec.isPushdown();
    }

    /**
     * Checks whether the given aggregation specification describes a facet query ({@code SELECT ... FACET ...}).
     * Facet queries are always index-computed: the replicas ship per-facet partial buckets as synthetic rows and
     * the coordinator reduces them into the facet result shape (see {@link FacetReducer}).
     */
    private static boolean isFacets(AggregationSpecification aggregationSpec)
    {
        return aggregationSpec != null && aggregationSpec.kind() == AggregationSpecification.Kind.FACETS;
    }

    /**
     * Returns a copy of the given column filter that also selects the columns used by facet queries to ship the
     * per-facet partials from the replicas to the coordinator: every facet bucket column plus the synthetic facet
     * ordinal and partial count columns (see
     * {@code org.apache.cassandra.index.sai.aggregation.facets.FacetScanExecutor}).
     */
    private ColumnFilter addFacetColumns(ColumnFilter columnFilter)
    {
        ColumnMetadata sourceColumn = facetPlan.facet(0).bucketColumn;
        RegularAndStaticColumns queried = columnFilter.queriedColumns();
        queried = queried.mergeTo(RegularAndStaticColumns.of(ColumnMetadata.syntheticFacetOrdinalColumn(sourceColumn, Int32Type.instance)));
        queried = queried.mergeTo(RegularAndStaticColumns.of(ColumnMetadata.syntheticGroupCountColumn(sourceColumn, LongType.instance)));
        for (FacetSpec facet : facetPlan.facets())
        {
            // The real bucket column must always be part of the filter: terms facets ship their bucket keys in it,
            // and exact-staleness conflict resolution re-reads it from the reconciled rows for every facet kind
            // (see NumericFacetScan#bucketReconciledRows, which fetches rows with the command's column filter)
            queried = queried.mergeTo(RegularAndStaticColumns.of(facet.bucketColumn));
            // Numeric bucket facets (histogram/range) additionally ship their bucket keys in the synthetic facet
            // key column instead of the (fixed-length numeric) bucket column; see FacetScanExecutor#buildPartitions
            if (!facet.isTerms())
                queried = queried.mergeTo(RegularAndStaticColumns.of(
                    ColumnMetadata.syntheticFacetKeyColumn(sourceColumn, LongType.instance)));
        }
        return ColumnFilter.selection(queried);
    }

    /**
     * Returns a copy of the given column filter that also selects the synthetic columns used by partial-aggregate
     * pushdown to ship the per-group partials from the replicas to the coordinator: the partial count column and,
     * when the pushdown aggregates metric columns ({@code sum(price)} etc.), one blob column per metric column.
     */
    private static ColumnFilter addSyntheticPushdownColumns(ColumnFilter columnFilter, AggregationSpecification aggregationSpec)
    {
        ColumnMetadata countColumn = ColumnMetadata.syntheticGroupCountColumn(aggregationSpec.groupedColumn(), LongType.instance);
        RegularAndStaticColumns queried = columnFilter.queriedColumns().mergeTo(RegularAndStaticColumns.of(countColumn));
        List<ColumnMetadata> metricColumns = aggregationSpec.metricColumns();
        for (int m = 0; m < metricColumns.size(); m++)
        {
            ColumnMetadata metricsColumn = ColumnMetadata.syntheticGroupMetricsColumn(metricColumns.get(m), BytesType.instance, m);
            queried = queried.mergeTo(RegularAndStaticColumns.of(metricsColumn));
        }
        return ColumnFilter.selection(queried);
    }

    public ReadQuery getQuery(QueryOptions options, long nowInSec) throws RequestValidationException
    {
        Selectors selectors = selection.newSelectors(options);
        return getQuery(options,
                        ClientState.forInternalCalls(),
                        selectors.getColumnFilter(),
                        nowInSec,
                        getLimit(options),
                        getPerPartitionLimit(options),
                        getOffset(options),
                        getAggregationSpec(options));
    }

    public ReadQuery getQuery(QueryOptions options,
                              ClientState state,
                              ColumnFilter columnFilter,
                              long nowInSec,
                              int userLimit,
                              int perPartitionLimit,
                              int userOffset,
                              AggregationSpecification aggregationSpec)
    {
        // For partial-aggregate pushdown, the replicas ship the per-group partial counts in a synthetic column of
        // the response rows, which must therefore be part of the column filter of the command (the same way the
        // synthetic +score column of ANN queries is).
        if (isAggregationPushdown(aggregationSpec))
            columnFilter = addSyntheticPushdownColumns(columnFilter, aggregationSpec);

        // Facet queries similarly ship their partials in the facet bucket columns plus synthetic columns
        // (facet ordinal and count always; numeric bucket facets also add the +:!facet_key column)
        if (isFacets(aggregationSpec))
            columnFilter = addFacetColumns(columnFilter);

        IndexRegistry indexRegistry = IndexRegistry.obtain(table);
        RowFilter rowFilter = getRowFilter(options, state, indexRegistry);
        DataLimits dataLimits = getDataLimits(state, userLimit, perPartitionLimit, userOffset, aggregationSpec);

        if (restrictions.isKeyRange() && restrictions.usesSecondaryIndexing() && !SchemaConstants.isLocalSystemKeyspace(table.keyspace))
            Guardrails.nonPartitionRestrictedIndexQueryEnabled.ensureEnabled(state);

        ReadQuery query = restrictions.isKeyRange()
                        ? getRangeCommand(options, state, columnFilter, rowFilter, dataLimits, nowInSec, indexRegistry)
                        : getSliceCommands(options, state, columnFilter, rowFilter, dataLimits, nowInSec, indexRegistry);

        // Handle additional validation for topK queries
        if (query.isTopK())
        {
            // We aren't going to allow SERIAL at all, so we can error out on those.
            checkFalse(options.getConsistency() == ConsistencyLevel.LOCAL_SERIAL ||
                       options.getConsistency() == ConsistencyLevel.SERIAL,
                       String.format(TOPK_CONSISTENCY_LEVEL_ERROR, options.getConsistency()));

            // Partial-aggregate pushdown merges per-replica partial counts that cannot be reconciled across
            // replicas the way rows can, so it is only sound when each token range is read from a single replica.
            // Unlike other top-k queries (which silently downgrade below), we reject higher consistency levels
            // instead of downgrading, since the user explicitly forced mode 'index'.
            if (isAggregationPushdown(aggregationSpec))
                checkFalse(options.getConsistency() != null &&
                           options.getConsistency() != ConsistencyLevel.ONE &&
                           options.getConsistency() != ConsistencyLevel.LOCAL_ONE &&
                           options.getConsistency() != ConsistencyLevel.NODE_LOCAL,
                           String.format(AGGREGATION_PUSHDOWN_CL_ERROR, options.getConsistency()));

            // Facet queries inherit the same single-replica-per-range consistency gate: partial facet buckets
            // cannot be reconciled across replicas.
            if (isFacets(aggregationSpec))
                checkFalse(options.getConsistency() != null &&
                           options.getConsistency() != ConsistencyLevel.ONE &&
                           options.getConsistency() != ConsistencyLevel.LOCAL_ONE &&
                           options.getConsistency() != ConsistencyLevel.NODE_LOCAL,
                           String.format(FACET_CL_ERROR, options.getConsistency()));

            // Consistency levels with more than one replica are downgraded to ONE/LOCAL_ONE.
            if (options.getConsistency() != ConsistencyLevel.ONE &&
                options.getConsistency() != ConsistencyLevel.LOCAL_ONE &&
                options.getConsistency() != ConsistencyLevel.NODE_LOCAL)
            {
                ConsistencyLevel supplied = options.getConsistency();
                ConsistencyLevel downgrade = supplied.isDatacenterLocal() ? ConsistencyLevel.LOCAL_ONE : ConsistencyLevel.ONE;
                options.updateConsistency(downgrade);
                ClientWarn.instance.warn(String.format(TOPK_CONSISTENCY_LEVEL_WARNING, supplied, downgrade));
            }

            // We don't support offset for top-k queries.
            checkFalse(userOffset != NO_OFFSET, String.format(TOPK_OFFSET_ERROR, userOffset));

            // We don't support aggregation for top-k queries because we don't support paging. The exceptions are
            // GROUP BY on an indexed non-PK column, which reuses the index ordering machinery to stream all the
            // matching rows in grouped column order and folds them into groups at the coordinator in a single page,
            // and facet queries, which use the same machinery to ship per-facet partial buckets.
            checkFalse(aggregationSpec != null && !isAggregationByIndexedColumn(aggregationSpec) && !isFacets(aggregationSpec),
                       TOPK_AGGREGATION_ERROR);
        }
        else
        {
            // GROUP BY on an indexed non-PK column and facet queries require the index ordering machinery. If we
            // end up here without a top-k query plan (and the query isn't trivially empty), the index must have
            // been dropped since the statement was prepared.
            checkFalse(isAggregationByIndexedColumn(aggregationSpec) && !query.isEmpty(), GROUP_BY_NON_PK_COLUMN_INDEX_MISSING_ERROR);
            checkFalse(isFacets(aggregationSpec) && !query.isEmpty(), FACET_INDEX_MISSING_ERROR);
        }

        query.validateSelectOptions(selectOptions, state);

        // If there's a secondary index that the command can use, have it validate the request parameters.
        query.maybeValidateIndexes();

        return query;
    }

    private ResultMessage.Rows execute(ReadQuery query,
                                       QueryOptions options,
                                       ClientState state,
                                       Selectors selectors,
                                       long nowInSec,
                                       int userLimit,
                                       int userOffset,
                                       AggregationSpecification aggregationSpec,
                                       Dispatcher.RequestTime requestTime,
                                       boolean unmask)
    {
        try (PartitionIterator data = query.execute(options.getConsistency(), state, requestTime))
        {
            return processResults(data, options, selectors, nowInSec, userLimit, userOffset, aggregationSpec, unmask, state);
        }
    }

    @Override
    public AuditLogContext getAuditLogContext()
    {
        return new AuditLogContext(AuditLogEntryType.SELECT, keyspace(), table.name);
    }

    // Simple wrapper class to avoid some code duplication
    private static abstract class Pager
    {
        protected QueryPager pager;

        protected Pager(QueryPager pager)
        {
            this.pager = pager;
        }

        public static Pager forInternalQuery(QueryPager pager, ReadExecutionController executionController)
        {
            return new InternalPager(pager, executionController);
        }

        public static Pager forDistributedQuery(QueryPager pager, ConsistencyLevel consistency, ClientState clientState)
        {
            return new NormalPager(pager, consistency, clientState);
        }

        public boolean isExhausted()
        {
            return pager.isExhausted();
        }

        public PagingState state()
        {
            return pager.state();
        }

        public abstract PartitionIterator fetchPage(PageSize pageSize, Dispatcher.RequestTime requestTime);

        public abstract PartitionIterator readAll(PageSize pageSize, Dispatcher.RequestTime requestTime);

        public static class NormalPager extends Pager
        {
            private final ConsistencyLevel consistency;
            private final ClientState clientState;

            private NormalPager(QueryPager pager, ConsistencyLevel consistency, ClientState queryState)
            {
                super(pager);
                this.consistency = consistency;
                this.clientState = queryState;
            }

            @Override
            public PartitionIterator fetchPage(PageSize pageSize, Dispatcher.RequestTime requestTime)
            {
                return pager.fetchPage(pageSize, consistency, clientState, requestTime);
            }

            @Override
            public PartitionIterator readAll(PageSize pageSize, Dispatcher.RequestTime requestTime)
            {
                return pager.readAll(pageSize, consistency, clientState, requestTime);
            }
        }

        public static class InternalPager extends Pager
        {
            private final ReadExecutionController executionController;

            private InternalPager(QueryPager pager, ReadExecutionController executionController)
            {
                super(pager);
                this.executionController = executionController;
            }

            @Override
            public PartitionIterator fetchPage(PageSize pageSize, Dispatcher.RequestTime requestTime)
            {
                return pager.fetchPageInternal(pageSize, executionController);
            }

            @Override
            public PartitionIterator readAll(PageSize pageSize, Dispatcher.RequestTime requestTime)
            {
                return pager.readAllInternal(pageSize, executionController);
            }
        }
    }

    private ResultMessage.Rows execute(QueryState state,
                                       Pager pager,
                                       QueryOptions options,
                                       Selectors selectors,
                                       PageSize pageSize,
                                       long nowInSec,
                                       int userLimit,
                                       int userOffset,
                                       AggregationSpecification aggregationSpec,
                                       Dispatcher.RequestTime requestTime,
                                       boolean unmask)
    {
        pageSize.guard(table(), state.getClientState());

        if (aggregationSpecFactory != null)
        {
            if (!restrictions.hasPartitionKeyRestrictions())
            {
                warn("Aggregation query used without partition key");
                noSpamLogger.warn(String.format("Aggregation query used without partition key on table %s.%s, aggregation type: %s",
                                                 keyspace(), table(), aggregationSpec.kind()));
            }
            else if (restrictions.keyIsInRelation())
            {
                warn("Aggregation query used on multiple partition keys (IN restriction)");
                noSpamLogger.warn(String.format("Aggregation query used on multiple partition keys (IN restriction) on table %s.%s, aggregation type: %s",
                                                 keyspace(), table(), aggregationSpec.kind()));
            }
        }

        // We can't properly do post-query ordering if we page (see #6722)
        // For GROUP BY or aggregation queries we always page internally even if the user has turned paging off
        checkFalse(pageSize.isDefined() && needsPostQueryOrdering(),
                  "Cannot page queries with both ORDER BY and a IN restriction on the partition key;"
                  + " you must either remove the ORDER BY or the IN and sort client side, or disable paging for this query");

        // If the query has an offset we silently ignore user-facing paging and return all the rows specified by the
        // limit/offset constraints in one go, since regular key-based paging is not supported when using limit/offest
        // paging. However, we still use the query fetch size to internally page the rows. We do that to avoid loading
        // in memory all the rows that will be discarded by the offset. Key-based paging is also disabled if the offset
        // is explicitly set to zero.
        ResultMessage.Rows msg;
        try (PartitionIterator partitions = userOffset == NO_OFFSET
                                          ? pager.fetchPage(pageSize, requestTime)
                                          : pager.readAll(pageSize, requestTime))
        {
            msg = processResults(partitions, options, selectors, nowInSec, userLimit, userOffset, aggregationSpec, unmask, state.getClientState());
        }

        RequestSensors sensors = RequestTracker.instance.get();
        Context context = Context.from(this.table);
        Type sensorType = Type.READ_BYTES;
        SensorsCustomParams.addSensorToCQLResponse(msg, options.getProtocolVersion(), sensors, context, sensorType);

        // Please note that the isExhausted state of the pager only gets updated when we've closed the page, so this
        // shouldn't be moved inside the 'try' above.
        if (!pager.isExhausted() && !pager.pager.isTopK())
            msg.result.metadata.setHasMorePages(pager.state());

        return msg;
    }

    private void warn(String msg)
    {
        logger.warn(msg);
        ClientWarn.instance.warn(msg);
    }

    private ResultMessage.Rows processResults(PartitionIterator partitions,
                                              QueryOptions options,
                                              Selectors selectors,
                                              long nowInSec,
                                              int userLimit,
                                              int userOffset,
                                              AggregationSpecification aggregationSpec,
                                              boolean unmask,
                                              ClientState state) throws RequestValidationException
    {
        ResultSet rset = process(partitions, options, selectors, nowInSec, userLimit, userOffset, aggregationSpec, unmask, state);
        return new ResultMessage.Rows(rset);
    }

    @Override
    public ResultMessage.Rows executeLocally(QueryState state, QueryOptions options) throws RequestExecutionException, RequestValidationException
    {
        return executeInternal(state, options, options.getNowInSeconds(state), Dispatcher.RequestTime.forImmediateExecution());
    }

    public ResultMessage.Rows executeInternal(QueryState state,
                                              QueryOptions options,
                                              long nowInSec,
                                              Dispatcher.RequestTime requestTime)
    {
        int userLimit = getLimit(options);
        int userPerPartitionLimit = getPerPartitionLimit(options);
        int userOffset = getOffset(options);
        PageSize pageSize = options.getPageSize();
        boolean unmask = state.getClientState().hasTablePermission(table, Permission.UNMASK);

        Selectors selectors = selection.newSelectors(options);
        AggregationSpecification aggregationSpec = getAggregationSpec(options);
        ReadQuery query = getQuery(options,
                                   state.getClientState(),
                                   selectors.getColumnFilter(),
                                   nowInSec,
                                   userLimit,
                                   userPerPartitionLimit,
                                   userOffset,
                                   aggregationSpec);

        try (ReadExecutionController executionController = query.executionController())
        {
            if ((aggregationSpec == null || isAggregationByIndexedColumn(aggregationSpec) || isFacets(aggregationSpec))
                && canSkipPaging(query.limits(), pageSize, query.isTopK()))
            {
                try (PartitionIterator data = query.executeInternal(executionController))
                {
                    return processResults(data, options, selectors, nowInSec, userLimit, userOffset, aggregationSpec, unmask, state.getClientState());
                }
            }

            QueryPager pager = getPager(query, options);

            return execute(state,
                           Pager.forInternalQuery(pager, executionController),
                           options,
                           selectors,
                           pageSize,
                           nowInSec,
                           userLimit,
                           userOffset,
                           aggregationSpec,
                           requestTime,
                           unmask);
        }
    }

    @VisibleForTesting
    public QueryPager getPager(ReadQuery query, QueryOptions options)
    {
        QueryPager pager = query.getPager(options.getPagingState(), options.getProtocolVersion());

        if (aggregationSpecFactory == null || query.isEmpty())
            return pager;

        return new AggregationQueryPager(pager, DatabaseDescriptor.getAggregationSubPageSize(), query.limits(), DatabaseDescriptor.getAggregationRpcTimeout(TimeUnit.NANOSECONDS));
    }

    public Map<DecoratedKey, List<Row>> executeRawInternal(QueryOptions options, ClientState state, long nowInSec) throws RequestExecutionException, RequestValidationException
    {
        int userLimit = getLimit(options);
        int userPerPartitionLimit = getPerPartitionLimit(options);
        int userOffset = getOffset(options);
        if (options.getPageSize().isDefined())
            throw new IllegalStateException();
        if (aggregationSpecFactory != null)
            throw new IllegalStateException();

        Selectors selectors = selection.newSelectors(options);
        ReadQuery query = getQuery(options, state, selectors.getColumnFilter(), nowInSec, userLimit, userPerPartitionLimit, userOffset, null);

        Map<DecoratedKey, List<Row>> result = Collections.emptyMap();
        try (ReadExecutionController executionController = query.executionController())
        {
            try (PartitionIterator data = query.executeInternal(executionController))
            {
                while (data.hasNext())
                {
                    try (RowIterator in = data.next())
                    {
                        List<Row> out = Collections.emptyList();
                        while (in.hasNext())
                        {
                            switch (out.size())
                            {
                                case 0:  out = Collections.singletonList(in.next()); break;
                                case 1:  out = new ArrayList<>(out);
                                default: out.add(in.next());
                            }
                        }
                        switch (result.size())
                        {
                            case 0:  result = Collections.singletonMap(in.partitionKey(), out); break;
                            case 1:  result = new TreeMap<>(result);
                            default: result.put(in.partitionKey(), out);
                        }
                    }
                }
                return result;
            }
        }
    }

    public ResultSet process(PartitionIterator partitions, long nowInSec, boolean unmask, ClientState state) throws InvalidRequestException
    {
        QueryOptions options = QueryOptions.DEFAULT;
        Selectors selectors = selection.newSelectors(options);
        return process(partitions, options, selectors, nowInSec, getLimit(options), getOffset(options), getAggregationSpec(options), unmask, state);
    }

    @Override
    public String keyspace()
    {
        return table.keyspace;
    }

    public String table()
    {
        return table.name;
    }

    /**
     * May be used by custom QueryHandler implementations
     */
    public Selection getSelection()
    {
        return selection;
    }

    /**
     * May be used by custom QueryHandler implementations
     */
    public StatementRestrictions getRestrictions()
    {
        return restrictions;
    }

    private ReadQuery getSliceCommands(QueryOptions options, ClientState state, ColumnFilter columnFilter,
                                       RowFilter rowFilter, DataLimits limit, long nowInSec,
                                       IndexRegistry indexRegistry)
    {
        Collection<ByteBuffer> keys = restrictions.getPartitionKeys(options, state);
        if (keys.isEmpty())
            return ReadQuery.empty(table);

        if (restrictions.keyIsInRelation())
        {
            Guardrails.partitionKeysInSelect.guard(keys.size(), table.name, false, state);
        }

        ClusteringIndexFilter filter = makeClusteringIndexFilter(options, state, columnFilter);
        if (filter == null || filter.isEmpty(table.comparator))
            return ReadQuery.empty(table);

        List<DecoratedKey> decoratedKeys = new ArrayList<>(keys.size());
        for (ByteBuffer key : keys)
        {
            QueryProcessor.validateKey(key);
            decoratedKeys.add(table.partitioner.decorateKey(ByteBufferUtil.clone(key)));
        }

        SinglePartitionReadQuery.Group<? extends SinglePartitionReadQuery> group =
            SinglePartitionReadQuery.createGroup(table, nowInSec, columnFilter, rowFilter, limit, decoratedKeys, filter);

        return group;
    }

    /**
     * Returns the slices fetched by this SELECT, assuming an internal call (no bound values in particular).
     * <p>
     * Note that if the SELECT intrinsically selects rows by names, we convert them into equivalent slices for
     * the purpose of this method. This is used for MVs to restrict what needs to be read when we want to read
     * everything that could be affected by a given view (and so, if the view SELECT statement has restrictions
     * on the clustering columns, we can restrict what we read).
     */
    public Slices clusteringIndexFilterAsSlices()
    {
        QueryOptions options = QueryOptions.forInternalCalls(Collections.emptyList());
        ClientState state = ClientState.forInternalCalls();
        ColumnFilter columnFilter = selection.newSelectors(options).getColumnFilter();
        ClusteringIndexFilter filter = makeClusteringIndexFilter(options, state, columnFilter);
        if (filter instanceof ClusteringIndexSliceFilter)
            return ((ClusteringIndexSliceFilter)filter).requestedSlices();

        Slices.Builder builder = new Slices.Builder(table.comparator);
        for (Clustering<?> clustering: ((ClusteringIndexNamesFilter)filter).requestedRows())
            builder.add(Slice.make(clustering));
        return builder.build();
    }

    /**
     * Returns a read command that can be used internally to query all the rows queried by this SELECT for a
     * give key (used for materialized views).
     */
    public SinglePartitionReadCommand internalReadForView(DecoratedKey key, long nowInSec)
    {
        QueryOptions options = QueryOptions.forInternalCalls(Collections.emptyList());
        ClientState state = ClientState.forInternalCalls();
        ColumnFilter columnFilter = selection.newSelectors(options).getColumnFilter();
        ClusteringIndexFilter filter = makeClusteringIndexFilter(options, state, columnFilter);
        RowFilter rowFilter = getRowFilter(options, state, IndexRegistry.EMPTY);
        return SinglePartitionReadCommand.create(table, nowInSec, columnFilter, rowFilter, DataLimits.NONE, key, filter);
    }

    /**
     * The {@code RowFilter} for this SELECT, assuming an internal call (no bound values in particular).
     */
    public RowFilter rowFilterForInternalCalls()
    {
        return getRowFilter(QueryOptions.forInternalCalls(Collections.emptyList()),
                            ClientState.forInternalCalls(),
                            IndexRegistry.EMPTY);
    }

    private ReadQuery getRangeCommand(QueryOptions options, ClientState state, ColumnFilter columnFilter,
                                      RowFilter rowFilter, DataLimits limit, long nowInSec,
                                      IndexRegistry indexRegistry)
    {
        ClusteringIndexFilter clusteringIndexFilter = makeClusteringIndexFilter(options, state, columnFilter);
        if (clusteringIndexFilter == null)
            return ReadQuery.empty(table);

        // The LIMIT provided by the user is the number of CQL row he wants returned.
        // We want to have getRangeSlice to count the number of columns, not the number of keys.
        AbstractBounds<PartitionPosition> keyBounds = restrictions.getPartitionKeyBounds(options);
        if (keyBounds == null)
            return ReadQuery.empty(table);

        return PartitionRangeReadQuery.create(table, nowInSec, columnFilter, rowFilter, limit, new DataRange(keyBounds, clusteringIndexFilter));
    }

    private ClusteringIndexFilter makeClusteringIndexFilter(QueryOptions options, ClientState state, ColumnFilter columnFilter)
    {
        if (parameters.isDistinct)
        {
            // We need to be able to distinguish between partition having live rows and those that don't. But
            // doing so is not trivial since "having a live row" depends potentially on
            //   1) when the query is performed, due to TTLs
            //   2) how thing reconcile together between different nodes
            // so that it's hard to really optimize properly internally. So to keep it simple, we simply query
            // for the first row of the partition and hence uses Slices.ALL. We'll limit it to the first live
            // row however in getLimit().
            return new ClusteringIndexSliceFilter(Slices.ALL, false);
        }

        if (restrictions.isDisjunction())
        {
            return new ClusteringIndexSliceFilter(Slices.ALL, false);
        }

        if (restrictions.isColumnRange())
        {
            Slices slices = makeSlices(options);
            if (slices == Slices.NONE && !selection.containsStaticColumns())
                return null;

            return new ClusteringIndexSliceFilter(slices, isReversed);
        }

        NavigableSet<Clustering<?>> clusterings = getRequestedRows(options, state);
        // We can have no clusterings if either we're only selecting the static columns, or if we have
        // a 'IN ()' for clusterings. In that case, we still want to query if some static columns are
        // queried. But we're fine otherwise.
        if (clusterings.isEmpty() && columnFilter.fetchedColumns().statics.isEmpty())
            return null;

        return new ClusteringIndexNamesFilter(clusterings, isReversed);
    }

    @VisibleForTesting
    public Slices makeSlices(QueryOptions options)
    throws InvalidRequestException
    {
        SortedSet<ClusteringBound<?>> startBounds = restrictions.getClusteringColumnsBounds(Bound.START, options);
        SortedSet<ClusteringBound<?>> endBounds = restrictions.getClusteringColumnsBounds(Bound.END, options);
        assert startBounds.size() == endBounds.size();

        // The case where startBounds == 1 is common enough that it's worth optimizing
        if (startBounds.size() == 1)
        {
            ClusteringBound<?> start = startBounds.first();
            ClusteringBound<?> end = endBounds.first();
            return Slice.isEmpty(table.comparator, start, end)
                 ? Slices.NONE
                 : Slices.with(table.comparator, Slice.make(start, end));
        }

        Slices.Builder builder = new Slices.Builder(table.comparator, startBounds.size());
        Iterator<ClusteringBound<?>> startIter = startBounds.iterator();
        Iterator<ClusteringBound<?>> endIter = endBounds.iterator();
        while (startIter.hasNext() && endIter.hasNext())
        {
            ClusteringBound<?> start = startIter.next();
            ClusteringBound<?> end = endIter.next();

            // Ignore slices that are nonsensical
            if (Slice.isEmpty(table.comparator, start, end))
                continue;

            builder.add(start, end);
        }

        return builder.build();
    }

    private DataLimits getDataLimits(ClientState clientState,
                                     int userLimit,
                                     int perPartitionLimit,
                                     int userOffset,
                                     AggregationSpecification aggregationSpec)
    {
        assert userOffset == NO_OFFSET || userLimit != NO_LIMIT : "Cannot use OFFSET without LIMIT";

        if (userOffset != NO_OFFSET)
            Guardrails.offsetRows.guard(userOffset, "Select query", false, clientState);

        int fetchLimit = userLimit == NO_LIMIT || userOffset == NO_OFFSET ? userLimit : IntMath.saturatedAdd(userLimit, userOffset);
        int cqlRowLimit = NO_LIMIT;
        int cqlPerPartitionLimit = NO_LIMIT;

        // If we do post ordering we need to get all the results sorted before we can trim them.
        if (aggregationSpec != AggregationSpecification.AGGREGATE_EVERYTHING)
        {
            if (!needsToSkipUserLimit())
                cqlRowLimit = fetchLimit;
            cqlPerPartitionLimit = perPartitionLimit;
        }

        DataLimits limits = null;

        // Aggregation queries work fine on top of the group by paging but to maintain
        // backward compatibility we need to use the old way.
        if (aggregationSpec != null && aggregationSpec != AggregationSpecification.AGGREGATE_EVERYTHING)
        {
            if (parameters.isDistinct)
                limits = DataLimits.distinctLimits(cqlRowLimit);
            else if (isAggregationByIndexedColumn(aggregationSpec) || isFacets(aggregationSpec))
                // For GROUP BY on an indexed non-PK column, the index scan must stream ALL matching rows in grouped
                // column order: groups are global, so no replica can stop early based on a locally counted number of
                // groups. The user LIMIT (a number of groups) is applied at the coordinator fold instead
                // (see SelectStatement#sortedRowsBuilder). Facet queries similarly apply no replica-side row limits
                // (their bucket truncation is the facet function's own top-N/shard_size, LIMIT is rejected); the
                // group-by-style limits mainly carry the FACETS specification to the replicas.
                limits = DataLimits.groupByLimits(NO_LIMIT,
                                                  NO_LIMIT,
                                                  NO_LIMIT,
                                                  NO_LIMIT,
                                                  aggregationSpec);
            else
                limits = DataLimits.groupByLimits(cqlRowLimit,
                                                  cqlPerPartitionLimit,
                                                  NO_LIMIT,
                                                  NO_LIMIT,
                                                  aggregationSpec);
        }
        else
        {
            if (parameters.isDistinct)
                limits = cqlRowLimit == NO_LIMIT ? DataLimits.DISTINCT_NONE : DataLimits.distinctLimits(cqlRowLimit);
            else
                limits = DataLimits.cqlLimits(cqlRowLimit, cqlPerPartitionLimit);
        }

        if (!limits.isGroupByLimit())
        {
            // if the user does not specify any limit, it means there is no limit - when the guardrail is defined, we
            // want to limit the number of rows returned to the user
            if (Guardrails.pageWeight.enabled(clientState))
            {
                DataStorageSpec.IntBytesBound pageWeightFailThreshold = GuardrailsConfigProvider.instance.getOrCreate(clientState).getPageWeightFailThreshold();
                int bytesLimit = pageWeightFailThreshold == null ? NO_LIMIT : pageWeightFailThreshold.toBytes();
                String limitStr = USAGE_WARNING_PAGE_WEIGHT + FBUtilities.prettyPrintMemory(bytesLimit);
                ClientWarn.instance.warn(limitStr);
                logger.trace(limitStr);
                limits = limits.forPaging(PageSize.inBytes(bytesLimit));
            }
        }

        return limits;
    }

    /**
     * Returns the limit specified by the user.
     * May be used by custom QueryHandler implementations
     *
     * @return the limit specified by the user or <code>DataLimits.NO_LIMIT</code> if no value
     * as been specified.
     */
    public int getLimit(QueryOptions options)
    {
        return getLimit(limit, options);
    }

    /**
     * Returns the per partition limit specified by the user.
     * May be used by custom QueryHandler implementations
     *
     * @return the per partition limit specified by the user or <code>DataLimits.NO_LIMIT</code> if no value
     * as been specified.
     */
    public int getPerPartitionLimit(QueryOptions options)
    {
        return getLimit(perPartitionLimit, options);
    }

    private int getLimit(Term limit, QueryOptions options)
    {
        int userLimit = NO_LIMIT;

        if (limit != null)
        {
            ByteBuffer b = checkNotNull(limit.bindAndGet(options), "Invalid null value of limit");
            // treat UNSET limit value as 'unlimited'
            if (b != UNSET_BYTE_BUFFER)
            {
                try
                {
                    Int32Type.instance.validate(b);
                    userLimit = Int32Type.instance.compose(b);
                    checkTrue(userLimit > 0, "LIMIT must be strictly positive");
                }
                catch (MarshalException e)
                {
                    throw new InvalidRequestException("Invalid limit value");
                }
            }
        }
        return userLimit;
    }

    public int getOffset(QueryOptions options)
    {
        int userOffset = NO_OFFSET;

        if (offset != null)
        {
            ByteBuffer b = checkNotNull(offset.bindAndGet(options), "Invalid null value of offset");
            // treat UNSET limit value as zero
            if (b != UNSET_BYTE_BUFFER)
            {
                try
                {
                    Int32Type.instance.validate(b);
                    userOffset = Int32Type.instance.compose(b);
                    checkTrue(userOffset >= 0, "Offset must be positive");
                }
                catch (MarshalException e)
                {
                    throw new InvalidRequestException("Invalid offset value");
                }
            }
        }
        return userOffset;
    }

    private NavigableSet<Clustering<?>> getRequestedRows(QueryOptions options, ClientState state) throws InvalidRequestException
    {
        // Note: getRequestedColumns don't handle static columns, but due to CASSANDRA-5762
        // we always do a slice for CQL3 tables, so it's ok to ignore them here
        assert !restrictions.isColumnRange();
        return restrictions.getClusteringColumns(options, state);
    }

    /**
     * May be used by custom QueryHandler implementations
     */
    public RowFilter getRowFilter(QueryOptions options, ClientState state) throws InvalidRequestException
    {
        IndexRegistry indexRegistry = IndexRegistry.obtain(table);
        RowFilter filter = restrictions.getRowFilter(indexRegistry, options, state, selectOptions);

        if (filter.needsReconciliation() && filter.isMutableIntersection() && restrictions.needFiltering(table))
            Guardrails.intersectFilteringQueryEnabled.ensureEnabled(state);

        return filter;
    }

    public RowFilter getRowFilter(QueryOptions options, ClientState state, IndexRegistry indexRegistry) throws InvalidRequestException
    {
        RowFilter filter = restrictions.getRowFilter(indexRegistry, options, state, selectOptions);

        if (filter.needsReconciliation() && filter.isMutableIntersection() && restrictions.needFiltering(table))
            Guardrails.intersectFilteringQueryEnabled.ensureEnabled(state);

        return filter;
    }

    private ResultSet process(PartitionIterator partitions,
                              QueryOptions options,
                              Selectors selectors,
                              long nowInSec,
                              int userLimit,
                              int userOffset,
                              AggregationSpecification aggregationSpec,
                              boolean unmask,
                              ClientState state) throws InvalidRequestException
    {
        // Facet queries: reduce the per-replica facet partials into the facet result shape
        if (isFacets(aggregationSpec))
            return FacetReducer.reduce(partitions, facetPlan, table);

        if (isAggregationPushdown(aggregationSpec))
            return processPushdownAggregation(partitions, userLimit);

        GroupMaker groupMaker = aggregationSpec == null ? null : aggregationSpec.newGroupMaker();
        SortedRowsBuilder rows = sortedRowsBuilder(userLimit, userOffset == NO_OFFSET ? 0 : userOffset);
        ResultSetBuilder result = new ResultSetBuilder(getResultMetadata(), selectors, unmask, groupMaker, rows);

        while (partitions.hasNext())
        {
            try (RowIterator partition = partitions.next())
            {
                processPartition(partition, options, result, nowInSec);
            }
        }

        // maybeWarn requires the result set to be built
        ResultSet cqlRows = result.build();
        maybeWarn(result, options);

        return cqlRows;
    }

    /**
     * Coordinator-side reduction for partial-aggregate pushdown ("Mode P"). Each replica response row is a synthetic
     * per-group partial carrying the group value (in the grouped column) and a partial row count (in the synthetic
     * {@link ColumnMetadata#SYNTHETIC_GROUP_COUNT_ID} column). Partials from different ranges/sstables of the same
     * group are summed by group value, and the selection is rendered directly from the reduced
     * {@code (group value, count)} pairs, in group value order, honoring the user limit (a number of groups).
     */
    private ResultSet processPushdownAggregation(PartitionIterator partitions, int userLimit)
    {
        AggregationPushdownPlan plan = aggregationPushdown;
        if (plan == null)
            throw new IllegalStateException("Pushdown aggregation specification without a pushdown plan");

        ColumnMetadata groupedColumn = plan.groupedColumn();
        ColumnMetadata countColumn = ColumnMetadata.syntheticGroupCountColumn(groupedColumn, LongType.instance);
        List<ColumnMetadata> metricColumns = plan.metricColumns();
        ColumnMetadata[] metricsColumns = new ColumnMetadata[metricColumns.size()];
        for (int m = 0; m < metricsColumns.length; m++)
            metricsColumns[m] = ColumnMetadata.syntheticGroupMetricsColumn(metricColumns.get(m), BytesType.instance, m);

        // Per group: [0] the reduced row count, [1] the reduced metric partials (when metrics are aggregated)
        final class GroupPartials
        {
            long count;
            final GroupMetrics.Partial[] metrics = GroupMetrics.newPartials(metricColumns);
        }

        TreeMap<ByteBuffer, GroupPartials> groups = new TreeMap<>(groupedColumn.type);
        long riskBits = 0;
        while (partitions.hasNext())
        {
            try (RowIterator partition = partitions.next())
            {
                while (partition.hasNext())
                {
                    Row row = partition.next();
                    Cell<?> valueCell = row.getCell(groupedColumn);
                    Cell<?> countCell = row.getCell(countColumn);
                    if (countCell == null)
                        throw new IllegalStateException("Unexpected row without a group partial count in a pushdown " +
                                                        "aggregation response");

                    long count = LongType.instance.compose(countCell.buffer());

                    // A row without a group value is a staleness tripwire marker: the count carries the risk bits
                    // detected by the replica group scan (see GroupScanExecutor#computeRiskBits)
                    if (valueCell == null)
                    {
                        riskBits |= count;
                        continue;
                    }

                    GroupPartials partials = groups.computeIfAbsent(valueCell.buffer(), k -> new GroupPartials());
                    partials.count += count;
                    for (int m = 0; m < metricsColumns.length; m++)
                    {
                        Cell<?> metricsCell = row.getCell(metricsColumns[m]);
                        if (metricsCell == null)
                            throw new IllegalStateException("Unexpected row without the group metric partials in a " +
                                                            "pushdown aggregation response");
                        partials.metrics[m].merge(GroupMetrics.Partial.deserialize(metricsCell.buffer(),
                                                                                   metricColumns.get(m).type));
                    }

                    if (groups.size() > plan.maxGroups())
                        throw invalidRequest(AGGREGATION_PUSHDOWN_MAX_GROUPS_EXCEEDED_ERROR, plan.maxGroups());
                }
            }
        }

        if ((riskBits & GroupScanExecutor.MARKER_MAX_GROUPS_EXCEEDED) != 0)
            throw invalidRequest(AGGREGATION_PUSHDOWN_MAX_GROUPS_EXCEEDED_ERROR, plan.maxGroups());

        if ((riskBits & GroupScanExecutor.MARKER_MAX_CONFLICT_ROWS_EXCEEDED) != 0)
            throw invalidRequest(AGGREGATION_PUSHDOWN_MAX_CONFLICT_ROWS_EXCEEDED_ERROR, plan.maxConflictRows());

        if ((riskBits & GroupScanExecutor.MARKER_METRIC_COLUMN_VALUES_MISSING) != 0)
            throw invalidRequest(GroupScanExecutor.METRIC_COLUMN_VALUES_REQUIRED_ERROR,
                                 metricColumns.stream()
                                              .map(column -> column.name.toCQLString())
                                              .collect(Collectors.joining(", ")),
                                 org.apache.cassandra.index.sai.disk.format.Version.AGGREGATION_EARLIEST);

        if ((riskBits & GroupScanExecutor.MARKER_UNSUPPORTED_INDEX) != 0)
            throw invalidRequest(GroupScanExecutor.UNSUPPORTED_INDEX_ERROR);

        if ((riskBits & GroupScanExecutor.MARKER_METRIC_INDEX_MISSING) != 0)
            throw invalidRequest(GroupScanExecutor.METRIC_INDEX_REQUIRED_ERROR,
                                 metricColumns.stream()
                                              .map(column -> column.name.toCQLString())
                                              .collect(Collectors.joining(", ")));

        // Version-skew guard: a marker bit this coordinator does not know how to interpret may flag a condition
        // that invalidates the shipped partials (the known abort markers above ship no groups at all); silently
        // discarding it could surface a partial or empty result as if it were complete.
        GroupScanExecutor.rejectUnknownMarkerBits(riskBits, GroupScanExecutor.KNOWN_MARKER_BITS);

        String tripwireWarning = GroupScanExecutor.tripwireWarning(riskBits);
        if (tripwireWarning != null)
            ClientWarn.instance.warn(tripwireWarning);

        List<List<ByteBuffer>> rows = new ArrayList<>(Math.min(groups.size(), Math.max(0, userLimit)));
        for (Map.Entry<ByteBuffer, GroupPartials> group : groups.entrySet())
        {
            if (rows.size() >= userLimit)
                break;

            List<ByteBuffer> row = new ArrayList<>(plan.outputs().size());
            for (AggregationPushdownPlan.Output output : plan.outputs())
                row.add(renderPushdownOutput(output, group.getKey(), group.getValue().count, group.getValue().metrics));
            rows.add(row);
        }

        return new ResultSet(getResultMetadata(), rows);
    }

    /**
     * Renders one selected column of a pushdown aggregation from the reduced per-group partials, honoring the
     * native CQL aggregate semantics (see {@link GroupMetrics.Partial}).
     */
    private static ByteBuffer renderPushdownOutput(AggregationPushdownPlan.Output output,
                                                   ByteBuffer groupValue,
                                                   long count,
                                                   GroupMetrics.Partial[] metrics)
    {
        switch (output.kind)
        {
            case GROUP_VALUE:
                return groupValue;
            case COUNT:
                return LongType.instance.decompose(count);
            case METRIC_SUM:
                return metrics[output.metricIndex].renderSum();
            case METRIC_AVG:
                return metrics[output.metricIndex].renderAvg();
            case METRIC_MIN:
                return metrics[output.metricIndex].renderMin();
            case METRIC_MAX:
                return metrics[output.metricIndex].renderMax();
            case METRIC_COUNT:
                return metrics[output.metricIndex].renderCount();
            default:
                throw new AssertionError("Unknown pushdown output kind: " + output.kind);
        }
    }

    public static ByteBuffer[] getComponents(TableMetadata metadata, DecoratedKey dk)
    {
        ByteBuffer key = dk.getKey();
        if (metadata.partitionKeyColumns().size() == 1)
            return new ByteBuffer[]{ key };
        if (metadata.partitionKeyType instanceof CompositeType)
        {
            return ((CompositeType)metadata.partitionKeyType).split(key);
        }
        else
        {
            return new ByteBuffer[]{ key };
        }
    }

    private void maybeWarn(ResultSetBuilder result, QueryOptions options)
    {
        if (!options.isReadThresholdsEnabled())
            return;
        ColumnFamilyStore store = cfs();
        if (store != null)
        {
            updatedMetrics(store.metric, restrictions, result.readRowsSize());
        }
        if (result.shouldWarn(options.getCoordinatorReadSizeWarnThresholdBytes()))
        {
            String msg = String.format("Read on table %s has exceeded the size warning threshold of %,d bytes", table, options.getCoordinatorReadSizeWarnThresholdBytes());
            ClientState state = ClientState.forInternalCalls();
            ClientWarn.instance.warn(msg + " with " + loggableTokens(options, state));
            logger.warn("{} with query {}", msg, asCQL(options, state));
            if (store != null)
                store.metric.coordinatorReadSizeWarnings.mark();
        }
    }

    private void updatedMetrics(TableMetrics metrics, StatementRestrictions restrictions, long rowsSize)
    {
        boolean isRangeQuery = restrictions.isKeyRange() || restrictions.isDisjunction();
        boolean isIndexQuery = restrictions.usesSecondaryIndexing();

        metrics.coordinatorReadSize.update(rowsSize);

        if (isRangeQuery)
        {
            metrics.coordinatorRangeReadSize.update(rowsSize);
            if (isIndexQuery)
                metrics.coordinatorRangeReadSizeWithIndex.update(rowsSize);
            else
                metrics.coordinatorRangeReadSizeWithoutIndex.update(rowsSize);
        }
        else
        {
            metrics.coordinatorSingleReadSize.update(rowsSize);
            if (isIndexQuery)
                metrics.coordinatorSingleReadSizeWithIndex.update(rowsSize);
            else
                metrics.coordinatorSingleReadSizeWithoutIndex.update(rowsSize);
        }
    }

    private void maybeFail(ResultSetBuilder result, QueryOptions options)
    {
        if (!options.isReadThresholdsEnabled())
            return;
        if (result.shouldReject(options.getCoordinatorReadSizeAbortThresholdBytes()))
        {
            String msg = String.format("Read on table %s has exceeded the size failure threshold of %,d bytes", table, options.getCoordinatorReadSizeAbortThresholdBytes());
            ClientState state = ClientState.forInternalCalls();
            String clientMsg = msg + " with " + loggableTokens(options, state);
            ClientWarn.instance.warn(clientMsg);
            logger.warn("{} with query {}", msg, asCQL(options, state));
            ColumnFamilyStore store = cfs();
            if (store != null)
            {
                store.metric.coordinatorReadSizeAborts.mark();
                store.metric.coordinatorReadSize.update(result.getSize());
            }
            // read errors require blockFor and recieved (its in the protocol message), but this isn't known;
            // to work around this, treat the coordinator as the only response we care about and mark it failed
            ReadSizeAbortException exception = new ReadSizeAbortException(clientMsg, options.getConsistency(), 0, 1, true,
                                                                          ImmutableMap.of(FBUtilities.getBroadcastAddressAndPort(), RequestFailureReason.READ_SIZE));
            ClientRequestsMetrics metrics = ClientRequestsMetricsProvider.instance.metrics(options.getKeyspace());
            StorageProxy.recordReadRegularAbort(options.getConsistency(), exception, metrics);
            throw exception;
        }
    }

    private ColumnFamilyStore cfs()
    {
        return Schema.instance.getColumnFamilyStoreInstance(table.id);
    }

    // Used by ModificationStatement for CAS operations
    public void processPartition(RowIterator partition, QueryOptions options, ResultSetBuilder result, long nowInSec)
    throws InvalidRequestException
    {
        maybeFail(result, options);
        ProtocolVersion protocolVersion = options.getProtocolVersion();

        ByteBuffer[] keyComponents = getComponents(table, partition.partitionKey());

        Row staticRow = partition.staticRow();
        // If there is no rows, we include the static content if we should and we're done.
        if (!partition.hasNext())
        {
            if (!staticRow.isEmpty() && restrictions.returnStaticContentOnPartitionWithNoRows())
            {
                result.newRow(protocolVersion, partition.partitionKey(), staticRow.clustering(), selection.getColumns(), staticRow);
                maybeFail(result, options);
                for (ColumnMetadata def : selection.getColumns())
                {
                    switch (def.kind)
                    {
                        case PARTITION_KEY:
                            result.add(keyComponents[def.position()]);
                            break;
                        case STATIC:
                            result.add(partition.staticRow().getColumnData(def), nowInSec);
                            break;
                        default:
                            result.add(null);
                    }
                }
            }
            return;
        }

        while (partition.hasNext())
        {
            Row row = partition.next();
            result.newRow(protocolVersion, partition.partitionKey(), row.clustering(), selection.getColumns(), row);

            // reads aren't failed as soon the size exceeds the failure threshold, they're failed once the failure
            // threshold has been exceeded and we start adding more data. We're slightly more permissive to avoid
            // cases where a row can never be read. Since we only warn/fail after entire rows are read, this will
            // still allow the entire dataset to be read with LIMIT 1 queries, even if every row is oversized
            maybeFail(result, options);

            // Respect selection order
            for (ColumnMetadata def : selection.getColumns())
            {
                switch (def.kind)
                {
                    case PARTITION_KEY:
                        result.add(keyComponents[def.position()]);
                        break;
                    case CLUSTERING:
                        result.add(row.clustering().bufferAt(def.position()));
                        break;
                    case SYNTHETIC:
                        // treat as REGULAR
                    case REGULAR:
                        result.add(row.getColumnData(def), nowInSec);
                        break;
                    case STATIC:
                        result.add(staticRow.getColumnData(def), nowInSec);
                        break;
                    default:
                        throw new AssertionError();
                }
            }
        }
    }

    private boolean needsToSkipUserLimit()
    {
        // if post query ordering is required, and it's not ordered by an index
        return needsPostQueryOrdering() && !needIndexOrdering();
    }

    private boolean needsPostQueryOrdering()
    {
        // We need post-query ordering only for queries with IN on the partition key and an ORDER BY or index restriction reordering
        return restrictions.keyIsInRelation() && !parameters.orderings.isEmpty() || needIndexOrdering();
    }

    private boolean needIndexOrdering()
    {
        return orderingComparator != null && orderingComparator.indexOrdering();
    }

    /**
     * Orders results when multiple keys are selected (using IN)
     */
    public SortedRowsBuilder sortedRowsBuilder(int limit, int offset)
    {
        assert (orderingComparator != null) == needsPostQueryOrdering()
                : String.format("orderingComparator: %s, needsPostQueryOrdering: %s",
                                orderingComparator, needsPostQueryOrdering());

        if (orderingComparator == null || orderingComparator.indexOrdering())
        {
            return SortedRowsBuilder.create(limit, offset);
        }
        else
        {
            return SortedRowsBuilder.create(limit, offset, orderingComparator);
        }
    }

    public static class RawStatement extends QualifiedStatement<SelectStatement>
    {
        public final Parameters parameters;
        public final List<RawSelector> selectClause;
        public final WhereClause whereClause;
        public final Term.Raw limit;
        public final Term.Raw perPartitionLimit;
        public final Term.Raw offset;
        public final SelectOptions options;
        public final List<FacetSpec.Raw> facets;

        public RawStatement(QualifiedName cfName,
                            Parameters parameters,
                            List<RawSelector> selectClause,
                            WhereClause whereClause,
                            Term.Raw limit,
                            Term.Raw perPartitionLimit,
                            Term.Raw offset,
                            SelectOptions options)
        {
            this(cfName, parameters, selectClause, whereClause, limit, perPartitionLimit, offset, options,
                 Collections.emptyList());
        }

        public RawStatement(QualifiedName cfName,
                            Parameters parameters,
                            List<RawSelector> selectClause,
                            WhereClause whereClause,
                            Term.Raw limit,
                            Term.Raw perPartitionLimit,
                            Term.Raw offset,
                            SelectOptions options,
                            List<FacetSpec.Raw> facets)
        {
            super(cfName);
            this.parameters = parameters;
            this.selectClause = selectClause;
            this.whereClause = whereClause;
            this.limit = limit;
            this.perPartitionLimit = perPartitionLimit;
            this.offset = offset;
            this.options = options;
            this.facets = facets;
        }

        @Override
        public SelectStatement prepare(ClientState state, UnaryOperator<String> keyspaceMapper)
        {
            setKeyspace(state);
            return prepare(state, false, keyspaceMapper);
        }

        public SelectStatement prepare(ClientState state, boolean forView, UnaryOperator<String> keyspaceMapper) throws InvalidRequestException
        {
            String ks = keyspaceMapper.apply(keyspace());
            TableMetadata table = Schema.instance.validateTable(ks, name());

            // Besides actual restrictions (where clauses), prepareRestrictions will include the user-provided index hints,
            // which are needed to determine what indexes to use for the query and to validate whether filtering is needed.
            IndexRegistry indexRegistry = IndexRegistry.obtain(table);
            IndexHints indexHints = options.parseIndexHints(table, indexRegistry);

            List<Selectable> selectables = RawSelector.toSelectables(selectClause, table);
            boolean containsOnlyStaticColumns = selectOnlyStaticColumns(table, selectables);

            // Besides actual restrictions (where clauses), prepareRestrictions will include pseudo-restrictions
            // on indexed columns to allow pushing ORDER BY into the index; see StatementRestrictions::addOrderingRestrictions.
            // Therefore, we don't want to convert an ANN Ordering column into a +score column until after that.
            List<Ordering> orderings = getOrderings(table);

            // GROUP BY on a SAI-indexed non-PK column is executed by reusing the index ordering (top-k) machinery:
            // we internally rewrite the query to be ordered by the grouped column, so that the rows reach the
            // coordinator fold ordered by grouped column value and groups can be detected on value boundaries.
            ColumnMetadata indexedGroupByColumn = findIndexedGroupByColumn(table, indexRegistry, indexHints);
            AggregationOptions aggregationOptions = options.parseAggregationOptions();
            checkFalse(aggregationOptions != null && indexedGroupByColumn == null && facets.isEmpty(),
                       AGGREGATION_OPTIONS_WITHOUT_INDEXED_GROUP_BY_ERROR);
            AggregationPushdownPlan aggregationPushdown = null;
            FacetQueryPlan facetPlan = null;
            if (!facets.isEmpty())
            {
                // FACET queries replace the row/aggregate result set with the facet result shape, so the query
                // shapes below make no sense combined with them. The per-facet bucket count comes from the facet
                // function itself (e.g. terms(col, N)), so a statement LIMIT is rejected rather than given
                // ambiguous semantics.
                checkTrue(parameters.groups.isEmpty(), FACET_WITH_GROUP_BY_ERROR);
                checkTrue(orderings.isEmpty(), FACET_WITH_ORDER_BY_ERROR);
                checkFalse(parameters.isDistinct, FACET_WITH_DISTINCT_ERROR);
                checkNull(limit, FACET_WITH_LIMIT_ERROR);
                checkNull(perPartitionLimit, FACET_WITH_PER_PARTITION_LIMIT_ERROR);
                checkFalse(parameters.isJson, FACET_WITH_JSON_ERROR);

                // Same WHERE restrictions as Stage 1 "Mode P" pushdown: only token range restrictions on the
                // partition key (intersecting arbitrary index filters with the facet scans is a later slice).
                checkTokenOnlyRestrictions(FACET_RESTRICTIONS_ERROR);

                facetPlan = FacetQueryPlan.prepare(table, indexRegistry, indexHints, facets, selectables, aggregationOptions);

                // Facet buckets render values straight from the index partials, bypassing the selectors that
                // apply dynamic data masking, so masked bucket columns must not be readable through facets.
                for (org.apache.cassandra.cql3.facets.FacetSpec facetSpec : facetPlan.facets())
                    checkFalse(facetSpec.bucketColumn.isMasked(),
                               FACET_MASKED_COLUMN_ERROR, facetSpec.bucketColumn.name.toCQLString());

                // Ride the Stage-1 index-ordering machinery: internally order the query by the first facet's
                // bucket column, so the SAI query plan is selected (making the query top-k, single page) and
                // StorageAttachedIndexSearcher dispatches the scan (see FacetScanExecutor).
                orderings = Collections.singletonList(
                    new Ordering(new Ordering.SingleColumn(facetPlan.facet(0).bucketColumn, Ordering.Direction.ASC),
                                 Ordering.Direction.ASC));
            }
            else if (indexedGroupByColumn != null)
            {
                checkTrue(orderings.isEmpty(), GROUP_BY_NON_PK_COLUMN_WITH_ORDER_BY_ERROR);
                checkFalse(parameters.isDistinct, GROUP_BY_NON_PK_COLUMN_WITH_DISTINCT_ERROR);
                checkNull(perPartitionLimit, GROUP_BY_NON_PK_COLUMN_WITH_PER_PARTITION_LIMIT_ERROR);

                if (aggregationOptions != null)
                {
                    // These combination checks are statement-shape-dependent (max_conflict_rows has facet-specific
                    // rules and max_buckets is facet-only), so they live here rather than in the options parsing
                    // max_conflict_rows applies to any mode 'index' staleness: with 'exact' it bounds the
                    // possibly-stale posting verification, and with 'assume_immutable' the same sink still
                    // bounds metric values diverted to the row-fed path (memtables and sstables without a
                    // COLUMN_VALUES component) — rejecting the option there used to leave the user with an
                    // overflow error naming an option the parser refused.
                    checkFalse(aggregationOptions.maxConflictRowsSpecified
                               && aggregationOptions.mode != AggregationOptions.Mode.INDEX,
                               AggregationOptions.MAX_CONFLICT_ROWS_REQUIRES_EXACT_INDEX_ERROR);
                    checkFalse(aggregationOptions.maxBucketsSpecified,
                               AggregationOptions.MAX_BUCKETS_REQUIRES_FACETS_ERROR);
                }

                // aggregation_options mode 'index' selects "Mode P" partial-aggregate pushdown: the replicas compute
                // per-group partial counts directly from the index structures (term dictionaries and postings)
                // instead of streaming the matching rows. Mode 'rows'/'auto' keeps the row-fed "Mode R" execution.
                if (aggregationOptions != null && aggregationOptions.mode == AggregationOptions.Mode.INDEX)
                    aggregationPushdown = prepareAggregationPushdown(indexedGroupByColumn, selectables,
                                                                     aggregationOptions, indexRegistry, indexHints);

                orderings = Collections.singletonList(
                    new Ordering(new Ordering.SingleColumn(indexedGroupByColumn, Ordering.Direction.ASC),
                                 Ordering.Direction.ASC));
            }

            StatementRestrictions restrictions = prepareRestrictions(
                    state, table, bindVariables, orderings, indexHints, containsOnlyStaticColumns, forView);

            // If we order post-query, the sorted column needs to be in the ResultSet for sorting,
            // even if we don't ultimately ship them to the client (CASSANDRA-4911).
            Map<ColumnMetadata, Ordering> orderingColumns = getOrderingColumns(orderings);
            // +score column for ANN/BM25
            var scoreOrdering = getScoreOrdering(orderings);
            assert scoreOrdering == null || orderingColumns.isEmpty() : "can't have both scored ordering and column ordering";
            if (scoreOrdering != null)
                orderingColumns = scoreOrdering;
            Set<ColumnMetadata> resultSetOrderingColumns = getResultSetOrdering(restrictions, orderingColumns);

            Selection selection = prepareSelection(state,
                                                   table,
                                                   selectables,
                                                   bindVariables,
                                                   resultSetOrderingColumns,
                                                   restrictions);

            if (parameters.isDistinct)
            {
                checkNull(perPartitionLimit, "PER PARTITION LIMIT is not allowed with SELECT DISTINCT queries");
                validateDistinctSelection(table, selection, restrictions);
            }

            AggregationSpecification.Factory aggregationSpecFactory =
                facetPlan != null ? facetsSpecificationFactory(facetPlan)
                                  : getAggregationSpecFactory(table,
                                                              bindVariables,
                                                              selection,
                                                              restrictions,
                                                              parameters.isDistinct,
                                                              indexedGroupByColumn,
                                                              aggregationPushdown);

            checkFalse(aggregationSpecFactory == AggregationSpecification.AGGREGATE_EVERYTHING_FACTORY
                       && perPartitionLimit != null,
                       "PER PARTITION LIMIT is not allowed with aggregate queries.");

            ColumnComparator<List<ByteBuffer>> orderingComparator = null;
            boolean isReversed = false;

            if (!orderingColumns.isEmpty())
            {
                assert !forView;
                verifyOrderingIsAllowed(table, restrictions, orderingColumns);
                orderingComparator = getOrderingComparator(selection, restrictions, orderingColumns);
                isReversed = isReversed(table, orderingColumns);
                if (isReversed && orderingComparator != null)
                    orderingComparator = orderingComparator.reverse();
            }

            checkNeedsFiltering(table, restrictions, state);

            checkDisjunctionIsSupported(table, restrictions);

            return new SelectStatement(rawCQLStatement,
                                       table,
                                       bindVariables,
                                       parameters,
                                       selection,
                                       restrictions,
                                       isReversed,
                                       aggregationSpecFactory,
                                       aggregationPushdown,
                                       facetPlan,
                                       orderingComparator,
                                       prepareLimit(bindVariables, limit, ks, limitReceiver()),
                                       prepareLimit(bindVariables, perPartitionLimit, ks, perPartitionLimitReceiver()),
                                       prepareLimit(bindVariables, offset, ks, offsetReceiver()),
                                       options);
        }

        /**
         * Builds the {@link AggregationSpecification.Kind#FACETS} factory shipping the minimal replica-side facet
         * scan description (bucket columns, per-facet shard sizes, bucket budget and staleness regime) to the
         * replicas inside the group-by data limits (the Stage-1 serialization seam).
         */
        private static AggregationSpecification.Factory facetsSpecificationFactory(FacetQueryPlan facetPlan)
        {
            List<ColumnMetadata> columns = facetPlan.bucketColumns();
            int[] shardSizes = new int[columns.size()];
            int[] functions = new int[columns.size()];
            List<List<String>> bucketArgs = new ArrayList<>(columns.size());
            for (int i = 0; i < shardSizes.length; i++)
            {
                shardSizes[i] = facetPlan.facet(i).shardSize;
                functions[i] = facetPlan.facet(i).functionCode();
                bucketArgs.add(facetPlan.facet(i).bucketArgs);
            }
            return AggregationSpecification.facetsFactory(columns,
                                                          shardSizes,
                                                          functions,
                                                          bucketArgs,
                                                          facetPlan.maxBuckets(),
                                                          facetPlan.exactStaleness(),
                                                          facetPlan.maxConflictRows());
        }

        private Map<ColumnMetadata, Ordering> getScoreOrdering(List<Ordering> orderings)
        {
            if (orderings.isEmpty())
                return null;

            var expr = orderings.get(0).expression;
            if (!expr.isScored())
                return null;

            // Create synthetic score column
            ColumnMetadata sourceColumn = expr.getColumn();
            var cm = ColumnMetadata.syntheticScoreColumn(sourceColumn, FloatType.instance);
            return Map.of(cm, orderings.get(0));
        }

        private Set<ColumnMetadata> getResultSetOrdering(StatementRestrictions restrictions, Map<ColumnMetadata, Ordering> orderingColumns)
        {
            if (restrictions.keyIsInRelation() || orderingColumns.values().stream().anyMatch(o -> o.expression.hasNonClusteredOrdering()))
                return orderingColumns.keySet();
            return Collections.emptySet();
        }

        private Selection prepareSelection(ClientState state,
                                           TableMetadata table,
                                           List<Selectable> selectables,
                                           VariableSpecifications boundNames,
                                           Set<ColumnMetadata> resultSetOrderingColumns,
                                           StatementRestrictions restrictions)
        {
            boolean hasGroupBy = !parameters.groups.isEmpty();

            if (hasGroupBy)
                Guardrails.groupByEnabled.ensureEnabled(state);

            boolean isJson = parameters.isJson;
            boolean returnStaticContentOnPartitionWithNoRows = restrictions.returnStaticContentOnPartitionWithNoRows();

            if (selectables.isEmpty()) // wildcard query
            {
                return hasGroupBy || table.hasMaskedColumns()
                       ? Selection.wildcardWithGroupByOrMaskedColumns(table, boundNames, resultSetOrderingColumns, isJson, returnStaticContentOnPartitionWithNoRows)
                       : Selection.wildcard(table, resultSetOrderingColumns, isJson, returnStaticContentOnPartitionWithNoRows);
            }

            return Selection.fromSelectors(table,
                                           selectables,
                                           boundNames,
                                           resultSetOrderingColumns,
                                           restrictions.nonPKRestrictedColumns(false),
                                           hasGroupBy,
                                           isJson,
                                           returnStaticContentOnPartitionWithNoRows);
        }

        /**
         * Checks if the specified selectables select only partition key columns or static columns
         *
         * @param table the table metadata
         * @param selectables the selectables to check
         * @return {@code true} if the specified selectables select only partition key columns or static columns,
         * {@code false} otherwise.
         */
        private boolean selectOnlyStaticColumns(TableMetadata table, List<Selectable> selectables)
        {
            if (table.isStaticCompactTable())
                return false;

            if (!table.hasStaticColumns() || selectables.isEmpty())
                return false;

            return Selectable.selectColumns(selectables, (column) -> column.isStatic())
                    && !Selectable.selectColumns(selectables, (column) -> !column.isPartitionKey() && !column.isStatic());
        }

        /**
         * Returns the columns in the same order as given list used to order the data.
         * @return the columns in the same order as given list used to order the data.
         */
        private Map<ColumnMetadata, Ordering> getOrderingColumns(List<Ordering> orderings)
        {
            if (orderings.isEmpty())
                return Collections.emptyMap();

            return orderings.stream()
                            .filter(ordering -> !ordering.expression.isScored())
                            .collect(Collectors.toMap(ordering -> ordering.expression.getColumn(),
                                                      ordering -> ordering,
                                                      (a, b) -> {
                                                          throw new IllegalStateException("Duplicate keys");
                                                      },
                                                      LinkedHashMap::new));
        }

        private List<Ordering> getOrderings(TableMetadata table)
        {
            return parameters.orderings.stream()
                    .map(o -> o.bind(table, bindVariables))
                    .collect(Collectors.toList());
        }

        /**
         * Prepares the restrictions.
         *
         * @param metadata the column family meta data
         * @param boundNames the variable specifications
         * @param orderings the orderings
         * @param indexHints the index hints
         * @param selectsOnlyStaticColumns {@code true} if the query select only static columns, {@code false} otherwise.
         * @return the restrictions
         * @throws InvalidRequestException if a problem occurs while building the restrictions
         */
        private StatementRestrictions prepareRestrictions(ClientState state,
                                                          TableMetadata metadata,
                                                          VariableSpecifications boundNames,
                                                          List<Ordering> orderings,
                                                          IndexHints indexHints,
                                                          boolean selectsOnlyStaticColumns,
                                                          boolean forView) throws InvalidRequestException
        {
            return StatementRestrictions.create(state,
                                             StatementType.SELECT,
                                                metadata,
                                                whereClause,
                                                boundNames,
                                                orderings,
                                                indexHints,
                                                selectsOnlyStaticColumns,
                                                parameters.allowFiltering,
                                                forView);
        }

        /** Returns a Term for the limit or null if no limit is set */
        private Term prepareLimit(VariableSpecifications boundNames, Term.Raw limit,
                                  String keyspace, ColumnSpecification limitReceiver) throws InvalidRequestException
        {
            if (limit == null)
                return null;

            Term prepLimit = limit.prepare(keyspace, limitReceiver);
            prepLimit.collectMarkerSpecification(boundNames);
            return prepLimit;
        }

        private static void verifyOrderingIsAllowed(TableMetadata table, StatementRestrictions restrictions, Map<ColumnMetadata, Ordering> orderingColumns) throws InvalidRequestException
        {
            if (orderingColumns.values().stream().anyMatch(o -> o.expression.hasNonClusteredOrdering()))
                return;

            checkFalse(restrictions.usesSecondaryIndexing(), "ORDER BY with 2ndary indexes is not supported.");
            checkFalse(restrictions.isKeyRange(), "ORDER BY is only supported when the partition key is restricted by an EQ or an IN.");

            // check that clustering columns are valid
            int i = 0;
            for (var entry : orderingColumns.entrySet())
            {
                ColumnMetadata def = entry.getKey();
                checkTrue(def.isClusteringColumn(),
                          "Order by is currently only supported on indexed columns and the clustered columns of the PRIMARY KEY, got %s", def.name);
                while (i != def.position())
                {
                    checkTrue(restrictions.isColumnRestrictedByEq(table.clusteringColumns().get(i++)),
                              "Ordering by clustered columns must follow the declared order in the PRIMARY KEY");
                }
                i++;
            }
        }

        private static void validateDistinctSelection(TableMetadata metadata,
                                                      Selection selection,
                                                      StatementRestrictions restrictions)
                                                      throws InvalidRequestException
        {
            checkFalse(restrictions.hasClusteringColumnsRestrictions() ||
                       (restrictions.hasNonPrimaryKeyRestrictions() && !restrictions.nonPKRestrictedColumns(true).stream().allMatch(ColumnMetadata::isStatic)),
                       "SELECT DISTINCT with WHERE clause only supports restriction by partition key and/or static columns.");

            Collection<ColumnMetadata> requestedColumns = selection.getColumns();
            for (ColumnMetadata def : requestedColumns)
                checkFalse(!def.isPartitionKey() && !def.isStatic(),
                           "SELECT DISTINCT queries must only request partition key columns and/or static columns (not %s)",
                           def.name);

            // If it's a key range, we require that all partition key columns are selected so we don't have to bother
            // with post-query grouping.
            if (!restrictions.isKeyRange())
                return;

            for (ColumnMetadata def : metadata.partitionKeyColumns())
                checkTrue(requestedColumns.contains(def),
                          "SELECT DISTINCT queries must request all the partition key columns (missing %s)", def.name);
        }

        /**
         * Looks for a GROUP BY on a single non-primary-key column that can be executed with the help of a SAI index
         * providing rows ordered by the value of that column.
         * <p>
         * If the GROUP BY targets non-PK columns but cannot be supported (multiple columns, or no SAI index on the
         * column supporting ordered scans), a clear {@link InvalidRequestException} is thrown here. GROUP BY on
         * primary key columns is not affected by this method (it returns {@code null} for those, keeping the
         * pre-existing validation and behavior).
         *
         * @param table the table metadata
         * @param indexRegistry the index registry for the queried table
         * @param indexHints the user-provided index hints
         * @return the grouped non-PK column if this query is a GROUP BY on an indexed non-PK column, {@code null}
         * otherwise
         */
        private ColumnMetadata findIndexedGroupByColumn(TableMetadata table, IndexRegistry indexRegistry, IndexHints indexHints)
        {
            if (parameters.groups.isEmpty())
                return null;

            List<ColumnMetadata> nonPrimaryKeyColumns = null;
            for (Selectable.Raw raw : parameters.groups)
            {
                Selectable selectable = raw.prepare(table);
                if (selectable instanceof ColumnMetadata)
                {
                    ColumnMetadata def = (ColumnMetadata) selectable;
                    if (!def.isPartitionKey() && !def.isClusteringColumn())
                    {
                        if (nonPrimaryKeyColumns == null)
                            nonPrimaryKeyColumns = new ArrayList<>();
                        nonPrimaryKeyColumns.add(def);
                    }
                }
            }

            // No non-PK column in the GROUP BY clause: regular PK prefix grouping, handled as before.
            if (nonPrimaryKeyColumns == null)
                return null;

            if (parameters.groups.size() == 1)
            {
                ColumnMetadata column = nonPrimaryKeyColumns.get(0);

                // The column must have a SAI index able to produce rows ordered by the column value. This is
                // validated the same way as an ORDER BY on the column would be
                // (see StatementRestrictions#addOrderingRestrictions).
                if (hasIndexSupportingOrderedScans(column, indexRegistry, indexHints))
                    return column;

                // If the column has some SAI index which just can't provide ordered scans (analyzed index,
                // collection or static column, unsupported type...), give a specific error message. Otherwise
                // return null to keep the legacy "GROUP BY is PK only" validation and error messages untouched.
                if (hasSAIIndex(column, indexRegistry, indexHints))
                    throw invalidRequest(GROUP_BY_UNSUPPORTED_INDEX_ERROR, column.name.toCQLString());
                return null;
            }

            // Multiple GROUP BY elements including non-PK columns: this is an (unsupported, for now) attempt to use
            // indexed grouping only if one of the non-PK columns is actually indexed for ordered scans. Otherwise
            // keep the legacy validation errors.
            for (ColumnMetadata column : nonPrimaryKeyColumns)
            {
                if (hasIndexSupportingOrderedScans(column, indexRegistry, indexHints))
                    throw invalidRequest(GROUP_BY_MULTIPLE_NON_PK_COLUMNS_ERROR);
            }
            return null;
        }

        private static boolean hasIndexSupportingOrderedScans(ColumnMetadata column, IndexRegistry indexRegistry, IndexHints indexHints)
        {
            SingleRestriction orderingRestriction = new SingleColumnRestriction.OrderRestriction(column, Operator.ORDER_BY_ASC);
            return orderingRestriction.hasSupportingIndex(indexRegistry, indexHints);
        }

        private static boolean hasSAIIndex(ColumnMetadata column, IndexRegistry indexRegistry, IndexHints indexHints)
        {
            return indexRegistry.listNotExcludedIndexes(indexHints)
                                .stream()
                                .anyMatch(index -> index instanceof StorageAttachedIndex && index.dependsOn(column));
        }

        /**
         * Validates that this statement can be executed with partial-aggregate pushdown ("Mode P",
         * {@code aggregation_options = {'mode':'index'}}) and builds the corresponding rendering plan.
         * <p>
         * Pushdown is deliberately narrow in this first version:
         * <ul>
         *   <li>the grouped column must be of a non-composite literal type (e.g. {@code text}/{@code ascii}), since
         *   the partials are computed from the ordered on-disk term dictionary of the literal (trie) index; numeric
         *   (kd-tree) indexes do not offer ordered term enumeration;</li>
         *   <li>the selection may only contain the grouped column, {@code count(*)}, {@code count(<grouped column>)},
         *   {@code min(<grouped column>)} and {@code max(<grouped column>)} (which are all derivable from the term
         *   dictionary alone); other aggregates require reading other columns and must use mode {@code 'rows'};</li>
         *   <li>no WHERE restrictions besides token range restrictions on the partition key (intersecting arbitrary
         *   filters with the index postings is future work);</li>
         *   <li>no {@code SELECT JSON}.</li>
         * </ul>
         */
        /**
         * Rejects any WHERE restriction other than token range restrictions on the partition key, walking the
         * whole expression tree: relations nested inside parenthesized sub-expressions must not escape this
         * gate, since the pushdown/facet executors read only the command's token range and never consult the
         * row filter — an unvalidated restriction would be silently ignored, not applied.
         */
        private void checkTokenOnlyRestrictions(String error)
        {
            checkFalse(whereClause.containsCustomExpressions(), error);
            checkFalse(whereClause.root().exists(e -> e instanceof WhereClause.RelationElement
                                                      && !((WhereClause.RelationElement) e).relations().get(0).onToken()),
                       error);
        }

        private AggregationPushdownPlan prepareAggregationPushdown(ColumnMetadata groupedColumn,
                                                                   List<Selectable> selectables,
                                                                   AggregationOptions aggregationOptions,
                                                                   IndexRegistry indexRegistry,
                                                                   IndexHints indexHints)
        {
            checkFalse(parameters.isJson, AGGREGATION_PUSHDOWN_JSON_ERROR);

            checkTrue(TypeUtil.isLiteral(groupedColumn.type) && !TypeUtil.isComposite(groupedColumn.type),
                      AGGREGATION_PUSHDOWN_NON_LITERAL_ERROR, groupedColumn.name.toCQLString());

            // The pushdown path renders the grouped column straight from the reduced partials, bypassing the
            // selectors that apply dynamic data masking, so a masked grouped column must not be readable
            // through it (min/max/count of the grouped column would leak the same way).
            checkFalse(groupedColumn.isMasked(),
                       AGGREGATION_PUSHDOWN_MASKED_COLUMN_ERROR, groupedColumn.name.toCQLString());

            checkTokenOnlyRestrictions(AGGREGATION_PUSHDOWN_RESTRICTIONS_ERROR);

            // A wildcard SELECT * has an empty selectables list; accepting it would produce zero pushdown
            // outputs against a result metadata of one column per table column, failing at encode time.
            checkFalse(selectables.isEmpty(), AGGREGATION_PUSHDOWN_UNSUPPORTED_SELECTION_ERROR, "*");

            List<AggregationPushdownPlan.Output> outputs = new ArrayList<>(selectables.size());
            List<ColumnMetadata> metricColumns = new ArrayList<>();
            for (Selectable selectable : selectables)
            {
                AggregationPushdownPlan.Output output = pushdownOutput(groupedColumn, selectable);
                if (output == null)
                    output = pushdownMetricOutput(groupedColumn, selectable, indexRegistry, indexHints, metricColumns);
                if (output == null)
                    throw invalidRequest(AGGREGATION_PUSHDOWN_UNSUPPORTED_SELECTION_ERROR, selectable);
                outputs.add(output);
            }

            return new AggregationPushdownPlan(groupedColumn,
                                               outputs,
                                               metricColumns,
                                               aggregationOptions.maxGroups,
                                               aggregationOptions.staleness == AggregationOptions.Staleness.EXACT,
                                               aggregationOptions.maxConflictRows);
        }

        /**
         * Returns how the given selectable is rendered from a per-group {@code (group value, count)} partial, or
         * {@code null} if it is not derivable from the grouped column's term dictionary alone (in which case
         * {@link #pushdownMetricOutput} decides whether it is a supported metric aggregate).
         */
        private static AggregationPushdownPlan.Output pushdownOutput(ColumnMetadata groupedColumn, Selectable selectable)
        {
            if (selectable instanceof ColumnMetadata)
                return groupedColumn.equals(selectable) ? AggregationPushdownPlan.Output.GROUP_VALUE : null;

            if (!(selectable instanceof WithFunction))
                return null;

            WithFunction withFunction = (WithFunction) selectable;
            FunctionName name = withFunction.function.name();

            // count(*) / count(1)
            if (name.equals(AggregateFcts.countRowsFunction.name()) && withFunction.args.isEmpty())
                return AggregationPushdownPlan.Output.COUNT;

            if (withFunction.args.size() != 1 || !groupedColumn.equals(withFunction.args.get(0)))
                return null;

            // count(<grouped column>): rows without a value in the grouped column have no index entry and do not
            // participate in any group, so the non-null count is the group row count.
            if (name.equalsNativeFunction(FunctionName.nativeFunction("count")))
                return AggregationPushdownPlan.Output.COUNT;

            // min/max(<grouped column>): all the rows of a group have the same grouped column value, so the min and
            // max are the group value itself.
            if (name.equalsNativeFunction(FunctionName.nativeFunction("min"))
                || name.equalsNativeFunction(FunctionName.nativeFunction("max")))
                return AggregationPushdownPlan.Output.GROUP_VALUE;

            return null;
        }

        /**
         * Returns how the given selectable is rendered from the per-group partials of a <em>metric</em> column (a
         * numeric SAI-indexed column different from the grouped column): {@code sum}/{@code avg}/{@code min}/
         * {@code max}/{@code count} computed replica-side by joining the group postings against the metric column's
         * {@code COLUMN_VALUES} forward index. Returns {@code null} if the selectable has no metric aggregate shape,
         * and fails with a clear error if it does but the metric column is not eligible (no SAI index, a type
         * excluded from {@code COLUMN_VALUES}, or a non-summable type for {@code sum}/{@code avg}).
         */
        private static AggregationPushdownPlan.Output pushdownMetricOutput(ColumnMetadata groupedColumn,
                                                                           Selectable selectable,
                                                                           IndexRegistry indexRegistry,
                                                                           IndexHints indexHints,
                                                                           List<ColumnMetadata> metricColumns)
        {
            if (!(selectable instanceof WithFunction))
                return null;

            WithFunction withFunction = (WithFunction) selectable;
            if (withFunction.args.size() != 1 || !(withFunction.args.get(0) instanceof ColumnMetadata))
                return null;

            FunctionName name = withFunction.function.name();
            AggregationPushdownPlan.Output.Kind kind;
            if (name.equalsNativeFunction(FunctionName.nativeFunction("sum")))
                kind = AggregationPushdownPlan.Output.Kind.METRIC_SUM;
            else if (name.equalsNativeFunction(FunctionName.nativeFunction("avg")))
                kind = AggregationPushdownPlan.Output.Kind.METRIC_AVG;
            else if (name.equalsNativeFunction(FunctionName.nativeFunction("min")))
                kind = AggregationPushdownPlan.Output.Kind.METRIC_MIN;
            else if (name.equalsNativeFunction(FunctionName.nativeFunction("max")))
                kind = AggregationPushdownPlan.Output.Kind.METRIC_MAX;
            else if (name.equalsNativeFunction(FunctionName.nativeFunction("count")))
                kind = AggregationPushdownPlan.Output.Kind.METRIC_COUNT;
            else
                return null;

            ColumnMetadata metricColumn = (ColumnMetadata) withFunction.args.get(0);

            // Metric aggregation joins the grouped column's postings (regular rows) against per-row metric values;
            // static cells live on the static row and primary key columns have no cells at all, so neither can be
            // aggregated per group row (the row-fed resolution path would silently read them as null).
            if (!metricColumn.isRegular())
                throw invalidRequest(AGGREGATION_PUSHDOWN_METRIC_NON_REGULAR_ERROR,
                                     selectable, metricColumn.name.toCQLString());

            // Metric partials (min/max carry raw values) are rendered without the masking selectors as well.
            checkFalse(metricColumn.isMasked(),
                       AGGREGATION_PUSHDOWN_MASKED_COLUMN_ERROR, metricColumn.name.toCQLString());

            // The metric column values are read from the COLUMN_VALUES forward index of the column's own SAI index,
            // so it must have one satisfying the writer's eligibility predicate (numeric non-collection types whose
            // index encoding fits in 8 bytes; decimal/varint/analyzed columns are excluded) that is also queryable
            // (built). A column may carry several SAI indexes (e.g. a plain and an analyzed twin), so the supporting
            // one must be picked by predicate, not by whatever is listed first; the replica-side resolution
            // (GroupScanExecutor.MetricJoin) applies the same predicate so both sides resolve consistently.
            IndexContext metricContext = saiIndexContextFor(metricColumn, indexRegistry, indexHints,
                                                            V9OnDiskFormat::supportsColumnValues, true);
            if (metricContext == null)
            {
                if (saiIndexContextFor(metricColumn, indexRegistry, indexHints, context -> true, false) == null)
                    throw invalidRequest(AGGREGATION_PUSHDOWN_METRIC_NOT_INDEXED_ERROR,
                                         selectable, metricColumn.name.toCQLString());
                if (saiIndexContextFor(metricColumn, indexRegistry, indexHints,
                                       V9OnDiskFormat::supportsColumnValues, false) != null)
                    throw invalidRequest(AGGREGATION_PUSHDOWN_METRIC_NOT_QUERYABLE_ERROR,
                                         selectable, metricColumn.name.toCQLString());
                throw invalidRequest(AGGREGATION_PUSHDOWN_METRIC_TYPE_ERROR,
                                     selectable, metricColumn.name.toCQLString(), metricColumn.type.asCQL3Type());
            }

            // sum/avg additionally require a fixed-width numeric type with native sum semantics
            if ((kind == AggregationPushdownPlan.Output.Kind.METRIC_SUM
                 || kind == AggregationPushdownPlan.Output.Kind.METRIC_AVG)
                && GroupMetrics.Kind.of(metricColumn.type) == GroupMetrics.Kind.ORDER_ONLY)
                throw invalidRequest(AGGREGATION_PUSHDOWN_METRIC_SUM_TYPE_ERROR,
                                     metricColumn.name.toCQLString(), metricColumn.type.asCQL3Type());

            int metricIndex = metricColumns.indexOf(metricColumn);
            if (metricIndex < 0)
            {
                metricIndex = metricColumns.size();
                metricColumns.add(metricColumn);
            }
            return AggregationPushdownPlan.Output.metric(kind, metricIndex);
        }

        /**
         * Returns the {@link IndexContext} of an SAI index on the given column that satisfies the given eligibility
         * predicate, or {@code null} if the column has no such (non-excluded) SAI index. A column may carry several
         * SAI indexes, so callers with per-index-kind requirements must pass them here instead of validating
         * whatever index happens to be listed first (mirrors {@code QueryController#indexContextFor}).
         *
         * @param requireQueryable when {@code true}, indexes that are not queryable on this node (initial build
         * still running or failed) are skipped; only meaningful when the registry is the live
         * {@link SecondaryIndexManager} (other registries carry no build state and are treated as queryable)
         */
        private static IndexContext saiIndexContextFor(ColumnMetadata column,
                                                       IndexRegistry indexRegistry,
                                                       IndexHints indexHints,
                                                       Predicate<IndexContext> eligible,
                                                       boolean requireQueryable)
        {
            for (Index index : indexRegistry.listNotExcludedIndexes(indexHints))
            {
                if (!(index instanceof StorageAttachedIndex) || !index.dependsOn(column))
                    continue;
                IndexContext context = ((StorageAttachedIndex) index).getIndexContext();
                if (!eligible.test(context))
                    continue;
                if (requireQueryable
                    && indexRegistry instanceof SecondaryIndexManager
                    && !((SecondaryIndexManager) indexRegistry).isIndexQueryable(index))
                    continue;
                return context;
            }
            return null;
        }

        /**
         * Creates the {@code AggregationSpecification.Factory} used to make the aggregates.
         *
         * @param metadata the table metadata
         * @param selection the selection
         * @param restrictions the restrictions
         * @param isDistinct <code>true</code> if the query is a DISTINCT one.
         * @param indexedGroupByColumn the non-PK column with an index-ordered GROUP BY, if any (see
         * {@link #findIndexedGroupByColumn})
         * @param aggregationPushdown the partial-aggregate pushdown plan, if the query uses
         * {@code aggregation_options = {'mode':'index'}} (see {@link #prepareAggregationPushdown})
         * @return the {@code AggregationSpecification.Factory} used to make the aggregates
         */
        private AggregationSpecification.Factory getAggregationSpecFactory(TableMetadata metadata,
                                                                           VariableSpecifications boundNames,
                                                                           Selection selection,
                                                                           StatementRestrictions restrictions,
                                                                           boolean isDistinct,
                                                                           ColumnMetadata indexedGroupByColumn,
                                                                           AggregationPushdownPlan aggregationPushdown)
        {
            if (aggregationPushdown != null)
                return AggregationSpecification.aggregateByIndexedColumnPushdownFactory(indexedGroupByColumn,
                                                                                        aggregationPushdown.metricColumns(),
                                                                                        aggregationPushdown.maxGroups(),
                                                                                        aggregationPushdown.exactStaleness(),
                                                                                        aggregationPushdown.maxConflictRows());
            if (indexedGroupByColumn != null)
                return AggregationSpecification.aggregateByIndexedColumnFactory(indexedGroupByColumn);

            if (parameters.groups.isEmpty())
                return selection.isAggregate() ? AggregationSpecification.AGGREGATE_EVERYTHING_FACTORY
                                               : null;

            int clusteringPrefixSize = 0;

            Iterator<ColumnMetadata> pkColumns = metadata.primaryKeyColumns().iterator();
            List<ColumnMetadata> columns = null;
            Selector.Factory selectorFactory = null;
            for (Selectable.Raw raw : parameters.groups)
            {
                Selectable selectable = raw.prepare(metadata);
                ColumnMetadata def = null;

                // For GROUP BY we only allow column names or functions at the higher level.
                if (selectable instanceof WithFunction)
                {
                    WithFunction withFunction = (WithFunction) selectable;
                    validateGroupByFunction(withFunction);
                    columns = new ArrayList<ColumnMetadata>();
                    selectorFactory = selectable.newSelectorFactory(metadata, null, columns, boundNames);
                    checkFalse(columns.isEmpty(), "GROUP BY functions must have one clustering column name as parameter");
                    if (columns.size() > 1)
                        throw invalidRequest("GROUP BY functions accept only one clustering column as parameter, got: %s",
                                             columns.stream().map(c -> c.name.toCQLString()).collect(Collectors.joining(",")));

                    def = columns.get(0);
                    checkTrue(def.isClusteringColumn(),
                              "Group by functions are only supported on clustering columns, got %s", def.name);
                }
                else
                {
                    def = (ColumnMetadata) selectable;
                    checkTrue(def.isPartitionKey() || def.isClusteringColumn(),
                              "Group by is currently only supported on the columns of the PRIMARY KEY, got %s", def.name);
                    checkNull(selectorFactory, "Functions are only supported on the last element of the GROUP BY clause");
                }

                while (true)
                {
                    checkTrue(pkColumns.hasNext(),
                              "Group by currently only support groups of columns following their declared order in the PRIMARY KEY");

                    ColumnMetadata pkColumn = pkColumns.next();

                    if (pkColumn.isClusteringColumn())
                        clusteringPrefixSize++;

                    // As we do not support grouping on only part of the partition key, we only need to know
                    // which clustering columns need to be used to build the groups
                    if (pkColumn.equals(def))
                        break;

                    checkTrue(restrictions.isColumnRestrictedByEq(pkColumn),
                              "Group by currently only support groups of columns following their declared order in the PRIMARY KEY");
                }
            }

            checkFalse(pkColumns.hasNext() && pkColumns.next().isPartitionKey(),
                       "Group by is not supported on only a part of the partition key");

            checkFalse(clusteringPrefixSize > 0 && isDistinct,
                       "Grouping on clustering columns is not allowed for SELECT DISTINCT queries");

            return selectorFactory == null ? AggregationSpecification.aggregatePkPrefixFactory(metadata.comparator, clusteringPrefixSize)
                                           : AggregationSpecification.aggregatePkPrefixFactoryWithSelector(metadata.comparator,
                                                                                                           clusteringPrefixSize,
                                                                                                           selectorFactory,
                                                                                                           columns);
        }

        /**
         * Checks that the function used is a valid one for the GROUP BY clause.
         *
         * @param withFunction the {@code Selectable} from which the function must be retrieved.
         * @return the monotonic scalar function that must be used for determining the groups.
         */
        private void validateGroupByFunction(WithFunction withFunction)
        {
            Function f = withFunction.function;
            checkFalse(f.isAggregate(), "Aggregate functions are not supported within the GROUP BY clause, got: %s", f.name());
        }

        private ColumnComparator<List<ByteBuffer>> getOrderingComparator(Selection selection,
                                                                         StatementRestrictions restrictions,
                                                                         Map<ColumnMetadata, Ordering> orderingColumns)
                                                                   throws InvalidRequestException
        {
            for (Map.Entry<ColumnMetadata, Ordering> e : orderingColumns.entrySet())
            {
                if (e.getValue().expression.hasNonClusteredOrdering())
                {
                    Preconditions.checkState(orderingColumns.size() == 1);
                    return new IndexColumnComparator();
                }
            }

            if (!restrictions.keyIsInRelation())
                return null;

            List<Integer> idToSort = new ArrayList<>(orderingColumns.size());
            List<Comparator<ByteBuffer>> sorters = new ArrayList<>(orderingColumns.size());

            for (ColumnMetadata orderingColumn : orderingColumns.keySet())
            {
                idToSort.add(selection.getOrderingIndex(orderingColumn));
                sorters.add(orderingColumn.type);
            }

            return idToSort.size() == 1 ? new SingleColumnComparator(idToSort.get(0), sorters.get(0))
                    : new CompositeComparator(sorters, idToSort);
        }

        private boolean isReversed(TableMetadata table, Map<ColumnMetadata, Ordering> orderingColumns) throws InvalidRequestException
        {
            // Nonclustered ordering handles descending logic through ScoreOrderedResultRetriever and TKP
            if (orderingColumns.values().stream().anyMatch(o -> o.expression.hasNonClusteredOrdering()))
                return false;

            Boolean[] clusteredMap = new Boolean[table.clusteringColumns().size()];
            for (var entry : orderingColumns.entrySet())
            {
                ColumnMetadata def = entry.getKey();
                Ordering ordering = entry.getValue();
                // We defined ANN OF to be ASC ordering, as in, "order by near-ness".  But since score goes from
                // 0 (worst) to 1 (closest), we need to reverse the ordering for the comparator when we're sorting
                // by synthetic +score column.
                boolean cqlReversed = ordering.direction == Ordering.Direction.DESC;
                if (def.position() == ColumnMetadata.NO_POSITION)
                    return ordering.expression.isScored() || cqlReversed;
                else
                    clusteredMap[def.position()] = (cqlReversed != def.isReversedType());
            }

            // Check that all boolean in clusteredMap, if set, agrees
            Boolean isReversed = null;
            for (Boolean b : clusteredMap)
            {
                // Column on which order is specified can be in any order
                if (b == null)
                    continue;

                if (isReversed == null)
                {
                    isReversed = b;
                    continue;
                }
                checkTrue(isReversed.equals(b), "Unsupported order by relation");
            }
            assert isReversed != null;
            return isReversed;
        }

        /**
         * This verifies that if the expression contains a disjunction - "value = 1 or value = 2" or "value in (1, 2)"
         * the indexes involved in the query support disjunction.
         */
        private void checkDisjunctionIsSupported(TableMetadata table, StatementRestrictions restrictions) throws InvalidRequestException
        {
            if (!parameters.allowFiltering &&
                restrictions.usesSecondaryIndexing() &&
                restrictions.needsDisjunctionSupport(table))
            {
                restrictions.throwsRequiresIndexSupportingDisjunctionError();
            }
        }

        /** If ALLOW FILTERING was not specified, this verifies that it is not needed */
        private void checkNeedsFiltering(TableMetadata table, StatementRestrictions restrictions, ClientState state) throws InvalidRequestException
        {
            if (parameters.allowFiltering && restrictions.hasIndxBasedOrdering())
            {
                // ANN queries do not currently work correctly when filtering is required, so
                // we fail even though ALLOW FILTERING was passed
                if (restrictions.needFiltering(table))
                    throw invalidRequest(StatementRestrictions.NON_CLUSTER_ORDERING_REQUIRES_ALL_RESTRICTED_NON_PARTITION_KEY_COLUMNS_INDEXED_MESSAGE);
            }
            // non-key-range non-indexed queries cannot involve filtering underneath
            if (!parameters.allowFiltering && (restrictions.isKeyRange() || restrictions.usesSecondaryIndexing()))
            {
                // We will potentially filter data if the row filter is not the identity and there isn't any index group
                // supporting all the expressions in the filter.
                if (restrictions.needFiltering(table))
                {
                    restrictions.throwRequiresAllowFilteringError(table, state);
                }
                if (restrictions.hasClusteringColumnsRestrictions()
                    && restrictions.hasIndxBasedOrdering()
                    && restrictions.hasClusterColumnRestrictionWithoutSupportingIndex(table))
                        restrictions.throwRequiresAllowFilteringError(table, state);
            }
        }

        private ColumnSpecification limitReceiver()
        {
            return new ColumnSpecification(keyspace(), name(), new ColumnIdentifier("[limit]", true), Int32Type.instance);
        }

        private ColumnSpecification perPartitionLimitReceiver()
        {
            return new ColumnSpecification(keyspace(), name(), new ColumnIdentifier("[per_partition_limit]", true), Int32Type.instance);
        }

        private ColumnSpecification offsetReceiver()
        {
            return new ColumnSpecification(keyspace(), name(), new ColumnIdentifier("[offset]", true), Int32Type.instance);
        }

        @Override
        public String toString()
        {
            return MoreObjects.toStringHelper(this)
                              .add("name", qualifiedName)
                              .add("selectClause", selectClause)
                              .add("whereClause", whereClause)
                              .add("isDistinct", parameters.isDistinct)
                              .toString();
        }
    }

    public static class Parameters
    {
        // Public because CASSANDRA-9858
        public final List<Ordering.Raw> orderings;
        public final List<Selectable.Raw> groups;
        public final boolean isDistinct;
        public final boolean allowFiltering;
        public final boolean isJson;

        public Parameters(List<Ordering.Raw> orderings,
                          List<Selectable.Raw> groups,
                          boolean isDistinct,
                          boolean allowFiltering,
                          boolean isJson)
        {
            this.orderings = orderings;
            this.groups = groups;
            this.isDistinct = isDistinct;
            this.allowFiltering = allowFiltering;
            this.isJson = isJson;
        }
    }

    private static abstract class ColumnComparator<T> implements Comparator<T>
    {
        protected final int compare(Comparator<ByteBuffer> comparator, ByteBuffer aValue, ByteBuffer bValue)
        {
            if (aValue == null)
                return bValue == null ? 0 : -1;

            return bValue == null ? 1 : comparator.compare(aValue, bValue);
        }

        public ColumnComparator<T> reverse()
        {
            return new ReversedColumnComparator<>(this);
        }

        /**
         * @return true if ordering is performed by index
         */
        public boolean indexOrdering()
        {
            return false;
        }
    }

    private static class ReversedColumnComparator<T> extends ColumnComparator<T>
    {
        private final ColumnComparator<T> wrapped;

        public ReversedColumnComparator(ColumnComparator<T> wrapped)
        {
            this.wrapped = wrapped;
        }

        @Override
        public int compare(T o1, T o2)
        {
            return wrapped.compare(o2, o1);
        }

        @Override
        public boolean indexOrdering()
        {
            return wrapped.indexOrdering();
        }
    }

    /**
     * Used in orderResults(...) method when single 'ORDER BY' condition where given
     */
    private static class SingleColumnComparator extends ColumnComparator<List<ByteBuffer>>
    {
        private final int index;
        private final Comparator<ByteBuffer> comparator;

        public SingleColumnComparator(int columnIndex, Comparator<ByteBuffer> orderer)
        {
            index = columnIndex;
            comparator = orderer;
        }

        public int compare(List<ByteBuffer> a, List<ByteBuffer> b)
        {
            return compare(comparator, a.get(index), b.get(index));
        }
    }

    private static class IndexColumnComparator extends ColumnComparator<List<ByteBuffer>>
    {
        @Override
        public boolean indexOrdering()
        {
            return true;
        }

        @Override
        public int compare(List<ByteBuffer> o1, List<ByteBuffer> o2)
        {
            throw new UnsupportedOperationException();
        }
    }

    /**
     * Used in orderResults(...) method when multiple 'ORDER BY' conditions where given
     */
    private static class CompositeComparator extends ColumnComparator<List<ByteBuffer>>
    {
        private final List<Comparator<ByteBuffer>> orderTypes;
        private final List<Integer> positions;

        private CompositeComparator(List<Comparator<ByteBuffer>> orderTypes, List<Integer> positions)
        {
            this.orderTypes = orderTypes;
            this.positions = positions;
        }

        public int compare(List<ByteBuffer> a, List<ByteBuffer> b)
        {
            for (int i = 0; i < positions.size(); i++)
            {
                Comparator<ByteBuffer> type = orderTypes.get(i);
                int columnPos = positions.get(i);

                int comparison = compare(type, a.get(columnPos), b.get(columnPos));

                if (comparison != 0)
                    return comparison;
            }

            return 0;
        }
    }

    @Override
    public String toString()
    {
        return ToStringBuilder.reflectionToString(this, ToStringStyle.SHORT_PREFIX_STYLE);
    }

    private String loggableTokens(QueryOptions options, ClientState state)
    {
        if (restrictions.isKeyRange() || restrictions.usesSecondaryIndexing())
        {
            AbstractBounds<PartitionPosition> bounds = restrictions.getPartitionKeyBounds(options);
            return "token range: " + (bounds.inclusiveLeft() ? '[' : '(') +
                   bounds.left.getToken().toString() + ", " +
                   bounds.right.getToken().toString() +
                   (bounds.inclusiveRight() ? ']' : ')');
        }
        else
        {
            Collection<ByteBuffer> keys = restrictions.getPartitionKeys(options, state);
            if (keys.size() == 1)
            {
                return "token: " + table.partitioner.getToken(Iterables.getOnlyElement(keys)).toString();
            }
            else
            {
                StringBuilder sb = new StringBuilder("tokens: [");
                boolean isFirst = true;
                for (ByteBuffer key : keys)
                {
                    if (!isFirst) sb.append(", ");
                    sb.append(table.partitioner.getToken(key).toString());
                    isFirst = false;
                }
                return sb.append(']').toString();
            }
        }
    }

    private String asCQL(QueryOptions options, ClientState state)
    {
        ColumnFilter columnFilter = selection.newSelectors(options).getColumnFilter();
        StringBuilder sb = new StringBuilder();

        sb.append("SELECT ").append(queriedColumns().toCQLString(Redaction.NONE));
        sb.append(" FROM ").append(table.keyspace).append('.').append(table.name);
        if (restrictions.isKeyRange() || restrictions.usesSecondaryIndexing())
        {
            // partition range
            ClusteringIndexFilter clusteringIndexFilter = makeClusteringIndexFilter(options, state, columnFilter);
            if (clusteringIndexFilter == null)
                return "EMPTY";

            RowFilter rowFilter = getRowFilter(options, state);

            // The LIMIT provided by the user is the number of CQL row he wants returned.
            // We want to have getRangeSlice to count the number of columns, not the number of keys.
            AbstractBounds<PartitionPosition> keyBounds = restrictions.getPartitionKeyBounds(options);
            if (keyBounds == null)
                return "EMPTY";

            DataRange dataRange = new DataRange(keyBounds, clusteringIndexFilter);

            if (!dataRange.isUnrestricted(table) || !rowFilter.isEmpty())
            {
                sb.append(" WHERE ");
                // We put the row filter first because the data range can end by "ORDER BY"
                if (!rowFilter.isEmpty())
                {
                    sb.append(rowFilter);
                    if (!dataRange.isUnrestricted(table))
                        sb.append(" AND ");
                }
                if (!dataRange.isUnrestricted(table))
                    sb.append(dataRange.toCQLString(table, rowFilter, Redaction.NONE));
            }
        }
        else
        {
            // single partition
            Collection<ByteBuffer> keys = restrictions.getPartitionKeys(options, state);
            if (keys.isEmpty())
                return "EMPTY";
            ClusteringIndexFilter filter = makeClusteringIndexFilter(options, state, columnFilter);
            if (filter == null)
                return "EMPTY";

            sb.append(" WHERE ");


            boolean compoundPk = table.partitionKeyColumns().size() > 1;
            if (compoundPk) sb.append('(');
            sb.append(ColumnMetadata.toCQLString(table.partitionKeyColumns()));
            if (compoundPk) sb.append(')');
            if (keys.size() == 1)
            {
                sb.append(" = ");
                if (compoundPk) sb.append('(');
                DataRange.appendKeyString(sb, table.partitionKeyType, Iterables.getOnlyElement(keys), Redaction.NONE);
                if (compoundPk) sb.append(')');
            }
            else
            {
                sb.append(" IN (");
                boolean first = true;
                for (ByteBuffer key : keys)
                {
                    if (!first)
                        sb.append(", ");

                    if (compoundPk) sb.append('(');
                    DataRange.appendKeyString(sb, table.partitionKeyType, key, Redaction.NONE);
                    if (compoundPk) sb.append(')');
                    first = false;
                }

                sb.append(')');
            }

            RowFilter rowFilter = getRowFilter(options, state);
            if (!rowFilter.isEmpty())
                sb.append(" AND ").append(rowFilter);

            String filterString = filter.toCQLString(table, rowFilter, Redaction.NONE);
            if (!filterString.isEmpty())
                sb.append(" AND ").append(filterString);
        }

        DataLimits limits = getDataLimits(state, getLimit(options), getPerPartitionLimit(options), getOffset(options), getAggregationSpec(options));
        if (limits != DataLimits.NONE)
            sb.append(' ').append(limits);
        return sb.toString();
    }
}
