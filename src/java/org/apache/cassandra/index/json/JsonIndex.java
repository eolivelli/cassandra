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

package org.apache.cassandra.index.json;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionRangeReadQuery;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.WriteContext;
import org.apache.cassandra.db.WriteOptions;
import org.apache.cassandra.db.WriteOrigin;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.json.builds.IndexBuilds;
import org.apache.cassandra.index.json.lifecycle.IndexLifecycle;
import org.apache.cassandra.index.json.lifecycle.IndexOptions;
import org.apache.cassandra.index.json.lifecycle.IndexView;
import org.apache.cassandra.index.json.lifecycle.StatementRules;
import org.apache.cassandra.index.json.lifecycle.TableIndexes;
import org.apache.cassandra.index.json.lifecycle.TableRules;
import org.apache.cassandra.index.json.read.IndexReads;
import org.apache.cassandra.index.json.read.NodeSearches;
import org.apache.cassandra.index.json.space.ParseSpace;
import org.apache.cassandra.index.json.status.IndexStatus;
import org.apache.cassandra.index.json.write.IndexWrites;
import org.apache.cassandra.index.transactions.IndexTransaction;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableFlushObserver;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.concurrent.Future;

/**
 * Index of the JSON documents of a {@code text} column: one instance per CQL index, the document index of the table
 * or a path index. Every method is forwarded to the delegate of the package that implements it.
 * <p>
 * Outside a running node (offline tools, client mode) and on a table opened without its sstables the instance is
 * inert: it registers, and opens, starts, handles and deletes nothing.
 */
public class JsonIndex implements Index
{
    private final IndexStatus status;
    private final IndexLifecycle lifecycle;
    private final IndexWrites writes;
    private final IndexReads reads;
    private final IndexBuilds builds;

    /**
     * Called by reflection by the index manager of the table.
     */
    public JsonIndex(ColumnFamilyStore table, IndexMetadata metadata)
    {
        boolean inert = isInert(table);
        status = new IndexStatus(this, inert ? null : table.indexManager);
        lifecycle = new IndexLifecycle(this, table, metadata, status, this::writes, this::reads, inert);
        writes = new IndexWrites(this, lifecycle::view, inert, ParseSpace::validation);
        reads = new IndexReads(this, lifecycle::view, lifecycle::shards);
        builds = new IndexBuilds();
        if (!inert)
            NodeSearches.install(JsonIndex::readsOf);
    }

    /**
     * @return the reads of the document index of the table, or {@code null}
     */
    @Nullable
    private static IndexReads readsOf(ColumnFamilyStore table)
    {
        for (Index index : table.indexManager.listIndexes())
        {
            if (index instanceof JsonIndex && ((JsonIndex) index).view().handlesDocuments())
                return ((JsonIndex) index).reads;
        }
        return null;
    }

    /**
     * @return whether an index of the table must be inert: outside a running node, or when the table is opened
     * without its sstables
     */
    private static boolean isInert(ColumnFamilyStore table)
    {
        return !DatabaseDescriptor.isDaemonInitialized() || !table.getTracker().loadsstables;
    }

    /**
     * Called by reflection at {@code CREATE INDEX}, see {@link Index}: checks the options and completes them with
     * the defaults of the frozen options, normalized path lists and a new creation nonce. Only the coordinator of the
     * statement runs it, so it is the only reader of the ceiling of {@code dedicated_paths}.
     */
    public static Map<String, String> completeOptions(Map<String, String> options,
                                                      List<IndexTarget> targets,
                                                      TableMetadata table)
    {
        if (targets.size() != 1)
            throw new InvalidRequestException("A JSON index needs one column");
        return IndexOptions.complete(options, TableIndexes.of(table).documentLimits(),
                                     CassandraRelevantProperties.JSON_INDEX_MAX_DEDICATED_PATHS.getInt());
    }

    /**
     * Called by reflection at {@code CREATE INDEX}, see {@link Index}: two JSON indexes are equal when their options
     * but the nonce are, path lists compared as sets and absent options read as their defaults.
     */
    public static boolean sameDefinition(Map<String, String> existing, Map<String, String> created)
    {
        return IndexOptions.sameDefinition(existing, created);
    }

    /**
     * Called by reflection at {@code CREATE INDEX} on its coordinator, see {@link Index}.
     */
    public static void validateStatement(KeyspaceMetadata keyspace,
                                         TableMetadata table,
                                         IndexMetadata index,
                                         @Nullable ClientState state)
    {
        StatementRules.validateCreateIndex(keyspace, table, index, state);
    }

    /**
     * Called by reflection at {@code DROP INDEX} on its coordinator, see {@link Index}.
     */
    public static void validateDrop(KeyspaceMetadata keyspace, TableMetadata table, IndexMetadata index)
    {
        StatementRules.validateDropIndex(table, index);
    }

    /**
     * Called by reflection at every change of the schema that validates the indexes, see {@link Index}: checks the
     * rules on the metadata of the table, and that the options can be read and have a nonce. Options that this
     * release does not know are accepted (a later release may have written them) and ranges are not checked again:
     * {@link #completeOptions} checked them at creation.
     */
    public static Map<String, String> validateOptions(Map<String, String> options, TableMetadata table)
    {
        String name = indexName(table, options);
        try
        {
            TableRules.checkMetadata(table, options.get(IndexTarget.TARGET_OPTION_NAME));
            TableRules.checkIdFormat(table, IndexOptions.validate(options));
        }
        catch (InvalidRequestException e)
        {
            throw new InvalidRequestException("The JSON index " + name + " of " + table + ": " + e.getMessage());
        }
        return Collections.emptyMap();
    }

    /**
     * @return the name of the JSON index of the table that has these options, for the messages
     */
    private static String indexName(TableMetadata table, Map<String, String> options)
    {
        String nonce = options.get(IndexOptions.NONCE);
        for (IndexMetadata index : table.indexes)
        {
            if (TableIndexes.isJsonIndex(index) && nonce != null && nonce.equals(index.options.get(IndexOptions.NONCE)))
                return index.name;
        }
        return "with the target " + options.get(IndexTarget.TARGET_OPTION_NAME);
    }

    @VisibleForTesting
    public IndexLifecycle lifecycle()
    {
        return lifecycle;
    }

    @VisibleForTesting
    public IndexStatus status()
    {
        return status;
    }

    IndexView view()
    {
        return lifecycle.view();
    }

    public IndexWrites writes()
    {
        return writes;
    }

    public IndexReads reads()
    {
        return reads;
    }

    // lifecycle

    @Override
    public IndexMetadata getIndexMetadata()
    {
        return lifecycle.getIndexMetadata();
    }

    @Override
    public Callable<?> getInitializationTask()
    {
        return lifecycle.getInitializationTask();
    }

    @Override
    public Callable<?> getMetadataReloadTask(IndexMetadata indexMetadata)
    {
        return lifecycle.getMetadataReloadTask(indexMetadata);
    }

    @Override
    public void register(IndexRegistry registry)
    {
        lifecycle.register(registry, JsonIndexGroup.KEY, JsonIndexGroup::new);
    }

    @Override
    public void unregister(IndexRegistry registry)
    {
        lifecycle.unregister(registry, JsonIndexGroup.KEY);
    }

    @Override
    public Optional<ColumnFamilyStore> getBackingTable()
    {
        return lifecycle.getBackingTable();
    }

    @Override
    public Callable<?> getBlockingFlushTask()
    {
        return lifecycle.getBlockingFlushTask();
    }

    @Override
    public Callable<?> getBlockingFlushTask(Memtable memtable)
    {
        return lifecycle.getBlockingFlushTask(memtable);
    }

    @Override
    public Callable<?> getBlockingFlushTask(Memtable memtable, BooleanSupplier sstablesWritten)
    {
        return lifecycle.getBlockingFlushTask(memtable, sstablesWritten);
    }

    @Override
    public Callable<?> getInvalidateTask()
    {
        return lifecycle.getInvalidateTask();
    }

    @Override
    public Callable<?> getUnloadTask()
    {
        return lifecycle.getUnloadTask();
    }

    @Override
    public Callable<?> getTruncateTask(long truncatedAt)
    {
        return lifecycle.getTruncateTask(truncatedAt);
    }

    @Override
    public Callable<?> getPreJoinTask(boolean hadBootstrap)
    {
        return lifecycle.getPreJoinTask(hadBootstrap);
    }

    @Override
    public boolean shouldSkipInitialization()
    {
        return lifecycle.shouldSkipInitialization();
    }

    @Override
    public boolean ownsDirectory(String name)
    {
        return lifecycle.ownsDirectory(name);
    }

    @Override
    public boolean dependsOn(ColumnMetadata column)
    {
        return lifecycle.dependsOn(column);
    }

    @Override
    public void validateCreateView(TableMetadata table)
    {
        lifecycle.validateCreateView(table);
    }

    @Override
    public void validateAlterTable(TableMetadata current, TableMetadata updated)
    {
        lifecycle.validateAlterTable(current, updated);
    }

    // status

    @Override
    public boolean managesOwnBuildStatus()
    {
        return status.managesOwnBuildStatus();
    }

    @Override
    public int gossipStatusMaxBytes()
    {
        return status.gossipStatusMaxBytes();
    }

    @Override
    public boolean isQueryable(Status status)
    {
        return lifecycle.isQueryable(status);
    }

    // builds

    @Override
    public IndexBuildingSupport getBuildTaskSupport()
    {
        return builds.getBuildTaskSupport();
    }

    @Override
    public IndexBuildingSupport getRecoveryTaskSupport()
    {
        return builds.getRecoveryTaskSupport();
    }

    @Override
    public LoadType getSupportedLoadTypeOnFailure(boolean isInitialBuild)
    {
        return builds.getSupportedLoadTypeOnFailure(isInitialBuild);
    }

    @Override
    public int getFlushPeriodInMs()
    {
        return builds.getFlushPeriodInMs();
    }

    @Override
    public boolean shouldBuildBlocking()
    {
        return builds.shouldBuildBlocking();
    }

    @Override
    public Future<?> rebuild()
    {
        return lifecycle.rebuild();
    }

    @Override
    public void onRebuildStarted()
    {
        builds.onRebuildStarted();
    }

    @Override
    public void onRebuildFinished()
    {
        builds.onRebuildFinished();
    }

    @Override
    public boolean isSSTableAttached()
    {
        return builds.isSSTableAttached();
    }

    @Override
    public SSTableFlushObserver getFlushObserver(Descriptor descriptor, LifecycleNewTracker tracker)
    {
        return builds.getFlushObserver(descriptor, tracker);
    }

    @Override
    public Set<Component> getComponents()
    {
        return builds.getComponents();
    }

    // writes

    @Override
    public void admitWrite(DecoratedKey key, ClientState state)
    {
        writes.admitWrite(key);
    }

    @Override
    public void validate(PartitionUpdate update, ClientState state)
    {
        writes.validate(update, state);
    }

    @Override
    public void validate(PartitionUpdate update, ClientState state, long deadlineNanos)
    {
        writes.validate(update, state, deadlineNanos);
    }

    @Override
    public Indexer indexerFor(DecoratedKey key,
                              RegularAndStaticColumns columns,
                              long nowInSec,
                              WriteContext context,
                              IndexTransaction.Type transactionType,
                              Memtable memtable)
    {
        return writes.indexerFor(key, columns, nowInSec, context, transactionType, memtable);
    }

    @Override
    public boolean preparesWrites()
    {
        return writes.preparesWrites();
    }

    @Override
    public PreparedWrite prepareWrite(PartitionUpdate update, WriteOptions options, WriteOrigin origin)
    {
        return writes.prepareWrite(update, options);
    }

    @Override
    public void abortWrite(PreparedWrite prepared)
    {
        writes.abortWrite(prepared);
    }

    @Override
    public boolean reportsPressure()
    {
        return true;
    }

    @Override
    public ReportedPressure reportedPressure(PartitionUpdate update)
    {
        return writes.reportedPressure(update);
    }

    @Override
    public void onReplicaPressure(InetAddressAndPort replica, ReportedPressure pressure)
    {
        writes.onReplicaPressure(replica, pressure);
    }

    @Override
    public boolean notifyIndexerAboutRowsInFullyExpiredSSTables()
    {
        return writes.notifyIndexerAboutRowsInFullyExpiredSSTables();
    }

    // reads

    @Override
    public boolean supportsExpression(RowFilter.Expression expression)
    {
        return reads.supportsExpression(expression);
    }

    @Override
    public boolean supportsExpression(ColumnMetadata column, Operator operator)
    {
        return reads.supportsExpression(column, operator);
    }

    @Override
    public boolean filtersMultipleContains()
    {
        return reads.filtersMultipleContains();
    }

    @Override
    public AbstractType<?> customExpressionValueType()
    {
        return reads.customExpressionValueType();
    }

    @Override
    public RowFilter.CustomExpression customExpressionFor(TableMetadata metadata, ByteBuffer value)
    {
        return reads.customExpressionFor(metadata, value);
    }

    @Override
    public RowFilter.CustomExpression customExpressionForReplica(TableMetadata metadata, ByteBuffer value)
    {
        return reads.customExpressionForReplica(metadata, value);
    }

    @Override
    public Set<ColumnMetadata> customExpressionColumns()
    {
        return reads.customExpressionColumns();
    }

    @Override
    public boolean evaluatesCustomExpressions()
    {
        return reads.evaluatesCustomExpressions();
    }

    @Override
    public List<ByteBuffer> partitionKeysFor(RowFilter.CustomExpression expression)
    {
        return reads.partitionKeysFor(expression);
    }

    @Override
    public int partitionKeysReadWindow()
    {
        return reads.partitionKeysReadWindow();
    }

    @Override
    public AggregateBound aggregateBound()
    {
        return reads.aggregateBound();
    }

    @Override
    public int loggedExpressionMaxBytes()
    {
        return reads.loggedExpressionMaxBytes();
    }

    @Override
    public boolean expressionUsesPartitionKey(RowFilter.CustomExpression expression)
    {
        return reads.expressionUsesPartitionKey(expression);
    }

    @Override
    public boolean ordersRows(RowFilter.CustomExpression expression)
    {
        return reads.ordersRows(expression);
    }

    @Override
    public boolean scoresRows(RowFilter.CustomExpression expression)
    {
        return reads.scoresRows(expression);
    }

    @Override
    public ReadQuery orderedQuery(RowFilter.CustomExpression expression, PartitionRangeReadQuery range)
    {
        return reads.orderedQuery(expression, range);
    }

    @Override
    public long countRows(RowFilter.CustomExpression expression, PartitionRangeReadQuery range,
                          ConsistencyLevel consistency, ClientState state, Dispatcher.RequestTime requestTime)
    {
        return reads.countRows(expression, range, consistency, requestTime);
    }

    @Override
    public boolean isAnalyzed()
    {
        return reads.isAnalyzed();
    }

    @Override
    public Optional<Analyzer> getAnalyzer(ByteBuffer queriedValue)
    {
        return reads.getAnalyzer(queriedValue);
    }

    @Override
    public RowFilter getPostIndexQueryFilter(RowFilter filter)
    {
        return reads.getPostIndexQueryFilter(filter);
    }

    @Override
    public long getEstimatedResultRows()
    {
        return reads.getEstimatedResultRows();
    }

    @Override
    public void validate(ReadCommand command)
    {
        reads.validate(command);
    }

    @Override
    public boolean supportsReplicaFilteringProtection(RowFilter rowFilter)
    {
        return reads.supportsReplicaFilteringProtection(rowFilter);
    }

    @Override
    public Searcher searcherFor(ReadCommand command)
    {
        return reads.searcherFor(command);
    }
}
