/*
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */
package org.apache.cassandra.index;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.CassandraWriteContext;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadQuery;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.WriteContext;
import org.apache.cassandra.db.WriteOptions;
import org.apache.cassandra.db.WriteOrigin;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.monitoring.Monitorable;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.ExpectedReadFailure;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.internal.CollatedViewIndexBuilder;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.transactions.IndexTransaction;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ReducingKeyIterator;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.SSTableFlushObserver;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;

/**
 * Consisting of a top level Index interface and two sub-interfaces which handle read and write operations,
 * Searcher and Indexer respectively, this defines a secondary index implementation.
 * Instantiation is done via reflection and implementations must provide a constructor which takes the base
 * table's ColumnFamilyStore and the IndexMetadata which defines the Index as arguments. e.g:
 *  {@code MyCustomIndex( ColumnFamilyStore baseCfs, IndexMetadata indexDef )}
 *
 * The main interface defines methods for index management, index selection at both write and query time,
 * as well as validation of values that will ultimately be indexed.
 * Two sub-interfaces are also defined, which represent single use helpers for short lived tasks at read and write time.
 * Indexer: an event listener which receives notifications at particular points during an update of a single partition
 *          in the base table.
 * Searcher: performs queries against the index based on a predicate defined in a RowFilter. An instance
 *          is expected to be single use, being involved in the execution of a single ReadCommand.
 * </p>
 * The main interface includes factory methods for obtaining instances of both of the sub-interfaces;
 * </p>
 * The methods defined in the top level interface can be grouped into 3 categories:
 * </p>
 * Management Tasks:
 * This group of methods is primarily concerned with maintenance of secondary indexes are mainly called from
 * SecondaryIndexManager. It includes methods for registering and un-registering an index, performing maintenance
 * tasks such as (re)building an index from SSTable data, flushing, invalidating and so forth, as well as some to
 * retrieve general metadata about the index (index name, any internal tables used for persistence etc.).
 * Several of these maintenance functions have a return type of {@code Callable<?>}; the expectation for these methods is
 * that any work required to be performed by the method be done inside the Callable so that the responsibility for
 * scheduling its execution can rest with SecondaryIndexManager. For instance, a task like reloading index metadata
 * following potential updates caused by modifications to the base table may be performed in a blocking way. In
 * contrast, adding a new index may require it to be built from existing SSTable data, a potentially expensive task
 * which should be performed asynchronously.
 * </p>
 * Index Selection:
 * There are two facets to index selection, write time and read time selection. The former is concerned with
 * identifying whether an index should be informed about a particular write operation. The latter is about providing
 * means to use the index for search during query execution.
 * </p>
 * Validation:
 * Values that may be written to an index are checked as part of input validation, prior to an update or insert
 * operation being accepted.
 * </p>
 *
 * Sub-interfaces:
 * </p>
 * Update processing:
 * Indexes are subscribed to the stream of events generated by modifications to the base table. Subscription is
 * done via first registering the Index with the base table's SecondaryIndexManager. For each partition update, the set
 * of registered indexes are then filtered based on the properties of the update using the selection methods on the main
 * interface described above. Each of the indexes in the filtered set then provides an event listener to receive
 * notifications about the update as it is processed. As such then, a event handler instance is scoped to a single
 * partition update; SecondaryIndexManager obtains a new handler for every update it processes (via a call to the
 * factory method, indexerFor. That handler will then receive all events for the update, before being
 * discarded by the SecondaryIndexManager. Indexer instances are never re-used by SecondaryIndexManager and the
 * expectation is that each call to indexerFor should return a unique instance, or at least if instances can
 * be recycled, that a given instance is only used to process a single partition update at a time.
 * </p>
 * Search:
 * Each query (i.e. a single ReadCommand) that uses indexes will use a single instance of Index.Searcher. As with
 * processing of updates, an Index must be registered with the primary table's SecondaryIndexManager to be able to
 * support queries. During the processing of a ReadCommand, the Expressions in its RowFilter are examined to determine
 * whether any of them are supported by a registered Index. supportsExpression is used to filter out Indexes which
 * cannot support a given Expression. After filtering, the set of candidate indexes are ranked according to the result
 * of getEstimatedResultRows and the most selective (i.e. the one expected to return the smallest number of results) is
 * chosen. A Searcher instance is then obtained from the searcherFor method and used to perform the actual Index lookup.
 * Finally, Indexes can define a post processing step to be performed on the coordinator, after results (partitions from
 * the primary table) have been received from replicas and reconciled. This post processing is defined as a
 * {@code java.util.functions.BiFunction<PartitionIterator, RowFilter, PartitionIterator>}, that is a function which takes as
 * arguments a PartitionIterator (containing the reconciled result rows) and a RowFilter (from the ReadCommand being
 * executed) and returns another iterator of partitions, possibly having transformed the initial results in some way.
 * The post-processing function is obtained from the Index's postProcessorFor method; the built-in indexes which ship
 * with Cassandra return a no-op function here.
 * </p>
 * An optional static method may be provided to validate custom index options (two variants are supported):
 *
 * <pre>{@code public static Map<String, String> validateOptions(Map<String, String> options);}</pre>
 *
 * The input is the map of index options supplied in the WITH clause of a CREATE INDEX statement.
 *
 * <pre>{@code public static Map<String, String> validateOptions(Map<String, String> options, TableMetadata metadata);}</pre>
 *
 * In this version, the base table's metadata is also supplied as an argument.
 * If both overloaded methods are provided, only the one including the base table's metadata will be invoked.
 * </p>
 * The validation method should return a map containing any of the supplied options which are not valid for the
 * implementation. If the returned map is not empty, validation is considered failed and an error is raised.
 * Alternatively, the implementation may choose to throw an org.apache.cassandra.exceptions.ConfigurationException
 * if invalid options are encountered.
 * </p>
 * Three more optional static methods take part in a CREATE INDEX statement. They are looked up by reflection on the
 * class of the index, must be {@code public static}, and run in the order below, all before {@code validateOptions}.
 * They run on the coordinator of the statement while the schema is being changed, under the lock of the schema: they
 * must not block, for example to wait for another node or a query, nor change the schema. A schema handler may apply a
 * statement more than once and keep one result, so they must have no side effects other than warnings, which may then be
 * repeated. The handler must distribute the result to the other nodes and not the statement, or the options that
 * {@code completeOptions} generates would differ between nodes. A {@code RequestValidationException} reaches the
 * client as it is, an unexpected exception as a server error.
 *
 * <pre>{@code public static Map<String, String> completeOptions(Map<String, String> options, List<IndexTarget> targets, TableMetadata table) throws InvalidRequestException;}</pre>
 *
 * Validates, normalizes and completes the options of the statement, before the {@link IndexMetadata} is built from the
 * returned map. The options contain {@code class_name}, which must be returned unchanged. Without this method the
 * options are used as given.
 *
 * <pre>{@code public static boolean sameDefinition(Map<String, String> existing, Map<String, String> created);}</pre>
 *
 * Tells whether the options of an existing index of this class and those of the index being created define the same
 * index, in the search for a duplicate. Both maps are the complete options of an index: they contain {@code target}, and
 * {@code class_name} as each statement gave it, an alias or the full name. Without this method
 * {@link IndexMetadata#equalsWithoutName} decides.
 *
 * <pre>{@code public static void validateStatement(KeyspaceMetadata keyspace, TableMetadata table, IndexMetadata index, @Nullable ClientState state) throws InvalidRequestException;}</pre>
 *
 * Checks what only concerns the creation of a new index, such as limits on the number of indexes, after the search for
 * a duplicate and before the index is added to the table. {@code validateOptions}, in contrast, also runs at later
 * changes: for all the indexes of the table at {@code CREATE INDEX} and when {@code ALTER TABLE} adds a column or
 * changes a mask, and for all the tables of the keyspace at {@code ALTER KEYSPACE} and {@code ALTER TYPE}. This method
 * is not called outside daemon mode, as when {@code CQLSSTableWriter} runs the statement: a rule that the metadata must
 * always satisfy belongs in {@code validateOptions}, which has not checked the index yet. In a daemon JVM it is called
 * for {@code CQLSSTableWriter} too, with a null {@code state}, as no client runs the statement. Warnings are given
 * through {@link org.apache.cassandra.service.ClientWarn}. Without this method nothing is checked.
 * </p>
 * One more optional static method takes part in a DROP INDEX statement, and is found and called as those above:
 *
 * <pre>{@code public static void validateDrop(KeyspaceMetadata keyspace, TableMetadata table, IndexMetadata index) throws InvalidRequestException;}</pre>
 *
 * Checks whether the index can be dropped, such as when another index of the table needs it, before it is removed from
 * the table. It is not called when the table or the keyspace is dropped, nor outside daemon mode. Without this method
 * every index can be dropped, and so can one whose class is not found or cannot be loaded.
 */
public interface Index
{
    /**
     * Supported loads. An index could be badly initialized and support only reads i.e.
     */
    enum LoadType
    {
        READ, WRITE, ALL, NOOP;

        public boolean supportsWrites()
        {
            return this == ALL || this == WRITE;
        }

        public boolean supportsReads()
        {
            return this == ALL || this == READ;
        }
    }

    /*
     * Helpers for building indexes from SSTable data
     */

    /**
     * Provider of {@code SecondaryIndexBuilder} instances. See {@code getBuildTaskSupport} and
     * {@code SecondaryIndexManager} for more detail.
     */
    interface IndexBuildingSupport
    {
        SecondaryIndexBuilder getIndexBuildTask(ColumnFamilyStore cfs, Set<Index> indexes, Collection<SSTableReader> sstables, boolean isFullRebuild);

        default List<SecondaryIndexBuilder> getParallelIndexBuildTasks(ColumnFamilyStore cfs, Set<Index> indexes, Collection<SSTableReader> sstables, boolean isFullRebuild)
        {
            return Collections.singletonList(getIndexBuildTask(cfs, indexes, sstables, isFullRebuild));
        }
    }

    /**
     * Default implementation of {@code IndexBuildingSupport} which uses a {@code ReducingKeyIterator} to obtain a
     * collated view of the data in the SSTables.
     */
    class CollatedViewIndexBuildingSupport implements IndexBuildingSupport
    {
        public SecondaryIndexBuilder getIndexBuildTask(ColumnFamilyStore cfs, Set<Index> indexes, Collection<SSTableReader> sstables, boolean isFullRebuild)
        {
            return new CollatedViewIndexBuilder(cfs, indexes, new ReducingKeyIterator(sstables), sstables);
        }
    }

    /**
     * Singleton instance of {@code CollatedViewIndexBuildingSupport}, which may be used by any {@code Index}
     * implementation.
     */
    CollatedViewIndexBuildingSupport INDEX_BUILDER_SUPPORT = new CollatedViewIndexBuildingSupport();

    /*
     * Management functions
     */

    /**
     * Get an instance of a helper to provide tasks for building the index from a set of SSTable data.
     * When processing a number of indexes to be rebuilt, {@code SecondaryIndexManager.buildIndexesBlocking} groups
     * those with the same {@code IndexBuildingSupport} instance, allowing multiple indexes to be built with a
     * single pass through the data. The singleton instance returned from the default method implementation builds
     * indexes using a {@code ReducingKeyIterator} to provide a collated view of the SSTable data.
     *
     * @return an instance of the index build task helper. Index implementations which return <b>the same instance</b>
     * will be built using a single task.
     */
    default IndexBuildingSupport getBuildTaskSupport()
    {
        return INDEX_BUILDER_SUPPORT;
    }

    /**
     * Same as {@code getBuildTaskSupport} but can be overloaded with a specific 'recover' logic different than the index building one
     */
    default IndexBuildingSupport getRecoveryTaskSupport()
    {
        return getBuildTaskSupport();
    }

    /**
     * Returns the type of operations supported by the index in case its building has failed and it's needing recovery.
     *
     * @param isInitialBuild {@code true} if the failure is for the initial build task on index creation, {@code false}
     * if the failure is for a full rebuild or recovery.
     */
    default LoadType getSupportedLoadTypeOnFailure(boolean isInitialBuild)
    {
        return isInitialBuild ? LoadType.WRITE : LoadType.ALL;
    }

    /**
     * @return Period in millis to trigger a flush for indexes in the group. Non-positive value to disable it.
     */
    default int getFlushPeriodInMs()
    {
        return -1;
    }

    /**
     * Returns true if index initialization should be skipped, false if it should run
     * (via {@link #getInitializationTask()}); defaults to skipping based on {@link IndexBuildDecider#onInitialBuild()}
     * decision.
     */
    default boolean shouldSkipInitialization()
    {
        return IndexBuildDecider.instance.onInitialBuild().skipped();
    }

    /**
     * Return a task to perform any initialization work when a new index instance is created.
     * This may involve costly operations such as (re)building the index, and is performed asynchronously
     * by SecondaryIndexManager
     * @return a task to perform any necessary initialization work
     */
    Callable<?> getInitializationTask();

    /**
     * Returns the IndexMetadata which configures and defines the index instance. This should be the same
     * object passed as the argument to setIndexMetadata.
     * @return the index's metadata
     */
    IndexMetadata getIndexMetadata();

    /**
     * Return a task to reload the internal metadata of an index.
     * Called when the base table metadata is modified or when the configuration of the Index is updated
     * Implementations should return a task which performs any necessary work to be done due to
     * updating the configuration(s) such as (re)building etc. This task is performed asynchronously
     * by SecondaryIndexManager
     * @return task to be executed by the index manager during a reload
     */
    Callable<?> getMetadataReloadTask(IndexMetadata indexMetadata);

    /**
     * An index must be registered in order to be able to either subscribe to update events on the base
     * table and/or to provide Searcher functionality for reads. The double dispatch involved here, where
     * the Index actually performs its own registration by calling back to the supplied IndexRegistry's
     * own registerIndex method, is to make the decision as to whether or not to register an index belong
     * to the implementation, not the manager.
     * @param registry the index registry to register the instance with
     */
    void register(IndexRegistry registry);

    /**
     * Unregister current index when it's removed from system
     *
     * @param registry the index registry to unregister the instance with
     */
    default void unregister(IndexRegistry registry)
    {
        // for singleton index, the group key is the index itself
        registry.unregisterIndex(this, new Index.Group.Key(this));
    }

    /**
     * If the index implementation uses a local table to store its index data, this method should return a
     * handle to it. If not, an empty {@link Optional} should be returned. This exists to support legacy
     * implementations, and should always be empty for indexes not belonging to a {@link SingletonIndexGroup}.
     *
     * @return an Optional referencing the Index's backing storage table if it has one, or Optional.empty() if not.
     */
    Optional<ColumnFamilyStore> getBackingTable();

    /**
     * Return a task which performs a blocking flush of the index's data corresponding to the provided
     * base table's Memtable. This may extract any necessary data from the base table's Memtable as part of the flush.
     *
     * This version of the method is invoked whenever we flush the base table. If the index stores no in-memory data
     * of its own, it is safe to only implement this method.
     *
     * @return task to be executed by the index manager to perform the flush.
     */
    public default Callable<?> getBlockingFlushTask(Memtable baseCfs)
    {
        return getBlockingFlushTask();
    }

    /**
     * Same as {@link #getBlockingFlushTask(Memtable)}, for an index whose flush task waits for something else and must
     * know when the flush of the base table no longer waits for its own sstables. Called for every flush of the base
     * table.
     *
     * @param memtable the memtable of the base table being flushed
     * @param sstablesWritten whether the sstable writers of this flush have finished, successfully or not
     * @return task to be executed by the index manager to perform the flush.
     */
    default Callable<?> getBlockingFlushTask(Memtable memtable, BooleanSupplier sstablesWritten)
    {
        return getBlockingFlushTask(memtable);
    }

    /**
     * Return a task which performs a blocking flush of any in-memory index data to persistent storage,
     * independent of any flush of the base table.
     *
     * Note that this method is only invoked outside of normal flushes: if there is no in-memory storage
     * for this index, and it only extracts data on flush from the base table's Memtable, then it is safe to
     * perform no work.
     *
     * @return task to be executed by the index manager to perform the flush.
     */
    Callable<?> getBlockingFlushTask();

    /**
     * Return a task which invalidates the index, indicating it should no longer be considered usable.
     * This should include an clean up and releasing of resources required when dropping an index.
     * @return task to be executed by the index manager to invalidate the index.
     */
    Callable<?> getInvalidateTask();

    /**
     * Return a task which unload the index, indicating it should no longer be considered usable.
     * This should include a cleanup and releasing of resources required without removing files.
     *
     * @return task to be executed by the index manager to invalidate the index.
     */
    default Callable<?> getUnloadTask()
    {
        return () -> null;
    }

    /**
     * Return a task to truncate the index with the specified truncation timestamp.
     * Called when the base table is truncated.
     *
     * @param truncatedAt timestamp of the truncation operation. This will be the same timestamp used
     *                    in the truncation of the base table.
     * @return task to be executed by the index manager when the base table is truncated.
     */
    Callable<?> getTruncateTask(long truncatedAt);

    /**
     * Return a task to be executed before the node enters NORMAL state and finally joins the ring.
     *
     * @param hadBootstrap If the node had bootstrap before joining.
     * @return task to be executed by the index manager before joining the ring.
     */
    default Callable<?> getPreJoinTask(boolean hadBootstrap)
    {
        return null;
    }

    /**
     * Return true if this index can be built or rebuilt when the index manager determines it is necessary. Returning
     * false enables the index implementation (or some other component) to control if and when SSTable data is
     * incorporated into the index.
     * <p>
     * This is called by SecondaryIndexManager in buildIndexBlocking, buildAllIndexesBlocking and rebuildIndexesBlocking
     * where a return value of false causes the index to be exluded from the set of those which will process the
     * SSTable data.
     *
     * @return if the index should be included in the set which processes SSTable data, false otherwise.
     */
    boolean shouldBuildBlocking();

    /**
     * Whether this index reports its own build status, through {@link SecondaryIndexManager#reportIndexBuilding},
     * {@link SecondaryIndexManager#reportIndexBuilt} and {@link SecondaryIndexManager#reportIndexFailed}. The index
     * manager then runs the initialization task without marking the index as building, built or failed, so the task can
     * be short and the build can run on an executor of the index. The other tasks of the manager do not change the
     * status either, also when one fails: the index reports the failure. A full rebuild of such an index is not refused
     * while another build of it runs.
     * <p>
     * A report made before the index is registered is ignored, so the index reports building from
     * {@link #register(IndexRegistry)}: a node with such an index gossips the statuses of all its indexes from its
     * start. The answer must never change. The default of {@link #isQueryable(Status)}
     * accepts only a built index, or one whose status is unknown, when this method answers true.
     *
     * @return true if the index reports its build status, false if the index manager derives it from its tasks
     */
    default boolean managesOwnBuildStatus()
    {
        return false;
    }

    /**
     * The size of the gossiped statuses of all the indexes of a node above which creating an index of another class
     * gives a warning. Called only when {@link #managesOwnBuildStatus()} is true.
     *
     * @return the size in bytes, {@link Integer#MAX_VALUE} for no warning
     * @see IndexStatusManager#maxStatusBytes()
     */
    default int gossipStatusMaxBytes()
    {
        return Integer.MAX_VALUE;
    }

    /**
     * Starts a rebuild of the whole index. Called for a rebuild requested by the user, only when
     * {@link #managesOwnBuildStatus()} is true; the request waits for the returned future. An index that manages its
     * own build status must override this method: the default does nothing and succeeds.
     *
     * @return a future that ends with the rebuild
     */
    default Future<?> rebuild()
    {
        return ImmediateFuture.success(null);
    }

    /**
     * Whether a directory belongs to this index. Called when a node opens the table with its sstables, once its indexes
     * are registered: the directory {@link org.apache.cassandra.db.Directories#JSON_INDEX_SUBDIR} is deleted in every
     * data directory when no index of the table owns it. No other directory is.
     *
     * @param name the name of a directory directly under the directory of the table
     * @return true if the directory holds data of this index
     */
    default boolean ownsDirectory(String name)
    {
        return false;
    }

    /**
     * Called when a rebuild of this node from other replicas starts for the table, before the streams are requested.
     */
    default void onRebuildStarted()
    {
    }

    /**
     * Called when a rebuild announced by {@link #onRebuildStarted()} ends, successfully or not.
     */
    default void onRebuildFinished()
    {
    }

    /**
     * For an index to qualify as SSTable-attached, it must do two things:
     * <p>
     * 1.) It must use {@link SSTableFlushObserver} to incrementally build indexes as SSTables are written. This ensures
     *     that non-entire file streaming builds them correctly before the streaming transaction finishes. 
     * <p> 
     * 2.) Its implementation of {@link SecondaryIndexBuilder} must support incremental building by SSTable.
     * 
     * @return true if the index builds SSTable-attached on-disk components
     */
    default boolean isSSTableAttached()
    {
        return false;
    }

    /**
     * Get flush observer to observe partition/cell events generated by flushing SSTable (memtable flush or compaction).
     *
     * @param descriptor The descriptor of the sstable observer is requested for.
     * @param tracker The {@link LifecycleNewTracker} associated with the SSTable being written
     * @return SSTable flush observer.
     */
    default SSTableFlushObserver getFlushObserver(Descriptor descriptor, LifecycleNewTracker tracker)
    {
        return null;
    }

    /**
     * @param indexes the indexes to join
     * @return a comma-separated list of alphabetically sorted unqualified index names
     */
    static String joinNames(Iterable<Index> indexes)
    {
        return IndexMetadata.joinNames(getMetadata(indexes));
    }

    /**
     * @param indexes the indexes to get the metadata from
     * @return the list of index metadata
     */
    static List<IndexMetadata> getMetadata(Iterable<Index> indexes)
    {
        List<IndexMetadata> metadata = new ArrayList<>();
        for (Index index : indexes)
            metadata.add(index.getIndexMetadata());
        return metadata;
    }

    /*
     * Index selection
     */

    /**
     * Called to determine whether this index targets a specific column.
     * Used during schema operations such as when dropping or renaming a column, to check if
     * the index will be affected by the change. Typically, if an index answers that it does
     * depend upon a column, then schema operations on that column are not permitted until the index
     * is dropped or altered.
     *
     * @param column the column definition to check
     * @return true if the index depends on the supplied column being present; false if the column may be
     *              safely dropped or modified without adversely affecting the index
     */
    boolean dependsOn(ColumnMetadata column);

    /**
     * Called to determine whether this index can provide a searcher to execute a query on the
     * supplied expression. This forms part of the query validation done before a CQL select
     * statement is executed.
     *
     * @param expression a search query predicate
     * @return true if this index is capable of supporting such expressions, false otherwise
     */
    default boolean supportsExpression(RowFilter.Expression expression)
    {
        return supportsExpression(expression.column(), expression.operator());
    }

    /**
     * Called to determine whether this index can provide a searcher to execute a query on the
     * supplied column using the specified operator. This forms part of the query validation done
     * before a CQL select statement is executed.
     *
     * @param column the target column of a search query predicate
     * @param operator the operator of a search query predicate
     * @return true if this index is capable of supporting such expressions, false otherwise
     */
    boolean supportsExpression(ColumnMetadata column, Operator operator);

    /**
     * Returns whether this index does any kind of filtering when the query has multiple contains expressions, assuming
     * that each of those expressions are supported as defined by {@link #supportsExpression(ColumnMetadata, Operator)}.
     *
     * @return {@code true} if this index uses filtering on multiple contains expressions, {@code false} otherwise
     */
    default boolean filtersMultipleContains()
    {
        return true;
    }

    /**
     * If the index supports custom search expressions using the
     * {@code}SELECT * FROM table WHERE expr(index_name, expression){@code} syntax, this
     * method should return the expected type of the expression argument.
     * For example, if the index supports custom expressions as Strings, calls to this
     * method should return {@code}UTF8Type.instance{@code}.
     * If the index implementation does not support custom expressions, then it should
     * return null.
     *
     * @return the type of custom index expressions supported by this index, or an
     *         null if custom expressions are not supported.
     */
    AbstractType<?> customExpressionValueType();

    /**
     * If the index supports custom search expressions using the
     * {@code SELECT * FROM table WHERE expr(index_name, expression)} syntax, this method should return a new
     * {@link RowFilter.CustomExpression} for the specified expression value. Index implementations may provide their
     * own implementations using method {@link RowFilter.CustomExpression#isSatisfiedBy(TableMetadata, DecoratedKey, Row)}
     * to filter reconciled rows in the coordinator. Otherwise, the default implementation will accept all rows.
     * See DB-2185 and DSP-16537 for further details.
     *
     * @param metadata the indexed table metadata
     * @param value the custom expression value
     * @return a custom index expression for the specified value
     */
    default RowFilter.CustomExpression customExpressionFor(TableMetadata metadata, ByteBuffer value)
    {
        return new RowFilter.CustomExpression(metadata, getIndexMetadata(), value);
    }

    /**
     * The columns that the custom expressions of this index read. They are added to the queried columns of a statement
     * with such an expression, so that the expression can be evaluated when the projection leaves them out. They are
     * resolved when the statement is prepared: expressions added later through
     * {@link org.apache.cassandra.cql3.restrictions.StatementRestrictions#addExternalRestrictions} contribute none.
     *
     * @return the columns read by the custom expressions of this index
     */
    default Set<ColumnMetadata> customExpressionColumns()
    {
        return Collections.emptySet();
    }

    /**
     * Whether the custom expressions of this index must be evaluated on the rows, also on replicas. When true, an
     * expression read from a message is built through {@link #customExpressionForReplica} the first time it is
     * evaluated, and a range read with such an expression but without a query plan fails instead of scanning. A
     * {@code SELECT} with such an expression also has restrictions of its own: on aggregates, an {@code OR} above the
     * expression, {@code DISTINCT}, partial keys, other restricted columns and the consistency level.
     * <p>
     * Such an index declares the columns that its expressions read in {@link #customExpressionColumns()}: otherwise a
     * statement that selects or restricts other columns can evaluate the rows without them.
     *
     * @return true if replicas evaluate the custom expressions of this index, false if they accept all rows
     */
    default boolean evaluatesCustomExpressions()
    {
        return false;
    }

    /**
     * Same as {@link #customExpressionFor}, for an expression read from a message instead of a statement. The two
     * differ for an index whose value in a message is not the text given by the client. It may be called, and its
     * expression evaluated, after the index is invalidated, for the reads in flight: neither may depend on resources
     * that the invalidation releases.
     *
     * @param metadata the indexed table metadata
     * @param value the custom expression value, as found in the message
     * @return a custom index expression for the specified value, never null
     * @throws RuntimeException an {@link org.apache.cassandra.exceptions.ExpectedReadFailure}, such as
     * {@link IndexExpressionUnavailableException}, not wrapped in another exception, for a value it cannot read
     */
    default RowFilter.CustomExpression customExpressionForReplica(TableMetadata metadata, ByteBuffer value)
    {
        return customExpressionFor(metadata, value);
    }

    /**
     * The partition keys to which a custom expression restricts a query. Called on the coordinator, on the thread of
     * the request, each time a {@code SELECT} is executed, on every page, once its values are bound and its row filter
     * is built, for its custom expression when it is not in a disjunction and no index orders the rows.
     * <p>
     * The statement then reads these partitions instead of ranges: those also allowed by its partition key
     * restrictions, in token order, {@link #partitionKeysReadWindow()} at a time, each as a single-partition read with
     * the row filter of the statement. Such a read gets the plan that the group of the index gives single-partition
     * reads, if any, and only that plan validates it ({@link QueryPlan#validate}). At {@code SERIAL} and
     * {@code LOCAL_SERIAL} more than one key is an invalid request, and no key reads nothing.
     * <p>
     * An index that yields keys must:
     * <ul>
     *   <li>evaluate its expressions on rows ({@link #evaluatesCustomExpressions()}): the keys only choose the
     *   partitions, the replicas apply the expression to their rows;</li>
     *   <li>yield the same keys for the same value of the expression: a page resumes at the key of its paging state,
     *   and a key no longer yielded ends the result.</li>
     * </ul>
     *
     * @param expression a custom expression of this index, made by {@link #customExpressionFor}
     * @return the partition keys serialized as {@link TableMetadata#partitionKeyType} serializes them, compared by
     * their bytes with the keys of the statement; empty if no row can match; {@code null} if the expression does not
     * restrict the partition key
     */
    @Nullable
    default List<ByteBuffer> partitionKeysFor(RowFilter.CustomExpression expression)
    {
        return null;
    }

    /**
     * How many of the partitions that {@link #partitionKeysFor} yields a statement reads at once: the reads of one
     * window run in parallel, the windows one after the other. A paged statement reads in windows only when its pages
     * and limits count rows, without {@code GROUP BY} and in clustering order; then the coordinator holds up to a
     * window times the rows left in the page, and drops the rows read for the partitions after the first one that
     * does not fit in the page, which later windows read again. So that few such rows are read, the windows of a page
     * grow up to this number, from one partition on a table with clustering columns, and from as many as the page has
     * rows on a table without. Otherwise it reads one partition at a time.
     * <p>
     * It also bounds the batches of {@link QueryPlan#batchesCompletionReads()}.
     *
     * @return at least 1
     */
    default int partitionKeysReadWindow()
    {
        return 1;
    }

    /**
     * Whether a custom expression uses the partition key in any way, in a filter or in a sort, also when
     * {@link #partitionKeysFor} yields no keys for it. Called when a {@code SELECT} is executed on a table with a
     * masked key column by a user who may not see it unmasked: such an expression could reveal the key.
     *
     * @param expression a custom expression of this index, as written, before any simplification
     * @return true if the expression uses the partition key
     */
    default boolean expressionUsesPartitionKey(RowFilter.CustomExpression expression)
    {
        return false;
    }

    /**
     * Whether a custom expression of this index gives the rows an order. A statement with such an expression has no
     * other restriction, order, aggregate nor {@code OFFSET}, and is executed by {@link #orderedQuery}. Such an
     * expression yields no {@link #partitionKeysFor partition keys}. Called each time the statement is executed, only
     * if the index evaluates its expressions on rows ({@link #evaluatesCustomExpressions()}).
     *
     * @param expression a custom expression of this index, made by {@link #customExpressionFor}
     */
    default boolean ordersRows(RowFilter.CustomExpression expression)
    {
        return false;
    }

    /**
     * The query that a statement executes in place of a range read, for an expression that {@link #ordersRows}. Its
     * partitions are returned in the order in which it gives them, and its pager decides where the pages end and what
     * their paging state holds.
     * <p>
     * Its {@link ReadQuery#limits()} are those of {@code range}: the statement decides by them whether it needs a pager,
     * and does not cut the rows itself. An internal statement calls {@link ReadQuery#executeInternal}. The paging state
     * that a client sends can be of another statement, and is then refused with an {@link InvalidRequestException}.
     *
     * @param expression a custom expression of this index, made by {@link #customExpressionFor}
     * @param range the read of the whole ring that the statement would execute without the order
     * @throws InvalidRequestException if the index does not support the statement
     */
    default ReadQuery orderedQuery(RowFilter.CustomExpression expression, PartitionRangeReadQuery range)
    throws InvalidRequestException
    {
        throw new UnsupportedOperationException(getClass().getName() + " does not order rows");
    }

    /**
     * Whether an expression that {@link #ordersRows} gives each row a score, which the function
     * {@code json_index_score} of the indexed column selects. Each row of {@link #orderedQuery} then has a live cell with
     * it, a {@code float}, in the {@link ColumnMetadata#syntheticScoreColumn synthetic column} of the indexed column.
     * The column filter of the statement never has this column: it is not read from the replicas.
     *
     * @param expression a custom expression of this index, made by {@link #customExpressionFor}
     */
    default boolean scoresRows(RowFilter.CustomExpression expression)
    {
        return false;
    }

    /**
     * Counts the rows that match a custom expression without reading them, for a statement that selects only the
     * function {@code json_index_count} of the indexed column. Called by the thread that executes the statement, only
     * if the index evaluates its expressions on rows ({@link #evaluatesCustomExpressions()}).
     *
     * @param expression the only restriction of the statement, made by {@link #customExpressionFor}. It neither
     * {@link #ordersRows} nor yields {@link #partitionKeysFor partition keys}
     * @param range the read of the whole ring that would give the rows
     * @param requestTime of the statement. The index decides for how long it counts
     * @throws InvalidRequestException if the index does not support the statement
     */
    default long countRows(RowFilter.CustomExpression expression, PartitionRangeReadQuery range,
                           ConsistencyLevel consistency, ClientState state, Dispatcher.RequestTime requestTime)
    throws InvalidRequestException
    {
        throw new InvalidRequestException("The index " + getIndexMetadata().name + " does not count rows");
    }

    /**
     * The bound on the rows that the aggregates of a range read with a custom expression of this index may read: on
     * each page of a paged {@code GROUP BY} without {@code OFFSET}, else in the whole statement. Called when the
     * statement is executed, only if the index evaluates its expressions on rows
     * ({@link #evaluatesCustomExpressions()}). Reads of partitions by key are not bounded.
     *
     * @return null when they are not bounded
     */
    @Nullable
    default AggregateBound aggregateBound()
    {
        return null;
    }

    /**
     * The most bytes, in UTF-8, of the value of a custom expression of this index that the audit log writes, where the
     * value is a string literal in the text of a valid statement; it cuts a longer one there. Called each time such a
     * statement is logged. The full query log is not cut, since it is replayed.
     *
     * @return the maximum, 0 or more
     */
    default int loggedExpressionMaxBytes()
    {
        return Integer.MAX_VALUE;
    }

    /**
     * Returns whether this index transforms the indexed column values.
     *
     * @return {@code true} if this index transforms the indexed column values, {@code false} otherwise
     */
    default boolean isAnalyzed()
    {
        return false;
    }

    /**
     * Returns the {@link Analyzer} for this index, if any. If the index doesn't transform the column values,
     * this method will return an empty optional.
     *
     * @return the transforming column value analyzer for the index, if any
     */
    default Optional<Analyzer> getAnalyzer(ByteBuffer queriedValue)
    {
        return Optional.empty();
    }

    /**
     * Class representing a transformation of the indexed values done by the index.
     * </p>
     * This is used by the CQL operators when a filtering expression supported by an index is evaluated outside the
     * index. It can be used to perform the same transformation on values that the index does when indexing. That way,
     * the CQL operator can replicate the index behaviour when filtering results.
     */
    interface Analyzer
    {
        List<ByteBuffer> indexedTokens(ByteBuffer indexedValue);

        List<ByteBuffer> queriedTokens();
    }

    /**
     * Transform an initial RowFilter into the filter that will still need to applied
     * to a set of Rows after the index has performed it's initial scan.
     * Used in ReadCommand#executeLocal to reduce the amount of filtering performed on the
     * results of the index query.
     *
     * @param filter the intial filter belonging to a ReadCommand
     * @return the (hopefully) reduced filter that would still need to be applied after
     *         the index was used to narrow the initial result set
     */
    RowFilter getPostIndexQueryFilter(RowFilter filter);

    /**
     * Return an estimate of the number of results this index is expected to return for any given
     * query that it can be used to answer. Used in conjunction with indexes() and supportsExpression()
     * to determine the most selective index for a given ReadCommand. Additionally, this is also used
     * by StorageProxy.estimateResultsPerRange to calculate the initial concurrency factor for range requests
     *
     * @return the estimated average number of results a Searcher may return for any given query
     */
    long getEstimatedResultRows();

    /**
     * Check if current index is queryable based on the index status.
     *
     * @param status current status of the index
     * @return true if index should be queryable, false if index should be non-queryable
     */
    default boolean isQueryable(Status status)
    {
        return !managesOwnBuildStatus() || status == Status.BUILD_SUCCEEDED || status == Status.UNKNOWN;
    }

    /*
     * Input validation
     */

    /**
     * Called on the coordinator of a client write, before any of it is written, to let the index refuse the write
     * whatever its content, for instance because it is overloaded. A conditional write calls it once, before its
     * Paxos round and whether or not its condition holds; the updates of that round are only
     * {@linkplain #validate(PartitionUpdate, ClientState, long) validated}. Any other write calls it for each update,
     * before its validation. Also called for the statements that a node runs internally. Not called for hints, batchlog
     * replay, repair, streams or the commits of Paxos. It must not block. The default admits every write.
     *
     * @param key the partition key of the write
     * @param state state related to the client connection
     * @throws OverloadedException if the client must back off and try again later
     */
    default void admitWrite(DecoratedKey key, ClientState state) throws OverloadedException
    {
    }

    /**
     * Called at write time to ensure that values present in the update
     * are valid according to the rules of all registered indexes which
     * will process it. The partition key as well as the clustering and
     * cell values for each row in the update may be checked by index
     * implementations
     * 
     * @param update PartitionUpdate containing the values to be validated by registered Index implementations
     * @param state state related to the client connection
     */
    public void validate(PartitionUpdate update, ClientState state) throws InvalidRequestException;

    /**
     * Like {@link #validate(PartitionUpdate, ClientState)}, for an update of a request that must be answered by a
     * deadline: an index that waits while it validates waits at most until then. Every update of one statement or
     * batch gets the same deadline. The default ignores the deadline.
     *
     * @param deadlineNanos the time, as {@link org.apache.cassandra.utils.Clock.Global#nanoTime()} gives it, after
     * which the client no longer waits for the request; for an LWT, the deadline of its Paxos round, which with Paxos
     * v2 starts when the round starts, not when the request arrived
     */
    default void validate(PartitionUpdate update, ClientState state, long deadlineNanos) throws InvalidRequestException
    {
        validate(update, state);
    }

    /**
     * Called by {@code CREATE MATERIALIZED VIEW} for every index of the base table, before the columns and the
     * {@code WHERE} clause of the view are checked. The index throws if it does not admit a view. Not called when the
     * view exists already.
     * <p>
     * It runs on the coordinator of the statement while the schema is being changed, under the lock of the schema: it
     * must not block, for example to wait for another node or a query, nor change the schema. A schema handler may apply
     * a statement more than once, so it must have no side effects other than warnings, given through
     * {@link org.apache.cassandra.service.ClientWarn}, which may then be repeated. A {@code RequestValidationException}
     * reaches the client as it is, an unexpected exception as a server error.
     * <p>
     * Not called when the table is not open on the node that runs the statement, as outside daemon mode: the change is
     * then accepted. Two statements that run at once on two nodes do not see each other either, so an index cannot
     * rely on this method alone.
     *
     * @param table the metadata of the base table
     */
    default void validateCreateView(TableMetadata table) throws InvalidRequestException
    {
    }

    /**
     * Called by {@code ALTER TABLE ... WITH}, whatever the options it changes, for every index of the table, once the
     * new metadata is built. The index throws if it does not admit the change. It must compare the two: a table that
     * already breaks a rule must still accept a change of its other options. {@code validateOptions} is not called for
     * this statement, so a rule on the options of the table, such as its memtable or its compression, is checked here.
     * The other forms of {@code ALTER TABLE} do not call this method.
     * <p>
     * It runs under the conditions of {@link #validateCreateView}, and is not called when the table is not open.
     *
     * @param current the metadata of the table before the change
     * @param updated the metadata of the table after the change
     */
    default void validateAlterTable(TableMetadata current, TableMetadata updated) throws InvalidRequestException
    {
    }

    /**
     * Whether this index reports a pressure ({@link #reportedPressure}) and receives those of the replicas
     * ({@link #onReplicaPressure}). Off by default, and cached by the index manager when the index is registered, so
     * that a node none of whose indexes reports pays one volatile read per write and per answer, and nothing more.
     * Neither method is called on an index that answers {@code false}.
     */
    default boolean reportsPressure()
    {
        return false;
    }

    /**
     * The pressure to report to the coordinator of a write, when {@link #reportsPressure} is true. Called on a
     * replica, on the mutation stage and concurrently, possibly while the index is being dropped, after an update was
     * applied and before its answer is sent: the pressure travels in the answer and reaches {@link #onReplicaPressure}
     * on the coordinator. Called for each update, so it must be cheap and must not block.
     * <p>
     * It is called for the updates that {@code MutationVerbHandler} applies (client writes, batchlog replays,
     * forwarded mutations, materialized view updates sent to paired replicas, and the commits of the second variant of
     * Paxos to other datacenters, {@code PAXOS2_COMMIT_REMOTE_REQ}) and for the commits of Paxos, the missing commit
     * that a prepare refresh applies included, which may have been applied before. It is not called for hints, read
     * repair, counter writes (the answer of the leader of a counter write carries nothing) or a write that the
     * coordinator applies locally. The answer is not sent to a node older than version 4.0.
     * <p>
     * The slice is written with the partitioner of the table: a slice of another kind of token is dropped, as is a
     * negative percent. If this method throws, the error is logged and the answer goes without the pressure of this
     * index; the other indexes are not affected.
     *
     * @param update the update that was applied
     * @return the pressure on the slice of the update, or {@code null} if it is too low to be reported and the index
     * serves the slice
     */
    @Nullable
    default ReportedPressure reportedPressure(PartitionUpdate update)
    {
        return null;
    }

    /**
     * Called on a coordinator, when {@link #reportsPressure} is true, for each pressure that the answer of a replica
     * carries for the table of this index, so that {@link #admitWrite(DecoratedKey, ClientState)} can refuse the next
     * writes before they are sent. Every index of the table that reports pressure receives every pressure reported for
     * the table, by any index of the replica. Called on the response stage, concurrently, before the callback of the
     * answer and possibly after the write has ended; it must not block. If it throws, the error is logged, and the other
     * indexes and the callback are not affected.
     *
     * @param replica the replica that reported the pressure
     * @param pressure the reported pressure
     */
    default void onReplicaPressure(InetAddressAndPort replica, ReportedPressure pressure)
    {
    }

    /**
     * Returns the SSTable-attached {@link Component}s created by this index.
     *
     * @return the SSTable components created by this index
     */
    default Set<Component> getComponents()
    {
        return Collections.emptySet();
    }


    /**
     * When a secondary index is created on a column for a table with e.g. TWCS strategy,
     * when this table contains SSTables which are evaluated as fully expired upon compaction,
     * they are by default filtered out as they can be dropped in their entirety. However, once dropped like that,
     * the index implementation is not notified about this fact via IndexGCTransaction as compaction on
     * non-fully expired tables would do. This in turn means that custom index will never know that some data have
     * been removed hence data custom index implementation is responsible for will grow beyond any limit.
     *
     * Override this method and return false in index implementation only in case you do not want to be notified about
     * dropped fully-expired data. This will eventually mean that {@link Indexer#removeRow(Row)} will not be called
     * for rows contained in fully expired table. Return true if you do want to be notified about that fact.
     *
     * This method returns true by default.
     *
     * @return true when fully expired tables should be included in compaction process, false otherwise.
     */
    public default boolean notifyIndexerAboutRowsInFullyExpiredSSTables()
    {
        return true;
    }

    /*
     * Update processing
     */

    /**
     * An opaque handle returned by {@link #prepareWrite}, carried by the write context of the enclosing mutation
     * and taken back by the index in {@link #indexerFor} ({@link CassandraWriteContext#takePreparedWrite}) for
     * the same partition update, so an index can carry state from before the write is persisted to the moment
     * its rows are applied. Cassandra only calls {@link #writeContextClosed} on it.
     */
    interface PreparedWrite
    {
        /**
         * Called when the write context of the mutation is closed, for a handle that the index took back with
         * {@link CassandraWriteContext#takePreparedWrite}; one that it did not take goes to {@link #abortWrite}. A
         * write whose {@link Indexer#completed} was not called by then counts as failed, as after
         * {@code completed(false)}. Runs on the mutation thread. Must not throw nor block.
         */
        default void writeContextClosed()
        {
        }
    }

    /**
     * Whether this index wants {@link #prepareWrite} called. Off by default, and cached by the index manager
     * when the index is registered, so that a table whose indexes do not use the hook pays nothing for it on
     * the write path -- no call, no allocation. An index that overrides {@link #prepareWrite} must override
     * this to return {@code true}, or it is never called.
     */
    default boolean preparesWrites()
    {
        return false;
    }

    /**
     * Gives the index a look at a partition update BEFORE it is persisted anywhere on this replica: before the
     * mutation is appended to the commit log, and before it reaches the memtable (where
     * {@link #indexerFor} and the resulting {@link Indexer} callbacks observe it).
     * <p>
     * The one guarantee this ordering provides, and the reason the hook exists: if the process dies at any
     * point after this method returns, either the write never made it to the commit log or, if it did and is
     * replayed at the next startup, the index has already been told about it. An index that keeps its own
     * write-ahead record of in-flight updates can therefore record the update here and treat the commit log
     * replay as already covered, instead of having to detect and track replayed rows. Nothing has been fsync'd
     * when this runs; an index that needs its own record durable before Cassandra's must arrange that itself,
     * off the mutation thread.
     * <p>
     * Called, when {@link #preparesWrites} is true, for every update applied on the write path -- client writes,
     * hints, read repair, batchlog replay, paxos commits, and the commit log replay itself -- with the
     * {@link WriteOptions} the mutation is applied with, so an index can tell those apart (a replayed mutation,
     * {@link WriteOptions#FOR_COMMITLOG_REPLAY}, was already prepared when it was first written). Not called for
     * updates that skip indexing, nor while the index is not writable. The writability test is the one
     * {@link #indexerFor} is later gated by, but it is evaluated twice, at each end of the write: an index that
     * becomes writable in between is asked for an {@link Indexer} it was not prepared for, and its
     * {@link CassandraWriteContext#takePreparedWrite} then returns null. An index must accept an Indexer with no
     * handle; it can rely on every handle it did return reaching exactly one of the two outcomes below.
     * <p>
     * Runs on the mutation thread, before the write, while the keyspace's write order group is held: it must be
     * fast, and it must not wait on anything the write path itself produces (a flush barrier, an fsync of this
     * mutation). A thrown exception fails the write before anything is persisted; the handles other indexes
     * returned for the same mutation are then {@linkplain #abortWrite aborted}. The default does nothing and
     * returns {@code null}.
     * <p>
     * The handle returned here travels in the mutation's {@link CassandraWriteContext}, from which the index takes
     * it back in {@link #indexerFor} with {@link CassandraWriteContext#takePreparedWrite}. It is handed to exactly
     * one of those two outcomes: taken there, or {@linkplain #abortWrite aborted} because the update is never
     * applied to this index -- never both, never neither.
     *
     * @param update the partition update about to be written
     * @param options the options the enclosing mutation is applied with
     * @param origin where the enclosing mutation came from (never null on this path)
     * @return a handle the index will take back from the write context when the update is applied, or
     * {@code null} if the index has nothing to carry over
     */
    default PreparedWrite prepareWrite(PartitionUpdate update, WriteOptions options, WriteOrigin origin)
    {
        return null;
    }

    /**
     * Tells the index that a handle {@link #prepareWrite} returned was NOT taken back in {@link #indexerFor}:
     * the write failed between the two (another index's {@code prepareWrite} threw, the commit log append
     * failed, the memtable apply of an earlier update of the same mutation failed), the update was dropped
     * because its table no longer exists, the index is no longer writable so it was not asked for an indexer,
     * or the index's own {@code indexerFor} simply did not take it. Whatever {@code prepareWrite} recorded for
     * the update should be undone: as far as this replica is concerned the write never happened. Runs on the
     * mutation thread when the write context is closed. The default does nothing.
     *
     * @param prepared the handle {@link #prepareWrite} returned, never null
     */
    default void abortWrite(PreparedWrite prepared)
    {
    }

    /**
     * Creates a new {@code Indexer} object for updates to a given partition.
     *
     * @param key key of the partition being modified
     * @param columns the regular and static columns the created indexer will have to deal with.
     * This can be empty as an update might only contain partition, range and row deletions, but
     * the indexer is guaranteed to not get any cells for a column that is not part of {@code columns}.
     * @param nowInSec current time of the update operation
     * @param ctx WriteContext spanning the update operation. On the write path it is the
     *            {@link CassandraWriteContext} of the enclosing mutation, carrying what {@link #prepareWrite}
     *            returned for this update: an index that prepares writes takes its handle back with
     *            {@link CassandraWriteContext#takePreparedWrite}.
     * @param transactionType indicates what kind of update is being performed on the base data
     *                        i.e. a write time insert/update/delete or the result of compaction
     * @param memtable current memtable that the write goes into. It's to make sure memtable and index memtable
     *                 are in sync.
     * @return the newly created indexer or {@code null} if the index is not interested by the update
     * (this could be because the index doesn't care about that particular partition, doesn't care about
     * that type of transaction, ...).
     */
    public Indexer indexerFor(DecoratedKey key,
                              RegularAndStaticColumns columns,
                              long nowInSec,
                              WriteContext ctx,
                              IndexTransaction.Type transactionType,
                              Memtable memtable);

    /**
     * Listener for processing events emitted during a single partition update.
     * Instances of this are responsible for applying modifications to the index in response to a single update
     * operation on a particular partition of the base table.
     * </p>
     * That update may be generated by the normal write path, by iterating SSTables during streaming operations or when
     * building or rebuilding an index from source. Updates also occur during compaction when multiple versions of a
     * source partition from different SSTables are merged.
     * </p>
     * Implementations should not make assumptions about resolution or filtering of the partition update being
     * processed. That is to say that it is possible for an Indexer instance to receive notification of a
     * PartitionDelete or RangeTombstones which shadow a Row it then receives via insertRow/updateRow.
     * </p>
     * It is important to note that the only ordering guarantee made for the methods here is that the first call will
     * be to begin() and the last call to finish(). The other methods may be called to process update events in any
     * order. This can also include duplicate calls, in cases where a memtable partition is under contention from
     * several updates. In that scenario, the same set of events may be delivered to the Indexer as memtable update
     * which failed due to contention is re-applied.
     */
    interface Indexer
    {
        /**
         * Notification of the start of a partition update.
         * This event always occurs before any other during the update.
         */
        default void begin() {}

        /**
         * Notification of a top level partition delete.
         */
        default void partitionDelete(DeletionTime deletionTime) {}

        /**
         * Notification of a RangeTombstone.
         * An update of a single partition may contain multiple RangeTombstones,
         * and a notification will be passed for each of them.
         */
        default void rangeTombstone(RangeTombstone tombstone) {}

        /**
         * Notification that a new row was inserted into the Memtable holding the partition.
         * This only implies that the inserted row was not already present in the Memtable,
         * it *does not* guarantee that the row does not exist in an SSTable, potentially with
         * additional column data.
         *
         * @param row the Row being inserted into the base table's Memtable.
         */
        default void insertRow(Row row) {}

        /**
         * Notification of a modification to a row in the base table's Memtable.
         * This is allow an Index implementation to clean up entries for base data which is
         * never flushed to disk (and so will not be purged during compaction).
         * It's important to note that the old and new rows supplied here may not represent
         * the totality of the data for the Row with this particular Clustering. There may be
         * additional column data in SSTables which is not present in either the old or new row,
         * so implementations should be aware of that.
         * The supplied rows contain only column data which has actually been updated.
         * oldRowData contains only the columns which have been removed from the Row's
         * representation in the Memtable, while newRowData includes only new columns
         * which were not previously present. Any column data which is unchanged by
         * the update is not included.
         *
         * @param oldRowData data that was present in existing row and which has been removed from
         *                   the base table's Memtable
         * @param newRowData data that was not present in the existing row and is being inserted
         *                   into the base table's Memtable
         */
        default void updateRow(Row oldRowData, Row newRowData) {}

        /**
         * Notification that a row was removed from the partition.
         * Note that this is only called as part of either a compaction or a cleanup.
         * This context is indicated by the TransactionType supplied to the indexerFor method.
         * </p>
         * As with updateRow, it cannot be guaranteed that all data belonging to the Clustering
         * of the supplied Row has been removed (although in the case of a cleanup, that is the
         * ultimate intention).
         * There may be data for the same row in other SSTables, so in this case Indexer implementations
         * should *not* assume that all traces of the row have been removed. In particular,
         * it is not safe to assert that all values associated with the Row's Clustering
         * have been deleted, so implementations which index primary key columns should not
         * purge those entries from their indexes.
         *
         * @param row data being removed from the base table
         */
        default void removeRow(Row row) {}

        /**
         * Notification of the end of the partition update.
         * This event always occurs after all others for the particular update.
         */
        default void finish() {}

        /**
         * Notification of the outcome of an update on the write path, once per indexer, after the put in the memtable
         * returned or threw. Unlike the other notifications it also comes after a failure, possibly before
         * {@link #begin()}: the put had then not started, so the memtable does not hold the update.
         * </p>
         * Runs on the mutation thread, inside the write order group, before the write context is closed. Must not throw
         * nor block, except that at commit log replay it may wait for room in the index's own queue. The write order
         * group is still open then, and its barrier is shared by every table, so the threads that free that room must
         * never wait for a flush, for memtable space or for anything that needs a write barrier.
         *
         * @param success true if the put returned normally; false if the put threw; the memtable may or may not hold
         *                the update
         */
        default void completed(boolean success) {}
    }

    /*
     * Querying
     */

    /**
     * Used to validate the various parameters of a supplied {@code}ReadCommand{@code},
     * this is called prior to execution.
     * </p>
     * Custom index implementations should perform any validation of query expressions here and throw a meaningful
     * InvalidRequestException when any expression or other parameter is invalid.
     *
     * @param command a ReadCommand whose parameters are to be verified
     * @throws InvalidRequestException if the details of the command fail to meet the
     *         index's validation rules
     */
    default void validate(ReadCommand command) throws InvalidRequestException
    {
    }

    /**
     * Tells whether this index supports replica fitering protection or not.
     * </p>
     * Replica filtering protection might need to run the query row filter in the coordinator to detect stale results.
     * An index implementation will be compatible with this protection mechanism if it returns the same results for the
     * row filter as CQL will return with {@code ALLOW FILTERING} and without using the index. This means that index
     * implementations using custom query syntax or applying transformations to the indexed data won't support it.
     * See CASSANDRA-8272 for further details.
     *
     * @param rowFilter rowFilter of query to decide if it supports replica filtering protection or not
     * @return true if this index supports replica filtering protection, false otherwise
     */
    default boolean supportsReplicaFilteringProtection(RowFilter rowFilter)
    {
        return true;
    }

    /**
     * Factory method for query time search helper.
     *
     * @param command the read command being executed
     * @return a Searcher with which to perform the supplied command
     */
    Searcher searcherFor(ReadCommand command);

    /**
     * Performs the actual index lookup during execution of a ReadCommand.
     * An instance performs its query according to the RowFilter.Expression it was created for (see searcherFor)
     * An Expression is a predicate of the form [column] [operator] [value].
     */
    interface Searcher
    {
        /**
         * Returns the {@link ReadCommand} for which this searcher has been created.
         *
         * @return the base read command
         */
        ReadCommand command();

        /**
         * @param executionController the collection of OpOrder.Groups which the ReadCommand is being performed under.
         * @return partitions from the base table matching the criteria of the search.
         */
        UnfilteredPartitionIterator search(ReadExecutionController executionController);

        /**
         * Returns a supplier for the custom {@link Monitorable.ExecutionInfo} for this query, to be used by
         * {@link ReadCommand#executionInfo()} at the end of the query to collect details about the query execution in
         * case it is considered too slow.
         *
         * @return a supplier for the execution info for this query, or {@code null} if no custom execution info is available
         */
        @Nullable
        default Supplier<Monitorable.ExecutionInfo> monitorableExecutionInfo()
        {
            return null;
        }
    }

    /**
     * Class providing grouped operations for indexes that communicate with each other.
     * </p>
     * Index implementations should provide a {@code Group} implementation calling to
     * {@link IndexRegistry#registerIndex(Index, Key, Supplier)}
     * at {@link #register(IndexRegistry)} method and provide {@code groupKey} calling to
     * {@link IndexRegistry#unregisterIndex(Index, Key)} during index unregistering
     * at {@link #unregister(IndexRegistry)} method
     */
    interface Group
    {
        /**
         * Group key is used to uniquely identify a {@link Group} within a table
         */
        class Key
        {
            private final Object object;

            public Key(Object object)
            {
                this.object = object;
            }

            @Override
            public boolean equals(Object o)
            {
                if (this == o) return true;
                if (o == null || getClass() != o.getClass()) return false;
                Key key = (Key) o;
                return Objects.equals(object, key.object);
            }

            @Override
            public int hashCode()
            {
                return Objects.hash(object);
            }
        }

        /**
         * Returns the indexes that are members of this group.
         *
         * @return the indexes that are members of this group
         */
        Set<? extends Index> getIndexes();

        /**
         * Adds the specified {@link Index} as a member of this group.
         *
         * @param index the index to be added
         */
        default void addIndex(Index index)
        {}

        /**
         * Removes the specified {@link Index} from the members of this group.
         *
         * @param index the index to be removed
         */
        default void removeIndex(Index index)
        {}

        /**
         * Returns if this group contains the specified {@link Index}.
         *
         * @param index the index to be removed
         * @return {@code true} if this group contains {@code index}, {@code false} otherwise
         */
        boolean containsIndex(Index index);

        /**
         * Returns whether this group can only ever contain a single index.
         *
         * @return {@code true} if this group only contains a single index, {@code false} otherwise
         */
        default boolean isSingleton()
        {
            return true;
        }

        /**
         * Creates an new {@code Indexer} object for updates to a given partition.
         *
         * @param indexSelector a predicate selecting the targeted members
         * @param key key of the partition being modified
         * @param columns the regular and static columns the created indexer will have to deal with.
         * This can be empty as an update might only contain partition, range and row deletions, but
         * the indexer is guaranteed to not get any cells for a column that is not part of {@code columns}.
         * @param nowInSec current time of the update operation
         * @param ctx WriteContext spanning the update operation
         * @param transactionType indicates what kind of update is being performed on the base data
         *                        i.e. a write time insert/update/delete or the result of compaction
         * @param memtable the {@link Memtable} to which the updates are being applied or {@code null}
         *                 if the source of the updates is an existing {@link SSTable}
         *
         * @return the newly created indexer or {@code null} if the index is not interested by the update
         * (this could be because the index doesn't care about that particular partition, doesn't care about
         * that type of transaction, ...).
         */
        Indexer indexerFor(Predicate<Index> indexSelector,
                           DecoratedKey key,
                           RegularAndStaticColumns columns,
                           long nowInSec,
                           WriteContext ctx,
                           IndexTransaction.Type transactionType,
                           Memtable memtable);

        /**
         * Returns a new {@link QueryPlan} for the specified {@link RowFilter}, or {@code null} if none of the indexes in
         * this group supports the expression in the row filter.
         * <p>
         * It is also called while a read command is deserialized: it must not parse the value of a custom expression,
         * and the {@linkplain RowFilter.CustomExpression#getTargetIndex() target index} of a custom expression read
         * from a message is {@code null} when this node does not know it.
         *
         * @param rowFilter a row filter
         * @return a new query plan for the specified {@link RowFilter} if it's supported, {@code null} otherwise
         */
        @Nullable
        QueryPlan queryPlanFor(RowFilter rowFilter);

        /**
         * Same as {@link #queryPlanFor(RowFilter)}, for a group whose answer depends on whether the query reads a
         * single partition. Called when a read command is created and when it is deserialized.
         * <p>
         * A group that returns null for a single-partition read lets the replicas filter the rows with the row filter:
         * its indexes must evaluate their custom expressions (see {@link Index#evaluatesCustomExpressions()}), and a
         * query whose hints include one of them is refused.
         *
         * @param filter a row filter
         * @param singlePartition whether the plan is for a single-partition read
         * @return a new query plan for the specified {@link RowFilter} if it's supported, {@code null} otherwise
         */
        @Nullable
        default QueryPlan queryPlanFor(RowFilter filter, boolean singlePartition)
        {
            return queryPlanFor(filter);
        }

        /**
         * Get flush observer to observe partition/cell events generated by flushing SSTable (memtable flush or compaction).
         *
         * @param descriptor    The descriptor of the sstable observer is requested for.
         * @param tracker       The {@link LifecycleNewTracker} associated with the SSTable being written
         * @param tableMetadata The immutable metadata of the table at the moment the SSTable is flushed
         * @param keyCount      The estimated number of keys in the sstable being flushed
         * @return SSTable flush observer.
         */
        SSTableFlushObserver getFlushObserver(Descriptor descriptor, LifecycleNewTracker tracker, TableMetadata tableMetadata, long keyCount);

        /**
         * @param type index transaction type
         * @return true if index will be able to handle given index transaction type
         */
        default boolean handles(IndexTransaction.Type type)
        {
            return true;
        }

        /**
         * Called when the table associated with this group has been invalidated or all indexes in the group are removed.
         * Implementations should dispose of any resources tied to the lifecycle of the {@link Group}.
         */
        default void invalidate() { }

        /**
         * Called when the table associated with this group has been unloaded. Implementations
         * should dispose of any resources tied to the lifecycle of the {@link Group} without removing index files.
         */
        default void unload() { }

        /**
         * Returns the set of sstable-attached components that this group will create for a newly flushed sstable.
         * </p>
         * Note that the result of this method is only valid for newly flushed/written sstables as the components
         * returned will assume a version of {@link Version#current(String)} and a generation of 0. SSTables for which
         * some index have been rebuild may have index components that do not match what this method return in
         * particular.
         */
        Set<Component> componentsForNewSSTable();

        /**
         * Return the set of sstable-attached components belonging to the group that are currently "active" for the
         * provided sstable.
         * <p>
         * The "active" components are the components that are currently in use, meaning that if a given component
         * of the sstable exists with multiple versions or generation on disk, only the most recent version/generation
         * is the active one.
         *
         * @param sstable the sstable to get components for.
         * @return the set of the sstable-attached components of the provided sstable for this group.
         */
        Set<Component> activeComponents(SSTableReader sstable);

        /**
         * @return true if this index group is capable of supporting multiple contains restrictions, false otherwise
         */
        default boolean supportsMultipleContains()
        {
            return false;
        }

        /**
         * @return true is this index group supports disjunction queries of "a = 1 OR a = 2" or "a IN (1, 2)"
         */
        default boolean supportsDisjunction()
        {
            return false;
        }

        /**
         * Validates all indexes in the group against the specified SSTables.
         *
         * @param sstables SSTables for which indexes in the group should be built
         * @param throwOnIncomplete whether to throw an error if any index in the group is incomplete
         * @param validateChecksum whether checksum will be tested as part of the validation
         *
         * @return true if all indexes in the group are complete and valid
         *         false if any index is incomplete and {@code throwOnIncomplete} is false
         *
         * @throws IllegalStateException if {@code throwOnIncomplete} is true and any index in the group is incomplete
         * @throws UncheckedIOException if there is a problem validating any on-disk component of an index in the group
         */
        default boolean validateSSTableAttachedIndexes(Collection<SSTableReader> sstables, boolean throwOnIncomplete, boolean validateChecksum)
        {
            return true;
        }

        /**
         * Whether this index group supports sharding when flushing memtables, e.g. level 0 of UCS.
         * @return true iff all indexes in the group support L0 sharding.
         */
        default boolean supportsL0Shards()
        {
            return true;
        }

        /**
         * @return whether the table tells this group of the transactions that add or remove its sstables, through
         * {@link #onSSTablesCommitting} and {@link #onTransactionAborted}; the table reads it when an index of the
         * group is registered or the group is removed, and the answer must never change during the life of the group
         */
        default boolean observesSSTableTransactions()
        {
            return false;
        }

        /**
         * Called, if {@link #observesSSTableTransactions}, just before a transaction that adds or removes sstables of
         * the table commits: for a flush, a compaction or another rewrite, a stream, an import and the removal of
         * sstables by a truncate, a drop of the table or the removal of the sstables of a directory that could not be
         * read. The new sstables of a flush, a stream or an import are not in the tracker of the table yet, and the
         * sstables that a removal drops have left its live set. A flush passes its memtable, which is still among the
         * flushing memtables of the tracker, and no inputs; it calls this method also when it wrote no sstable, but not
         * for a clean memtable or a truncate. For a flush the call runs on a flush thread that every table of the node
         * shares, before the memory of the memtable and its commit log segments are released: it must be bounded, and
         * must never wait for a flush or for memtable space, which with a single flush writer never comes. The call of
         * a truncate runs while the compactions of the table are stopped, and must not wait for one; the call of a drop
         * of the table runs inside the update of the schema, and must not wait for a change or a read of the schema. A
         * rewrite has already made its outputs live, marked as compacting, and removed its inputs from the live set,
         * which keep their compacting mark. A transaction that only replaces readers of the same sstables, as early
         * open and index summary redistribution do, does not call this method, and neither does a process whose tracker
         * has no table or no memtables. The readers are valid only during the call: keep their identity, not the
         * readers.
         * <p>
         * If the transaction fails after this call, {@link #onTransactionAborted} follows; an import has no
         * transaction, so the id is only that of this call and of the abort that follows when it fails, and a removal
         * reports an abort only when it put the sstables back in the live set. An abort can be reported for a
         * transaction whose COMMIT record became durable before the commit of its log failed, for a flush or a stream
         * that fails after its transaction committed but before its sstables reached the tracker, and for an import,
         * whose files stay in the directory of the table; after a restart, the live sstables tell which side won. A
         * flush, a stream or an import whose sstables reached the tracker reports no abort, even if it fails later. A
         * failure of this method is logged and does not fail the transaction, assertion errors included; only an
         * {@link OutOfMemoryError} does. The other failures are handed to
         * {@link org.apache.cassandra.utils.JVMStabilityInspector}, with the disk failure policy, once every group has
         * been told of the event and before the transaction goes on: a removal of unreadable sstables that a failure
         * leads to then tells the groups as any removal, and no group is called again on the same thread, by this
         * method or by the tracker, while it is in a call. A group must therefore throw its failures, not hand them to
         * {@code JVMStabilityInspector} during the call nor on a thread that the call waits for; a call that leads back
         * into this method on the same thread is logged as an error. The method never runs on an interrupted thread: an
         * interrupt from before the call is set again right after the groups, so the transaction goes on as on a table
         * without observers, and an interrupt that arrives during the call, set by this method or by another thread, or
         * that is in the chain of its failure, is dropped with a warning, and one that arrives while its failure is
         * handled stays set during the handling and is dropped after it; nobody interrupts these threads to cancel the
         * transaction (only the stop of the node or of a task that the transaction is not part of interrupts some, and
         * the transaction then completes), and a group that wants to stop work of its own needs its own means. A group
         * can be told of a transaction that began before its first index was registered.
         *
         * @param transactionId the id of the transaction
         * @param operation the type of the operation
         * @param stream the stream operation, or {@code null} if the sstables do not come from a stream
         * @param inputs the sstables that the transaction removes
         * @param outputs the sstables that the transaction adds
         * @param memtable the flushed memtable, or {@code null} if this is not a flush
         */
        default void onSSTablesCommitting(TimeUUID transactionId,
                                          OperationType operation,
                                          @Nullable StreamOperation stream,
                                          Collection<SSTableReader> inputs,
                                          Collection<SSTableReader> outputs,
                                          @Nullable Memtable memtable)
        {
        }

        /**
         * Called when a transaction aborts, or an import fails, after {@link #onSSTablesCommitting}. A group registered
         * in between is told of an abort it was never told of the commit of, and must ignore it. A failure of this
         * method is handled as one of {@link #onSSTablesCommitting}, and does not stop the abort.
         *
         * @param transactionId the id of the transaction
         */
        default void onTransactionAborted(TimeUUID transactionId)
        {
        }

        /**
         * Called after a successful cleanup of the table, also when no sstable had anything to clean up.
         *
         * @param keptRanges the ranges that the node keeps, as they were when the cleanup started
         */
        default void onCleanup(Collection<Range<Token>> keptRanges)
        {
        }

        /**
         * Whether the indexes of this group must be told of the rows that a compaction merges or drops, through the
         * indexers of {@link #indexerFor}. A compaction may use cursors instead of iterators only for a table whose
         * groups all answer false.
         *
         * @return true if the compactions of the table must notify this group
         */
        default boolean requiresCompactionCallbacks()
        {
            return true;
        }

        /**
         * Starts a snapshot of the indexes of this group. Called before the sstables of a snapshot are selected, so
         * that the index is never ahead of them, and only when the snapshot was asked to include the index files.
         *
         * @param tag the name of the snapshot
         * @return a handle on the snapshot, which the caller closes, or {@code null} if the group has nothing to add
         */
        @Nullable
        default IndexSnapshot beginSnapshot(String tag)
        {
            return null;
        }
    }

    /**
     * A snapshot of the indexes of a {@link Group}, in progress.
     */
    interface IndexSnapshot extends AutoCloseable
    {
        /**
         * Links the index files into the snapshot. Called after the sstables were linked.
         *
         * @param linked the sstables in the snapshot
         * @return the snapshot directories to register, so that they are cleared with the snapshot
         */
        Collection<File> complete(Collection<SSTableReader> linked) throws IOException;

        /**
         * Releases what {@link Group#beginSnapshot} pinned. Called in every case, also after a failure.
         */
        @Override
        void close();
    }

    /**
     * How close an index is to refusing the writes of a slice of the ring, as reported by a replica to the coordinators
     * that write to it.
     */
    final class ReportedPressure
    {
        /** The token slice the pressure is about. */
        public final Range<Token> slice;

        /** The load of the index, in percent of the load at which it is full. It can pass 100. */
        public final int percent;

        /**
         * Whether the replica asks the coordinators to refuse the writes of the slice for it alone, however the other
         * replicas are. What an index does with it is its own matter, as with the percent.
         */
        public final boolean refuseForThisReplica;

        /**
         * Whether the replica answers the queries of the index for the slice. False while its index lacks rows of the
         * slice and answers for others, which the status of the index does not tell.
         */
        public final boolean servesReads;

        public ReportedPressure(Range<Token> slice, int percent)
        {
            this(slice, percent, false);
        }

        public ReportedPressure(Range<Token> slice, int percent, boolean refuseForThisReplica)
        {
            this(slice, percent, refuseForThisReplica, true);
        }

        public ReportedPressure(Range<Token> slice, int percent, boolean refuseForThisReplica, boolean servesReads)
        {
            this.slice = slice;
            this.percent = percent;
            this.refuseForThisReplica = refuseForThisReplica;
            this.servesReads = servesReads;
        }
    }

    /**
     * How many rows the aggregates of a statement may read, and what the statement answers beyond.
     */
    final class AggregateBound
    {
        public final int maxRows;
        public final String messageBeyond;

        /**
         * @param maxRows at least 1
         * @param messageBeyond the message of the {@link InvalidRequestException} of a statement that reads more
         */
        public AggregateBound(int maxRows, String messageBeyond)
        {
            if (maxRows < 1)
                throw new IllegalArgumentException("The aggregates of a statement must be able to read a row, not " +
                                                   maxRows);
            this.maxRows = maxRows;
            this.messageBeyond = Objects.requireNonNull(messageBeyond);
        }
    }

    /**
     * The space, shared by all the statements of the node, from which a coordinator reserves the rows it holds while it
     * merges the answers of replicas. There is one object per node, called by many threads. Amounts are in bytes. No
     * method waits, or throws for lack of space.
     */
    interface RowSpace
    {
        /**
         * Reserves between {@code min} and {@code wanted} bytes: {@code wanted}, or all that is free if that is less.
         * Reserves nothing when less than {@code min} is free. Test and reservation are one atomic step.
         *
         * @param min the least amount to reserve, positive
         * @param wanted the amount to reserve if it is free, at least {@code min}
         * @return the amount reserved, or 0
         */
        long reserveUpTo(long min, long wanted);

        /**
         * Reserves an amount whatever is free. The total may then pass the size of the space, and {@link #reserveUpTo}
         * returns 0 until enough is released.
         *
         * @param bytes the amount to reserve, not negative
         */
        void reserveAnyway(long bytes);

        /**
         * Gives back an amount reserved by either method. A statement never releases more than it reserved.
         *
         * @param bytes the amount to release, not negative
         */
        void release(long bytes);

        /**
         * The most that one statement may reserve through {@link #reserveUpTo}. The space does not know the statements:
         * the caller keeps the sum of its own reservations.
         */
        long maxPerStatement();

        /**
         * For how long a statement may repeat its first reservation before it fails. The value can change at runtime,
         * so it is read for each statement.
         */
        long maxWaitNanos();

        /**
         * The name of the space for operators, such as the setting that sizes it, named in the error of a statement
         * whose first reservation fails.
         */
        String name();
    }

    /**
     * Specifies a set of compatible indexes to be used with a query according to its {@link RowFilter}, ignoring data
     * ranges, limits, etc. All the indexes in it should belong to the same {@link Group}.
     * <p>
     * It's created by {@link Group#queryPlanFor} from the {@link RowFilter} that is common to all the subcommands of a
     * user query's {@link ReadCommand}, so it can be reused by those subcommands along the cluster nodes. The
     * {@link #searcherFor(ReadCommand)} method provides the {@link Searcher} object to read the index for each
     * particular (sub)command.
     */
    interface QueryPlan extends Comparable<QueryPlan>
    {
        /**
         * Returns the indexes selected by this query plan, all of them belonging to the same {@link Group}.
         * It should never be empty.
         *
         * @return the indexes selected by this query plan, which is never empty
         */
        Set<Index> getIndexes();

        /**
         * Returns the first index in this plan.
         *
         * @return the first index
         */
        @Nonnull
        default Index getFirst()
        {
            return getIndexes().iterator().next();
        }

        /**
         * Return an estimate of the number of results this plan is expected to return for any given {@link ReadCommand}
         * that it can be used to answer. Used by
         * {@link SecondaryIndexManager#getBestIndexQueryPlanFor(RowFilter, boolean)} to determine the {@link Group}
         * with the most selective plan for a given {@link RowFilter}.
         * Additionally, this is also used by StorageProxy.estimateResultsPerRange to calculate the initial concurrency
         * factor for range requests.
         * </p>
         * Please note that some index implementations (SAI) will always return -1 for that method to
         * prioritize themselves. Third party implementations can also return similar fixed values. See CNDB-14764 for
         * details.
         *
         * @return the estimated average number of results a Searcher may return for any given command
         */
        default long getEstimatedResultRows()
        {
            // CQL only supports AND expressions, so the estimated number of results for multiple indexes will be the
            // lowest of the estimates for each index
            return getIndexes().stream()
                               .mapToLong(Index::getEstimatedResultRows)
                               .min()
                               .orElseThrow(AssertionError::new); // registered groups are never empty
        }

        /**
         * Used to determine whether to estimate initial concurrency during remote range reads. Default is true, each
         * implementation must override this method if they choose a different strategy.
         *
         * @return true if the {@link QueryPlan} should estimate initial concurrency, false otherwise
         */
        default boolean shouldEstimateInitialConcurrency()
        {
            return true;
        }

        @Override
        default int compareTo(QueryPlan other)
        {
            // initially, we prefer the plan with less estimated results
            int results = Long.compare(getEstimatedResultRows(), other.getEstimatedResultRows());
            if (results != 0)
                return results;

            // In case of having the same number of estimated results, we favour the plan that involves more indexes.
            // This way, we honour the possible absence of ALLOW FILTERING in the CQL query. Also, this criteria should
            // not break the transitivity of this method because the estimated number of results for a plan is the
            // minimum of the estimates of its members.
            return Integer.compare(getIndexes().size(), other.getIndexes().size());
        }

        /**
         * Used to validate the various parameters of a supplied {@link ReadCommand} against the indexes in this plan.
         *
         * @param command a ReadCommand whose parameters are to be verified
         * @throws InvalidRequestException if the details of the command fail to meet the validation rules of the
         * indexes in the query plan
         */
        default void validate(ReadCommand command) throws InvalidRequestException
        {
            getIndexes().forEach(i -> i.validate(command));
        }

        /**
         * Factory method for query time search helper.
         *
         * @param command the read command being executed
         * @return an Searcher with which to perform the supplied command
         */
        Searcher searcherFor(ReadCommand command);

        /**
         * Same as {@link #searcherFor(ReadCommand)}, with what the coordinator asked of this replica. Called when the
         * command is executed locally.
         *
         * @param command the read command being executed
         * @param request the request that came with the command, or {@code null} if there was none
         * @return an Searcher with which to perform the supplied command
         */
        default Searcher searcherFor(ReadCommand command, @Nullable IndexReadRequest request)
        {
            return searcherFor(command);
        }

        /**
         * Called on the coordinator of a range read grouped by replica, for a plan that
         * {@linkplain #usesStopPositions() uses stop positions}, on a messaging thread, when the answer of a replica
         * arrives and before its rows are used, with the sub-ranges of the result cut to the ranges that its request
         * asked. Called under the lock of the coordinator of the round: it must be quick and must not block. Not called
         * for an answer that a read warning fails, nor for one without a result or with a malformed one, which fail,
         * nor for the answer of a request that the coordinator ignores, which cannot fail the read. The plan can
         * remember what the replica reported until {@link #postProcessor} runs. Calls come from different threads, so
         * the state must be thread safe. The same plan can serve several pages of one statement. An exception fails
         * the answer as a reason does.
         *
         * @param endpoint the replica that answered; an answer can cover many ranges
         * @param result what the replica reported about its answer
         * @return {@code null} to accept the answer, or a reason for which every range of the answer fails, as when
         * the replica answers with a failure. For a plan that {@linkplain #retriesPerRange() retries per range},
         * {@link RequestFailureReason#INDEX_RANGE_INCOMPLETE} retries only the ranges reported incomplete, and another
         * reason that can be retried moves every range of the replica. The coordinator retries the ranges reported not
         * indexed itself, so the plan returns {@code null} for them
         */
        @Nullable
        default RequestFailureReason onReadResult(InetAddressAndPort endpoint, IndexReadResult result)
        {
            return null;
        }

        /**
         * Whether a replica may stop before the end of its ranges and report where it stopped. The coordinator then
         * sends an {@link IndexReadRequest} with the limits of each replica, continues each replica from its own stop
         * position, and does not use short-read protection. It also counts the rows returned by a round once, instead
         * of twice, when it computes the concurrency of the next round.
         *
         * @return true if the replicas report stop positions for this plan
         */
        default boolean usesStopPositions()
        {
            return false;
        }

        /**
         * The space from which the coordinator reserves the rows it holds for a query with this plan.
         *
         * @return the space, or {@code null} if nothing is reserved
         */
        @Nullable
        default RowSpace rowSpace()
        {
            return null;
        }

        /**
         * Whether the coordinator should send all the ranges of a range read at once, beyond the cap of concurrent
         * range requests. Called once per range command, that is per page, when its initial concurrency is computed,
         * and only for a read grouped by replica that is not top-K: otherwise the cap holds and this method is not
         * called. Since every replica then answers in the same round, a plan that answers true must bound the rows the
         * coordinator holds, through {@link #rowSpace()}.
         *
         * @param command the range read
         * @return true for a single round, false for rounds of growing concurrency
         */
        default boolean runsInOneRound(ReadCommand command)
        {
            return false;
        }

        /**
         * Whether the coordinator of a range read grouped by replica asks another replica for the ranges of one that
         * fails or is slow, instead of failing the read. Called by the coordinator of a plan that
         * {@linkplain #usesStopPositions() uses stop positions}, once per round, and when it plans the ranges, of
         * which it then joins none; the other coordinators fail the read.
         *
         * @return true if the ranges are retried one by one
         */
        default boolean retriesPerRange()
        {
            return false;
        }

        /**
         * When {@link #retriesPerRange()} is true, the most replicas that may owe an answer for the ranges of a
         * slow one to be moved to other replicas, however many attempts each of them has: moving work away from a
         * replica helps when it is an outlier, and multiplies the load when every replica is busy. Called once per
         * round.
         *
         * @return the most replicas that owe an answer for a slow one to be replaced, 0 to never move a range
         */
        default int maxMovedAttempts()
        {
            return 2;
        }

        /**
         * Whether replica filtering protection completes the rows of the replicas in batches, instead of one read per
         * partition during the merge. Called by the coordinator of a plan that {@linkplain #usesStopPositions() uses
         * stop positions}, once per round; the other coordinators send one read per partition. The reads of up to
         * {@link Index#partitionKeysReadWindow()} partitions, of the first index of the plan, run in parallel, a window
         * after the other, and what they read is reserved in {@link #rowSpace()}. Without a row space they are not
         * batched. The thresholds on the rows cached by replica filtering protection do not apply to the batches.
         *
         * @return true if the completion reads are sent in batches
         */
        default boolean batchesCompletionReads()
        {
            return false;
        }

        /**
         * Lets a replica hold a read back until the index is ready for it, without blocking a thread. Called before the
         * command is executed, for the reads that a coordinator asks of a replica, itself included; an internal query,
         * which has no coordinator, is executed at once. When the future succeeds the read is submitted again; when it
         * fails the read fails with its cause, an {@link ExpectedReadFailure} for an expected refusal, as when this
         * method throws it. A read whose deadline passes meanwhile times out. The read is kept until the future is
         * done, which the index does in a bounded time.
         *
         * @param command the command about to be executed
         * @return a future that succeeds when the command can be executed, or {@code null} to execute it at once
         */
        @Nullable
        default Future<?> readiness(ReadCommand command)
        {
            return null;
        }

        /**
         * For how long {@link #readiness} may hold a request back. The coordinator adds it to the time an answer is
         * expected to take, before it treats a replica as slow. Above 0, the time that a replica takes to answer the
         * read does not count in the latencies of the replicas, which order them.
         */
        default long maxReadinessWaitNanos()
        {
            return 0;
        }

        /**
         * Removes the replicas that must not be asked for a range, and moves those to ask last to the end. Called when
         * a range read is planned, after the replicas were filtered by the status of the indexes and by the snitch:
         * the read can use every replica received. When too few are kept for the consistency level, the read fails as
         * unavailable. Adjacent ranges can be merged afterwards: without {@linkplain #usesStopPositions() stop
         * positions} the merged range keeps the order of the first one, so the order returned for the others is lost;
         * a removed replica is never asked.
         * <p>
         * Called on the request thread, once per vnode range of the read, so it must be cheap and must not block.
         *
         * @param keyspace the keyspace of the read
         * @param consistencyLevel the consistency level of the read
         * @param range the range to read
         * @param endpoints the candidates for the range, the preferred ones first; empty if no replica is available
         * @return the candidates to keep, the preferred ones first, never null; a replica that is not in
         * {@code endpoints} makes the read fail
         */
        default EndpointsForRange filterReplicas(Keyspace keyspace,
                                                 ConsistencyLevel consistencyLevel,
                                                 AbstractBounds<PartitionPosition> range,
                                                 EndpointsForRange endpoints)
        {
            return endpoints;
        }

        /**
         * Whether a query may be answered by fewer replicas than its consistency level asks for, when the indexes of
         * the others are not queryable. Called when the replicas of a range read are chosen.
         *
         * @return true if the read may use fewer replicas, false if it must fail
         */
        default boolean allowsDegradedReads()
        {
            return false;
        }

        /**
         * Return a function which performs post-processing on the results of a partition range read command.
         * In the future, this may be used as a generalized mechanism for transforming results on the coordinator prior
         * to returning them to the caller.
         * </p>
         * This is used on the coordinator during execution of a range command to perform post-processing of merged
         * results obtained from the necessary replicas. This is the only way in which results are
         * transformed in this way but this may change over time as usage is generalized.
         * See CASSANDRA-8717 for further discussion.
         * </p>
         * The function takes a PartitionIterator of the results from the replicas which has already been collated
         * and reconciled, along with the command being executed. It returns another PartitionIterator containing the
         * results of the transformation (which may be the same as the input if the transformation is a no-op).
         *
         * @param command the read command being executed
         */
        default Function<PartitionIterator, PartitionIterator> postProcessor(ReadCommand command)
        {
            return partitions -> partitions;
        }

        /**
         * Called on the coordinator when a range read with this plan has failed on a replica, before the failure is
         * counted and thrown. It is not called for a timeout, for a read aborted by a threshold
         * ({@link org.apache.cassandra.exceptions.ReadAbortException}), nor for the reads of single partitions. If it
         * throws, the failure is thrown as it is.
         * </p>
         * It is called once for a read that fails, on the thread of the statement, where the index may also add client
         * warnings about the failure.
         *
         * @return the error to give the client instead, when the query must be changed for it to succeed: it does not
         * count as a failure of the read. Null to throw the failure
         */
        @Nullable
        default InvalidRequestException invalidRequest(ReadFailureException failure)
        {
            return null;
        }

        /**
         * Transform an initial {@link RowFilter} into the filter that will still need to applied to a set of Rows after
         * the index has performed its initial scan.
         * </p>
         * Used in {@link ReadCommand#executeLocally(ReadExecutionController)} to reduce the amount of filtering
         * performed on the results of the index query.
         *
         * @return the (hopefully) reduced filter that would still need to be applied after
         *         the index was used to narrow the initial result set
         */
        RowFilter postIndexQueryFilter();


        /**
         * Tells whether this index supports replica fitering protection or not.
         *
         * Replica filtering protection might need to run the query row filter in the coordinator to detect stale results.
         * An index implementation will be compatible with this protection mechanism if it returns the same results for the
         * row filter as CQL will return with {@code ALLOW FILTERING} and without using the index. This means that index
         * implementations using custom query syntax or applying transformations to the indexed data won't support it.
         * See CASSANDRA-8272 for further details.
         *
         * @param rowFilter rowFilter of query to decide if it supports replica filtering protection or not
         * @return true if this index supports replica filtering protection, false otherwise
         */
        default boolean supportsReplicaFilteringProtection(RowFilter rowFilter)
        {
            return true;
        }

        /**
         * @return true if given index query plan is a top-k request
         */
        default boolean isTopK()
        {
            return false;
        }
        
        /**
         * @return true if the indexes in this plan support querying multiple vnode ranges at once.
         */
        default boolean supportsMultiRangeReadCommand()
        {
            return false;
        }

        /**
         * @return {@code true} if this plan is a BM25 request, {@code false} otherwise
         */
        default boolean isBM25()
        {
            return false;
        }

        /**
         * @return {@code true} if this plan uses index-based filtering, {@code false} otherwise
         */
        default boolean usesIndexFiltering()
        {
            return true;
        }
    }

    /*
     * Status of index used to determine queryability
     */
    enum Status
    {
        UNKNOWN(0),
        FULL_REBUILD_STARTED(1),
        BUILD_FAILED(2),
        BUILD_SUCCEEDED(3),
        DROPPED(4);

        public final int code;

        Status(int code)
        {
            this.code = code;
        }

        static Status fromCode(int code)
        {
            switch (code)
            {
                case 0:
                    return UNKNOWN;
                case 1:
                    return FULL_REBUILD_STARTED;
                case 2:
                    return BUILD_FAILED;
                case 3:
                    return BUILD_SUCCEEDED;
                case 4:
                    return DROPPED;
            }

            throw new IllegalArgumentException("Unrecognized code: " + code);
        }
    }
}
