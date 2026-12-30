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

package org.apache.cassandra.index;

import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.Callable;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;

import org.apache.cassandra.Util;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.*;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.transactions.IndexTransaction;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.concurrent.Future;

/**
 * Basic custom index implementation for testing.
 * During indexing by default it just records the updates for later inspection.
 * At query time, the Searcher implementation simply performs a local scan of the entire target table
 * with no further filtering applied.
 */
public class StubIndex implements Index
{
    public volatile int beginCalls;
    public volatile int finishCalls;
    public List<DeletionTime> partitionDeletions = new ArrayList<>();
    public List<RangeTombstone> rangeTombstones = new ArrayList<>();
    public List<Row> rowsInserted = new ArrayList<>();
    public List<Row> rowsDeleted = new ArrayList<>();
    public List<Pair<Row,Row>> rowsUpdated = new ArrayList<>();
    public volatile boolean preJoinInvocation;
    /** The calls to the methods below that only record them and answer the default. */
    public final StubCalls calls = new StubCalls();
    private IndexMetadata indexMetadata;
    private ColumnFamilyStore baseCfs;

    public void reset()
    {
        rowsInserted.clear();
        rowsDeleted.clear();
        rowsUpdated.clear();
        partitionDeletions.clear();
        rangeTombstones.clear();
        calls.clear();
    }

    public StubIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
    {
        this.baseCfs = baseCfs;
        this.indexMetadata = metadata;
    }

    public static Map<String, String> completeOptions(Map<String, String> options, List<IndexTarget> targets, TableMetadata table) throws InvalidRequestException
    {
        return options;
    }

    public static boolean sameDefinition(Map<String, String> existing, Map<String, String> created)
    {
        return existing.equals(created);
    }

    public static void validateStatement(KeyspaceMetadata keyspace, TableMetadata table, IndexMetadata index, @Nullable ClientState state) throws InvalidRequestException
    {
    }

    public static void validateDrop(KeyspaceMetadata keyspace, TableMetadata table, IndexMetadata index) throws InvalidRequestException
    {
    }

    public boolean shouldBuildBlocking()
    {
        return false;
    }

    public boolean dependsOn(ColumnMetadata column)
    {
        return false;
    }

    public boolean supportsExpression(ColumnMetadata column, Operator operator)
    {
        return operator == Operator.EQ;
    }

    public AbstractType<?> customExpressionValueType()
    {
        return UTF8Type.instance;
    }

    public RowFilter postIndexQueryFilter(RowFilter filter)
    {
        return filter;
    }
    public RowFilter getPostIndexQueryFilter(RowFilter filter)
    {
        return filter;
    }

    public Indexer indexerFor(final DecoratedKey key,
                              RegularAndStaticColumns columns,
                              long nowInSec,
                              WriteContext ctx,
                              IndexTransaction.Type transactionType,
                              Memtable memtable)
    {
        return new Indexer()
        {
            public void begin()
            {
                beginCalls++;
            }

            public void partitionDelete(DeletionTime deletionTime)
            {
                partitionDeletions.add(deletionTime);
            }

            public void rangeTombstone(RangeTombstone tombstone)
            {
                rangeTombstones.add(tombstone);
            }

            public void insertRow(Row row)
            {
                rowsInserted.add(row);
            }

            public void removeRow(Row row)
            {
                rowsDeleted.add(row);
            }

            public void updateRow(Row oldRowData, Row newRowData)
            {
                rowsUpdated.add(Pair.create(oldRowData, newRowData));
            }

            public void finish()
            {
                finishCalls++;
            }

            @Override
            public void completed(boolean success)
            {
                calls.record("completed", success);
            }
        };
    }

    public Callable<?> getInitializationTask()
    {
        return null;
    }

    public IndexMetadata getIndexMetadata()
    {
        return indexMetadata;
    }

    public void register(IndexRegistry registry)
    {
        registry.registerIndex(this);
    }

    public Optional<ColumnFamilyStore> getBackingTable()
    {
        return Optional.empty();
    }

    public Collection<ColumnMetadata> getIndexedColumns()
    {
        return Collections.emptySet();
    }

    public Callable<?> getBlockingFlushTask()
    {
        return null;
    }

    public Callable<?> getTruncateTask(long truncatedAt)
    {
        return null;
    }

    public Callable<?> getPreJoinTask(boolean hadBootstrap)
    {
        return () -> {
            preJoinInvocation = true;
            return null;
        };
    }

    public Callable<?> getInvalidateTask()
    {
        return null;
    }

    public Callable<?> getMetadataReloadTask(IndexMetadata indexMetadata)
    {
        return null;
    }

    public long getEstimatedResultRows()
    {
        return 0;
    }

    @Override
    public void validate(PartitionUpdate update, ClientState state) throws InvalidRequestException
    {

    }

    public Searcher searcherFor(final ReadCommand command)
    {
        return new Searcher(command);
    }

    public BiFunction<PartitionIterator, ReadCommand, PartitionIterator> postProcessorFor(ReadCommand readCommand)
    {
        return (iter, command) -> iter;
    }

    @Override
    public void validateCreateView(TableMetadata table)
    {
        calls.record("validateCreateView", table);
    }

    @Override
    public void validateAlterTable(TableMetadata current, TableMetadata updated)
    {
        calls.record("validateAlterTable", current, updated);
    }

    @Override
    public boolean managesOwnBuildStatus()
    {
        calls.record("managesOwnBuildStatus");
        return Index.super.managesOwnBuildStatus();
    }

    @Override
    public Future<?> rebuild()
    {
        calls.record("rebuild");
        return Index.super.rebuild();
    }

    @Override
    public Callable<?> getBlockingFlushTask(Memtable memtable, BooleanSupplier sstablesWritten)
    {
        calls.record("getBlockingFlushTask", memtable, sstablesWritten);
        return Index.super.getBlockingFlushTask(memtable, sstablesWritten);
    }

    @Override
    public boolean ownsDirectory(String name)
    {
        calls.record("ownsDirectory", name);
        return Index.super.ownsDirectory(name);
    }

    @Override
    public ReportedPressure reportedPressure(PartitionUpdate update)
    {
        calls.record("reportedPressure", update);
        return Index.super.reportedPressure(update);
    }

    @Override
    public void onReplicaPressure(InetAddressAndPort replica, ReportedPressure pressure)
    {
        calls.record("onReplicaPressure", replica, pressure);
    }

    @Override
    public Set<ColumnMetadata> customExpressionColumns()
    {
        calls.record("customExpressionColumns");
        return Index.super.customExpressionColumns();
    }

    @Override
    public boolean evaluatesCustomExpressions()
    {
        calls.record("evaluatesCustomExpressions");
        return Index.super.evaluatesCustomExpressions();
    }

    @Override
    public RowFilter.CustomExpression customExpressionForReplica(TableMetadata metadata, ByteBuffer value)
    {
        calls.record("customExpressionForReplica", metadata, value);
        return Index.super.customExpressionForReplica(metadata, value);
    }

    @Override
    public List<ByteBuffer> partitionKeysFor(RowFilter.CustomExpression expression)
    {
        calls.record("partitionKeysFor", expression);
        return Index.super.partitionKeysFor(expression);
    }

    @Override
    public int partitionKeysReadWindow()
    {
        calls.record("partitionKeysReadWindow");
        return Index.super.partitionKeysReadWindow();
    }

    @Override
    public boolean expressionUsesPartitionKey(RowFilter.CustomExpression expression)
    {
        calls.record("expressionUsesPartitionKey", expression);
        return Index.super.expressionUsesPartitionKey(expression);
    }

    @Override
    public boolean ordersRows(RowFilter.CustomExpression expression)
    {
        calls.record("ordersRows", expression);
        return Index.super.ordersRows(expression);
    }

    @Override
    public ReadQuery orderedQuery(RowFilter.CustomExpression expression, PartitionRangeReadQuery range)
    {
        calls.record("orderedQuery", expression, range);
        return Index.super.orderedQuery(expression, range);
    }

    @Override
    public boolean scoresRows(RowFilter.CustomExpression expression)
    {
        calls.record("scoresRows", expression);
        return Index.super.scoresRows(expression);
    }

    @Override
    public AggregateBound aggregateBound()
    {
        calls.record("aggregateBound");
        return Index.super.aggregateBound();
    }

    @Override
    public int gossipStatusMaxBytes()
    {
        calls.record("gossipStatusMaxBytes");
        return Index.super.gossipStatusMaxBytes();
    }

    @Override
    public int loggedExpressionMaxBytes()
    {
        calls.record("loggedExpressionMaxBytes");
        return Index.super.loggedExpressionMaxBytes();
    }

    @Override
    public void onRebuildStarted()
    {
        calls.record("onRebuildStarted");
    }

    @Override
    public void onRebuildFinished()
    {
        calls.record("onRebuildFinished");
    }

    /** A handle for the subclasses that prepare writes. */
    public class StubPreparedWrite implements PreparedWrite
    {
        @Override
        public void writeContextClosed()
        {
            calls.record("writeContextClosed", this);
        }
    }

    public class Searcher implements Index.Searcher
    {
        private final ReadCommand command;

        Searcher(ReadCommand command)
        {
            this.command = command;
        }

        @Override
        public ReadCommand command()
        {
            return command;
        }

        @Override
        public UnfilteredPartitionIterator search(ReadExecutionController executionController)
        {
            return Util.executeLocally(command, baseCfs, executionController);
        }
    }
}
