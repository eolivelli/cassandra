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

package org.apache.cassandra.index;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.transactions.UpdateTransaction;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.ReplicaUtils;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

/**
 * Tests that the optional hooks change nothing for an index, a group, a query plan and an update transaction that
 * override none of them. The mocks run the default methods; a default that must do nothing may call nothing else.
 */
public class IndexDefaultMethodsTest
{
    private static final TimeUUID TRANSACTION = TimeUUID.Generator.nextTimeUUID();
    private static final InetAddressAndPort REPLICA = InetAddressAndPort.getLoopbackAddress();

    private final Index index = mock(Index.class, CALLS_REAL_METHODS);
    private final Index.Group group = mock(Index.Group.class, CALLS_REAL_METHODS);
    private final Index.QueryPlan plan = mock(Index.QueryPlan.class, CALLS_REAL_METHODS);
    private final ReadCommand command = mock(ReadCommand.class);
    private final RowFilter.CustomExpression expression = mock(RowFilter.CustomExpression.class);
    private final TableMetadata table = TableMetadata.minimal("ks", "tbl");

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void validateCreateView()
    {
        index.validateCreateView(table);
        verify(index).validateCreateView(table);
        verifyNoMoreInteractions(index);
    }

    @Test
    public void validateAlterTable()
    {
        index.validateAlterTable(table, table);
        verify(index).validateAlterTable(table, table);
        verifyNoMoreInteractions(index);
    }

    @Test
    public void managesOwnBuildStatus()
    {
        assertThat(index.managesOwnBuildStatus()).isFalse();
    }

    @Test
    public void isQueryable()
    {
        for (Index.Status status : Index.Status.values())
            assertThat(index.isQueryable(status)).isTrue();
    }

    @Test
    public void rebuild()
    {
        Future<?> rebuild = index.rebuild();
        assertThat(rebuild.isSuccess()).isTrue();
        assertThat(rebuild.getNow()).isNull();
    }

    @Test
    public void getBlockingFlushTask()
    {
        Memtable memtable = mock(Memtable.class);
        Callable<?> task = () -> null;
        doReturn(task).when(index).getBlockingFlushTask(memtable);
        assertThat((Object) index.getBlockingFlushTask(memtable, () -> true)).isSameAs(task);
    }

    @Test
    public void ownsDirectory()
    {
        assertThat(index.ownsDirectory("json_index")).isFalse();
    }

    @Test
    public void reportsPressure()
    {
        assertThat(index.reportsPressure()).isFalse();
    }

    @Test
    public void reportedPressure()
    {
        assertThat(index.reportedPressure(mock(PartitionUpdate.class))).isNull();
    }

    @Test
    public void onReplicaPressure()
    {
        Index.ReportedPressure pressure = new Index.ReportedPressure(ReplicaUtils.FULL_RANGE, 90);
        index.onReplicaPressure(REPLICA, pressure);
        verify(index).onReplicaPressure(REPLICA, pressure);
        verifyNoMoreInteractions(index);
    }

    @Test
    public void customExpressionColumns()
    {
        assertThat(index.customExpressionColumns()).isEmpty();
    }

    @Test
    public void evaluatesCustomExpressions()
    {
        assertThat(index.evaluatesCustomExpressions()).isFalse();
    }

    @Test
    public void customExpressionForReplica()
    {
        ByteBuffer value = ByteBuffer.allocate(1);
        doReturn(expression).when(index).customExpressionFor(table, value);
        assertThat(index.customExpressionForReplica(table, value)).isSameAs(expression);
    }

    @Test
    public void partitionKeysFor()
    {
        assertThat(index.partitionKeysFor(expression)).isNull();
    }

    @Test
    public void partitionKeysReadWindow()
    {
        assertThat(index.partitionKeysReadWindow()).isEqualTo(1);
    }

    @Test
    public void expressionUsesPartitionKey()
    {
        assertThat(index.expressionUsesPartitionKey(expression)).isFalse();
    }

    @Test
    public void orderedQuery()
    {
        assertThat(index.ordersRows(expression)).isFalse();
        assertThat(index.scoresRows(expression)).isFalse();
        assertThatThrownBy(() -> index.orderedQuery(expression, null)).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    public void countRows()
    {
        doReturn(IndexMetadata.fromSchemaMetadata("idx", IndexMetadata.Kind.CUSTOM, Collections.emptyMap()))
        .when(index).getIndexMetadata();
        assertThatThrownBy(() -> index.countRows(expression, null, ConsistencyLevel.ONE, null, null))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage("The index idx does not count rows");
    }

    @Test
    public void aggregateBound()
    {
        assertThat(index.aggregateBound()).isNull();
        assertThatThrownBy(() -> new Index.AggregateBound(0, "beyond")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Index.AggregateBound(1, null)).isInstanceOf(NullPointerException.class);
        assertThat(new Index.AggregateBound(1, "beyond").maxRows).isEqualTo(1);
    }

    @Test
    public void gossipStatusMaxBytes()
    {
        assertThat(index.gossipStatusMaxBytes()).isEqualTo(Integer.MAX_VALUE);
    }

    @Test
    public void loggedExpressionMaxBytes()
    {
        assertThat(index.loggedExpressionMaxBytes()).isEqualTo(Integer.MAX_VALUE);
    }

    @Test
    public void onRebuildStarted()
    {
        index.onRebuildStarted();
        verify(index).onRebuildStarted();
        verifyNoMoreInteractions(index);
    }

    @Test
    public void onRebuildFinished()
    {
        index.onRebuildFinished();
        verify(index).onRebuildFinished();
        verifyNoMoreInteractions(index);
    }

    @Test
    public void updateTransactionCompleted()
    {
        UpdateTransaction transaction = mock(UpdateTransaction.class, CALLS_REAL_METHODS);
        transaction.completed(false);
        verify(transaction).completed(false);
        verifyNoMoreInteractions(transaction);
    }

    @Test
    public void indexerCompleted()
    {
        Index.Indexer indexer = mock(Index.Indexer.class, CALLS_REAL_METHODS);
        indexer.completed(false);
        verify(indexer).completed(false);
        verifyNoMoreInteractions(indexer);
    }

    @Test
    public void writeContextClosed()
    {
        Index.PreparedWrite prepared = mock(Index.PreparedWrite.class, CALLS_REAL_METHODS);
        prepared.writeContextClosed();
        verify(prepared).writeContextClosed();
        verifyNoMoreInteractions(prepared);
    }

    @Test
    public void observesSSTableTransactions()
    {
        assertThat(group.observesSSTableTransactions()).isFalse();
    }

    @Test
    public void onSSTablesCommitting()
    {
        group.onSSTablesCommitting(TRANSACTION, OperationType.STREAM, StreamOperation.REPAIR, Collections.emptySet(), Collections.emptySet(), null);
        verify(group).onSSTablesCommitting(TRANSACTION, OperationType.STREAM, StreamOperation.REPAIR, Collections.emptySet(), Collections.emptySet(), null);
        verifyNoMoreInteractions(group);
    }

    @Test
    public void onTransactionAborted()
    {
        group.onTransactionAborted(TRANSACTION);
        verify(group).onTransactionAborted(TRANSACTION);
        verifyNoMoreInteractions(group);
    }

    @Test
    public void onCleanup()
    {
        Collection<Range<Token>> keptRanges = Collections.singleton(ReplicaUtils.FULL_RANGE);
        group.onCleanup(keptRanges);
        verify(group).onCleanup(keptRanges);
        verifyNoMoreInteractions(group);
    }

    @Test
    public void requiresCompactionCallbacks()
    {
        assertThat(group.requiresCompactionCallbacks()).isTrue();
    }

    @Test
    public void beginSnapshot()
    {
        assertThat((Object) group.beginSnapshot("tag")).isNull();
    }

    @Test
    public void queryPlanFor()
    {
        RowFilter filter = RowFilter.none();
        doReturn(plan).when(group).queryPlanFor(filter);
        assertThat((Object) group.queryPlanFor(filter, true)).isSameAs(plan);
        assertThat((Object) group.queryPlanFor(filter, false)).isSameAs(plan);
    }

    @Test
    public void searcherFor()
    {
        Index.Searcher searcher = mock(Index.Searcher.class);
        doReturn(searcher).when(plan).searcherFor(any());
        assertThat(plan.searcherFor(command, null)).isSameAs(searcher);
        assertThat(plan.searcherFor(command, new IndexReadRequest(1, 1, 1))).isSameAs(searcher);
        verify(plan, times(2)).searcherFor(command);
    }

    @Test
    public void onReadResult()
    {
        List<Range<Token>> incomplete = Collections.singletonList(ReplicaUtils.FULL_RANGE);
        assertThat(plan.onReadResult(REPLICA, new IndexReadResult(null, Collections.emptyList(), incomplete, 0))).isNull();
    }

    @Test
    public void readResultCopiesItsLists()
    {
        Range<Token> notIndexedRange = new Range<>(new LongToken(0), new LongToken(10));
        Range<Token> incompleteRange = new Range<>(new LongToken(20), new LongToken(30));
        List<Range<Token>> notIndexed = new ArrayList<>(Collections.singletonList(notIndexedRange));
        List<Range<Token>> incomplete = new ArrayList<>(Collections.singletonList(incompleteRange));
        IndexReadResult result = new IndexReadResult(null, notIndexed, incomplete, 7);
        notIndexed.clear();
        incomplete.clear();
        assertThat(result.notIndexed).containsExactly(notIndexedRange);
        assertThat(result.incomplete).containsExactly(incompleteRange);
        assertThat(result.queuedMillis).isEqualTo(7);
    }

    /** These methods are found by reflection, so nothing else would notice a wrong signature. */
    @Test
    public void staticMethodsOfTheStub() throws NoSuchMethodException
    {
        assertStatic(Map.class, StubIndex.class.getMethod("completeOptions", Map.class, List.class, TableMetadata.class));
        assertStatic(boolean.class, StubIndex.class.getMethod("sameDefinition", Map.class, Map.class));
        assertStatic(void.class, StubIndex.class.getMethod("validateStatement", KeyspaceMetadata.class, TableMetadata.class, IndexMetadata.class, ClientState.class));
        assertStatic(void.class, StubIndex.class.getMethod("validateDrop", KeyspaceMetadata.class, TableMetadata.class, IndexMetadata.class));
    }

    private static void assertStatic(Class<?> returnType, Method method)
    {
        assertThat(Modifier.isStatic(method.getModifiers())).isTrue();
        assertThat(method.getReturnType()).isEqualTo(returnType);
    }

    @Test
    public void usesStopPositions()
    {
        assertThat(plan.usesStopPositions()).isFalse();
    }

    @Test
    public void rowSpace()
    {
        assertThat(plan.rowSpace()).isNull();
    }

    @Test
    public void runsInOneRound()
    {
        assertThat(plan.runsInOneRound(command)).isFalse();
    }

    @Test
    public void retriesPerRange()
    {
        assertThat(plan.retriesPerRange()).isFalse();
    }

    @Test
    public void maxMovedAttempts()
    {
        assertThat(plan.maxMovedAttempts()).isEqualTo(2);
    }

    @Test
    public void batchesCompletionReads()
    {
        assertThat(plan.batchesCompletionReads()).isFalse();
    }

    @Test
    public void readiness()
    {
        assertThat((Object) plan.readiness(command)).isNull();
    }

    @Test
    public void maxReadinessWaitNanos()
    {
        assertThat(plan.maxReadinessWaitNanos()).isZero();
    }

    @Test
    public void filterReplicas()
    {
        EndpointsForRange endpoints = EndpointsForRange.of(ReplicaUtils.full(REPLICA));
        assertThat((Object) plan.filterReplicas(mock(Keyspace.class), ConsistencyLevel.QUORUM, ReplicaUtils.FULL_BOUNDS, endpoints)).isSameAs(endpoints);
    }

    @Test
    public void allowsDegradedReads()
    {
        assertThat(plan.allowsDegradedReads()).isFalse();
    }
}
