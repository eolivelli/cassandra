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

import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.WriteContext;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.transactions.IndexTransaction;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableFlushObserver;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.Future;

/**
 * Basic custom index group implementation for testing.
 */
public class StubIndexGroup implements Index.Group
{
    private final Set<Index> indexes = new HashSet<>();
    /** The calls to the methods below that only record them and answer the default. */
    public final StubCalls calls = new StubCalls();

    @Override
    public Set<Index> getIndexes()
    {
        return indexes;
    }

    @Override
    public void addIndex(Index index)
    {
        indexes.add(index);
    }

    @Override
    public void removeIndex(Index index)
    {
        indexes.remove(index);
    }

    @Override
    public boolean containsIndex(Index index)
    {
        return indexes.contains(index);
    }

    @Override
    public Index.Indexer indexerFor(Predicate<Index> indexSelector,
                                    DecoratedKey key,
                                    RegularAndStaticColumns columns,
                                    long nowInSec,
                                    WriteContext context,
                                    IndexTransaction.Type transactionType,
                                    Memtable memtable)
    {
        return null;
    }

    @Nullable
    @Override
    public Index.QueryPlan queryPlanFor(RowFilter rowFilter)
    {
        return null;
    }

    @Override
    public SSTableFlushObserver getFlushObserver(Descriptor descriptor, LifecycleNewTracker tracker, TableMetadata tableMetadata, long keyCount)
    {
        return null;
    }

    @Override
    public Set<Component> componentsForNewSSTable()
    {
        return Collections.emptySet();
    }

    @Override
    public Set<Component> activeComponents(SSTableReader sstable)
    {
        return Collections.emptySet();
    }

    @Override
    public Index.QueryPlan queryPlanFor(RowFilter filter, boolean singlePartition)
    {
        calls.record("queryPlanFor", filter, singlePartition);
        return Index.Group.super.queryPlanFor(filter, singlePartition);
    }

    @Override
    public boolean observesSSTableTransactions()
    {
        return true;
    }

    @Override
    public void onSSTablesCommitting(TimeUUID transactionId,
                                     OperationType operation,
                                     StreamOperation stream,
                                     Collection<SSTableReader> inputs,
                                     Collection<SSTableReader> outputs,
                                     Memtable memtable)
    {
        calls.record("onSSTablesCommitting", transactionId, operation, stream, inputs, outputs, memtable);
    }

    @Override
    public void onTransactionAborted(TimeUUID transactionId)
    {
        calls.record("onTransactionAborted", transactionId);
    }

    @Override
    public void onCleanup(Collection<Range<Token>> keptRanges)
    {
        calls.record("onCleanup", keptRanges);
    }

    @Override
    public boolean requiresCompactionCallbacks()
    {
        calls.record("requiresCompactionCallbacks");
        return Index.Group.super.requiresCompactionCallbacks();
    }

    @Override
    public Index.IndexSnapshot beginSnapshot(String tag)
    {
        calls.record("beginSnapshot", tag);
        return Index.Group.super.beginSnapshot(tag);
    }

    /**
     * A plan with one index of the group, for the subclasses that answer queries. Its calls are recorded by the group.
     */
    public class StubQueryPlan extends SingletonIndexQueryPlan
    {
        public StubQueryPlan(Index index, RowFilter postIndexFilter)
        {
            super(index, postIndexFilter);
        }

        @Override
        public Index.Searcher searcherFor(ReadCommand command, IndexReadRequest request)
        {
            calls.record("searcherFor", command, request);
            return super.searcherFor(command, request);
        }

        @Override
        public RequestFailureReason onReadResult(InetAddressAndPort endpoint, IndexReadResult result)
        {
            calls.record("onReadResult", endpoint, result);
            return super.onReadResult(endpoint, result);
        }

        @Override
        public boolean usesStopPositions()
        {
            calls.record("usesStopPositions");
            return super.usesStopPositions();
        }

        @Override
        public Index.RowSpace rowSpace()
        {
            calls.record("rowSpace");
            return super.rowSpace();
        }

        @Override
        public boolean runsInOneRound(ReadCommand command)
        {
            calls.record("runsInOneRound", command);
            return super.runsInOneRound(command);
        }

        @Override
        public boolean retriesPerRange()
        {
            calls.record("retriesPerRange");
            return super.retriesPerRange();
        }

        @Override
        public int maxMovedAttempts()
        {
            calls.record("maxMovedAttempts");
            return super.maxMovedAttempts();
        }

        @Override
        public boolean batchesCompletionReads()
        {
            calls.record("batchesCompletionReads");
            return super.batchesCompletionReads();
        }

        @Override
        public Future<?> readiness(ReadCommand command)
        {
            calls.record("readiness", command);
            return super.readiness(command);
        }

        @Override
        public long maxReadinessWaitNanos()
        {
            calls.record("maxReadinessWaitNanos");
            return super.maxReadinessWaitNanos();
        }

        @Override
        public EndpointsForRange filterReplicas(Keyspace keyspace,
                                                ConsistencyLevel consistencyLevel,
                                                AbstractBounds<PartitionPosition> range,
                                                EndpointsForRange endpoints)
        {
            calls.record("filterReplicas", keyspace, consistencyLevel, range, endpoints);
            return super.filterReplicas(keyspace, consistencyLevel, range, endpoints);
        }

        @Override
        public boolean allowsDegradedReads()
        {
            calls.record("allowsDegradedReads");
            return super.allowsDegradedReads();
        }
    }
}