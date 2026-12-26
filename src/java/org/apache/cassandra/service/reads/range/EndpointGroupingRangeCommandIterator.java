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

package org.apache.cassandra.service.reads.range;

import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.PeekingIterator;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.CloseableIterator;

/**
 * A range command iterator that executes requests by endpoints and then merges responses in token order. It's designed to
 * reduce the number of range requests when scanning the whole token ring (eg. rows per range is low) for all range
 * reads that don't use digests and also to reduce the amount of disk-access for storage-attached indexes, as they will
 * be able to read index content for all required ranges at once.
 *
 * <ul>
 *     <li> With the non-grouping range command iterator, scanning the entire ring requires "num_of_nodes * num_of_tokens * consistency"
 *     range requests (assuming no ranges are merged by {@link ReplicaPlanMerger}) to their respective replicas.
 *
 *     <li> With the endpoint grouping range command iterator, scanning the entire ring only requires at most "num_of_nodes" multi-range
 *     requests to their respective replicas. So coordinator will cache up to "num_of_nodes" responses.
 * </ul>
 */
public class EndpointGroupingRangeCommandIterator extends RangeCommandIterator
{
    private final PeekingIterator<ReplicaPlan.ForRangeRead> peekingPlans;

    EndpointGroupingRangeCommandIterator(CloseableIterator<ReplicaPlan.ForRangeRead> replicaPlans,
                                         PartitionRangeReadCommand command,
                                         int concurrencyFactor,
                                         int maxConcurrencyFactor,
                                         int totalRangeCount,
                                         Dispatcher.RequestTime requestTime,
                                         QueryInfoTracker.ReadTracker readTracker)
    {
        this(new PeekingPlans(replicaPlans), command, concurrencyFactor, maxConcurrencyFactor, totalRangeCount,
             requestTime, readTracker);
    }

    private EndpointGroupingRangeCommandIterator(PeekingPlans replicaPlans,
                                                 PartitionRangeReadCommand command,
                                                 int concurrencyFactor,
                                                 int maxConcurrencyFactor,
                                                 int totalRangeCount,
                                                 Dispatcher.RequestTime requestTime,
                                                 QueryInfoTracker.ReadTracker readTracker)
    {
        super(replicaPlans, command, concurrencyFactor, maxConcurrencyFactor, totalRangeCount, requestTime, readTracker);
        peekingPlans = replicaPlans;
    }

    /** Plans of which the next one can be seen before it is taken. */
    private static final class PeekingPlans extends AbstractIterator<ReplicaPlan.ForRangeRead>
    {
        private final CloseableIterator<ReplicaPlan.ForRangeRead> plans;

        PeekingPlans(CloseableIterator<ReplicaPlan.ForRangeRead> plans)
        {
            this.plans = plans;
        }

        @Override
        protected ReplicaPlan.ForRangeRead computeNext()
        {
            return plans.hasNext() ? plans.next() : endOfData();
        }

        @Override
        public void close()
        {
            plans.close();
        }
    }

    // the size of a row expected when the table holds no data on this node
    private static final long DEFAULT_ROW_SIZE = 1024;

    @Override
    protected PartitionIterator sendNextRequests()
    {
        counter = command.createUnlimitedCounter(true);

        Index.QueryPlan plan = command.indexQueryPlan();
        if (plan != null && plan.usesStopPositions())
            return sendWithStopPositions();

        EndpointGroupingCoordinator coordinator = new EndpointGroupingCoordinator(command,
                                                                                  counter,
                                                                                  replicaPlans,
                                                                                  concurrencyFactor(),
                                                                                  requestTime,
                                                                                  readTracker);
        PartitionIterator partitions = coordinator.execute();

        rangesQueried += coordinator.vnodeRanges();
        batchesRequested++;
        Tracing.trace("Submitted concurrent grouped range read requests to {} endpoints", coordinator.endpoints());
        return partitions;
    }

    /**
     * Reads the ranges of the round from each replica up to its own stop position; a range counts as queried once it
     * is complete.
     */
    private PartitionIterator sendWithStopPositions()
    {
        List<ReplicaPlan.ForRangeRead> plans = nextRound(command.indexQueryPlan().retriesPerRange());
        int rowsWanted = Math.max(1, command.limits().count() - liveReturned());
        StopPositionCoordinator coordinator = StopPositionCoordinator.overMessaging(command,
                                                                                    plans,
                                                                                    rowsWanted,
                                                                                    expectedBytes(rowsWanted),
                                                                                    requestTime,
                                                                                    readTracker,
                                                                                    ranges -> rangesQueried += ranges);
        try
        {
            coordinator.start(batchesRequested == 0);
        }
        catch (OverloadedException e)
        {
            // as the other refusals of a coordinator that is overloaded
            rangeMetrics.unavailables.mark();
            Tracing.trace("Overloaded");
            throw e;
        }
        // one round trip for the metric; the continuations are requests within the round, traced one by one
        batchesRequested++;
        Tracing.trace("Submitted range read requests with stop positions to {} endpoints", coordinator.endpoints());
        return counter.applyTo(coordinator);
    }

    /**
     * Takes plans up to the concurrency factor. The plans of a read that retries per range are not joined, but those
     * that would have been are read in the same round: they ask nothing of another replica.
     */
    @VisibleForTesting
    List<ReplicaPlan.ForRangeRead> nextRound(boolean retriesPerRange)
    {
        List<ReplicaPlan.ForRangeRead> plans = new ArrayList<>();
        int vnodeRanges = 0;
        ReplicaPlan.ForRangeRead last = null;
        while (peekingPlans.hasNext()
               && (vnodeRanges < concurrencyFactor() || (retriesPerRange && continues(last, peekingPlans.peek()))))
        {
            last = peekingPlans.next();
            readTracker.onReplicaPlan(last);
            vnodeRanges += last.vnodeCount();
            plans.add(last);
        }
        return plans;
    }

    /**
     * @return whether two plans would have been joined if the read did not retry per range
     */
    private static boolean continues(@Nullable ReplicaPlan.ForRangeRead last, ReplicaPlan.ForRangeRead next)
    {
        return last != null && !last.range().right.isMinimum() && ReplicaPlans.readSameReplicas(last, next);
    }

    /**
     * @return the bytes of the rows wanted, at the average size of a row in the sstables of the table on this node;
     * rows only in memtables count as the size of a row of a table without data
     */
    private long expectedBytes(int rowsWanted)
    {
        ColumnFamilyStore cfs = Keyspace.openAndGetStore(command.metadata());
        long rowSize = (long) (cfs.getMeanPartitionSize() / Math.max(1, cfs.getMeanRowsPerPartition()));
        if (rowSize <= 0)
            rowSize = DEFAULT_ROW_SIZE;
        return rowSize > Long.MAX_VALUE / rowsWanted ? Long.MAX_VALUE : rowSize * rowsWanted;
    }
}
