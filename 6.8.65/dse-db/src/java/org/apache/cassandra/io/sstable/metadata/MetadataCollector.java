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
package org.apache.cassandra.io.sstable.metadata;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import com.clearspring.analytics.stream.cardinality.HyperLogLogPlus;
import com.clearspring.analytics.stream.cardinality.ICardinality;
import org.agrona.collections.Object2IntHashMap;
import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.ClusteringBoundOrBoundary;
import org.apache.cassandra.db.ClusteringPrefix;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.SerializationHeader;
import com.datastax.bdp.db.nodesync.IncrementalNodeSyncInfo;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.commitlog.IntervalSet;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.CollectionType;
import org.apache.cassandra.db.partitions.PartitionStatisticsCollector;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.repair.RepairInfo;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.EstimatedHistogram;
import org.apache.cassandra.utils.streamhist.StreamingTombstoneHistogramBuilder;
import org.apache.cassandra.utils.streamhist.TombstoneHistogram;

/**
 * Collect metadata for an SSTable being written.
 */
public class MetadataCollector implements PartitionStatisticsCollector
{
    public static final double NO_COMPRESSION_RATIO = -1.0;

    private final TableMetadata table;

    private final EstimatedHistogram estimatedPartitionSize = defaultPartitionSizeHistogram();
    // TODO: count the number of row per partition, it's way more meaningful now (and once we do it, we can probably
    //  get rid of estimatedCellPerPartitionCount as it's not that meaningful)
    private EstimatedHistogram estimatedCellPerPartitionCount = defaultCellPerPartitionCountHistogram();
    private final StreamingTombstoneHistogramBuilder estimatedTombstoneDropTime = new StreamingTombstoneHistogramBuilder(SSTable.TOMBSTONE_HISTOGRAM_BIN_SIZE, SSTable.TOMBSTONE_HISTOGRAM_SPOOL_SIZE, SSTable.TOMBSTONE_HISTOGRAM_TTL_ROUND_SECONDS);

    private final IntervalSet<CommitLogPosition> commitLogIntervals;

    private final MinMaxLongTracker timestampTracker = new MinMaxLongTracker();
    private final MinMaxDeletionTimeTracker localDeletionTimeTracker = new MinMaxDeletionTimeTracker();
    private final MinMaxTTLTracker ttlTracker = new MinMaxTTLTracker();

    private double compressionRatio = NO_COMPRESSION_RATIO;
    /**
     * The smallest clustering prefix for any {@link Unfiltered} in the sstable.
     *
     * <p>This is always either a Clustering, or a start bound (since for any end range tombstone bound, there should
     * be a corresponding start bound that is smaller).
     */
    private ClusteringPrefix minClustering = ClusteringBound.MAX_START;
    /**
     * The largest clustering prefix for any {@link Unfiltered} in the sstable.
     *
     * <p>This is always either a Clustering, or an end bound (since for any start range tombstone bound, there should
     * be a corresponding end bound that is bigger).
     */
    private ClusteringPrefix maxClustering = ClusteringBound.MIN_END;
    // Note: we always know the level of a sstable before starting writing to it, so this could theoretically be made
    // final. However, being able to update if simplify the implementation of SSTableWriteCreationHelper.forLevel().
    private int sstableLevel;
    private boolean hasLegacyCounterShards = false;
    private boolean hasPartitionLevelDeletions = false;
    private long totalColumnsSet;
    private long totalRows;
    private long currentPartitionCells = 0;
    private final Object2IntHashMap<ColumnMetadata> maxColumnValueLengths = new Object2IntHashMap<>(-1);

    // Note: 99% of the time, we know the repair info upfront and set it in the ctor. In the case of Scrub however,
    // we may have to force remove the 'repaired' marker after having detected bad rows, and thus this can't be final.
    private RepairInfo repairInfo;

    private final IncrementalNodeSyncInfo nodeSyncInfo;

    private UUID originatingHostId;

    /**
     * Default cardinality estimation method is to use HyperLogLog++.
     * Parameter here(p=13, sp=25) should give reasonable estimation
     * while lowering bytes required to hold information.
     * See CASSANDRA-5906 for detail.
     */
    private final ICardinality cardinality = new HyperLogLogPlus(13, 25);

    @VisibleForTesting
    public MetadataCollector(TableMetadata table)
    {
        this(table,
             IntervalSet.empty(),
             0,
             RepairInfo.NONE,
             IncrementalNodeSyncInfo.NONE,
             null);
    }

    public MetadataCollector(TableMetadata table,
                             IntervalSet<CommitLogPosition> commitLogIntervals,
                             int sstableLevel,
                             RepairInfo repairInfo,
                             IncrementalNodeSyncInfo nodeSyncInfo,
                             UUID originatingHostId)
    {
        Objects.requireNonNull(table);
        Objects.requireNonNull(commitLogIntervals);
        Objects.requireNonNull(repairInfo);
        Objects.requireNonNull(nodeSyncInfo);
        this.table = table;
        this.commitLogIntervals = commitLogIntervals;
        this.sstableLevel = sstableLevel;
        this.repairInfo = repairInfo;
        this.nodeSyncInfo = nodeSyncInfo;
        this.originatingHostId = originatingHostId;
    }

    public MetadataCollector(TableMetadata table,
                             Iterable<SSTableReader> sstables,
                             int sstableLevel,
                             RepairInfo repairInfo,
                             IncrementalNodeSyncInfo nodeSyncInfo)
    {
        this(table, mergeCommitLogIntervals(sstables), sstableLevel, repairInfo, nodeSyncInfo, mergeOriginatingHostId(sstables));
    }

    private static IntervalSet<CommitLogPosition> mergeCommitLogIntervals(Iterable<SSTableReader> sstables)
    {
        UUID originatingHostId = mergeOriginatingHostId(sstables);
        IntervalSet.Builder<CommitLogPosition> intervals = new IntervalSet.Builder<>();
        if (originatingHostId != null)
        {
            for (SSTableReader sstable : sstables)
            {
                if (originatingHostId.equals(sstable.getSSTableMetadata().originatingHostId))
                {
                    intervals.addAll(sstable.getSSTableMetadata().commitLogIntervals);
                }
            }
        }
        return intervals.build();
    }

    private static UUID mergeOriginatingHostId(Iterable<SSTableReader> sstables)
    {
        return StorageService.instance.getLocalHostUUID();
    }


    public static EstimatedHistogram defaultCellPerPartitionCountHistogram()
    {
        // EH of 114 can track a max value of 2395318855, i.e., > 2B columns
        return new EstimatedHistogram(114);
    }


    public static EstimatedHistogram defaultPartitionSizeHistogram()
    {
        // EH of 150 can track a max value of 1697806495183, i.e., > 1.5PB
        return new EstimatedHistogram(150);
    }

    private static TombstoneHistogram defaultTombstoneDropTimeHistogram()
    {
        return TombstoneHistogram.createDefault();
    }

    /**
     * Creates an empty {@link StatsMetadata} object.
     * This should generally not be used since all the metadata/stats will be useless, but is use a default in the rare
     * case where the SSTable component is missing.
     *
     * TODO: this is likely never used in practice anymore and may be worth removing. The reason is that the
     * X-Statistics.db files that holds this also holds the {@link SerializationHeader} information for the SSTable,
     * and that's not optional. Or to put it another way, if the component is missing, things will crash.
     */
    public static StatsMetadata emptyStatsMetadata()
    {
        return new StatsMetadata(defaultPartitionSizeHistogram(),
                                 defaultCellPerPartitionCountHistogram(),
                                 IntervalSet.empty(),
                                 Long.MIN_VALUE,
                                 Long.MAX_VALUE,
                                 Integer.MAX_VALUE,
                                 Integer.MAX_VALUE,
                                 0,
                                 Integer.MAX_VALUE,
                                 NO_COMPRESSION_RATIO,
                                 defaultTombstoneDropTimeHistogram(),
                                 0,
                                 null,
                                 Slice.ALL,
                                 true,
                                 true,
                                 -1,
                                 -1,
                                 RepairInfo.NONE,
                                 ZeroCopyMetadata.EMPTY,
                                 IncrementalNodeSyncInfo.NONE,
                                 Collections.emptyMap(),
                                 null);
    }

    public MetadataCollector addKeyHash(long hashed)
    {
        cardinality.offerHashed(hashed);
        return this;
    }

    public MetadataCollector addPartitionSizeInBytes(long partitionSize)
    {
        estimatedPartitionSize.add(partitionSize);
        return this;
    }

    public MetadataCollector addCellPerPartitionCount()
    {
        estimatedCellPerPartitionCount.add(currentPartitionCells);
        currentPartitionCells = 0;
        return this;
    }

    /**
     * Ratio is compressed/uncompressed and it is
     * if you have 1.x then compression isn't helping
     */
    public MetadataCollector addCompressionRatio(long compressed, long uncompressed)
    {
        compressionRatio = (double) compressed/uncompressed;
        return this;
    }

    public void markUnrepaired()
    {
        if (repairInfo.isRepaired())
            this.repairInfo = RepairInfo.NONE;
    }

    public MetadataCollector sstableLevel(int sstableLevel)
    {
        this.sstableLevel = sstableLevel;
        return this;
    }

    @Override
    public void update(LivenessInfo newInfo)
    {
        if (newInfo.isEmpty())
            return;

        updateTimestamp(newInfo.timestamp());
        updateTTL(newInfo.ttl());
        updateLocalDeletionTime(newInfo.localExpirationTime());
    }

    @Override
    public void update(Cell cell)
    {
        ++currentPartitionCells;
        updateTimestamp(cell.timestamp());
        updateTTL(cell.ttl());
        updateLocalDeletionTime(cell.localDeletionTime());
        updateMaxColumnValueLength(cell);
    }

    private void updateMaxColumnValueLength(Cell cell)
    {
        ColumnMetadata column = cell.column();

        AbstractType<?> type = column.type;
        boolean valueIsInCellPath = false;

        if (column.isComplex())
        {
            if (!type.isCollection())
                return;

            CollectionType collectionType = (CollectionType) type;
            switch (collectionType.kind)
            {
                case SET:
                    valueIsInCellPath = true;
                    type = collectionType.nameComparator();
                    break;
                case LIST:
                case MAP:
                    type = collectionType.valueComparator();
            }
        }

        if (!type.isValueLengthFixed() && !type.isTuple() && !type.isUDT() && !type.isCollection())
        {
            int length = valueIsInCellPath ? cell.path().get(0).remaining() : cell.valueLength();
            int maxLength = maxColumnValueLengths.getValue(column);
            if (length > maxLength)
                maxColumnValueLengths.put(column, length);
        }
    }

    @Override
    public void update(ColumnData cd)
    {
        ++totalColumnsSet;
    }

    @Override
    public void updatePartitionDeletion(DeletionTime dt)
    {
        if (!dt.isLive())
            hasPartitionLevelDeletions = true;
        update(dt);
    }

    @Override
    public void update(DeletionTime dt)
    {
        if (!dt.isLive())
        {
            updateTimestamp(dt.markedForDeleteAt());
            updateLocalDeletionTime(dt.localDeletionTime());
        }
    }

    public void updateRowStats()
    {
        ++totalRows;
    }

    private void updateTimestamp(long newTimestamp)
    {
        timestampTracker.update(newTimestamp);
    }

    private void updateLocalDeletionTime(int newLocalDeletionTime)
    {
        localDeletionTimeTracker.update(newLocalDeletionTime);
        if (newLocalDeletionTime != Cell.NO_DELETION_TIME)
            estimatedTombstoneDropTime.update(newLocalDeletionTime);
    }

    private void updateTTL(int newTTL)
    {
        ttlTracker.update(newTTL);
    }

    /**
     * Update clustering min/max.
     * Beware that this is a compaction hot path, so performance sensitive.
     */
    public void updateMinMaxClustering(Clustering clustering)
    {
        // We shouldn't be passing this in the first place, but no point in breaking if we do.
        if (clustering == Clustering.STATIC_CLUSTERING)
            return;

        if (table.comparator.compare(clustering, minClustering) < 0)
            minClustering = clustering.ensureOnHeapAndMinimal();
        if (table.comparator.compare(clustering, maxClustering) > 0)
            maxClustering = clustering.ensureOnHeapAndMinimal();

    }

    public void updateMinMaxClustering(ClusteringBoundOrBoundary clusteringBoundOrBoundary)
    {
        // In a SSTable, every opening marker will be closed, so the start of a range tombstone marker will never be
        // be the maxClustering (the corresponding close might though) and there no point in doing the comparison
        // (and vice-versa for the close). By the same reasoning, a boundary will never be either the min or max
        // clustering and we can save comparisons.
        if (clusteringBoundOrBoundary.isBoundary())
            return;

        if (clusteringBoundOrBoundary.isOpen(false))
        {
            if (table.comparator.compare(clusteringBoundOrBoundary, minClustering) < 0)
                minClustering = clusteringBoundOrBoundary.ensureOnHeapAndMinimal();

        }
        else
        {
            if (table.comparator.compare(clusteringBoundOrBoundary, maxClustering) > 0)
                maxClustering = clusteringBoundOrBoundary.ensureOnHeapAndMinimal();
        }
    }

    public void updateHasLegacyCounterShards(boolean hasLegacyCounterShards)
    {
        this.hasLegacyCounterShards = this.hasLegacyCounterShards || hasLegacyCounterShards;
    }

    /**
     * Creates the slice representing the in-partition data covered by this sstable using {@link #minClustering} and
     * {@link #maxClustering}.
     *
     * <p>Note that if the sstable is empty, we'll create an empty slice (from {@link ClusteringBound#MAX_START} and
     * {@link ClusteringBound#MIN_END}) and so it won't intersect with any other slice.
     *
     * <p>Also note that if the table has no clustering, its rows will use {@link Clustering#EMPTY} (and we won't have
     * range tombstones in this case, CQL doesn't ever generate them in that case), and
     * {@link Slice#make(ClusteringPrefix, ClusteringPrefix)}} will effectively create {@link Slice#ALL} (which is what
     * we want).
     */
    private Slice makeCoveredClustering()
    {
        return Slice.make(minClustering, maxClustering);
    }

    public Map<MetadataType, MetadataComponent> finalizeMetadata(SerializationHeader header)
    {
        Map<MetadataType, MetadataComponent> components = new EnumMap<>(MetadataType.class);
        components.put(MetadataType.VALIDATION, new ValidationMetadata(table));
        components.put(MetadataType.STATS, StatsMetadata.create(estimatedPartitionSize,
                                                                estimatedCellPerPartitionCount,
                                                                commitLogIntervals,
                                                                timestampTracker.minOrDefault(),
                                                                timestampTracker.maxOrDefault(),
                                                                localDeletionTimeTracker.minOrDefault(),
                                                                localDeletionTimeTracker.maxOrDefault(),
                                                                ttlTracker.minOrDefault(),
                                                                ttlTracker.maxOrDefault(),
                                                                compressionRatio,
                                                                estimatedTombstoneDropTime.build(),
                                                                sstableLevel,
                                                                table.comparator.subtypes(),
                                                                makeCoveredClustering(),
                                                                hasLegacyCounterShards,
                                                                hasPartitionLevelDeletions,
                                                                totalColumnsSet,
                                                                totalRows,
                                                                repairInfo,
                                                                ZeroCopyMetadata.EMPTY,
                                                                nodeSyncInfo,
                                                                maxColumnValueLengths,
                                                                originatingHostId));
        components.put(MetadataType.COMPACTION, new CompactionMetadata(cardinality));
        components.put(MetadataType.HEADER, header.toComponent());
        return components;
    }

    private static class MinMaxLongTracker
    {
        long min;
        long max;

        MinMaxLongTracker()
        {
            // Init min/max such that they will trivially accept new values.
            // Note: max >= min -> update has been call at least once
            this.min = Long.MAX_VALUE;
            this.max = Long.MIN_VALUE;
        }

        void update(long value)
        {
            if (value < min)
                min = value;
            if (value > max)
                max = value;
        }

        long minOrDefault()
        {
            return max >= min ? min : Long.MIN_VALUE;
        }

        long maxOrDefault()
        {
            return max >= min ? max : Long.MAX_VALUE;
        }
    }

    private abstract static class MinMaxIntTracker
    {
        private int min;
        private int max;

        MinMaxIntTracker()
        {
            // Init min/max such that they will trivially accept new values.
            // Note: max >= min -> update has been call at least once
            this.min = Integer.MAX_VALUE;
            this.max = Integer.MIN_VALUE;
        }

        void update(int value)
        {
            if (value < min)
                min = value;
            if (value > max)
                max = value;
        }

        int minOrDefault()
        {
            return max >= min ? min : unsetVal();
        }

        int maxOrDefault()
        {
            return max >= min ? max : unsetVal();
        }

        abstract int unsetVal();
    }

    private static class MinMaxTTLTracker extends MinMaxIntTracker
    {
        @Override
        int unsetVal()
        {
            return Cell.NO_TTL;
        }
    }

    private static class MinMaxDeletionTimeTracker extends MinMaxIntTracker
    {
        @Override
        int unsetVal()
        {
            return Cell.NO_DELETION_TIME;
        }
    }

    @VisibleForTesting
    ByteBuffer getMinClusteringValue(int i)
    {
        return minClustering.get(i);
    }

    @VisibleForTesting
    ByteBuffer getMaxClusteringValue(int i)
    {
        return maxClustering.get(i);
    }
}
