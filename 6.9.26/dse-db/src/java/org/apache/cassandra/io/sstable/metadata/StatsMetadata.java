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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.UUID;

import com.datastax.bdp.db.nodesync.IncrementalNodeSyncInfo;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.ClusteringVersion;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.io.ISerializer;
import org.apache.cassandra.repair.RepairInfo;
import org.apache.cassandra.io.sstable.format.Version;

import com.google.common.base.MoreObjects;
import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.commitlog.IntervalSet;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.EstimatedHistogram;
import org.apache.cassandra.utils.MapsFactory;
import org.apache.cassandra.utils.UUIDSerializer;
import org.apache.cassandra.utils.streamhist.TombstoneHistogram;

/**
 * SSTable metadata that always stay on heap.
 *
 * Note that some of the metadata of this class include user data (for instance {@link #coveredClustering}
 * or {@link #zeroCopyMetadata}) and this component must thus be encrypted when encryption is enabled. This is done
 * by {@link MetadataSerializer}.
 */
public class StatsMetadata extends MetadataComponent
{
    public static final IMetadataComponentSerializer serializer = new StatsMetadataSerializer();
    private static final ISerializer<IntervalSet<CommitLogPosition>> commitLogPositionSetSerializer = IntervalSet.serializer(CommitLogPosition.serializer);

    public final EstimatedHistogram estimatedPartitionSize;
    public final EstimatedHistogram estimatedCellPerPartitionCount;
    public final IntervalSet<CommitLogPosition> commitLogIntervals;
    public final long minTimestamp;
    public final long maxTimestamp;
    public final int minLocalDeletionTime;
    public final int maxLocalDeletionTime;
    public final int minTTL;
    public final int maxTTL;
    public final double compressionRatio;
    public final TombstoneHistogram estimatedTombstoneDropTime;
    public final int sstableLevel;
    // Used to serialize min/max clustering. Can be null if the metadata was deserialized from a legacy version
    private final List<AbstractType<?>> clusteringTypes;
    public final Slice coveredClustering;  // needs encryption
    public final boolean hasLegacyCounterShards;
    // TODO: this boolean is used as an approximation of whether a given key can be guaranteed not to have partition
    //  deletions in this sstable. Obviously, this is pretty imprecise: a single partition deletion in the sstable
    //  means we have to assume _any_ key may have a partition deletion. This is still likely useful as workloads that
    //  does not use partition level deletions, or only very rarely, are probably not that rare. But in theory, we could
    //  replace this by a small bloom-filter instead. The only downside being that we'd have to care about the size of
    //  this bloom filters not getting out of hands, and it's a tiny bit unclear if it's worth the added complexity.
    public final boolean hasPartitionLevelDeletions;
    public final long totalColumnsSet;
    public final long totalRows;
    public final RepairInfo repairInfo;
    public final ZeroCopyMetadata zeroCopyMetadata; // needs encryption
    public final IncrementalNodeSyncInfo nodeSyncInfo;
    public final UUID originatingHostId;

    /**
     * Maps the names of the variable-width, non-complex columns to their max value length.
     *
     * We use the column name (as it is returned by {@link ColumnMetadata#name#bytes}) as the map key instead of the
     * {@link ColumnMetadata} to avoid dependencies on the schema during deserialization.
     */
    private final Map<ByteBuffer, Integer> maxColumnValueLengths;

    StatsMetadata(EstimatedHistogram estimatedPartitionSize,
                  EstimatedHistogram estimatedCellPerPartitionCount,
                  IntervalSet<CommitLogPosition> commitLogIntervals,
                  long minTimestamp,
                  long maxTimestamp,
                  int minLocalDeletionTime,
                  int maxLocalDeletionTime,
                  int minTTL,
                  int maxTTL,
                  double compressionRatio,
                  TombstoneHistogram estimatedTombstoneDropTime,
                  int sstableLevel,
                  List<AbstractType<?>> clusteringTypes,
                  Slice coveredClustering,
                  boolean hasLegacyCounterShards,
                  boolean hasPartitionLevelDeletions,
                  long totalColumnsSet,
                  long totalRows,
                  RepairInfo repairInfo,
                  ZeroCopyMetadata zeroCopyMetadata,
                  IncrementalNodeSyncInfo nodeSyncInfo,
                  Map<ByteBuffer, Integer> maxColumnValueLengths,
                  UUID originatingHostId)
    {
        this.estimatedPartitionSize = estimatedPartitionSize;
        this.estimatedCellPerPartitionCount = estimatedCellPerPartitionCount;
        this.commitLogIntervals = commitLogIntervals;
        this.minTimestamp = minTimestamp;
        this.maxTimestamp = maxTimestamp;
        this.minLocalDeletionTime = minLocalDeletionTime;
        this.maxLocalDeletionTime = maxLocalDeletionTime;
        this.minTTL = minTTL;
        this.maxTTL = maxTTL;
        this.compressionRatio = compressionRatio;
        this.estimatedTombstoneDropTime = estimatedTombstoneDropTime;
        this.sstableLevel = sstableLevel;
        this.clusteringTypes = clusteringTypes;
        this.coveredClustering = coveredClustering;
        this.hasLegacyCounterShards = hasLegacyCounterShards;
        this.hasPartitionLevelDeletions = hasPartitionLevelDeletions;
        this.totalColumnsSet = totalColumnsSet;
        this.totalRows = totalRows;
        this.repairInfo = repairInfo;
        this.zeroCopyMetadata = zeroCopyMetadata;
        this.nodeSyncInfo = nodeSyncInfo;
        this.maxColumnValueLengths = maxColumnValueLengths;
        this.originatingHostId = originatingHostId;
    }

    public static StatsMetadata create(EstimatedHistogram estimatedPartitionSize,
                                       EstimatedHistogram estimatedColumnCount,
                                       IntervalSet<CommitLogPosition> commitLogIntervals,
                                       long minTimestamp,
                                       long maxTimestamp,
                                       int minLocalDeletionTime,
                                       int maxLocalDeletionTime,
                                       int minTTL,
                                       int maxTTL,
                                       double compressionRatio,
                                       TombstoneHistogram estimatedTombstoneDropTime,
                                       int sstableLevel,
                                       List<AbstractType<?>> clusteringTypes,
                                       Slice coveredClustering,
                                       boolean hasLegacyCounterShards,
                                       boolean hasPartitionLevelDeletions,
                                       long totalColumnsSet,
                                       long totalRows,
                                       RepairInfo repairInfo,
                                       ZeroCopyMetadata zeroCopyMetadata,
                                       IncrementalNodeSyncInfo nodeSyncInfo,
                                       Map<ColumnMetadata, Integer> maxColumnValueLengths,
                                       UUID originatingHostId)
    {
        Map<ByteBuffer, Integer> maxColumnValueLengthsByName;
        if (maxColumnValueLengths.isEmpty())
        {
            maxColumnValueLengthsByName = Collections.emptyMap();
        }
        else
        {
            maxColumnValueLengthsByName = MapsFactory.newObject2IntMapForSize(-1, maxColumnValueLengths.size());
            maxColumnValueLengths.forEach((c, l) -> maxColumnValueLengthsByName.put(c.name.bytes, l));
        }

        return new StatsMetadata(estimatedPartitionSize,
                                 estimatedColumnCount,
                                 commitLogIntervals,
                                 minTimestamp,
                                 maxTimestamp,
                                 minLocalDeletionTime,
                                 maxLocalDeletionTime,
                                 minTTL,
                                 maxTTL,
                                 compressionRatio,
                                 estimatedTombstoneDropTime,
                                 sstableLevel,
                                 clusteringTypes,
                                 coveredClustering,
                                 hasLegacyCounterShards,
                                 hasPartitionLevelDeletions,
                                 totalColumnsSet,
                                 totalRows,
                                 repairInfo,
                                 zeroCopyMetadata,
                                 nodeSyncInfo,
                                 maxColumnValueLengthsByName,
                                 originatingHostId);
    }

    @Override
    public MetadataType getType()
    {
        return MetadataType.STATS;
    }

    /**
     * @param gcBefore gc time in seconds
     * @return estimated droppable tombstone ratio at given gcBefore time.
     */
    public double getEstimatedDroppableTombstoneRatio(int gcBefore)
    {
        long estimatedColumnCount = this.estimatedCellPerPartitionCount.mean() * this.estimatedCellPerPartitionCount.count();
        if (estimatedColumnCount > 0)
        {
            double droppable = getDroppableTombstonesBefore(gcBefore);
            return droppable / estimatedColumnCount;
        }
        return 0.0f;
    }

    /**
     * @param gcBefore gc time in seconds
     * @return amount of droppable tombstones
     */
    public double getDroppableTombstonesBefore(int gcBefore)
    {
        return estimatedTombstoneDropTime.sum(gcBefore);
    }

    /**
     * Returns the max value length for the specified column, or {@link OptionalInt#empty()} if the
     * metric is not available. The latter will happen if:
     * <ul>
     *     <li>The sstable version doesn't track column value lengths.</li>
     *     <li>The sstable doesn't contain any value for the specified column.</li>
     *     <li>The type of the column has fixed length, which makes tracking the max length redundant.</li>
     *     <li>The type of the column is a tuple or a UDT, which makes the column contain different data types.</li>
     *     <li>The type of the column is frozen, which would require deserializing values during tracking.</li>
     * </ul>
     *
     * @param column a column metadata
     * @return the max value length for the column, in bytes, or {@link OptionalInt#empty()} if it's not available.
     */
    public OptionalInt getMaxColumnValueLength(ColumnMetadata column)
    {
        Integer maxLength = maxColumnValueLengths.get(column.name.bytes);
        return maxLength == null ? OptionalInt.empty() : OptionalInt.of(maxLength);
    }

    public StatsMetadata mutateLevel(int newLevel)
    {
        return new StatsMetadata(estimatedPartitionSize,
                                 estimatedCellPerPartitionCount,
                                 commitLogIntervals,
                                 minTimestamp,
                                 maxTimestamp,
                                 minLocalDeletionTime,
                                 maxLocalDeletionTime,
                                 minTTL,
                                 maxTTL,
                                 compressionRatio,
                                 estimatedTombstoneDropTime,
                                 newLevel,
                                 clusteringTypes,
                                 coveredClustering,
                                 hasLegacyCounterShards,
                                 hasPartitionLevelDeletions,
                                 totalColumnsSet,
                                 totalRows,
                                 repairInfo,
                                 zeroCopyMetadata,
                                 nodeSyncInfo,
                                 maxColumnValueLengths,
                                 originatingHostId);
    }

    public StatsMetadata mutateRepairedInfo(RepairInfo newRepairInfo)
    {
        return new StatsMetadata(estimatedPartitionSize,
                                 estimatedCellPerPartitionCount,
                                 commitLogIntervals,
                                 minTimestamp,
                                 maxTimestamp,
                                 minLocalDeletionTime,
                                 maxLocalDeletionTime,
                                 minTTL,
                                 maxTTL,
                                 compressionRatio,
                                 estimatedTombstoneDropTime,
                                 sstableLevel,
                                 clusteringTypes,
                                 coveredClustering,
                                 hasLegacyCounterShards,
                                 hasPartitionLevelDeletions,
                                 totalColumnsSet,
                                 totalRows,
                                 newRepairInfo,
                                 zeroCopyMetadata,
                                 nodeSyncInfo,
                                 maxColumnValueLengths,
                                 originatingHostId);
    }

    public StatsMetadata mutateZeroCopy(ZeroCopyMetadata newZeroCopyMetadata)
    {
        return new StatsMetadata(estimatedPartitionSize,
                                 estimatedCellPerPartitionCount,
                                 commitLogIntervals,
                                 minTimestamp,
                                 maxTimestamp,
                                 minLocalDeletionTime,
                                 maxLocalDeletionTime,
                                 minTTL,
                                 maxTTL,
                                 compressionRatio,
                                 estimatedTombstoneDropTime,
                                 sstableLevel,
                                 clusteringTypes,
                                 coveredClustering,
                                 hasLegacyCounterShards,
                                 hasPartitionLevelDeletions,
                                 totalColumnsSet,
                                 totalRows,
                                 repairInfo,
                                 newZeroCopyMetadata,
                                 nodeSyncInfo,
                                 maxColumnValueLengths,
                                 originatingHostId);
    }

    public StatsMetadata mutateIncrementalNodeSyncInfo(IncrementalNodeSyncInfo newNodeSyncInfo)
    {
        return new StatsMetadata(estimatedPartitionSize,
                                 estimatedCellPerPartitionCount,
                                 commitLogIntervals,
                                 minTimestamp,
                                 maxTimestamp,
                                 minLocalDeletionTime,
                                 maxLocalDeletionTime,
                                 minTTL,
                                 maxTTL,
                                 compressionRatio,
                                 estimatedTombstoneDropTime,
                                 sstableLevel,
                                 clusteringTypes,
                                 coveredClustering,
                                 hasLegacyCounterShards,
                                 hasPartitionLevelDeletions,
                                 totalColumnsSet,
                                 totalRows,
                                 repairInfo,
                                 zeroCopyMetadata,
                                 newNodeSyncInfo,
                                 maxColumnValueLengths,
                                 originatingHostId);
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;

        StatsMetadata that = (StatsMetadata) o;
        return new EqualsBuilder()
                       .append(estimatedPartitionSize, that.estimatedPartitionSize)
                       .append(estimatedCellPerPartitionCount, that.estimatedCellPerPartitionCount)
                       .append(commitLogIntervals, that.commitLogIntervals)
                       .append(minTimestamp, that.minTimestamp)
                       .append(maxTimestamp, that.maxTimestamp)
                       .append(minLocalDeletionTime, that.minLocalDeletionTime)
                       .append(maxLocalDeletionTime, that.maxLocalDeletionTime)
                       .append(minTTL, that.minTTL)
                       .append(maxTTL, that.maxTTL)
                       .append(compressionRatio, that.compressionRatio)
                       .append(estimatedTombstoneDropTime, that.estimatedTombstoneDropTime)
                       .append(sstableLevel, that.sstableLevel)
                       .append(coveredClustering, that.coveredClustering)
                       .append(hasLegacyCounterShards, that.hasLegacyCounterShards)
                       .append(hasPartitionLevelDeletions, that.hasPartitionLevelDeletions)
                       .append(totalColumnsSet, that.totalColumnsSet)
                       .append(totalRows, that.totalRows)
                       .append(repairInfo, that.repairInfo)
                       .append(zeroCopyMetadata, that.zeroCopyMetadata)
                       .append(nodeSyncInfo, that.nodeSyncInfo)
                       .append(maxColumnValueLengths, that.maxColumnValueLengths)
                       .append(originatingHostId, that.originatingHostId)
                       .build();
    }

    @Override
    public int hashCode()
    {
        return new HashCodeBuilder()
                       .append(estimatedPartitionSize)
                       .append(estimatedCellPerPartitionCount)
                       .append(commitLogIntervals)
                       .append(minTimestamp)
                       .append(maxTimestamp)
                       .append(minLocalDeletionTime)
                       .append(maxLocalDeletionTime)
                       .append(minTTL)
                       .append(maxTTL)
                       .append(compressionRatio)
                       .append(estimatedTombstoneDropTime)
                       .append(sstableLevel)
                       .append(coveredClustering)
                       .append(hasLegacyCounterShards)
                       .append(hasPartitionLevelDeletions)
                       .append(totalColumnsSet)
                       .append(totalRows)
                       .append(repairInfo)
                       .append(zeroCopyMetadata)
                       .append(nodeSyncInfo)
                       .append(maxColumnValueLengths)
                       .append(originatingHostId)
                       .build();
    }

    @Override
    public String toString()
    {
        return MoreObjects.toStringHelper(this)
                          .add("estimatedPartitionSize", estimatedPartitionSize)
                          .add("estimatedColumnCount", estimatedCellPerPartitionCount)
                          .add("commitLogIntervals", commitLogIntervals)
                          .add("minTimestamp", minTimestamp)
                          .add("maxTimestamp", maxTimestamp)
                          .add("minLocalDeletionTime", minLocalDeletionTime)
                          .add("maxLocalDeletionTime", maxLocalDeletionTime)
                          .add("minTTL", minTTL)
                          .add("maxTTL", maxTTL)
                          .add("compressionRatio", compressionRatio)
                          .add("estimatedTombstoneDropTime", estimatedTombstoneDropTime)
                          .add("sstableLevel", sstableLevel)
                          .add("coveredClustering", coveredClustering)
                          .add("hasLegacyCounterShards", hasLegacyCounterShards)
                          .add("hasPartitionLevelDeletions", hasPartitionLevelDeletions)
                          .add("totalColumnsSet", totalColumnsSet)
                          .add("totalRows", totalRows)
                          .add("repairInfo", repairInfo)
                          .add("zeroCopyMetadata", zeroCopyMetadata)
                          .add("nodeSyncInfo", nodeSyncInfo)
                          .add("maxColumnValueLengths", maxColumnValueLengths)
                          .add("originatingHostId", originatingHostId)
                          .toString();
    }

    public static class StatsMetadataSerializer implements IMetadataComponentSerializer<StatsMetadata>
    {
        @Override
        public int serializedSize(Version version, StatsMetadata component)
        {
            int size = 0;
            size += EstimatedHistogram.serializer.serializedSize(component.estimatedPartitionSize);
            size += EstimatedHistogram.serializer.serializedSize(component.estimatedCellPerPartitionCount);
            size += CommitLogPosition.serializer.serializedSize(component.commitLogIntervals.upperBound().orElse(CommitLogPosition.NONE));
            size += 8 + 8 + 4 + 4 + 4 + 4 + 8 + 8; // mix/max timestamp(long), min/maxLocalDeletionTime(int), min/max TTL, compressionRatio(double), repairedAt (long)
            size += TombstoneHistogram.serializer.serializedSize(component.estimatedTombstoneDropTime);
            size += TypeSizes.sizeof(component.sstableLevel);

            // Legacy min/max clustering values if appropriate
            if (version.hasImprovedMinMax())
            {
                size += AbstractType.serializer.serializedListSize(component.clusteringTypes);
                size += Slice.serializer.serializedSize(component.coveredClustering,
                                                        ClusteringVersion.OSS_30,
                                                        component.clusteringTypes);
            }
            else
            {
                ClusteringBound minClustering = component.coveredClustering.start();
                size += 4;
                for (int i = 0; i < minClustering.size(); i++)
                    size += 2 + minClustering.get(i).remaining(); // with short length

                ClusteringBound maxClustering = component.coveredClustering.start();
                size += 4;
                for (int i = 0; i < maxClustering.size(); i++)
                    size += 2 + maxClustering.get(i).remaining(); // with short length
            }

            size += TypeSizes.sizeof(component.hasLegacyCounterShards);
            size += 8 + 8; // totalColumnsSet, totalRows
            if (version.hasCommitLogLowerBound())
                size += CommitLogPosition.serializer.serializedSize(component.commitLogIntervals.lowerBound().orElse(CommitLogPosition.NONE));
            if (version.hasCommitLogIntervals())
                size += commitLogPositionSetSerializer.serializedSize(component.commitLogIntervals);

            if (version.hasPendingRepair())
            {
                size += 1;
                if (component.repairInfo.isPending())
                    size += UUIDSerializer.serializer.serializedSize(component.repairInfo.pendingRepair());
            }

            if (version.supportsZeroCopy())
            {
                size += 1;
                if (component.zeroCopyMetadata.exists())
                    size += ZeroCopyMetadata.serializer.serializedSize(component.zeroCopyMetadata);
            }

            if (version.hasIncrementalNodeSyncMetadata())
                size += component.nodeSyncInfo.serializedSize();

            if (version.hasMaxColumnValueLengths())
            {
                size += 4; // num columns
                for (Map.Entry<ByteBuffer, Integer> entry : component.maxColumnValueLengths.entrySet())
                    size += ByteBufferUtil.serializedSizeWithVIntLength(entry.getKey()) + 4; // column name, max value length
            }

            if (version.hasIsTransient())
            {
                size += TypeSizes.sizeOfBool();
            }

            if (version.hasPartitionLevelDeletionsPresenceMarker())
                size += TypeSizes.sizeof(component.hasPartitionLevelDeletions);

            if (version.hasOriginatingHostId())
            {
                size += 1; // boolean: is originatingHostId present
                if (component.originatingHostId != null)
                {
                    size += UUIDSerializer.serializer.serializedSize(component.originatingHostId);
                }
            }

            if (version.hasTokenSpaceCoverage())
            {
                size += Double.BYTES;
            }

            return size;
        }

        @Override
        public void serialize(Version version, StatsMetadata component, DataOutputPlus out) throws IOException
        {
            EstimatedHistogram.serializer.serialize(component.estimatedPartitionSize, out);
            EstimatedHistogram.serializer.serialize(component.estimatedCellPerPartitionCount, out);
            CommitLogPosition.serializer.serialize(component.commitLogIntervals.upperBound().orElse(CommitLogPosition.NONE), out);
            out.writeLong(component.minTimestamp);
            out.writeLong(component.maxTimestamp);
            out.writeInt(component.minLocalDeletionTime);
            out.writeInt(component.maxLocalDeletionTime);
            out.writeInt(component.minTTL);
            out.writeInt(component.maxTTL);
            out.writeDouble(component.compressionRatio);
            TombstoneHistogram.serializer.serialize(component.estimatedTombstoneDropTime, out);
            out.writeInt(component.sstableLevel);
            out.writeLong(component.repairInfo.repairedAt());

            if (version.hasImprovedMinMax())
            {
                assert component.clusteringTypes != null;
                AbstractType.serializer.serializeList(component.clusteringTypes, out);
                Slice.serializer.serialize(component.coveredClustering,
                                           out,
                                           ClusteringVersion.OSS_30,
                                           component.clusteringTypes);
            }
            else
            {
                ClusteringBound minClustering = component.coveredClustering.start();
                out.writeInt(minClustering.size());
                for (int i = 0; i < minClustering.size(); i++)
                    ByteBufferUtil.writeWithShortLength(minClustering.get(i), out);
                ClusteringBound maxClustering = component.coveredClustering.end();
                out.writeInt(maxClustering.size());
                for (int i = 0; i < maxClustering.size(); i++)
                    ByteBufferUtil.writeWithShortLength(maxClustering.get(i), out);
            }

            out.writeBoolean(component.hasLegacyCounterShards);

            out.writeLong(component.totalColumnsSet);
            out.writeLong(component.totalRows);

            if (version.hasCommitLogLowerBound())
                CommitLogPosition.serializer.serialize(component.commitLogIntervals.lowerBound().orElse(CommitLogPosition.NONE), out);
            if (version.hasCommitLogIntervals())
                commitLogPositionSetSerializer.serialize(component.commitLogIntervals, out);

            if (version.hasPendingRepair())
            {
                if (component.repairInfo.isPending())
                {
                    out.writeByte(1);
                    UUIDSerializer.serializer.serialize(component.repairInfo.pendingRepair(), out);
                }
                else
                {
                    out.writeByte(0);
                }
            }

            if (version.supportsZeroCopy())
            {
                if (component.zeroCopyMetadata != null && component.zeroCopyMetadata.exists())
                {
                    out.writeByte(1);
                    ZeroCopyMetadata.serializer.serialize(component.zeroCopyMetadata, out);
                }
                else
                {
                    out.writeByte(0);
                }
            }

            if (version.hasIncrementalNodeSyncMetadata())
                component.nodeSyncInfo.serialize(out);

            if (version.hasMaxColumnValueLengths())
            {
                out.writeInt(component.maxColumnValueLengths.size());
                for (Map.Entry<ByteBuffer, Integer> entry : component.maxColumnValueLengths.entrySet())
                {
                    ByteBufferUtil.writeWithVIntLength(entry.getKey(), out);
                    out.writeInt(entry.getValue());
                }
            }

            if (version.hasIsTransient())
            {
                out.writeBoolean(false);
            }

            if (version.hasPartitionLevelDeletionsPresenceMarker())
                out.writeBoolean(component.hasPartitionLevelDeletions);

            if (version.hasOriginatingHostId())
            {
                if (component.originatingHostId != null)
                {
                    out.writeByte(1);
                    UUIDSerializer.serializer.serialize(component.originatingHostId, out);
                }
                else
                {
                    out.writeByte(0);
                }
            }

            if (version.hasTokenSpaceCoverage())
            {
                out.writeDouble(Double.NaN);
            }
        }

        @Override
        public StatsMetadata deserialize(Version version, DataInputPlus in) throws IOException
        {
            EstimatedHistogram partitionSizes = EstimatedHistogram.serializer.deserialize(in);
            EstimatedHistogram columnCounts = EstimatedHistogram.serializer.deserialize(in);
            CommitLogPosition commitLogLowerBound = CommitLogPosition.NONE, commitLogUpperBound;
            commitLogUpperBound = CommitLogPosition.serializer.deserialize(in);
            long minTimestamp = in.readLong();
            long maxTimestamp = in.readLong();
            int minLocalDeletionTime = in.readInt();
            int maxLocalDeletionTime = in.readInt();
            int minTTL = in.readInt();
            int maxTTL = in.readInt();
            double compressionRatio = in.readDouble();
            TombstoneHistogram tombstoneHistogram = TombstoneHistogram.serializer.deserialize(in);
            int sstableLevel = in.readInt();
            long repairedAt = in.readLong();

            List<AbstractType<?>> clusteringTypes = null;
            Slice coveredClustering = Slice.ALL;
            if (version.hasImprovedMinMax())
            {
                clusteringTypes = AbstractType.serializer.deserializeList(in);
                coveredClustering = Slice.serializer.deserialize(in, ClusteringVersion.OSS_30, clusteringTypes);
            }
            else
            {
                // We always deserialize the min/max clustering values if they are there, but we ignore them for
                // legacy sstables where !hasAccurateMinMax due to CASSANDRA-14861/DB-3691
                int colCount = in.readInt();
                ByteBuffer[] minClusteringValues = new ByteBuffer[colCount];
                for (int i = 0; i < colCount; i++)
                    minClusteringValues[i] = ByteBufferUtil.readWithShortLength(in);

                colCount = in.readInt();
                ByteBuffer[] maxClusteringValues = new ByteBuffer[colCount];
                for (int i = 0; i < colCount; i++)
                    maxClusteringValues[i] = ByteBufferUtil.readWithShortLength(in);

                if (version.hasAccurateLegacyMinMax())
                    coveredClustering = Slice.make(ClusteringBound.inclusiveStartOf(minClusteringValues),
                                                   ClusteringBound.inclusiveEndOf(maxClusteringValues));
            }

            boolean hasLegacyCounterShards = in.readBoolean();

            long totalColumnsSet = in.readLong();
            long totalRows = in.readLong();

            if (version.hasCommitLogLowerBound())
                commitLogLowerBound = CommitLogPosition.serializer.deserialize(in);
            IntervalSet<CommitLogPosition> commitLogIntervals;
            if (version.hasCommitLogIntervals())
                commitLogIntervals = commitLogPositionSetSerializer.deserialize(in);
            else
                commitLogIntervals = new IntervalSet<>(commitLogLowerBound, commitLogUpperBound);

            UUID pendingRepair = null;
            if (version.hasPendingRepair() && in.readByte() != 0)
            {
                pendingRepair = UUIDSerializer.serializer.deserialize(in);
            }

            ZeroCopyMetadata zeroCopy = ZeroCopyMetadata.EMPTY;
            if (version.supportsZeroCopy() && in.readByte() != 0)
            {
                zeroCopy = ZeroCopyMetadata.serializer.deserialize(in);
            }

            IncrementalNodeSyncInfo nodeSyncInfo = version.hasIncrementalNodeSyncMetadata()
                                        ? IncrementalNodeSyncInfo.deserialize(in)
                                        : IncrementalNodeSyncInfo.NONE;

            Map<ByteBuffer, Integer> maxColumnValueLengths;
            if (version.hasMaxColumnValueLengths())
            {
                int colCount = in.readInt();
                maxColumnValueLengths = MapsFactory.newObject2IntMapForSize(-1, colCount);

                for (int i = 0; i < colCount; i++)
                    maxColumnValueLengths.put(ByteBufferUtil.readWithVIntLength(in), in.readInt());
            }
            else
            {
                maxColumnValueLengths = Collections.emptyMap();
            }

            if (version.hasIsTransient())
            {
                in.readBoolean(); // ignore transient value
            }

            // If not recorded, the only time we can guarantee there is no partition level deletion is if there is no
            // deletion at all. Otherwise, we have to assume there may be some.
            boolean hasPartitionLevelDeletions = version.hasPartitionLevelDeletionsPresenceMarker()
                                                 ? in.readBoolean()
                                                 : minLocalDeletionTime != Cell.NO_DELETION_TIME;

            UUID hostId = null;
            if (version.hasOriginatingHostId() && in.readByte() != 0)
            {
                hostId = UUIDSerializer.serializer.deserialize(in);
            }

            if (version.hasTokenSpaceCoverage())
            {
                in.readDouble(); // ignore the coverage value
            }

            return new StatsMetadata(partitionSizes,
                                     columnCounts,
                                     commitLogIntervals,
                                     minTimestamp,
                                     maxTimestamp,
                                     minLocalDeletionTime,
                                     maxLocalDeletionTime,
                                     minTTL,
                                     maxTTL,
                                     compressionRatio,
                                     tombstoneHistogram,
                                     sstableLevel,
                                     clusteringTypes,
                                     coveredClustering,
                                     hasLegacyCounterShards,
                                     hasPartitionLevelDeletions,
                                     totalColumnsSet,
                                     totalRows,
                                     RepairInfo.fromSSTableStats(repairedAt, pendingRepair),
                                     zeroCopy,
                                     nodeSyncInfo,
                                     maxColumnValueLengths,
                                     hostId);
        }
    }
}
