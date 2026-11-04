/*
 * Copyright DataStax, Inc.
 *
 * Please see the included license file for details.
 */
package org.apache.cassandra.io.sstable;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import com.google.common.annotations.VisibleForTesting;

import com.clearspring.analytics.stream.cardinality.ICardinality;
import com.datastax.bdp.db.nodesync.IncrementalNodeSyncInfo;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.commitlog.IntervalSet;
import org.apache.cassandra.db.compaction.ArenaSelector;
import org.apache.cassandra.db.compaction.writers.MajorLeveledCompactionWriter;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.repair.RepairInfo;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.schema.TableParams;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.MapsFactory;
import org.apache.cassandra.utils.SetsFactory;

/**
 * Groups information used for creating new SSTable writers.
 * <p>
 * This class facilitates passing down the main parameters needed for {@link SSTableWriter#create}.
 */
public abstract class SSTableWriterCreationHelper
{
    // Even though we keep the TableMetadataRef around ( SSTableWriter wants it anyway), it is important that we
    // separately keep an immutable TableMetadata copy obtained at the creation of the helper: some of the table
    // parameters influence the writer creation (bloomFilterFPChance for instance) and we want to make sure the value
    // for those parameters remain stable during the SSTableWriter creation (note that we could alternatively only
    // keep the TableMetadata and obtain back the TableMetadataRef through SchemaManager.instance when needed, and that
    // would mostly work, but this could be problematic for offline tools where querying SchemaManager.instance may not
    // work).
    private final TableMetadata table;
    private final TableMetadataRef tableRef;

    private final long estimatedKeyCount;
    private final RepairInfo repairInfo;

    private SSTableWriterCreationHelper(TableMetadata table,
                                        TableMetadataRef tableRef,
                                        long estimatedKeyCount,
                                        RepairInfo repairInfo)
    {
        this.table = table;
        this.tableRef = tableRef;
        this.estimatedKeyCount = estimatedKeyCount;
        this.repairInfo = repairInfo;
    }

    private SSTableWriterCreationHelper(TableMetadataRef tableRef,
                                        long estimatedKeyCount,
                                        RepairInfo repairInfo)
    {
        this(tableRef.get(), tableRef, estimatedKeyCount, repairInfo);
    }

    private static long estimateKeys(SSTableReader sstable, boolean hasIndexFile)
    {
        ICardinality keyCardinality = sstable.keyCardinalityEstimator();
        long estimate = keyCardinality == null
                        ? (hasIndexFile ? sstable.estimatedKeys() : 0)
                        : keyCardinality.cardinality();
        return Math.max(estimate, sstable.metadata().params.getInt(TableParams.MIN_INDEX_INTERVAL));
    }

    private static long estimateKeys(TableMetadata table, Iterable<SSTableReader> sstables)
    {
        // Note(Sylvain): I'm not sure why we use minIndexInterval as a min value for the key estimate, but it appears
        // to be what we've done for a long time. That key estimate is used in 2 places: to pre-size structures in
        // the index summary builder, and to size the sstable bloom filter. A possible explanation might be that we
        // divide this number of estimate keys by the minIndexInterval in IndexSummaryBuilder() and we either wanted to
        // be defensive or the code was genuinely breaking with a lower value at some point in history. In any case,
        // this doesn't seem to be necessary anymore but it requires some deeper investigation to make sure and keeping
        // the historical behavior.
        return Math.max(SSTableReader.getApproximateKeyCount(sstables),
                        table.params.getInt(TableParams.MIN_INDEX_INTERVAL));
    }

    private static SSTableWriterCreationHelper forSSTableRewrite(SSTableReader sstable, long estimatedKeyCount)
    {
        return new SSTableWriterCreationHelper(sstable.metadata,
                                               estimatedKeyCount,
                                               sstable.getSSTableMetadata().repairInfo)
        {
            @Override
            public MetadataCollector createMetadataCollector()
            {
                return new MetadataCollector(table(),
                                             Collections.singleton(sstable),
                                             sstable.getSSTableLevel(),
                                             repairInfo(),
                                             sstable.getSSTableMetadata().nodeSyncInfo);
            }

            @Override
            public SerializationHeader createSerializationHeader()
            {
                return new SerializationHeader(true,
                                               table(),
                                               table().regularAndStaticColumns(),
                                               sstable.header.stats());
            }
        };
    }

    /**
     * Creates a helper to create a writer that replaces the provided sstable.
     *
     * @param sstable the table that we want to replace.
     * @return a new helper that can be used to create a {@link SSTableWriter} that will:
     * <ul>
     *     <li>Have the same (estimate of) number of keys than {@code sstable}.</li>
     *     <li>Reuse the same level, {@link RepairInfo}, and {@link SerializationHeader} than {@code sstable}.</li>
     * </ul>
     */
    public static SSTableWriterCreationHelper toReplace(SSTableReader sstable)
    {
        return forSSTableRewrite(sstable, estimateKeys(sstable, true));
    }

    /**
     * Creates a helper to write the result of scrubbing the provided sstable.
     * <p>
     * This behave very similarly to {@link #toReplace}, but it makes sure to not use the index file to estimate keys
     * if {@code hasIndexFile} is false (which means it make uses a fake, and possibly way off, key estimate; this is
     * unlikely however since the index file is only use to compute key estimate if the cardinality estimator isn't
     * found for the sstable, which should only happen for old sstable).
     *
     * @param sstable the sstable being scrubbed.
     * @param hasIndexFile whether {@code sstable} has an index component.
     * @return the created helper, which has the same property than that of {@link #toReplace}, modulo the case of
     * {@code !hasIndexFile} described above.
     */
    public static SSTableWriterCreationHelper toScrub(SSTableReader sstable, boolean hasIndexFile)
    {
        return forSSTableRewrite(sstable, estimateKeys(sstable, hasIndexFile));
    }

    private static SSTableWriterCreationHelper forNewData(TableMetadataRef tableRef,
                                                          long keyCount,
                                                          IntervalSet<CommitLogPosition> commitLogIntervals,
                                                          RegularAndStaticColumns columns,
                                                          EncodingStats stats,
                                                          IncrementalNodeSyncInfo nodeSyncInfo,
                                                          UUID originatingHostId)
    {
        return new SSTableWriterCreationHelper(tableRef, keyCount, RepairInfo.NONE)
        {
            @Override
            public MetadataCollector createMetadataCollector()
            {
                return new MetadataCollector(table(),
                                             commitLogIntervals,
                                             0,
                                             repairInfo(),
                                             nodeSyncInfo,
                                             originatingHostId);
            }

            @Override
            public SerializationHeader createSerializationHeader()
            {
                return new SerializationHeader(true, table(), columns, stats);
            }
        };
    }

    /**
     * Creates a helper to write flushed data.
     * <p>
     * This <b>must</b> be called when we are guaranteed that all the flushed data are visible for reads.
     *
     * @param tableRef the table being flushed.
     * @param keyCount the number of keys being flushed.
     * @param commitLogIntervals the interval of commit log positions covered by the flushed data.
     * @param columns the columns corresponding to the flushed data.
     * @param stats the encoding stats for the flushed data.
     * @return the created helper.
     */
    public static SSTableWriterCreationHelper forFlush(TableMetadataRef tableRef,
                                                       long keyCount,
                                                       IntervalSet<CommitLogPosition> commitLogIntervals,
                                                       RegularAndStaticColumns columns,
                                                       EncodingStats stats)
    {
        // It is safe to grab the incremental NodeSync clock time (through forFlush()) at any time at this point since
        // we know no new writes will be added to the flushed memtable.
        return forNewData(tableRef, keyCount, commitLogIntervals, columns, stats, IncrementalNodeSyncInfo.forFlush(), StorageService.instance.getLocalHostUUID());
    }

    /**
     * Creates a helper to write sstables offline.
     * <p>
     * This is similar to {@link #forFlush}, with the main difference that there is no commit log position covered
     * (also, in the case of an sorted offline writer, the key count and encoding stats will be off, as they are not
     * know upfront) and we cannot provide any incremental NodeSync information.
     *
     * @param tableRef the table being written.
     * @param estimatedKeyCount the estimated number of keys to be written.
     * @param columns columns for the data to write.
     * @param stats encoding stats for the data to write.
     * @return the created helper.
     */
    static SSTableWriterCreationHelper forOfflineSSTableWriter(TableMetadataRef tableRef,
                                                               long estimatedKeyCount,
                                                               RegularAndStaticColumns columns,
                                                               EncodingStats stats)
    {
        return forNewData(tableRef, estimatedKeyCount, IntervalSet.empty(), columns, stats, IncrementalNodeSyncInfo.NONE, null);
    }

    /**
     * Creates a helper to write streamed data.
     *
     * @param tableRef the table whose data is being streamed.
     * @param estimatedKeyCount the estimated number of key streamed.
     * @param repairInfo the repair info for the streamed data.
     * @param nodeSyncInfo the incremental NodeSync info for the streamed data.
     * @param sstableLevel the level to use for the streamed data.
     * @param header the serialization header for the data to write.
     * @return the created helper.
     */
    public static SSTableWriterCreationHelper forStreamed(TableMetadataRef tableRef,
                                                          long estimatedKeyCount,
                                                          RepairInfo repairInfo,
                                                          IncrementalNodeSyncInfo nodeSyncInfo,
                                                          int sstableLevel,
                                                          SerializationHeader header)
    {
        return new SSTableWriterCreationHelper(tableRef, estimatedKeyCount, repairInfo)
        {
            @Override
            public MetadataCollector createMetadataCollector()
            {
                return new MetadataCollector(table(),
                                             IntervalSet.empty(),
                                             sstableLevel,
                                             repairInfo(),
                                             nodeSyncInfo,
                                             null);
            }

            @Override
            public SerializationHeader createSerializationHeader()
            {
                return header;
            }
        };
    }

    /**
     * Creates an helper to write the result of compaction.
     *
     * @param tableRef the table being compacted.
     * @param allReplacedSSTables all the sstable taking part in the compaction. This may include SSTables that can
     *                            be entirely dropped and will thus not truly be compacted.
     * @param actuallyCompactedSSTables the (possibly equal, and often so) subset of {@code allReplacedSSTables}
     *                                  composed of truly compacted sstables (so with the dropped sstables excluded).
     * @param repairInfo the repair information for the compacted table.
     * @param sstableLevel the level at which the sstable(s) resulting from the compaction should be put.
     * @return the created helper.
     */
    public static SSTableWriterCreationHelper toCompact(TableMetadataRef tableRef,
                                                        Iterable<SSTableReader> allReplacedSSTables,
                                                        Iterable<SSTableReader> actuallyCompactedSSTables,
                                                        RepairInfo repairInfo,
                                                        int sstableLevel)
    {
        return new SSTableWriterCreationHelper(tableRef,
                                               estimateKeys(tableRef.get(), actuallyCompactedSSTables),
                                               repairInfo)
        {
            @Override
            public MetadataCollector createMetadataCollector()
            {
                // The collector records, in particular, the interval of original commit log positions that the compacted
                // SSTable(s) account for, so this need to include all replaced SSTables, even those that can be
                // dropped (due to being entirely composed of purgeable deletions).
                return new MetadataCollector(table(),
                                             allReplacedSSTables,
                                             sstableLevel,
                                             repairInfo(),
                                             IncrementalNodeSyncInfo.forCompacting(actuallyCompactedSSTables));
            }

            @Override
            public SerializationHeader createSerializationHeader()
            {
                return SerializationHeader.make(table(), actuallyCompactedSSTables);
            }
        };
    }


    /**
     * Creates a creation helper only suitable for tests.
     * The created helper will create a {@link MetadataCollector} initialized with all default values and a
     * {@link SerializationHeader} that has no encoding stats and assume all columns.
     */
    @VisibleForTesting
    public static SSTableWriterCreationHelper forTest(TableMetadataRef tableRef, long estimatedKeyCount)
    {
        return forTest(tableRef,
                       estimatedKeyCount,
                       new SerializationHeader(true,
                                               tableRef.get(),
                                               tableRef.get().regularAndStaticColumns(),
                                               EncodingStats.NO_STATS));
    }

    /**
     * Creates a creation helper only suitable for tests, that use the provided {@link SerializationHeader} but
     * otherwise all default values for the created {@link MetadataCollector}.
     */
    @VisibleForTesting
    public static SSTableWriterCreationHelper forTest(TableMetadataRef tableRef,
                                                      long estimatedKeyCount,
                                                      SerializationHeader header)
    {
        return new SSTableWriterCreationHelper(tableRef, estimatedKeyCount, RepairInfo.NONE)
        {
            @Override
            public MetadataCollector createMetadataCollector()
            {
                return new MetadataCollector(table());
            }

            @Override
            public SerializationHeader createSerializationHeader()
            {
                return header;
            }
        };
    }

    /**
     * The metadata of the table for which this is a helper, as must be used for the writer creation.
     * <p>
     * Note that the value returned by this method is fixed at creation time and will not be affected by concurrent
     * updates to the table properties (contrarily to {@code tableRef().get()} for instance), and should be used
     * all through the sstable creation (the {@link #tableRef} is provided simply to be passed to the final
     * {@link SSTableReader} that the writer creates).
     */
    public TableMetadata table()
    {
        return table;
    }

    /**
     * _The_ {@link TableMetadataRef} for the table for which this is a helper.
     * <p>
     * See {@link #table} javadoc for why this is rightly the right method to use.
     */
    public TableMetadataRef tableRef()
    {
        return tableRef;
    }

    /** Estimate on the number of keys (partitions) that will be written to the writer this is used to create. */
    public long estimatedKeyCount()
    {
        return estimatedKeyCount;
    }

    /** Information on incremental repair to use for the written SSTable. */
    public RepairInfo repairInfo()
    {
        return repairInfo;
    }

    /**
     * Creates a new creation helper that creates the same writers than this one, except for the encoding stats of
     * the writer that will use the provided minimum timestamp (but otherwise same values than with this helper).
     *
     * @param newMinTimestamp the new minimum timestamp that encoding stats created by the resulting helper should use.
     * @return the newly created helper.
     */
    public SSTableWriterCreationHelper withUpdatedEncodedStatsMinTimestamp(long newMinTimestamp)
    {
        SSTableWriterCreationHelper outer = this;
        return new SSTableWriterCreationHelper(table, tableRef, estimatedKeyCount(), repairInfo())
        {
            @Override
            public MetadataCollector createMetadataCollector()
            {
                return outer.createMetadataCollector();
            }

            @Override
            public SerializationHeader createSerializationHeader()
            {
                SerializationHeader header = outer.createSerializationHeader();
                EncodingStats oldStats = header.stats();
                return header.withNewStats(new EncodingStats(newMinTimestamp, oldStats.minLocalDeletionTime, oldStats.minTTL));
            }
        };
    }

    /**
     * Creates a new creation helper that creates the same writer than this one, except for the advertised estimated
     * key count that will be equal to {@code this.estimatedKeyCount() / splits}.
     * <p>
     * This is typically used when some data ends up split in {@code splits} multiple sstables (by the compaction
     * strategy) and we expect keys will be roughly evenly distributed over the created sstables (or at least,
     * that is our best guess).
     *
     * @param splits the divider to apply to the key estimate of this helper for the returned helper.
     * @return the newly created helper.
     */
    public SSTableWriterCreationHelper forSplittingKeysBy(long splits)
    {
        return splits <= 1 ? this : forKeyRatio(1d/(double)splits);
    }

    public SSTableWriterCreationHelper forShard(int shardIdx,
                                                List<PartitionPosition> boundaries,
                                                long minSstableSizeInBytes,
                                                Set<SSTableReader> sstables,
                                                double overwriteRatio)
    {
        long shardAdjustedSize = 0;
        long shardAdjustedKeyCount = 0;
        for (int i = shardIdx; i < boundaries.size(); i++)
        {
            Set<SSTableReader> sstablesForShard = ArenaSelector.sstablesFor(i, boundaries, sstables);
            for (SSTableReader sstable : sstablesForShard)
            {
                int shardsSpanned = ArenaSelector.shardsSpanned(sstable, boundaries);
                // calculating manually instead of calling ArenaSelector.shardAdjustedSize to save 1 call to ArenaSelector.shardsSpanned
                shardAdjustedSize += sstable.onDiskLength() / shardsSpanned;
                shardAdjustedKeyCount += sstable.estimatedKeys() / shardsSpanned;
            }

            if (shardAdjustedSize > minSstableSizeInBytes)
                break;
        }

        SSTableWriterCreationHelper outer = this;
        return new SSTableWriterCreationHelper(table, tableRef, Math.round(shardAdjustedKeyCount * overwriteRatio), repairInfo())
        {
            @Override
            public MetadataCollector createMetadataCollector()
            {
                return outer.createMetadataCollector();
            }

            @Override
            public SerializationHeader createSerializationHeader()
            {
                return outer.createSerializationHeader();
            }
        };
    }

    /**
     * Creates a new creation helper that creates the same writer than this one, except for the advertised estimated
     * key count that will be equal to {@code this.estimatedKeyCount() * ratio} (rounded).
     * <p>
     * This is similar to {@link #forSplittingKeysBy}, but takes a ratio rather than a divider, which is generally
     * more convenient when we split data in multiple sstables but with an non-uniform distribution of keys among them.
     *
     * @param ratio the ratio to apply to the key estimate of this helper for the returned helper. It must be such that
     *              {@code 0 <= ratio <= 1}.
     * @return the newly created helper.
     *
     * @throws IllegalArgumentException if {@code ratio < 0} or {@code ratio > 1}.
     */
    public SSTableWriterCreationHelper forKeyRatio(double ratio)
    {
        if (ratio < 0d || ratio > 1d)
            throw new IllegalArgumentException("Invalid ratio: " + ratio);

        long newEstimatedKeyCount = Math.round(estimatedKeyCount() * ratio);
        SSTableWriterCreationHelper outer = this;
        return new SSTableWriterCreationHelper(table, tableRef, newEstimatedKeyCount, repairInfo())
        {
            @Override
            public MetadataCollector createMetadataCollector()
            {
                return outer.createMetadataCollector();
            }

            @Override
            public SerializationHeader createSerializationHeader()
            {
                return outer.createSerializationHeader();
            }
        };
    }

    /**
     * Creates a new creation helper that creates the same writer than this one, except for the level of the created
     * sstables that uses the provided level instead.
     * <p>
     * While the level of a sstable is usually known upfront (and thus provided to the original helper), the same
     * helper can be used as base for multiple sstables (in {@link SSTableRewriter}), and in the case of at least
     * {@link MajorLeveledCompactionWriter}, the level may have to change in the middle of writing the data due to
     * a level getting too big and spilling over, hence the need for this method.
     *
     * @param newLevel the level to use for the sstables created by the returned helper.
     * @return the new created helper.
     */
    public SSTableWriterCreationHelper forLevel(int newLevel)
    {
        SSTableWriterCreationHelper outer = this;
        return new SSTableWriterCreationHelper(table, tableRef, estimatedKeyCount(), repairInfo())
        {
            @Override
            public MetadataCollector createMetadataCollector()
            {
                return outer.createMetadataCollector().sstableLevel(newLevel);
            }

            @Override
            public SerializationHeader createSerializationHeader()
            {
                return outer.createSerializationHeader();
            }
        };
    }

    /**
     * Creates a new {@link MetadataCollector} initialized with initial information on the SSTable to write.
     * <p>
     * The returned collector will have been initialized with the following information:
     * <ul>
     *     <li>the table this is a collector for.</li>
     *     <li>the set of commit log position intervals the sstable covers (if any: sstables created offline or streamed
     *     don't have any).</li>
     *     <li>the level of the SSTable (for Leveled Compaction, ignored otherwise).</li>
     *     <li>the incremental repair information for the SSTable to write.</li>
     * </ul>
     */
    public abstract MetadataCollector createMetadataCollector();

    /**
     * Creates the {@link SerializationHeader} to use for the SSTable writer to create.
     */
    public abstract SerializationHeader createSerializationHeader();
}
