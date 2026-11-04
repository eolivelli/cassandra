/*
 * Copyright DataStax, Inc.
 *
 * Please see the included license file for details.
 */

package org.apache.cassandra.io.sstable.format;

import org.apache.cassandra.config.CFMetaData;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;

public final class MMappedDiskAccessModeDecider
{
    /**
     * This constant holds the package and class name of a class from dse-core module.
     * All subclasses of {@code AbstractCompactionStrategy} class are located in dse-db except of {@code MemoryOnlyStrategy}.
     * We need to make a decision to use mmap mode for those tables which have {@code MemoryOnlyStrategy} as a compaction strategy.
     * The decision has to be made based on used strategy. There is no easy and low-effort way to verify
     * {@code MemoryOnlyStrategy} is used so we are storing the class reference as const to compare it with object stored in {@code CompactionParams}.
     */
    private static final String MEMORY_ONLY_STRATEGY_CLASS_NAME = "org.apache.cassandra.db.compaction.MemoryOnlyStrategy";

    private MMappedDiskAccessModeDecider()
    {
    }

    public static boolean isDataMMapped(CFMetaData metadata)
    {
        return isMMapMode(metadata, DatabaseDescriptor.getDiskAccessMode());
    }

    public static boolean isIndexMMapped(CFMetaData metaData)
    {
        return isMMapMode(metaData, DatabaseDescriptor.getIndexAccessMode());
    }

    private static boolean isMMapMode(CFMetaData metadata, Config.DiskAccessMode fallbackValue)
    {
        if (isMemoryOnlyStrategy(metadata))
        {
            return true;
        }

        return fallbackValue == Config.DiskAccessMode.mmap;
    }

    private static boolean isMemoryOnlyStrategy(CFMetaData metadata)
    {
        return metadata.params.compaction.klass().getName().contains(MEMORY_ONLY_STRATEGY_CLASS_NAME);
    }
}
