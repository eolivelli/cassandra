/*
 * Copyright DataStax, Inc.
 *
 * Please see the included license file for details.
 */

package com.datastax.bdp.db.backups.sstables;

import java.io.File;
import java.util.Set;

import com.datastax.bdp.db.backups.destinations.BlobStore;
import com.datastax.bdp.db.backups.destinations.BlobStorePath;
import com.datastax.bdp.db.backups.executor.RestoreException;
import com.datastax.bdp.db.backups.metadata.SSTableMetadata;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.TableMetadataRef;

/**
 * A BackedUpSSTable represents a sstable that is backed up and it will be restored. We use this class in order to keep
 * track of the new sstable using a LifecycleTransaction.
 */
public final class BackedUpSSTable extends SSTable
{
    protected final SSTableMetadata sstableMetadata;

    BackedUpSSTable(Descriptor descriptor, Set<Component> components, TableMetadataRef metadata, SSTableMetadata sstableMetadata)
    {
        super(descriptor, components, metadata, DatabaseDescriptor.getDiskOptimizationStrategy());
        this.sstableMetadata = sstableMetadata;
    }

    /**
     * Creates a new BackedUpSSTable given the {@param sstableMetadata} that represents a sstable that will be restored.
     * Depending on the format it will use a given implementation of this class that takes care of downloading it.
     *
     * @param keyspace the keyspace to which belong the SSTable
     * @param sstableMetadata the stored sstable intended to be restored
     * @param store the {@link BlobStore} where the sstable is stored
     * @return a new sstable stored remotely ready to be downloaded
     */
    public static BackedUpSSTable createBackedUpSSTable(String keyspace, SSTableMetadata sstableMetadata, BlobStore store)
    {
        long sizeInBytes = sstableMetadata.getTotalSizeInBytes(store);

        ColumnFamilyStore cfs = Keyspace.open(keyspace)
                                        .getColumnFamilyStore(sstableMetadata.table());

        File dataDir = getDirectoryForSSTable(cfs, sizeInBytes, sstableMetadata.firstKey().orElse(null));
        Descriptor descriptor = cfs.newSSTableDescriptor(dataDir, sstableMetadata.version, sstableMetadata.version.getType());

        return new BackedUpSSTable(descriptor, sstableMetadata.getComponents(), cfs.metadata, sstableMetadata);
    }

    /**
     * Downloads this sstable into disk.
     *
     * @param blobStore the blobstore used to download the sstable components
     * @return a {@link SSTableReader}
     */
    public SSTableReader download(BlobStore blobStore)
    {
        checkRequiredComponents(blobStore);

        if (!descriptor.isCompatible())
            throw new RestoreException(String.format("Cannot restore incompatible SSTable. Current version %s, backup file: %s",
                                                     descriptor.getFormat().getLatestVersion(),
                                                     descriptor));

        for (Component component : sstableMetadata.getComponentPaths().keySet())
        {
            blobStore.downloadBlob(sstableMetadata.getComponentPath(component),
                                   descriptor.filenameFor(component).toPath());
        }

        return SSTableReader.open(descriptor, components, metadata);
    }

    private void checkRequiredComponents(BlobStore blobStore)
    {
        for (Component requiredComponent : SSTableReader.requiredComponents(descriptor))
        {
            BlobStorePath componentPath = sstableMetadata.getComponentPath(requiredComponent);
            if (componentPath == null || !blobStore.blobExists(componentPath))
                throw new RestoreException(String.format("The %s component is missing for the sstable: %s",
                                                         requiredComponent, descriptor));
        }
    }

    /**
     * Returns a new descriptor for the given {@param cfs} table taking into account size and the {@param firstKey}
     * in order to provide a valid disk for JBOD configurations.
     * @param cfs the table to get the descriptor
     * @param sizeInBytes the size of the new sstable
     * @param firstKey the first key of the new sstable
     * @return a new descriptor for the given {@param cfs} with the same format as the sstable
     */
    Descriptor getNewDescriptor(ColumnFamilyStore cfs, long sizeInBytes, DecoratedKey firstKey)
    {
        File directoryForSSTable = getDirectoryForSSTable(cfs, sizeInBytes, firstKey);
        return cfs.newSSTableDescriptor(directoryForSSTable, sstableMetadata.version, sstableMetadata.version.getType());
    }

    /**
     * Returns a suitable directory for the given {@param sstable} and {@param sizeInBytes}.
     *
     * <p>If possible this method will return a directory that honors JBOD disk boundaries.     *
     * If there isn't enough disk space an {@link IllegalStateException} is thrown.</p>
     *
     * @param sizeInBytes sstable size
     * @return a directory suited for {@param sstable} restore
     */
    static File getDirectoryForSSTable(ColumnFamilyStore cfs, long sizeInBytes, DecoratedKey firstKey)
    {
        try
        {
            Directories directories = cfs.getDirectories();
            return firstKey != null ? directories.getWriteableLocationAsFile(cfs, firstKey, sizeInBytes)
                                    : directories.getWriteableLocationAsFile(sizeInBytes);
        }
        catch (FSWriteError e)
        {
            throw new IllegalStateException(e);
        }
    }
}
