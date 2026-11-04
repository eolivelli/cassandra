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

package org.apache.cassandra.io.sstable.format;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.*;
import java.util.function.Consumer;
import java.util.concurrent.CopyOnWriteArraySet;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;

import com.datastax.bdp.db.util.Guardrails;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionPurger;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.sstable.*;
import org.apache.cassandra.io.sstable.metadata.*;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.SetsFactory;
import org.apache.cassandra.utils.UnmodifiableArrayList;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.concurrent.Transactional;
import org.apache.cassandra.utils.time.ApolloTime;

/**
 * This is the API all table writers must implement.
 *
 * TableWriter.create() is the primary way to create a writer for a particular format.
 * The format information is part of the Descriptor.
 */
public abstract class SSTableWriter extends SSTable implements Transactional
{
    protected long maxDataAge = -1;
    protected final long keyCount;
    protected final MetadataCollector metadataCollector;
    protected final SerializationHeader header;
    protected final TransactionalProxy txnProxy = txnProxy();
    protected final Collection<SSTableFlushObserver> observers;
    protected final LifecycleNewTracker.WriterTidier writerTidier;

    protected abstract TransactionalProxy txnProxy();

    // due to lack of multiple inheritance, we use an inner class to proxy our Transactional implementation details
    protected abstract class TransactionalProxy extends AbstractTransactional
    {
        // should be set during doPrepare()
        protected SSTableReader finalReader;
        protected boolean openResult;
    }

    protected SSTableWriter(Descriptor descriptor,
                            Set<Component> components,
                            SSTableWriterCreationHelper helper,
                            Collection<SSTableFlushObserver> observers,
                            LifecycleNewTracker sstableTracker)
    {
        super(descriptor, components, helper.tableRef(), DatabaseDescriptor.getDiskOptimizationStrategy());
        this.keyCount = helper.estimatedKeyCount();
        this.metadataCollector = helper.createMetadataCollector();
        this.header = helper.createSerializationHeader();
        this.observers = observers == null ? Collections.emptySet() : observers;
        this.writerTidier = sstableTracker.trackNew(this); // must be called before any files are created
    }

    public static SSTableWriter create(Descriptor descriptor,
                                       SSTableWriterCreationHelper helper,
                                       Collection<Index.Group> indexGroups,
                                       LifecycleNewTracker sstableTracker)
    {
        Factory writerFactory = descriptor.getFormat().getWriterFactory();
        return writerFactory.open(descriptor,
                                  helper,
                                  observers(descriptor, indexGroups, sstableTracker, helper.table(), helper.estimatedKeyCount()),
                                  indexComponents(indexGroups), sstableTracker);
    }

    private static Collection<SSTableFlushObserver> observers(Descriptor descriptor,
                                                              Collection<Index.Group> indexGroups,
                                                              LifecycleNewTracker tracker,
                                                              TableMetadata tableMetadata,
                                                              long keyCount)
    {
        if (indexGroups == null)
            return UnmodifiableArrayList.emptyList();

        List<SSTableFlushObserver> observers = new ArrayList<>(indexGroups.size());
        for (Index.Group group : indexGroups)
        {
            SSTableFlushObserver observer = group.getFlushObserver(descriptor, tracker, tableMetadata, keyCount);
            if (observer != null)
            {
                observer.begin();
                observers.add(observer);
            }
        }

        return UnmodifiableArrayList.copyOf(observers);
    }

    private static Set<Component> indexComponents(Collection<Index.Group> indexGroups)
    {
        if (indexGroups == null)
            return Collections.emptySet();

        Set<Component> components = SetsFactory.newSet();
        for (Index.Group group : indexGroups)
        {
            components.addAll(group.getComponents());
        }

        return components;
    }

    public abstract void mark();

    /**
     * Appends partition data to this writer.
     *
     * @param partition the partition to write
     * @return the created index entry if something was written, that is if {@code partition}
     * wasn't empty, {@code null} otherwise.
     *
     * @throws FSWriteError if a write to the dataFile fails
     */
    public RowIndexEntry append(UnfilteredRowIterator partition)
    {
        if (partition.isEmpty())
            return null;

        try
        {
            if (!startPartition(partition.partitionKey(), partition.partitionLevelDeletion()))
                return null;

            if (!partition.staticRow().isEmpty())
                addUnfiltered(partition.staticRow());

            while (partition.hasNext())
            {
                Unfiltered unfiltered = partition.next();
                addUnfiltered(unfiltered);
            }

            return endPartition();
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, getFile());
        }
        catch (AssertionError e)
        {
            e.addSuppressed(new AssertionError("Partition key " + partition.partitionKey()));
            throw e;
        }
    }

    /**
     * Start a partition. Will be followed by a sequence of addUnfiltered(), and finished with endPartition().
     * The static row may be given in the first addUnfiltered() (by cursors), or via addStaticRow() called before any
     * other addUnfiltered() (by append(UnfilteredRowIterator) above).
     *
     * @param key
     * @param partitionLevelDeletion
     * @return true if the partition was successfully started, false if there is a problem (e.g. key not in order).
     * @throws IOException
     */
    public abstract boolean startPartition(DecoratedKey key, DeletionTime partitionLevelDeletion) throws IOException;

    public abstract void addUnfiltered(Unfiltered unfiltered) throws IOException;

    public abstract RowIndexEntry endPartition() throws IOException;

    public abstract long getFilePointer();

    public abstract long getOnDiskFilePointer();

    public long getEstimatedOnDiskBytesWritten()
    {
        return getOnDiskFilePointer();
    }

    public abstract void resetAndTruncate();

    public SSTableWriter markUnrepaired()
    {
        this.metadataCollector.markUnrepaired();
        return this;
    }

    public SSTableWriter setMaxDataAge(long maxDataAge)
    {
        this.maxDataAge = maxDataAge;
        return this;
    }

    public SSTableWriter setOpenResult(boolean openResult)
    {
        txnProxy.openResult = openResult;
        return this;
    }

    /**
     * Open the resultant SSTableReader before it has been fully written.
     *
     * The passed consumer will be called when the necessary data has been flushed to disk/cache. This may never happen
     * (e.g. if the table was finished before the flushes materialized, or if this call returns false e.g. if a table
     * was already prepared but hasn't reached readiness yet).
     *
     * Uses callback instead of future because preparation and callback happen on the same thread.
     */
    public abstract boolean openEarly(Consumer<SSTableReader> callWhenReady);

    /**
     * Open the resultant SSTableReader once it has been fully written, but before the
     * _set_ of tables that are being written together as one atomic operation are all ready
     */
    public abstract SSTableReader openFinalEarly();

    public SSTableReader finish(long maxDataAge, boolean openResult)
    {
        this.maxDataAge = maxDataAge;
        return finish(openResult);
    }

    public SSTableReader finish(boolean openResult)
    {
        setOpenResult(openResult);
        txnProxy.finish();
        observers.forEach(SSTableFlushObserver::complete);
        return finished();
    }

    /**
     * Open the resultant SSTableReader once it has been fully written, and all related state
     * is ready to be finalised including other sstables being written involved in the same operation
     */
    public SSTableReader finished()
    {
        return txnProxy.finalReader;
    }

    // finalise our state on disk, including renaming
    public final void prepareToCommit()
    {
        txnProxy.prepareToCommit();
    }

    public final Throwable commit(Throwable accumulate)
    {
        try
        {
            return txnProxy.commit(accumulate);
        }
        finally
        {
            observers.forEach(SSTableFlushObserver::complete);
        }
    }

    public final Throwable abort(Throwable accumulate)
    {
        try
        {
            return txnProxy.abort(accumulate);
        }
        finally
        {
            observers.forEach(observer -> observer.abort(accumulate));
        }
    }

    public final void close()
    {
        txnProxy.close();
    }

    public final void abort()
    {
        try
        {
            txnProxy.abort();
        }
        finally
        {
            observers.forEach(observer -> observer.abort(null));
        }
    }

    protected Map<MetadataType, MetadataComponent> finalizeMetadata()
    {
        return metadataCollector.finalizeMetadata(header);
    }

    protected StatsMetadata statsMetadata()
    {
        return (StatsMetadata) finalizeMetadata().get(MetadataType.STATS);
    }

    public static void rename(Descriptor tmpdesc, Descriptor newdesc, Set<Component> components)
    {
        List<Pair<File, File>> renames = new ArrayList<>();
        for (Component component : Sets.difference(components, ImmutableSet.of(Component.DATA)))
            renames.add(Pair.create(tmpdesc.filenameFor(component), newdesc.filenameFor(component)));

        // do -Data last because -Data present should mean the sstable was completely renamed before crash
        renames.add(Pair.create(tmpdesc.filenameFor(Component.DATA), newdesc.filenameFor(Component.DATA)));

        List<File> nonExisting = null;
        for (Pair<File, File> rename : renames)
        {
            if (!rename.left.exists())
            {
                if (nonExisting == null)
                    nonExisting = new ArrayList<>();
                nonExisting.add(rename.left);
            }
        }
        if (nonExisting != null)
            throw new AssertionError("One or more of the required components for the rename does not exist: " + nonExisting);

        for (Pair<File, File> rename : renames)
            FileUtils.renameWithConfirm(rename.left, rename.right);
    }


    public static abstract class Factory
    {
        public abstract SSTableWriter open(Descriptor descriptor,
                                           SSTableWriterCreationHelper helper,
                                           Collection<SSTableFlushObserver> observers,
                                           Set<Component> indexComponents,
                                           LifecycleNewTracker sstableTracker);
    }

    public static void guardCollectionSize(TableMetadata metadata, DecoratedKey partitionKey, Unfiltered unfiltered)
    {
        if (!unfiltered.isRow() || SchemaConstants.isInternalKeyspace(metadata.keyspace))
            return;

        if (!Guardrails.collectionSize.enabled(null) && !Guardrails.itemsPerCollection.enabled(null))
            return;

        Row row = (Row) unfiltered;
        for (ColumnMetadata column : row.columns())
        {
            if (!column.type.isCollection() || !column.type.isMultiCell())
                continue;

            ComplexColumnData cells = row.getComplexColumnData(column);
            if (cells == null)
                continue;

            ComplexColumnData liveCells = cells.purge(DeletionPurger.PURGE_ALL, ApolloTime.systemClockSecondsAsInt());
            if (liveCells == null)
                continue;

            int cellsSize = liveCells.dataSize();
            int cellsCount = liveCells.cellsCount();

            if (!Guardrails.collectionSize.triggersOn(cellsSize, null) &&
                !Guardrails.itemsPerCollection.triggersOn(cellsCount, null))
                continue;

            ByteBuffer key = partitionKey.getTempKey();
            String keyString = metadata.primaryKeyAsCQLLiteral(key, row.clustering());
            String msg = String.format("%s in row %s in table %s",
                                       column.name.toString(),
                                       keyString,
                                       metadata);
            Guardrails.collectionSize.guard(cellsSize, msg, true, null);
            Guardrails.itemsPerCollection.guard(cellsCount, msg, true, null);
        }
    }

    // Support for callbacks on sstable warnings
    protected static final CopyOnWriteArraySet<SSTableWriteWarning> warningListeners = new CopyOnWriteArraySet<>();

    public static void registerWarningListener(SSTableWriteWarning listener)
    {
        warningListeners.add(listener);
    }
    public static void unregisterWarningListener(SSTableWriteWarning listener)
    {
        warningListeners.remove(listener);
    }

    public interface SSTableWriteWarning
    {
        void largePartitionWarning(String keyspace, String table, DecoratedKey partition, long size);
    }
}
