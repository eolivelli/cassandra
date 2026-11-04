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
package org.apache.cassandra.streaming;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.SSTableMultiWriter;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.metadata.IMetadataSerializer;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.sstable.metadata.MetadataComponent;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.sstable.metadata.ZeroCopyMetadata;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataIntegrityMetadata;
import org.apache.cassandra.io.util.DataIntegrityMetadata.ChecksumValidator;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.io.util.SequentialWriterOption;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.streaming.messages.FileMessageHeader;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.Wrapped;

import static java.lang.String.format;
import static org.apache.cassandra.utils.FBUtilities.prettyPrintMemory;

/**
 * Writer for SSTables received via zero copy streaming: it uses the {@link ZeroCopyComponentManifest} passed at construction
 * time to configure writers for each entire component and partial SSTable components, then the following methods to
 * actually write them:
 * <ul>
 * <li>{@link #writeEntireComponent(org.apache.cassandra.io.sstable.Component, org.apache.cassandra.io.util.DataInputPlus, long) }</li>
 * <li>{@link #writePartialSSTableComponent(int, org.apache.cassandra.io.sstable.Component.Type, org.apache.cassandra.io.util.DataInputPlus, long) }</li>
 * <li>{@link #writePartialSSTableMetadata(int, org.apache.cassandra.io.sstable.metadata.ZeroCopyMetadata) }</li>
 * </ul>
 */
public class ZeroCopySSTableWriter extends SSTable implements SSTableMultiWriter
{
    private static final SequentialWriterOption WRITER_OPTION = SequentialWriterOption.newBuilder()
        .trickleFsync(DatabaseDescriptor.getTrickleFsync())
        .trickleFsyncByteInterval(DatabaseDescriptor.getTrickleFsyncIntervalInKb() * 1024)
        .bufferType(BufferType.OFF_HEAP)
        .build();

    private static final Logger logger = LoggerFactory.getLogger(ZeroCopySSTableWriter.class);

    private final StreamSession session;
    private final ZeroCopyComponentManifest componentManifest;
    private final Map<Component, SequentialWriter> entireComponentWriters;
    private final List<Pair<ZeroCopySSTable, Map<Component.Type, SequentialWriter>>> partialComponentWriters;
    private final List<SSTableReader> finalReaders;
    private final LifecycleNewTracker.WriterTidier writerTidier;
    private final TransactionalProxy txnProxy;

    @VisibleForTesting
    static ZeroCopySSTableWriter newTestInstance(ColumnFamilyStore cfs,
                                                 LifecycleNewTracker transaction,
                                                 ZeroCopyComponentManifest componentManifest)
    {
        return new ZeroCopySSTableWriter(null,
                                         SSTableFormat.current().getLatestVersion(),
                                         null,
                                         cfs,
                                         transaction,
                                         componentManifest);
    }

    static ZeroCopySSTableWriter newInstance(FileMessageHeader messageHeader,
                                             StreamSession session,
                                             ColumnFamilyStore cfs,
                                             LifecycleNewTracker transaction,
                                             ZeroCopyComponentManifest componentManifest)
    {
        assert messageHeader != null;
        return new ZeroCopySSTableWriter(messageHeader.firstKey,
                                         messageHeader.version,
                                         session,
                                         cfs,
                                         transaction,
                                         componentManifest);
    }

    private ZeroCopySSTableWriter(DecoratedKey firstKey,
                                  Version sstableVersion,
                                  StreamSession session,
                                  ColumnFamilyStore cfs,
                                  LifecycleNewTracker transaction,
                                  ZeroCopyComponentManifest componentManifest)
    {
        super(cfs.newSSTableDescriptor(getDataDir(cfs, firstKey), sstableVersion),
              componentManifest.uniqueComponents(),
              cfs.metadata,
              DatabaseDescriptor.getDiskOptimizationStrategy());

        this.session = session;
        this.componentManifest = componentManifest;
        this.finalReaders = new ArrayList<>();
        this.entireComponentWriters = new HashMap<>();
        this.partialComponentWriters = new ArrayList<>();

        // Setup entire component writers, using the "main" descriptor:
        for (Component c : componentManifest.entireComponents().keySet())
            entireComponentWriters.put(c, makeWriter(descriptor, c));

        this.txnProxy = new TransactionalProxy();
        this.writerTidier = transaction.trackNew(this);

        // Setup component writers for partial sstables, using a different descriptor for each one:
        for (int i = 0; i < componentManifest.numberOfPartialSSTables(); i++)
        {
            Map<Component, Pair<Long, Long>> sstableComponents = componentManifest.partialSSTableComponents().get(i);
            ZeroCopyMetadata zeroCopyMetadata = componentManifest.partialSSTableMetadata().get(i);

            Map<Component.Type, SequentialWriter> partialSSTableWriters = new EnumMap<>(Component.Type.class);
            Descriptor sstableDescriptor = cfs.newSSTableDescriptor(getDataDir(cfs, cfs.getPartitioner().decorateKey(zeroCopyMetadata.firstKey)), sstableVersion);

            partialSSTableWriters.put(Component.Type.STATS, makeWriter(sstableDescriptor, Component.STATS));
            for (Component c : sstableComponents.keySet())
                partialSSTableWriters.put(c.type, makeWriter(sstableDescriptor, c));

            try
            {
                ZeroCopySSTable zeroCopySSTable = new ZeroCopySSTable(sstableDescriptor, componentManifest.uniqueComponents(), cfs.metadata, transaction);
                partialComponentWriters.add(Pair.create(zeroCopySSTable, partialSSTableWriters));
            }
            catch (Throwable t)
            {
                // if there is any failure while creating a component, make sure to abort the transaction to release previously created components
                this.txnProxy.doAbort(t);
                throw t;
            }
        }
    }

    private static File getDataDir(ColumnFamilyStore cfs, DecoratedKey firstKey)
    {
        File dir = firstKey != null ? cfs.getDirectories().getLocationForDisk(cfs.getDiskBoundaries().getCorrectDiskForKey(firstKey)) : null;
        dir = dir == null ? cfs.getDirectories().getDirectoryForNewSSTables() : dir;
        return dir;
    }

    private SequentialWriter makeWriter(Descriptor descriptor, Component component)
    {
        return new SequentialWriter(descriptor.filenameFor(component), WRITER_OPTION, false);
    }

    @VisibleForTesting
    public Map<Component, SequentialWriter> getEntireComponentWriters()
    {
        return entireComponentWriters;
    }

    @VisibleForTesting
    public List<Pair<ZeroCopySSTable, Map<Component.Type, SequentialWriter>>> getPartialComponentWriters()
    {
        return partialComponentWriters;
    }

    @Override
    public boolean append(UnfilteredRowIterator partition)
    {
        throw new UnsupportedOperationException("Operation not supported during zero copy streaming.");
    }

    @Override
    public Collection<SSTableReader> finish(boolean openResult)
    {
        setOpenResult(openResult);
        txnProxy.finish();

        return finished();
    }

    @Override
    public Collection<SSTableReader> finished()
    {
        if (txnProxy.state() == AbstractTransactional.State.ABORTED)
            throw new IllegalStateException("Failed to write, no readers available");

        if (txnProxy.state() != AbstractTransactional.State.COMMITTED)
            throw new IllegalStateException("Please call finish() or commit() first");

        return ImmutableList.copyOf(finalReaders);
    }

    @Override
    public SSTableMultiWriter setOpenResult(boolean openResult)
    {
        txnProxy.openResult = openResult;
        return this;
    }

    @Override
    public String getFilename()
    {
        return descriptor.filenameFor(Component.DATA).getAbsolutePath();
    }

    @Override
    public long getBytesWritten()
    {
        // TODO: these two may need fixing.
        return 0;
    }

    @Override
    public long getOnDiskBytesWritten()
    {
        return 0;
    }

    @Override
    public int getSegmentCount()
    {
        return 1;
    }

    @Override
    public TableId getTableId()
    {
        return metadata.id;
    }

    @Override
    public Throwable commit(Throwable accumulate)
    {
        return txnProxy.commit(accumulate);
    }

    @Override
    public Throwable abort(Throwable accumulate)
    {
        return txnProxy.abort(accumulate);
    }

    @Override
    public void prepareToCommit()
    {
        txnProxy.prepareToCommit();
    }

    @Override
    public void close()
    {
        txnProxy.close();
    }

    public void writeEntireComponent(Component component, DataInputPlus source, long size)
    {
        SequentialWriter writer = entireComponentWriters.get(component);
        ZeroCopyMetadata zeroCopyMetadata = ZeroCopyMetadata.EMPTY;

        logger.info("Writing entire component {} to {} with length {}", component, writer.getPath(), prettyPrintMemory(size));

        writeComponent(component.type, source, writer, size, zeroCopyMetadata);
    }

    public void writePartialSSTableComponent(int sstableIndex, Component.Type componentType, DataInputPlus source, long size)
    {
        SequentialWriter writer = partialComponentWriters.get(sstableIndex).right.get(componentType);
        ZeroCopyMetadata zeroCopyMetadata = componentManifest.partialSSTableMetadata().get(sstableIndex);

        logger.info("Writing partial component {} to {} with length {}", componentType, writer.getPath(), prettyPrintMemory(size));

        writeComponent(componentType, source, writer, size, zeroCopyMetadata);
    }

    private void writeComponent(Component.Type componentType, DataInputPlus source, SequentialWriter writer, long size, ZeroCopyMetadata zeroCopyMetadata) throws StreamReceiveException
    {
        try
        {
            // If RebufferingByteBufDataInputPlus is in use, we can optimize by directly writing its buffer, unless we should
            // check data integrity:
            if (!shouldCheckDataIntegrity(componentType) && source instanceof RebufferingByteBufDataInputPlus)
                write((RebufferingByteBufDataInputPlus) source, size, writer);
            else
            {
                // If we should check data integrity it means we have to compute and check the CRC, so we have to use an intermediate
                // buffer:
                if (shouldCheckDataIntegrity(componentType))
                {
                    try (ChecksumValidator validator = DataIntegrityMetadata.checksumValidator(descriptor))
                    {
                        write(source, size, writer, validator, zeroCopyMetadata);
                    }
                }
                else
                    write(source, size, writer, null, ZeroCopyMetadata.EMPTY);
            }
        }
        catch (IOException e)
        {
            // Avoid throwing FSWriteError to avoid hitting the JVMStabilityInspector on a streaming file
            throw new StreamReceiveException(session, e);
        }
    }

    private void write(DataInputPlus in, long maxSize, SequentialWriter out, ChecksumValidator validator, ZeroCopyMetadata zeroCopyMetadata) throws IOException
    {
        long bytesRead = 0;
        long startOffset = zeroCopyMetadata.exists() ? zeroCopyMetadata.startOffsetAligned() : 0;
        int bufferSize = validator != null ? validator.chunkSize : WRITER_OPTION.bufferSize();
        byte[] buff = new byte[bufferSize];

        if (validator != null)
            validator.seek(startOffset);

        while (bytesRead < maxSize)
        {
            int toRead = (int) Math.min(maxSize - bytesRead, bufferSize);
            in.readFully(buff, 0, toRead);

            if (validator != null)
            {
                try
                {
                    validator.validate(buff, 0, toRead);
                }
                catch (IOException ex)
                {
                    throw new CorruptStreamException(session, descriptor.filenameFor(Component.DATA));
                }
            }

            out.write(buff, 0, toRead);
            bytesRead += toRead;
        }
        out.sync();
    }

    private void write(RebufferingByteBufDataInputPlus in, long size, SequentialWriter out) throws IOException
    {
        long bytesWritten = in.consumeUntil(out, size);
        if (bytesWritten != size)
            throw new IOException(format("Failed to copy correct number of bytes to %s", out));
        out.sync();
    }

    /**
     * Returns true if we should check data integrity for the given component: that is, the component is of type DATA,
     * a CRC component exists and there is no COMPRESSION INFO (as in such case the CRC is embedded in the compressed
     * blocks and checked at read time during decompression).
     */
    private boolean shouldCheckDataIntegrity(Component.Type componentType)
    {
        return componentType == Component.Type.DATA
            && !descriptor.filenameFor(Component.COMPRESSION_INFO).exists()
            && descriptor.filenameFor(Component.CRC).exists();
    }

    public void writePartialSSTableMetadata(int sstableIndex, ZeroCopyMetadata zeroCopyMetadata)
    {
        try
        {
            // Retrieve stats from the main "entire" descriptor:
            IMetadataSerializer serde = descriptor.getMetadataSerializer();
            Map<MetadataType, MetadataComponent> metadata = serde.deserialize(descriptor, EnumSet.allOf(MetadataType.class));
            StatsMetadata stats = (StatsMetadata) metadata.remove(MetadataType.STATS);
            if (stats == null)
                stats = MetadataCollector.emptyStatsMetadata();

            // Add zero copy metadata to stats:
            metadata.put(MetadataType.STATS, stats.mutateZeroCopy(zeroCopyMetadata));

            // Serialize via the descriptor for the new partial sstable:

            Descriptor partialSSTable = partialComponentWriters.get(sstableIndex).left.descriptor;
            SequentialWriter statsWriter = partialComponentWriters.get(sstableIndex).right.get(Component.Type.STATS);

            logger.info("Writing {} to {}", Component.Type.STATS, statsWriter.getPath());

            serde = partialSSTable.getMetadataSerializer();
            // We serialize the stats using the descriptor for the copied entire components to ensure that the
            // compression metadata (which is required for the encryption configuration) is present and readable. The
            // individual sstable gets an exact copy of it later in the process.
            serde.serialize(metadata, statsWriter, descriptor);
        }
        catch (IOException e)
        {
            // Avoid throwing FSWriteError to avoid hitting the JVMStabilityInspector on a streaming file
            throw new StreamReceiveException(session, e);
        }
    }

    private class TransactionalProxy extends AbstractTransactional
    {
        boolean openResult;

        @Override
        protected Throwable doCommit(Throwable accumulate)
        {
            // If we have partial sstables we don't need the original entire components
            if (partialComponentWriters.isEmpty())
                accumulate = writerTidier.commit(accumulate); // keep entire component
            else
                accumulate = writerTidier.abort(accumulate); // keep partial components

            for (SequentialWriter writer : entireComponentWriters.values())
                accumulate = writer.commit(accumulate);

            Wrapped<Throwable> error = Wrapped.create(accumulate);
            partialComponentWriters.stream()
                    .map(p -> {
                        error.set(p.left.writerTidier.commit(error.get()));
                        return p.right;
                    })
                    .flatMap(d -> d.values().stream())
                    .forEach(w -> error.set(w.commit(error.get())));

            return error.get();
        }

        @Override
        protected Throwable doAbort(Throwable accumulate)
        {
            accumulate = writerTidier.abort(accumulate);

            for (SequentialWriter writer : entireComponentWriters.values())
                accumulate = writer.abort(accumulate);

            Wrapped<Throwable> error = Wrapped.create(accumulate);
            partialComponentWriters.stream()
                    .map(p -> {
                        error.set(p.left.writerTidier.abort(error.get()));
                        return p.right;
                    })
                    .flatMap(d -> d.values().stream())
                    .forEach(w -> error.set(w.abort(error.get())));

            return error.get();
        }

        @Override
        protected void doPrepare()
        {
            for (SequentialWriter writer : entireComponentWriters.values())
                writer.prepareToCommit();

            partialComponentWriters.stream()
                    .map(p ->  p.right)
                    .flatMap(d -> d.values().stream())
                    .forEach(SequentialWriter::prepareToCommit);

            // For each partial sstable, either copy or link each entire component:
            try
            {
                for (Pair<ZeroCopySSTable, Map<Component.Type, SequentialWriter>> partialSSTable : partialComponentWriters)
                {
                    Descriptor partialDescriptor = partialSSTable.left.descriptor;

                    for (Map.Entry<Component, SequentialWriter> entireComponent : entireComponentWriters.entrySet())
                    {
                        // Skip stats as they are copied over because each partial sstable has a different zero copy metadata:
                        if (entireComponent.getKey().type.equals(Component.Type.STATS))
                            continue;

                        File from = entireComponent.getValue().getPath();
                        File to = partialDescriptor.filenameFor(entireComponent.getKey());
                        if (from.getParentFile().getCanonicalPath().equals(to.getParentFile().getCanonicalPath()))
                            FileUtils.createHardLink(from, to);
                        else
                            Files.copy(from.toPath(), to.toPath(), StandardCopyOption.COPY_ATTRIBUTES);
                    }
                }
            }
            catch (IOException e)
            {
                // Avoid throwing FSWriteError to avoid hitting the JVMStabilityInspector on a streaming file
                throw new StreamReceiveException(session, e);
            }

            if (finalReaders.isEmpty() && openResult)
            {
                if (partialComponentWriters.isEmpty())
                {
                    finalReaders.add(SSTableReader.open(descriptor, components, metadata));
                }
                else
                {
                    for (Pair<ZeroCopySSTable, Map<Component.Type, SequentialWriter>> p : partialComponentWriters)
                    {
                        finalReaders.add(SSTableReader.open(p.left.descriptor, components, metadata));
                    }
                }
            }
        }
    }

    @VisibleForTesting
    public static class ZeroCopySSTable extends SSTable
    {
        final LifecycleNewTracker.WriterTidier writerTidier;

        ZeroCopySSTable(Descriptor descriptor, Set<Component> components, TableMetadataRef metadata, LifecycleNewTracker transaction)
        {
            super(descriptor, components, metadata, DatabaseDescriptor.getDiskOptimizationStrategy());
            this.writerTidier = transaction.trackNew(this);
        }
    }
}
