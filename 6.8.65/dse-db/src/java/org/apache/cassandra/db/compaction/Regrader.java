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
package org.apache.cassandra.db.compaction;

import java.io.File;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongPredicate;

import com.google.common.base.Throwables;
import com.google.common.collect.Lists;
import com.google.common.util.concurrent.RateLimiter;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.io.sstable.*;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.UUIDGen;
import org.apache.cassandra.utils.time.ApolloTime;

public class Regrader
{
    private final ColumnFamilyStore cfs;
    private final SSTableReader sstable;
    private final LifecycleTransaction transaction;
    private final File directory;
    private final AtomicInteger generation;

    private final CompactionController controller;
    private final CompactionStrategy strategy;

    private final OutputHandler outputHandler;
    private final Version targetVersion;
    private final RateLimiter limiter;

    public Regrader(ColumnFamilyStore cfs, LifecycleTransaction txn, OutputHandler outputHandler, Version targetVersion)
    {
        this(cfs, txn, outputHandler, targetVersion, txn.onlyOne().getFilename().getParentFile(), null, null);
    }

    private Regrader(ColumnFamilyStore cfs, LifecycleTransaction txn, OutputHandler outputHandler,
                     Version targetVersion, File outputDirectory, AtomicInteger generation, RateLimiter limiter)
    {
        this.cfs = cfs;
        this.transaction = txn;
        this.sstable = txn.onlyOne();
        this.outputHandler = outputHandler;
        this.directory = outputDirectory;
        this.generation = generation;
        this.controller = new RegradeController(cfs);
        this.targetVersion = targetVersion;
        this.strategy = cfs.getCompactionStrategy();
        this.limiter = limiter;
    }

    public static Regrader createOfflineRegrader(ColumnFamilyStore cfs, LifecycleTransaction txn, OutputHandler outputHandler,
                                                 Version targetVersion, File outputDirectory, RateLimiter limiter)
    {
        assert txn.isOffline() : "Output directory can only be provided for offline transactions";

        Directories outputDirectories = new Directories(cfs.metadata(), Lists.newArrayList(new Directories.DataDirectory(outputDirectory)));
        File outputDir = outputDirectories.getDirectoryForNewSSTables();
        if (outputDir.exists())
        {
            if (!outputDir.isDirectory())
                throw new IllegalArgumentException(String.format("Invalid output directory path %s: path exists but is not a directory", outputDirectory));
        }
        else if (!outputDir.mkdirs() && !(outputDir.exists() && outputDir.isDirectory()))
        {
            throw new IllegalArgumentException("Unable to create output directory " + outputDir);
        }

        int generation = ColumnFamilyStore.getMaxGeneration(outputDirectories.sstableLister(Directories.OnTxnErr.THROW));

        return new Regrader(cfs, txn, outputHandler, targetVersion, outputDir, new AtomicInteger(generation), limiter);
    }

    private SSTableWriter createCompactionWriter(boolean keepGeneration)
    {
        Descriptor descriptor;
        if (keepGeneration)
        {
            // Must not create a new sstable with the same sstable generation into the same directory. Otherwise
            // checks like those in 'org.apache.cassandra.db.lifecycle.Helpers.replace(java.util.Map<T,T>, java.util.Set<T>, java.lang.Iterable<T>)'
            // will fail, as 'org.apache.cassandra.io.sstable.Descriptor.equals' only checks the generation-number
            // and format-type, not the exact same sstable version.
            if (sstable.descriptor.version.getType().equals(targetVersion.getType())
                && sstable.descriptor.directory.equals(directory))
                throw new IllegalArgumentException(String.format("Cannot keep generation for sstable %s if source and target version %s types are equal " +
                                                                 "and the output directory is the source directory",
                                                                 sstable.descriptor,
                                                                 targetVersion));
            descriptor = cfs.newSSTableDescriptor(directory, targetVersion, sstable.descriptor.generation);
        }
        else
        {
            descriptor = generation != null ?
                         cfs.newSSTableDescriptor(directory, targetVersion, generation.incrementAndGet()) :
                         cfs.newSSTableDescriptor(directory, targetVersion);
        }

        long estimatedSSTables = Math.max(1, this.sstable.onDiskLength() / strategy.getMaxSSTableBytes());
        return SSTableWriter.create(descriptor,
                                    SSTableWriterCreationHelper.toReplace(sstable)
                                                               .forSplittingKeysBy(estimatedSSTables),
                                    cfs.indexManager.listIndexGroups(),
                                    transaction.sstableTracker());
    }

    public void regrade(boolean keepOriginals, boolean keepGeneration)
    {
        outputHandler.output(String.format("Rewriting %s to %s/%s.", sstable, targetVersion.getType(), targetVersion));
        int nowInSec = ApolloTime.systemClockSecondsAsInt();
        try (SSTableRewriter writer = SSTableRewriter.construct(cfs, transaction, keepOriginals, CompactionTask.getMaxDataAge(transaction.originals()));
             ScannerList scanners = strategy.getScanners(transaction.originals());
             CompactionIterator iter = new CompactionIterator(transaction.opType(), scanners.scanners, controller, nowInSec, UUIDGen.getTimeUUID()))
        {
            writer.switchWriter(createCompactionWriter(keepGeneration));

            double compressionRatio = iter.getCompressionRatio();
            if (compressionRatio == MetadataCollector.NO_COMPRESSION_RATIO)
                compressionRatio = 1.0;

            long lastBytesScanned = 0;

            while (iter.hasNext())
            {
                writer.append(iter.next());

                if (limiter != null)
                {
                    long bytesScanned = iter.getTotalBytesScanned();
                    if (CompactionManager.compactionRateLimiterAcquire(limiter, bytesScanned, lastBytesScanned, compressionRatio))
                        lastBytesScanned = bytesScanned;
                }
            }

            writer.finish();
            outputHandler.output(String.format("Rewrite of %s to %s/%s complete.", sstable, targetVersion.getType(), targetVersion));
        }
        catch (AssertionError e)
        {
            // Add additional information to help operators.
            throw new AssertionError(
                    String.format("Illegal input has been generated, most probably due to corruption in the input sstables\n" +
                                  "\t%s\n" +
                                  "Try scrubbing the sstables by running\n" +
                                  "\tsstablescrub %s %s",
                                  transaction.originals(),
                                  cfs.keyspace.getName(),
                                  cfs.getTableName()),
                    e);
        }
        catch (Exception e)
        {
            throw Throwables.propagate(e);
        }
        finally
        {
            controller.close();
        }
    }

    private static class RegradeController extends CompactionController
    {
        public RegradeController(ColumnFamilyStore cfs)
        {
            super(cfs, Integer.MAX_VALUE);
        }

        @Override
        public LongPredicate getPurgeEvaluator(DecoratedKey key)
        {
            return time -> false;
        }
    }
}

