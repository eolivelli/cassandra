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
package org.apache.cassandra.db;

import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import javax.management.InstanceNotFoundException;
import javax.management.MBeanRegistrationException;
import javax.management.MBeanServer;
import javax.management.MalformedObjectNameException;
import javax.management.ObjectName;
import javax.management.openmbean.CompositeData;
import javax.management.openmbean.CompositeDataSupport;
import javax.management.openmbean.CompositeType;
import javax.management.openmbean.OpenDataException;
import javax.management.openmbean.OpenType;
import javax.management.openmbean.SimpleType;
import javax.management.openmbean.TabularDataSupport;
import javax.management.openmbean.TabularType;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Function;
import com.google.common.base.Joiner;
import com.google.common.base.Predicate;
import com.google.common.base.Predicates;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.google.common.util.concurrent.ListenableFutureTask;

import org.apache.cassandra.db.compaction.*;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.memtable.ShardBoundaries;
import org.apache.cassandra.io.sstable.BloomFilterTracker;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.clearspring.analytics.stream.Counter;
import com.datastax.bdp.cassandra.crypto.EncryptionKeyBackup;
import com.datastax.bdp.db.nodes.Nodes;
import com.datastax.bdp.db.nodesync.IncrementalNodeSyncTracker;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.agrona.collections.Int2NullableObjectHashMap;
import org.apache.cassandra.cache.CounterCacheKey;
import org.apache.cassandra.cache.IRowCacheEntry;
import org.apache.cassandra.cache.RowCacheKey;
import org.apache.cassandra.cache.RowCacheSentinel;
import org.apache.cassandra.concurrent.JMXEnabledThreadPoolExecutor;
import org.apache.cassandra.concurrent.NamedThreadFactory;
import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.concurrent.StageManager;
import org.apache.cassandra.concurrent.TPCUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.lifecycle.Tracker;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.db.partitions.CachedPartition;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.RowPurger;
import org.apache.cassandra.db.view.TableViews;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.internal.CassandraIndex;
import org.apache.cassandra.index.transactions.UpdateTransaction;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.compress.Encryptor;
import org.apache.cassandra.io.compress.ICompressor;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableMultiWriter;
import org.apache.cassandra.io.sstable.SSTableWriterCreationHelper;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.Rebufferer;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.metrics.TableMetrics.Sampler;
import org.apache.cassandra.repair.RepairInfo;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.schema.CompactionParams.TombstoneOption;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaManager;
import org.apache.cassandra.schema.SpeculativeRetryParam;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.schema.TableParams;
import org.apache.cassandra.service.CacheService;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.TableInfo;
import org.apache.cassandra.streaming.SSTableStreamingSections;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.DefaultValue;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.JsonMapperUtil;
import org.apache.cassandra.utils.MapsFactory;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.SetsFactory;
import org.apache.cassandra.utils.Streams;
import org.apache.cassandra.utils.TopKSampler.SamplerResult;
import org.apache.cassandra.utils.UnmodifiableArrayList;
import org.apache.cassandra.utils.WrappedRunnable;
import org.apache.cassandra.utils.concurrent.OpOrder;
import org.apache.cassandra.utils.concurrent.Refs;
import org.apache.cassandra.utils.time.ApolloTime;
import org.json.simple.JSONArray;
import org.json.simple.JSONObject;

import static org.apache.cassandra.db.compaction.TableOperation.StopTrigger;
import static org.apache.cassandra.utils.Throwables.maybeFail;
import static org.apache.cassandra.utils.Throwables.merge;
import static org.apache.cassandra.utils.Throwables.perform;

public class ColumnFamilyStore implements ColumnFamilyStoreMBean, Memtable.Owner
{
    @VisibleForTesting
    public static String DSE_TRY_AVOID_COMPACTION_PAUSE_DEADLOCK = "dse.try_avoid_compaction_pause_deadlock";
    // The directories which will be searched for sstables on cfs instantiation.
    private static volatile Directories.DataDirectory[] initialDirectories = Directories.dataDirectories;

    private static CopyOnWriteArraySet<IFlushSubscriber> flushSubscribers = new CopyOnWriteArraySet<>();

    private final ReentrantLock longRunningSerializedOperationsLock = new ReentrantLock();

    /**
     * A hook to add additional directories to initialDirectories.
     * Any additional directories should be added prior to ColumnFamilyStore instantiation on startup
     *
     * Since the directories used by a given table are determined by the compaction strategy,
     * it's possible for sstables to be written to directories specified outside of cassandra.yaml.
     * By adding additional directories to initialDirectories, sstables in these extra locations are
     * made discoverable on sstable instantiation.
     */
    public static synchronized void addInitialDirectories(Directories.DataDirectory[] newDirectories)
    {
        assert newDirectories != null;

        Set<Directories.DataDirectory> existing = Sets.newHashSet(initialDirectories);

        List<Directories.DataDirectory> replacementList = Lists.newArrayList(initialDirectories);
        for (Directories.DataDirectory directory: newDirectories)
        {
            if (!existing.contains(directory))
            {
                replacementList.add(directory);
            }
        }

        Directories.DataDirectory[] replacementArray = new Directories.DataDirectory[replacementList.size()];
        replacementList.toArray(replacementArray);
        initialDirectories = replacementArray;
    }

    public static Directories.DataDirectory[] getInitialDirectories()
    {
        Directories.DataDirectory[] src = initialDirectories;
        return Arrays.copyOf(src, src.length);
    }

    private static final Logger logger = LoggerFactory.getLogger(ColumnFamilyStore.class);

    /*
    We keep a pool of threads for each data directory, size of each pool is memtable_flush_writers.
    When flushing we start a Flush runnable in the flushExecutor. Flush calculates how to split the
    memtable ranges over the existing data directories and creates a FlushRunnable for each of the directories.
    The FlushRunnables are executed in the perDiskflushExecutors and the Flush will block until all FlushRunnables
    are finished. By having flushExecutor size the same size as each of the perDiskflushExecutors we make sure we can
    have that many flushes going at the same time.
    */
    private static final ExecutorService flushExecutor = JMXEnabledThreadPoolExecutor.createAndPrestart(DatabaseDescriptor.getFlushWriters(),
                                                                                                        StageManager.KEEPALIVE,
                                                                                                        TimeUnit.SECONDS,
                                                                                                        new LinkedBlockingQueue<Runnable>(),
                                                                                                        new NamedThreadFactory("MemtableFlushWriter"),
                                                                                                        "internal");

    private static final ExecutorService [] perDiskflushExecutors = new ExecutorService[DatabaseDescriptor.getAllDataFileLocations().length];

    /**
     * Returns a list of the encryption keys used to encrypt/decrypt the data in this table
     * @return a list of the encryption keys used to encrypt/decrypt the data in this table.
     */
    public List<EncryptionKeyBackup> getEncryptionKeysBackup()
    {
        CompressionParams compressionParams = metadata.get().params.get(TableParams.COMPRESSION);
        ICompressor sstableCompressor = compressionParams.getSstableCompressor();

        if (sstableCompressor == null || !(sstableCompressor.encryptionOnly() instanceof Encryptor))
            return UnmodifiableArrayList.emptyList();

        Encryptor encryptor = (Encryptor) sstableCompressor.encryptionOnly();

        return encryptor.getEncryptionKeyBackups();
    }

    static
    {
        for (int i = 0; i < DatabaseDescriptor.getAllDataFileLocations().length; i++)
        {
            perDiskflushExecutors[i] = JMXEnabledThreadPoolExecutor.createAndPrestart(DatabaseDescriptor.getFlushWriters(),
                                                                                      StageManager.KEEPALIVE,
                                                                                      TimeUnit.SECONDS,
                                                                                      new LinkedBlockingQueue<Runnable>(),
                                                                                      new NamedThreadFactory("PerDiskMemtableFlushWriter_"+i),
                                                                                      "internal");
        }
    }

    // post-flush executor is single threaded to provide guarantee that any flush Future on a CF will never return until prior flushes have completed
    private static final ExecutorService postFlushExecutor = JMXEnabledThreadPoolExecutor.createAndPrestart(1,
                                                                                                            StageManager.KEEPALIVE,
                                                                                                            TimeUnit.SECONDS,
                                                                                                            new LinkedBlockingQueue<Runnable>(),
                                                                                                            new NamedThreadFactory("MemtablePostFlush"),
                                                                                                            "internal");

    private static final ExecutorService reclaimExecutor = JMXEnabledThreadPoolExecutor.createAndPrestart(1,
                                                                                                          StageManager.KEEPALIVE,
                                                                                                          TimeUnit.SECONDS,
                                                                                                          new LinkedBlockingQueue<Runnable>(),
                                                                                                          new NamedThreadFactory("MemtableReclaimMemory"),
                                                                                                          "internal");

    private static final String[] COUNTER_NAMES = new String[]{"raw", "count", "error", "string"};
    private static final String[] COUNTER_DESCS = new String[]
    { "partition key in raw hex bytes",
      "value of this partition for given sampler",
      "value is within the error bounds plus or minus of this",
      "the partition key turned into a human readable format" };
    private static final CompositeType COUNTER_COMPOSITE_TYPE;
    private static final TabularType COUNTER_TYPE;

    private static final String[] SAMPLER_NAMES = new String[]{"cardinality", "partitions"};
    private static final String[] SAMPLER_DESCS = new String[]
    { "cardinality of partitions",
      "list of counter results" };

    private static final String SAMPLING_RESULTS_NAME = "SAMPLING_RESULTS";
    private static final CompositeType SAMPLING_RESULT;

    public static final String SNAPSHOT_TRUNCATE_PREFIX = "truncated";
    public static final String SNAPSHOT_DROP_PREFIX = "dropped";

    static
    {
        try
        {
            OpenType<?>[] counterTypes = new OpenType[] { SimpleType.STRING, SimpleType.LONG, SimpleType.LONG, SimpleType.STRING };
            COUNTER_COMPOSITE_TYPE = new CompositeType(SAMPLING_RESULTS_NAME, SAMPLING_RESULTS_NAME, COUNTER_NAMES, COUNTER_DESCS, counterTypes);
            COUNTER_TYPE = new TabularType(SAMPLING_RESULTS_NAME, SAMPLING_RESULTS_NAME, COUNTER_COMPOSITE_TYPE, COUNTER_NAMES);

            OpenType<?>[] samplerTypes = new OpenType[] { SimpleType.LONG, COUNTER_TYPE };
            SAMPLING_RESULT = new CompositeType(SAMPLING_RESULTS_NAME, SAMPLING_RESULTS_NAME, SAMPLER_NAMES, SAMPLER_DESCS, samplerTypes);
        } catch (OpenDataException e)
        {
            throw Throwables.propagate(e);
        }
    }

    public final Keyspace keyspace;
    public final String name;
    public final TableMetadataRef metadata;
    private final String mbeanName;
    @Deprecated
    private final String oldMBeanName;
    private volatile boolean valid = true;

    /**
     * Memtables and SSTables on disk for this column family.
     *
     * We synchronize on the Tracker to ensure isolation when we want to make sure
     * that the memtable we're acting on doesn't change out from under us.  I.e., flush
     * synchronizes on it to make sure it can submit on both executors atomically,
     * so anyone else who wants to make sure flush doesn't interfere should as well.
     */
    private final Tracker data;

    /* The read order, used to track accesses to off-heap memtable storage */
    public final OpOrder readOrdering = TPCUtils.newOpOrder(this);

    /* This is used to generate the next index for a SSTable */
    private final AtomicInteger fileIndexGenerator = new AtomicInteger(0);

    public final SecondaryIndexManager indexManager;
    public final TableViews viewManager;

    /* These are locally held copies to be changed from the config during runtime */
    private volatile DefaultValue<Integer> minCompactionThreshold;
    private volatile DefaultValue<Integer> maxCompactionThreshold;
    private volatile DefaultValue<Double> crcCheckChance;

    private final CompactionStrategyFactory strategyFactory;
    private volatile CompactionStrategyContainer strategyContainer;

    private volatile Directories directories;

    public final TableMetrics metric;
    public volatile long sampleLatencyNanos;
    public volatile long sampleWriteLatencyNanos;
    private final ScheduledFuture<?> latencyCalculator;

    private volatile boolean compactionSpaceCheck = true;

    /** The local ranges are used by the {@link DiskBoundaryManager} to create the disk boundaries but can also be
     * used independently. They are created lazily and invalidated whenever {@link this#invalidateLocalRangesAndDiskBoundaries()}
     * is called.
     */
    private volatile SortedLocalRanges localRanges;

    @VisibleForTesting
    final DiskBoundaryManager diskBoundaryManager = new DiskBoundaryManager();

    public final IncrementalNodeSyncTracker nodeSyncTracker;

    // BloomFilterTracker is updated from corresponding {@link SSTableReader}s. Metrics are queried via CFS instance.
    private final BloomFilterTracker bloomFilterTracker = BloomFilterTracker.createMeterTracker();

    public static void shutdownPostFlushExecutor() throws InterruptedException
    {
        postFlushExecutor.shutdown();
        postFlushExecutor.awaitTermination(60, TimeUnit.SECONDS);
    }

    public static int getNumFlushWriters()
    {
        return DatabaseDescriptor.getFlushWriters();
    }

    public void reload()
    {
        // metadata object has been mutated directly. make all the members jibe with new settings.

        CompactionParams compaction = metadata().params.get(TableParams.COMPACTION);
        // only update these runtime-modifiable settings if they have not been modified.
        if (!minCompactionThreshold.isModified())
            for (ColumnFamilyStore cfs : concatWithIndexes())
                cfs.minCompactionThreshold = new DefaultValue(compaction.minCompactionThreshold());
        if (!maxCompactionThreshold.isModified())
            for (ColumnFamilyStore cfs : concatWithIndexes())
                cfs.maxCompactionThreshold = new DefaultValue(compaction.maxCompactionThreshold());
        if (!crcCheckChance.isModified())
            for (ColumnFamilyStore cfs : concatWithIndexes())
                cfs.crcCheckChance = new DefaultValue(metadata().params.getDouble(TableParams.CRC_CHECK_CHANCE));

        reloadCompactionStrategy(compaction, CompactionStrategyContainer.ReloadReason.METADATA_CHANGE);

        scheduleFlush();

        indexManager.reload();

        // If the CF comparator has changed, we need to change the memtable,
        // because the old one still aliases the previous comparator.
        if (data.getView().getCurrentMemtable().initialComparator != metadata().comparator)
            switchMemtable(FlushReason.RELOAD);
    }

    /**
     * Reload the compaction strategy using the given compaction parameters and reason.
     * <p/>
     * We need to update the directories, in case the new compaction strategy is tiered storage. Tiered storage
     * bypassed the CFS yaml configuration to set new directories ::shrug::
     */
    private void reloadCompactionStrategy(CompactionParams compactionParams, CompactionStrategyContainer.ReloadReason reason)
    {
        strategyContainer = strategyFactory.reload(strategyContainer, compactionParams, reason);
        directories = strategyContainer.getDirectories(); // for tiered storage
    }

    public void scheduleFlush()
    {
        int period = metadata().params.getInt(TableParams.MEMTABLE_FLUSH_PERIOD_IN_MS);
        if (period > 0)
        {
            logger.trace("scheduling flush in {} ms", period);
            WrappedRunnable runnable = new WrappedRunnable()
            {
                protected void runMayThrow()
                {
                    synchronized (data)
                    {
                        Memtable current = data.getView().getCurrentMemtable();
                        // if we're not expired, we've been hit by a scheduled flush for an already flushed memtable, so ignore
                        if (current.isExpired())
                        {
                            if (current.isClean())
                            {
                                // if we're still clean, instead of swapping just reschedule a flush for later
                                scheduleFlush();
                            }
                            else
                            {
                                // we'll be rescheduled by the constructor of the Memtable.
                                forceFlush(FlushReason.PERIOD_EXPIRED);
                            }
                        }
                    }
                }
            };
            ScheduledExecutors.scheduledTasks.schedule(runnable, period, TimeUnit.MILLISECONDS);
        }
    }

    public static Runnable getBackgroundCompactionTaskSubmitter()
    {
        return new Runnable()
        {
            public void run()
            {
                for (Keyspace keyspace : Keyspace.all())
                    for (ColumnFamilyStore cfs : keyspace.getColumnFamilyStores())
                        CompactionManager.instance.submitBackground(cfs);
            }
        };
    }

    /**
     * Unfortunately we need to expose this for tiered storage.
     */
    public CompactionStrategyFactory getCompactionFactory()
    {
        return strategyFactory;
    }

    public CompactionParams getCompactionParams()
    {
        return strategyContainer.getCompactionParams();
    }

    public Map<String, String> getCompactionParameters()
    {
        return getCompactionParams().asMap();
    }

    public String getCompactionParametersJson()
    {
        return JsonMapperUtil.json(getCompactionParameters());
    }

    public void setCompactionParameters(Map<String, String> options)
    {
        try
        {
            reloadCompactionStrategy(CompactionParams.fromMap(options), CompactionStrategyContainer.ReloadReason.JMX_REQUEST);
        }
        catch (Throwable t)
        {
            logger.error("Could not set new local compaction strategy", t);
            // dont propagate the ConfigurationException over jmx, user will only see a ClassNotFoundException
            throw new IllegalArgumentException("Could not set new local compaction strategy: "+t.getMessage());
        }
    }

    public void setCompactionParametersJson(String options)
    {
        setCompactionParameters(JsonMapperUtil.fromJsonMap(options));
    }

    public Map<String,String> getCompressionParameters()
    {
        return metadata().params.get(TableParams.COMPRESSION).asMap();
    }

    public String getCompressionParametersJson()
    {
        return JsonMapperUtil.json(getCompressionParameters());
    }

    public void setCompressionParameters(Map<String,String> opts)
    {
        try
        {
            CompressionParams params = CompressionParams.fromMap(opts);
            throw new UnsupportedOperationException(); // TODO FIXME CASSANDRA-12949
        }
        catch (ConfigurationException e)
        {
            throw new IllegalArgumentException(e.getMessage());
        }
    }

    public void setCompressionParametersJson(String options)
    {
        setCompressionParameters(JsonMapperUtil.fromJsonMap(options));
    }

    @VisibleForTesting
    public ColumnFamilyStore(Keyspace keyspace,
                             String columnFamilyName,
                             int generation,
                             TableMetadataRef metadata,
                             Directories directories,
                             boolean loadSSTables,
                             boolean registerBookeeping,
                             boolean offline)
    {
        assert directories != null;
        assert metadata != null : "null metadata for " + keyspace + ":" + columnFamilyName;

        this.keyspace = keyspace;
        this.metadata = metadata;
        name = columnFamilyName;
        CompactionParams compaction = metadata.get().params.get(TableParams.COMPACTION);
        minCompactionThreshold = new DefaultValue<>(compaction.minCompactionThreshold());
        maxCompactionThreshold = new DefaultValue<>(compaction.maxCompactionThreshold());
        crcCheckChance = new DefaultValue<>(metadata.get().params.getDouble(TableParams.CRC_CHECK_CHANCE));
        viewManager = keyspace.viewManager.forTable(metadata.id);
        fileIndexGenerator.set(generation);
        sampleLatencyNanos = TimeUnit.MILLISECONDS.toNanos(DatabaseDescriptor.getReadRpcTimeout() / 2);
        sampleWriteLatencyNanos = TimeUnit.MILLISECONDS.toNanos(DatabaseDescriptor.getWriteRpcTimeout() / 2);

        logger.info("Initializing {}.{}", keyspace.getName(), name);

        // Create Memtable only on online
        Memtable initialMemtable = null;
        if (DatabaseDescriptor.enableMemtableAndCommitLog())
            initialMemtable = new Memtable(new AtomicReference<>(CommitLog.instance.getCurrentPosition()), this);
        data = new Tracker(initialMemtable, loadSSTables);

        Collection<SSTableReader> sstables = null;
        // scan for sstables corresponding to this cf and load them
        if (data.loadsstables)
        {
            Directories.SSTableLister sstableFiles = directories.sstableLister(Directories.OnTxnErr.IGNORE).skipTemporary(true);
            sstables = SSTableReader.openAll(sstableFiles.list().entrySet(), metadata);
            data.addInitialSSTablesWithoutUpdatingSize(sstables);
        }

        /**
         * When creating a CFS offline we change the default logic needed by CASSANDRA-8671
         * and link the passed directories to be picked up by the compaction strategy
         */
        if (offline)
            this.directories = directories;
        else
            this.directories = new Directories(metadata.get(), Directories.dataDirectories);

        // compaction strategy should be created after the CFS has been prepared
        this.strategyFactory = new CompactionStrategyFactory(this);
        this.strategyContainer = strategyFactory.reload(null,
                                                        compaction,
                                                        CompactionStrategyContainer.ReloadReason.FULL);
        // This is a hack for tiered storage, it changes the directories bypassing the directories in the yaml configuration
        this.directories = strategyContainer.getDirectories();

        if (maxCompactionThreshold.value() <= 0 || minCompactionThreshold.value() <=0)
        {
            logger.warn("Disabling compaction strategy by setting compaction thresholds to 0 is deprecated, set the compaction option 'enabled' to 'false' instead.");
            this.strategyContainer.disable();
        }

        // create the private ColumnFamilyStores for the secondary column indexes and build the indexes
        indexManager = new SecondaryIndexManager(this);
        indexManager.loadIndexesAsync(metadata(), true);

        metric = new TableMetrics(this);

        if (data.loadsstables && sstables != null)
        {
            data.updateInitialSSTableSize(sstables);
        }

        this.nodeSyncTracker = new IncrementalNodeSyncTracker(metadata);

        if (registerBookeeping)
        {
            // register the mbean
            mbeanName = String.format("org.apache.cassandra.db:type=%s,keyspace=%s,table=%s",
                                         isIndex() ? "IndexTables" : "Tables",
                                         keyspace.getName(), name);
            oldMBeanName = String.format("org.apache.cassandra.db:type=%s,keyspace=%s,columnfamily=%s",
                                         isIndex() ? "IndexColumnFamilies" : "ColumnFamilies",
                                         keyspace.getName(), name);
            try
            {
                MBeanServer mbs = ManagementFactory.getPlatformMBeanServer();
                ObjectName[] objectNames = {new ObjectName(mbeanName), new ObjectName(oldMBeanName)};
                for (ObjectName objectName : objectNames)
                {
                    mbs.registerMBean(this, objectName);
                }
            }
            catch (Exception e)
            {
                throw new RuntimeException(e);
            }
            TableParams params = this.metadata.get().params;
            SpeculativeRetryParam retryPolicy = params.get(TableParams.SPECULATIVE_RETRY);
            SpeculativeRetryParam writeRetryPolicy = params.get(TableParams.ADDITIONAL_WRITE_POLICY);
            logger.trace("speculativeRetryPolicy is {} and additionalWritePolicy is {} for for {}", retryPolicy, writeRetryPolicy, name);

            if ((retryPolicy == SpeculativeRetryParam.NONE || retryPolicy == SpeculativeRetryParam.ALWAYS) &&
                (writeRetryPolicy == SpeculativeRetryParam.NONE || writeRetryPolicy == SpeculativeRetryParam.ALWAYS))
            {
                latencyCalculator = null;
            }
            else
            {
                latencyCalculator = ScheduledExecutors.optionalTasks.scheduleWithFixedDelay(() -> updateSpeculativeThreshold(),
                        DatabaseDescriptor.getReadRpcTimeout(), DatabaseDescriptor.getReadRpcTimeout(), TimeUnit.MILLISECONDS);
            }
        }
        else
        {
            latencyCalculator = null;
            mbeanName = null;
            oldMBeanName= null;
        }
    }

    /**
     * To be used ONLY for testing purposes!
     */
    @VisibleForTesting
    public ColumnFamilyStore(Keyspace keyspace, TableMetadataRef metadata)
    {
        this.keyspace = keyspace;
        this.metadata = metadata;
        name = null;
        viewManager = null;
        data = null;
        metric = null;
        indexManager = null;
        strategyFactory = null;
        strategyContainer = null;
        latencyCalculator = null;
        mbeanName = null;
        oldMBeanName= null;
        // Probably not useful for the tests, but as long as we don't enable it this is basically harmless, and this
        // avoid having to care about nodeSyncTracker ever being null.
        nodeSyncTracker = new IncrementalNodeSyncTracker(metadata);
    }

    private void updateSpeculativeThreshold()
    {
        TableParams params = ColumnFamilyStore.this.metadata.get().params;
        SpeculativeRetryParam retryPolicy = params.get(TableParams.SPECULATIVE_RETRY);
        SpeculativeRetryParam writeRetryPolicy = params.get(TableParams.ADDITIONAL_WRITE_POLICY);

        sampleLatencyNanos = retryPolicy.calculateThreshold(metric.coordinatorReadLatency.getSnapshot());
        sampleWriteLatencyNanos = writeRetryPolicy.calculateThreshold(metric.coordinatorWriteLatency.getSnapshot());
    }

    public TableMetadata metadata()
    {
        return metadata.get();
    }

    public Directories getDirectories()
    {
        return directories;
    }

    public SSTableMultiWriter createSSTableMultiWriter(Descriptor descriptor,
                                                       SSTableWriterCreationHelper creationHelper,
                                                       LifecycleNewTracker sstableTracker)
    {
        return getCompactionStrategy().createSSTableMultiWriter(descriptor,
                                                                creationHelper,
                                                                indexManager.listIndexGroups(),
                                                                sstableTracker);
    }

    public boolean supportsEarlyOpen()
    {
        return strategyContainer.supportsEarlyOpen();
    }

    /** call when dropping or renaming a CF. Performs mbean housekeeping and invalidates CFS to other operations */
    public void invalidate()
    {
        invalidate(true);
    }

    public void invalidate(boolean expectMBean)
    {
        if (!valid)
            return;

        // disable and cancel in-progress compactions before invalidating
        valid = false;

        try
        {
            unregisterMBean();
        }
        catch (Exception e)
        {
            if (expectMBean)
            {
                JVMStabilityInspector.inspectThrowable(e);
                // this shouldn't block anything.
                logger.warn("Failed unregistering mbean: {}", mbeanName, e);
            }
        }

        if (latencyCalculator != null)
            latencyCalculator.cancel(false);
        strategyContainer.shutdown();
        Nodes.local().removeTruncationRecord(metadata.id);

        data.dropSSTables();
        LifecycleTransaction.waitForDeletions();

        indexManager.dropAllIndexes();
        LifecycleTransaction.waitForDeletions(); // just in case an index had a reference on the sstable

        invalidateCaches();
    }

    /**
     * Removes every SSTable in the directory from the Tracker's view.
     * @param directory the unreadable directory, possibly with SSTables in it, but not necessarily.
     */
    void maybeRemoveUnreadableSSTables(File directory)
    {
        data.removeUnreadableSSTables(directory);
    }

    void unregisterMBean() throws MalformedObjectNameException, InstanceNotFoundException, MBeanRegistrationException
    {
        MBeanServer mbs = ManagementFactory.getPlatformMBeanServer();
        ObjectName[] objectNames = {new ObjectName(mbeanName), new ObjectName(oldMBeanName)};
        for (ObjectName objectName : objectNames)
        {
            if (mbs.isRegistered(objectName))
                mbs.unregisterMBean(objectName);
        }

        // unregister metrics
        metric.release();
    }


    public static ColumnFamilyStore createColumnFamilyStore(Keyspace keyspace, TableMetadataRef metadata, boolean loadSSTables)
    {
        return createColumnFamilyStore(keyspace, metadata.name, metadata, loadSSTables);
    }

    public static ColumnFamilyStore createColumnFamilyStore(Keyspace keyspace,
                                                            String columnFamily,
                                                            TableMetadataRef metadata,
                                                            boolean loadSSTables)
    {
        Directories directories = new Directories(metadata.get(), initialDirectories);
        return createColumnFamilyStore(keyspace, columnFamily, metadata, directories, loadSSTables, true, false);
    }

    /** This is only directly used by offline tools */
    public static ColumnFamilyStore createColumnFamilyStore(Keyspace keyspace,
                                                            String columnFamily,
                                                            TableMetadataRef metadata,
                                                            Directories directories,
                                                            boolean loadSSTables,
                                                            boolean registerBookkeeping,
                                                            boolean offline)
    {
        // get the max generation number, to prevent generation conflicts
        Directories.SSTableLister lister = directories.sstableLister(Directories.OnTxnErr.IGNORE).includeBackups(true);
        return new ColumnFamilyStore(keyspace, columnFamily, getMaxGeneration(lister), metadata, directories, loadSSTables, registerBookkeeping, offline);
    }

    public static int getMaxGeneration(Directories.SSTableLister lister)
    {
        int value = 0;
        for (Map.Entry<Descriptor, Set<Component>> entry : lister.list().entrySet())
        {
            Descriptor desc = entry.getKey();
            value = Math.max(value, desc.generation);
            if (!desc.isCompatible())
                throw new RuntimeException(String.format("Incompatible SSTable found. Current version %s is unable to read file: %s. Please run upgradesstables.",
                                                         desc.getFormat().getLatestVersion(), desc));
        }
        return value;
    }

    /**
     * Removes unnecessary files from the cf directory at startup: these include temp files, orphans, zero-length files
     * and compacted sstables. Files that cannot be recognized will be ignored.
     */
    public static void  scrubDataDirectories(TableMetadata metadata) throws StartupException
    {
        Directories directories = new Directories(metadata, initialDirectories);
        Set<File> cleanedDirectories = SetsFactory.newSet();

         // clear ephemeral snapshots that were not properly cleared last session (CASSANDRA-7357)
        clearEphemeralSnapshots(directories);

        directories.removeTemporaryDirectories();

        logger.trace("Removing temporary or obsoleted files from unfinished operations for table {}", metadata.name);
        if (!LifecycleTransaction.removeUnfinishedLeftovers(metadata))
            throw new StartupException(StartupException.ERR_WRONG_DISK_STATE,
                                       String.format("Cannot remove temporary or obsoleted files for %s due to a problem with transaction " +
                                                     "log files. Please check records with problems in the log messages above and fix them. " +
                                                     "Refer to the 3.0 upgrading instructions in NEWS.txt " +
                                                     "for a description of transaction log files.", metadata.toString()));

        logger.trace("Further extra check for orphan sstable files for {}", metadata.name);
        for (Map.Entry<Descriptor,Set<Component>> sstableFiles : directories.sstableLister(Directories.OnTxnErr.IGNORE).list().entrySet())
        {
            Descriptor desc = sstableFiles.getKey();
            File directory = desc.directory;
            Set<Component> components = sstableFiles.getValue();

            if (!cleanedDirectories.contains(directory))
            {
                cleanedDirectories.add(directory);
                for (File tmpFile : desc.getTemporaryFiles())
                    tmpFile.delete();
            }

            File dataFile = desc.filenameFor(Component.DATA);
            if (components.contains(Component.DATA) && dataFile.length() > 0)
                // everything appears to be in order... moving on.
                continue;

            // missing the DATA file! all components are orphaned
            logger.warn("Removing orphans for {}: {}", desc, components);
            for (Component component : components)
            {
                File file = desc.filenameFor(component);
                if (file.exists())
                    FileUtils.deleteWithConfirm(desc.filenameFor(component));
            }
        }

        // cleanup incomplete saved caches
        Pattern tmpCacheFilePattern = Pattern.compile(metadata.keyspace + "-" + metadata.name + "-(Key|Row)Cache.*\\.tmp$");
        File dir = DatabaseDescriptor.getSavedCachesLocation();

        if (dir.exists())
        {
            assert dir.isDirectory();
            for (File file : dir.listFiles())
                if (tmpCacheFilePattern.matcher(file.getName()).matches())
                    if (!file.delete())
                        logger.warn("could not delete {}", file.getAbsolutePath());
        }

        // also clean out any index leftovers.
        for (IndexMetadata index : metadata.indexes)
            if (!index.isCustom())
            {
                TableMetadata indexMetadata = CassandraIndex.indexCfsMetadata(metadata, index);
                scrubDataDirectories(indexMetadata);
            }
    }

    /**
     * See {@link ColumnFamilyStoreMBean#importNewSSTables(Set, boolean, boolean, boolean, boolean, boolean, boolean, boolean)} for more info
     *
     * @param ksName The keyspace name
     * @param cfName The columnFamily name
     */
    public static void loadNewSSTables(String ksName, String cfName, boolean resetLevel)
    {
        /** ks/cf existence checks will be done by open and getCFS methods for us */
        Keyspace keyspace = Keyspace.open(ksName);
        keyspace.getColumnFamilyStore(cfName).loadNewSSTables(resetLevel);
    }

    public static void loadNewSSTables(String ksName, String cfName)
    {
        loadNewSSTables(ksName, cfName, true);
    }

    @Deprecated
    public void loadNewSSTables()
    {
        // OSS C* uses 'true' here (explicit since CASSANDRA-6719),
        // DSE uses 'false' since DB-639/DB-908
        loadNewSSTables(false);
    }

    @Deprecated
    public synchronized void loadNewSSTables(boolean resetLevel)
    {
        SSTableImporter.Options options = SSTableImporter.Options.options().resetLevel(resetLevel).build();
        new SSTableImporter(this).importNewSSTables(options);
    }

    /**
     * #{@inheritDoc}
     */
    public synchronized List<String> importNewSSTables(Set<String> srcPaths, boolean resetLevel, boolean clearRepaired, boolean verifySSTables, boolean verifyTokens, boolean invalidateCaches, boolean extendedVerify, boolean fixSerializationHeader)
    {
        SSTableImporter.Options options = SSTableImporter.Options.options(srcPaths)
                                                                 .resetLevel(resetLevel)
                                                                 .clearRepaired(clearRepaired)
                                                                 .verifySSTables(verifySSTables)
                                                                 .verifyTokens(verifyTokens)
                                                                 .invalidateCaches(invalidateCaches)
                                                                 .extendedVerify(extendedVerify)
                                                                 .fixSerializationHeader(fixSerializationHeader)
                                                                 .build();

        return new SSTableImporter(this).importNewSSTables(options);
    }

    Descriptor getUniqueDescriptorFor(Descriptor descriptor, File targetDirectory)
    {
        Descriptor newDescriptor;
        do
        {
            newDescriptor = new Descriptor(descriptor.version,
                                           targetDirectory,
                                           descriptor.ksname,
                                           descriptor.cfname,
                                           // Increment the generation until we find a filename that doesn't exist. This is needed because the new
                                           // SSTables that are being loaded might already use these generation numbers.
                                           fileIndexGenerator.incrementAndGet(),
                                           descriptor.formatType);
        }
        while (newDescriptor.filenameFor(Component.DATA).exists());
        return newDescriptor;
    }

    public void rebuildSecondaryIndex(String idxName)
    {
        rebuildSecondaryIndex(keyspace.getName(), metadata.name, idxName);
    }

    public static void rebuildSecondaryIndex(String ksName, String cfName, String... idxNames)
    {
        ColumnFamilyStore cfs = Keyspace.open(ksName).getColumnFamilyStore(cfName);

        logger.info("User Requested secondary index re-build for {}/{} indexes: {}", ksName, cfName, Joiner.on(',').join(idxNames));
        cfs.indexManager.rebuildIndexesBlocking(Sets.newHashSet(Arrays.asList(idxNames)));
    }

    @Deprecated
    public String getColumnFamilyName()
    {
        return getTableName();
    }

    public String getTableName()
    {
        return name;
    }

    public String getKeyspaceName()
    {
        return keyspace.getName();
    }


    public Descriptor newSSTableDescriptor(File directory)
    {
        return newSSTableDescriptor(directory, SSTableFormat.current().getLatestVersion());
    }

    public Descriptor newSSTableDescriptor(File directory, SSTableFormat.Type format)
    {
        return newSSTableDescriptor(directory, format.info.getLatestVersion());
    }

    public Descriptor newSSTableDescriptor(File directory, Version version)
    {
        return new Descriptor(version,
                              directory,
                              keyspace.getName(),
                              name,
                              fileIndexGenerator.incrementAndGet(),
                              version.getType());
    }

    public Descriptor newSSTableDescriptor(File directory, Version version, SSTableFormat.Type format)
    {
        return new Descriptor(version,
                              directory,
                              keyspace.getName(),
                              name,
                              fileIndexGenerator.incrementAndGet(),
                              format);
    }

    public Descriptor newSSTableDescriptor(File directory, Version version, int generation)
    {
        return new Descriptor(version,
                              directory,
                              keyspace.getName(),
                              name,
                              generation,
                              version.getType());
    }

    /**
     * Switches the memtable iff the live memtable is the one provided
     *
     * @param memtable
     */
    public CompletableFuture<CommitLogPosition> switchMemtableIfCurrent(Memtable memtable, FlushReason reason)
    {
        synchronized (data)
        {
            if (data.getView().getCurrentMemtable() == memtable)
                return switchMemtable(reason);
        }

        logger.debug("Memtable is no longer current, returning future that completes when current flushing operation completes");
        return waitForFlushes();
    }

    /**
     * Return the base CFS if this CFS is an index, otherwise simply return itself.
     * <p/>
     * Here are the current reasons for performing a switch:
     * <li>
     * If a flush is requested on an index table, switch the request to a flush on the base table.
     * This is done so that we don't run the risk of a race with a concurrent base table flush (which also
     * flushes indices), and to not lose the correspondence between commit log positions covered by sstables
     * for the base table and data in the index which is required for correct replay.
     * </li>
     *
     * @param reasonForSwitching the reason for switching, for logging purposes
     *
     * @return the same CFS or the base CFS for indexes
     */
    private ColumnFamilyStore switchToBaseIfIsIndex(String reasonForSwitching)
    {
        if (isIndex())
        {
            ColumnFamilyStore baseCFS = keyspace.getColumnFamilyStore(metadata().id);
            logger.info("Requested {} on index CFS {}.{} -- will perform {} on the base table {} instead.",
                        reasonForSwitching,
                        keyspace.getName(),
                        getTableName(),
                        reasonForSwitching,
                        baseCFS.getTableName());
            return baseCFS;
        }

        return this;
    }

    /**
     * This method puts Memtable.getSortedContents on the writer executor.  When the write is complete,
     * we turn the writer into an SSTableReader and add it to ssTables where it is available for reads.
     * This method does not block except for synchronizing on Tracker, but the Future it returns will
     * not complete until the Memtable (and all prior Memtables) have been successfully flushed, and the CL
     * marked clean up to the position owned by the Memtable.
     * <p/>
     * If a flush is requested on an index table, switch the request to a flush on the base table.
     * This is done so that we don't run the risk of a race with a concurrent base table flush (which also
     * flushes indices), and to not lose the correspondence between commit log positions covered by sstables
     * for the base table and data in the index which is required for correct replay.
     */
    public CompletableFuture<CommitLogPosition> switchMemtable(FlushReason reason)
    {
        ColumnFamilyStore baseCFS = switchToBaseIfIsIndex("flush");
        return baseCFS.switchMemtable(reason, baseCFS.getAllIndexColumnFamilyStores());
    }

    private CompletableFuture<CommitLogPosition> switchMemtable(FlushReason reason, Iterable<ColumnFamilyStore> indexes)
    {
        assert !isIndex() : "This method should be called on the base cfs, indexes should be passed in as an argument";

        synchronized (data)
        {
            logFlush(reason);
            Flush flush = new Flush(false, reason, indexes);
            flushExecutor.execute(flush);
            CompletableFuture<CommitLogPosition> future = new CompletableFuture<>();
            postFlushExecutor.execute(() -> {
                flush.postFlushTask.run();
                try
                {
                    future.complete(flush.postFlushTask.get());
                }
                catch (InterruptedException|ExecutionException exc)
                {
                    logger.error("Unexpected exception running post flush task", exc);
                    JVMStabilityInspector.inspectThrowable(exc);
                    future.completeExceptionally(exc);
                }
            });
            return future;
        }
    }

    // print out size of all memtables we're enqueuing
    private void logFlush(FlushReason reason)
    {
        // reclaiming includes that which we are GC-ing;
        Memtable.MemoryUsage usage = getCurrentMemoryUsageIncludingIndexes();

        logger.debug("Enqueuing flush of {} reason {}: {}",
                     name,
                     reason,
                     String.format("%s (%.0f%%) on-heap, %s (%.0f%%) off-heap",
                                   FBUtilities.prettyPrintMemory(usage.ownsOnHeap),
                                   usage.ownershipRatioOnHeap * 100,
                                   FBUtilities.prettyPrintMemory(usage.ownsOffHeap),
                                   usage.ownershipRatioOffHeap * 100));
    }

    /**
     * Flush if there is unflushed data in the memtables for this CFS or its indexes.
     * <p/>
     * If this method is called on an index CFS, then the flush will be requested to the base CFS instead,
     * and all of its other indexes as well. This is done so that we don't run the risk of a race with a concurrent
     * base table flush (which also flushes indices), and to not lose the correspondence between commit log positions
     * covered by sstables for the base table and data in the index which is required for correct replay.
     *
     * @return a Future yielding the commit log position that can be guaranteed to have been successfully written
     *         to sstables for this table once the future completes
     */
    public CompletableFuture<CommitLogPosition> forceFlush(FlushReason reason)
    {
        ColumnFamilyStore baseCFS = switchToBaseIfIsIndex("flush");
        return baseCFS.forceFlush(reason, baseCFS.getAllIndexColumnFamilyStores());
    }

    /**
     * For a flush of all the column family stores passed in as argument, if at least one cfs has a memtable
     * with content.
     * <p/>
     * This method is public because of {@link CassandraIndex}, consider calling {@link this#forceFlush } if you
     * don't need to specify the indexes.
     * <p/>
     * @param reason the reason for the flush
     * @param indexes the column family stores of the indexes for this CFS that also need flushing
     *
     * @return a future that will complete when the flush operation completes
     */
    public CompletableFuture<CommitLogPosition> forceFlush(FlushReason reason, Iterable<ColumnFamilyStore> indexes)
    {
        assert !isIndex() : "This method should be called on the base cfs, indexes should be passed in as an argument";

        synchronized (data)
        {
            for (ColumnFamilyStore cfs : Iterables.concat(UnmodifiableArrayList.of(this), indexes))
                if (!cfs.data.getView().getCurrentMemtable().isClean())
                    return switchMemtable(reason, indexes);

            return waitForFlushes();
        }
    }

    /**
     * Flush if there is unflushed data that was written to the CommitLog before @param flushIfDirtyBefore
     * (inclusive).
     *
     * @return a Future yielding the commit log position that can be guaranteed to have been successfully written
     *         to sstables for this table once the future completes
     */
    public CompletableFuture<CommitLogPosition> forceFlush(CommitLogPosition flushIfDirtyBefore, FlushReason reason)
    {
        // we don't loop through the remaining memtables since here we only care about commit log dirtiness
        // and this does not vary between a table and its table-backed indexes
        Memtable current = data.getView().getCurrentMemtable();
        if (current.mayContainDataBefore(flushIfDirtyBefore))
            return switchMemtableIfCurrent(current, reason);
        return waitForFlushes();
    }

    /**
     * @return a Future yielding the commit log position that can be guaranteed to have been successfully written
     *         to sstables for this table once the future completes
     */
    @VisibleForTesting
    public CompletableFuture<CommitLogPosition> waitForFlushes()
    {
        // we grab the current memtable; once any preceding memtables have flushed, we know its
        // commitLogLowerBound has been set (as this it is set with the upper bound of the preceding memtable)
        final Memtable current = data.getView().getCurrentMemtable();
        CompletableFuture<CommitLogPosition> future = new CompletableFuture<>();
        postFlushExecutor.execute(() ->
                                  {
                                      logger.debug("forceFlush requested but everything is clean in {}", name);
                                      CommitLogPosition pos = current.getCommitLogLowerBound();
                                      future.complete(pos == null ? CommitLogPosition.NONE : pos);
                                  });

        return future;
    }

    public CommitLogPosition forceBlockingFlush()
    {
        return TPCUtils.blockingGet(forceFlush(FlushReason.USER_FORCED));
    }

    /**
     * Both synchronises custom secondary indexes and provides ordering guarantees for futures on switchMemtable/flush
     * etc, which expect to be able to wait until the flush (and all prior flushes) requested have completed.
     */
    private final class PostFlush implements Callable<CommitLogPosition>
    {
        final CountDownLatch latch = new CountDownLatch(1);
        final List<Memtable> memtables;
        volatile Throwable flushFailure = null;

        private PostFlush(List<Memtable> memtables)
        {
            this.memtables = memtables;
        }

        public CommitLogPosition call()
        {
            try
            {
                // we wait on the latch for the commitLogUpperBound to be set, and so that waiters
                // on this task can rely on all prior flushes being complete
                latch.await();
            }
            catch (InterruptedException e)
            {
                throw new IllegalStateException();
            }

            CommitLogPosition commitLogUpperBound = CommitLogPosition.NONE;
            // If a flush errored out but the error was ignored, make sure we don't discard the commit log.
            if (flushFailure == null && !memtables.isEmpty())
            {
                // Indexes must be flushed via the base CFS, otherwise we may be marking clean the commit log
                // for a region while we still have unflushed data.
                assert !ColumnFamilyStore.this.isIndex();

                Memtable memtable = memtables.get(0);
                commitLogUpperBound = memtable.getCommitLogUpperBound();
                CommitLog.instance.discardCompletedSegments(metadata.id, memtable.getCommitLogLowerBound(), commitLogUpperBound);
            }

            for (Memtable memtable : memtables)
                memtable.cfs.metric.pendingFlushes.dec();

            if (flushFailure != null)
                throw Throwables.propagate(flushFailure);

            return commitLogUpperBound;
        }
    }

    public enum FlushReason
    {
        COMMITLOG_DIRTY,
        USER_FORCED,
        MEMTABLE_LIMIT,
        TRIE_LIMIT,
        PERIOD_EXPIRED,
        INDEX_BUILT,
        RELOAD,
        STARTUP,
        SHUTDOWN,
        STREAMING,
        SCHEMA_CHANGE,
        INDEX_REMOVED,
        UNKNOWN
    }

    /**
     * Should only be constructed/used from switchMemtable() or truncate(), with ownership of the Tracker monitor.
     * In the constructor the current memtable(s) are swapped, and a barrier on outstanding writes is issued;
     * when run by the flushWriter the barrier is waited on to ensure all outstanding writes have completed
     * before all memtables are immediately written, and the CL is either immediately marked clean or, if
     * there are custom secondary indexes, the post flush clean up is left to update those indexes and mark
     * the CL clean
     */
    private final class Flush implements Runnable
    {
        final OpOrder.Barrier writeBarrier;
        final List<Memtable> memtables = new ArrayList<>();
        final ListenableFutureTask<CommitLogPosition> postFlushTask;
        final PostFlush postFlush;
        final boolean truncate;
        final FlushReason flushReason;

        /**
         * Flush a base column family store (cfs) and any index cfs related to the base cfs.
         *
         * @param truncate this is true when the CFS is being truncated afterwards
         * @param reason this indicates the flush reason, see {@link FlushReason}
         * @param indexes the column family stores of the indexes for this CFS that also need flushing
         */
        private Flush(boolean truncate, FlushReason reason, Iterable<ColumnFamilyStore> indexes)
        {
            if (logger.isTraceEnabled())
                logger.trace("Creating flush task {}@{}, reason {}", hashCode(), name, reason);

            this.flushReason = reason;

            // if true, we won't flush, we'll just wait for any outstanding writes, switch the memtable, and discard
            this.truncate = truncate;

            assert !ColumnFamilyStore.this.isIndex() : "Flush should be called on the base cfs, indexes should be passed in as an argument";

            // Create an iterable from the base cfs and the indexes, the base cfs must be the first one
            Iterable<ColumnFamilyStore> cfss = Iterables.concat(UnmodifiableArrayList.of(ColumnFamilyStore.this), indexes);

            for (ColumnFamilyStore cfs : cfss)
                cfs.metric.pendingFlushes.inc();

            /**
             * To ensure correctness of switch without blocking writes, run() needs to wait for all write operations
             * started prior to the switch to complete. We do this by creating a Barrier on the writeOrdering
             * that all write operations register themselves with, and assigning this barrier to the memtables,
             * after which we *.issue()* the barrier. This barrier is used to direct write operations started prior
             * to the barrier.issue() into the memtable we have switched out, and any started after to its replacement.
             * In doing so it also tells the write operations to update the commitLogUpperBound of the memtable, so
             * that we know the CL position we are dirty to, which can be marked clean when we complete.
             */
            writeBarrier = keyspace.writeOrder.newBarrier();

            // submit flushes for the memtable for any indexed sub-cfses, and our own
            AtomicReference<CommitLogPosition> commitLogUpperBound = new AtomicReference<>();
            for (ColumnFamilyStore cfs : cfss)
            {
                // switch all memtables, regardless of their dirty status, setting the barrier
                // so that we can reach a coordinated decision about cleanliness once they
                // are no longer possible to be modified
                Memtable newMemtable = new Memtable(commitLogUpperBound, cfs);
                Memtable oldMemtable = cfs.data.switchMemtable(truncate, newMemtable);
                oldMemtable.setDiscarding(writeBarrier, commitLogUpperBound);
                memtables.add(oldMemtable);
            }

            // we then ensure an atomic decision is made about the upper bound of the continuous range of commit log
            // records owned by this memtable
            setCommitLogUpperBound(commitLogUpperBound);

            // we issue the barrier; this lets us wait for all operations started prior to the barrier to complete;
            // since this happens after wiring up the commitLogUpperBound, we also know all operations with earlier
            // commit log segment position have also completed, i.e. the memtables are done and ready to flush
            writeBarrier.issue();

            postFlush = new PostFlush(memtables);
            postFlushTask = ListenableFutureTask.create(postFlush);

            if (logger.isTraceEnabled())
                logger.trace("Created flush task {}@{}", hashCode(), name);
        }

        public void run()
        {
            if (logger.isTraceEnabled())
                logger.trace("Flush task {}@{} starts executing, waiting on barrier", hashCode(), name);

            long start = System.nanoTime();

            // mark writes older than the barrier as blocking progress, permitting them to exceed our memory limit
            // if they are stuck waiting on it, then wait for them all to complete
            writeBarrier.markBlocking();
            writeBarrier.await();

            if (logger.isTraceEnabled())
                logger.trace("Flush task for task {}@{} waited {} ms at the barrier", hashCode(), name, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));

            // mark all memtables as flushing, removing them from the live memtable list
            for (Memtable memtable : memtables)
            {
                memtable.cfs.data.markFlushing(memtable);
                memtable.cfs.metric.memtableSwitchCount.inc();
            }

            try
            {
                // Flush "data" memtable with non-cf 2i first;
                flushMemtable(memtables.get(0), true);
                for (int i = 1; i < memtables.size(); i++)
                    flushMemtable(memtables.get(i), false);
            }
            catch (Throwable t)
            {
                JVMStabilityInspector.inspectThrowable(t);
                postFlush.flushFailure = t;
            }

            if (logger.isTraceEnabled())
                logger.trace("Flush task {}@{} signaling post flush task", hashCode(), name);

            // signal the post-flush we've done our work
            postFlush.latch.countDown();

            if (logger.isTraceEnabled())
                logger.trace("Flush task task {}@{} finished", hashCode(), name);
        }

        public Collection<SSTableReader> flushMemtable(Memtable memtable, boolean flushNonCf2i)
        {
            if (logger.isTraceEnabled())
                logger.trace("Flush task task {}@{} flushing memtable {}", hashCode(), name, memtable);

            long start = ApolloTime.millisSinceStartup();
            if (memtable.isEmpty() || truncate)
            {
                memtable.cfs.replaceFlushed(memtable, UnmodifiableArrayList.emptyList());
                reclaim(memtable);
                return UnmodifiableArrayList.emptyList();
            }

            List<Future<SSTableMultiWriter>> futures = new ArrayList<>();
            long totalBytesOnDisk = 0;
            long maxBytesOnDisk = 0;
            long minBytesOnDisk = Long.MAX_VALUE;
            List<SSTableReader> sstables = new ArrayList<>();
            try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.FLUSH))
            {
                List<Memtable.FlushRunnable> flushRunnables = null;
                List<SSTableMultiWriter> flushResults = null;

                try
                {
                    // flush the memtable
                    flushRunnables = memtable.createFlushRunnables(txn.sstableTracker());

                    for (int i = 0; i < flushRunnables.size(); i++)
                        futures.add(perDiskflushExecutors[i].submit(flushRunnables.get(i)));

                    /**
                     * we can flush 2is as soon as the barrier completes, as they will be consistent with (or ahead of) the
                     * flushed memtables and CL position, which is as good as we can guarantee.
                     * TODO: SecondaryIndex should support setBarrier(), so custom implementations can co-ordinate exactly
                     * with CL as we do with memtables/CFS-backed SecondaryIndexes.
                     */
                    if (flushNonCf2i)
                        indexManager.flushAllNonCFSBackedIndexesBlocking();

                    flushResults = Lists.newArrayList(FBUtilities.waitOnFutures(futures));

                }
                catch (Throwable t)
                {
                    logger.error("Flushing {} failed with error", memtable.toString(), t);
                    if (flushRunnables != null)
                    {
                        for (Memtable.FlushRunnable runnable : flushRunnables)
                            t = runnable.abort(t);
                    }

                    // wait for any flush runnables that were submitted (after aborting they should complete immediately)
                    // this ensures that the writers are aborted by FlushRunnable.writeSortedContents(), in the worst
                    // case we'll repeat the same exception twice if the initial exception was thrown whilst waiting
                    // on a future
                    t = perform(t, () -> FBUtilities.waitOnFutures(futures));

                    //finally abort the transaction
                    t = txn.abort(t);

                    // and re-throw
                    Throwables.propagate(t);
                }

                try
                {
                    Iterator<SSTableMultiWriter> writerIterator = flushResults.iterator();
                    while (writerIterator.hasNext())
                    {
                        @SuppressWarnings("resource")
                        SSTableMultiWriter writer = writerIterator.next();
                        if (writer.getBytesWritten() > 0)
                        {
                            writer.setOpenResult(true).prepareToCommit();
                        }
                        else
                        {
                            maybeFail(writer.abort(null));
                            writerIterator.remove();
                        }
                    }
                }
                catch (Throwable t)
                {
                    for (SSTableMultiWriter writer : flushResults)
                        t = writer.abort(t);
                    t = txn.abort(t);
                    throw Throwables.propagate(t);
                }

                txn.prepareToCommit();

                Throwable accumulate = null;
                for (SSTableMultiWriter writer : flushResults)
                    accumulate = writer.commit(accumulate);

                maybeFail(txn.commit(accumulate));

                for (SSTableMultiWriter writer : flushResults)
                {
                    Collection<SSTableReader> flushedSSTables = writer.finished();
                    for (SSTableReader sstable : flushedSSTables)
                    {
                        if (sstable != null)
                        {
                            sstables.add(sstable);
                            long size = sstable.bytesOnDisk();
                            totalBytesOnDisk += size;
                            maxBytesOnDisk = Math.max(maxBytesOnDisk, size);
                            minBytesOnDisk = Math.min(minBytesOnDisk, size);
                        }
                    }
                }
            }
            memtable.cfs.replaceFlushed(memtable, sstables);
            reclaim(memtable);
            memtable.cfs.strategyFactory.getCompactionLogger().flush(sstables);
            logger.debug("Flushed to {} ({} sstables, {}), biggest {}, smallest {} ({}ms)",
                         sstables,
                         sstables.size(),
                         FBUtilities.prettyPrintMemory(totalBytesOnDisk),
                         FBUtilities.prettyPrintMemory(maxBytesOnDisk),
                         FBUtilities.prettyPrintMemory(minBytesOnDisk),
                         ApolloTime.millisSinceStartupDelta(start));

            postFlushTask.addListener(new WrappedRunnable() {
                @Override
                protected void runMayThrow() throws Exception
                {
                    for (IFlushSubscriber subscriber : flushSubscribers)
                    {
                        try
                        {
                            subscriber.onFlush(metadata.get(), truncate, flushReason, memtable, sstables, ApolloTime.millisSinceStartupDelta(start));
                        }
                        catch (Throwable t)
                        {
                            JVMStabilityInspector.inspectThrowable(t);
                            logger.warn("Failure notifying flush subscriber", t);
                        }
                    }
                }
            }, postFlushExecutor);

            return sstables;
        }

        private void reclaim(final Memtable memtable)
        {
            // issue a read barrier for reclaiming the memory, and offload the wait to another thread
            final OpOrder.Barrier readBarrier = readOrdering.newBarrier();
            readBarrier.issue();
            postFlushTask.addListener(new WrappedRunnable()
            {
                public void runMayThrow()
                {
                    readBarrier.await();
                    memtable.setDiscarded();
                }
            }, reclaimExecutor);
        }
    }

    // atomically set the upper bound for the commit log
    private static void setCommitLogUpperBound(AtomicReference<CommitLogPosition> commitLogUpperBound)
    {
        // we attempt to set the holder to the current commit log context. at the same time all writes to the memtables are
        // also maintaining this value, so if somebody sneaks ahead of us somehow (should be rare) we simply retry,
        // so that we know all operations prior to the position have not reached it yet
        CommitLogPosition lastReplayPosition;
        while (true)
        {
            lastReplayPosition = new Memtable.LastCommitLogPosition((CommitLog.instance.getCurrentPosition()));
            CommitLogPosition currentLast = commitLogUpperBound.get();
            if ((currentLast == null || currentLast.compareTo(lastReplayPosition) <= 0)
                && commitLogUpperBound.compareAndSet(currentLast, lastReplayPosition))
                break;
        }
    }

    /**
     * Finds the largest memtable, as a percentage of *either* on- or off-heap memory limits, and immediately
     * queues it for flushing.
     *
     *  @param minOwnershipRatio The minimum quantity of memory that should be cleaned. If the live memory used by
     *                           memtables is less than this ratio, then no memtable will be flushed.
     *
     * @return a future which completes when the flushing operation has completed. The value of the future is true
     *         if a flushing was scheduled, false otherwise. If the flush operation completes with an exception,
     *         then the future is completed exceptionally. If when trying to flush the memtable selected, this memtable
     *         is no longer the current one, this probably means another thread scheduled it already for flushing, and
     *         in this case the future will complete when the current flushing operation completes, see
     *         {@link this#switchMemtableIfCurrent(Memtable, FlushReason)} and {@link this#waitForFlushes()}.
     */
    public static CompletableFuture<Boolean> flushLargestColumnFamily(double minOwnershipRatio)
    {
        float largestRatio = 0f;
        Memtable largest = null;
        float liveOnHeap = 0, liveOffHeap = 0;
        for (ColumnFamilyStore cfs : ColumnFamilyStore.all())
        {
            // we take a reference to the current main memtable for the CF prior to snapping its ownership ratios
            // to ensure we have some ordering guarantee for performing the switchMemtableIf(), i.e. we will only
            // swap if the memtables we are measuring here haven't already been swapped by the time we try to swap them
            Memtable current = cfs.getTracker().getView().getCurrentMemtable();

            // find the total ownership ratio for the memtable and all SecondaryIndexes owned by this CF,
            // both on- and off-heap, and select the largest of the two ratios to weight this CF
                Memtable.MemoryUsage usage = cfs.getCurrentMemoryUsageIncludingIndexes();

                float ratio = Math.max(usage.ownershipRatioOnHeap, usage.ownershipRatioOffHeap);
            if (ratio > largestRatio)
            {
                largest = current;
                largestRatio = ratio;
            }

                liveOnHeap += usage.ownershipRatioOnHeap;
                liveOffHeap += usage.ownershipRatioOffHeap;
        }

        double liveRatio = Math.max(liveOnHeap, liveOffHeap);

        if (largest != null && liveRatio >= minOwnershipRatio)
        {
            float usedOnHeap = Memtable.MEMORY_POOL.onHeap.usedRatio();
            float usedOffHeap = Memtable.MEMORY_POOL.offHeap.usedRatio();
            float flushingOnHeap = Memtable.MEMORY_POOL.onHeap.reclaimingRatio();
            float flushingOffHeap = Memtable.MEMORY_POOL.offHeap.reclaimingRatio();
            Memtable.MemoryUsage thisUsage = largest.getMemoryUsage();
            logger.debug("Flushing largest {} to free up room, min ratio {}. Used total: {}, live: {}, flushing: {}, this: {}",
                        largest.cfs, ratio(minOwnershipRatio), ratio(usedOnHeap, usedOffHeap), ratio(liveOnHeap, liveOffHeap),
                        ratio(flushingOnHeap, flushingOffHeap), ratio(thisUsage.ownershipRatioOnHeap, thisUsage.ownershipRatioOffHeap));

            return largest.cfs.switchMemtableIfCurrent(largest, FlushReason.MEMTABLE_LIMIT)
                              .thenApply(pos -> true);
        }
        else
        {
            if (largest == null)
                logger.debug("Flushing of largest memtable, not done, no memtable found");
            else if (liveRatio < minOwnershipRatio)
                logger.debug("Flushing of largest memtable, not done, max live ratio {} less than min ratio {}", ratio(liveRatio), ratio(minOwnershipRatio));

            return CompletableFuture.completedFuture(false);
        }
    }

    private static String ratio(double val)
    {
        return String.format("%.2f", val);
    }

    private static String ratio(float onHeap, float offHeap)
    {
        return String.format("%.2f/%.2f", onHeap, offHeap);
    }

    public Completable apply(PartitionUpdate update, UpdateTransaction indexer, OpOrder.Group opGroup, CommitLogPosition commitLogPosition, WriteOptions opts)
    {
        long start = ApolloTime.approximateNanoTime();
        Memtable mt = data.getMemtableFor(opGroup, commitLogPosition);
        return apply(update, opGroup, start, mt, indexer, opts);
    }

    public Completable apply(PartitionUpdate update, boolean updateIndexes, OpOrder.Group opGroup, CommitLogPosition commitLogPosition, WriteOptions opts)
    {
        long start = ApolloTime.approximateNanoTime();
        Memtable memtable = data.getMemtableFor(opGroup, commitLogPosition);
        UpdateTransaction transaction = newUpdateTransaction(update, opGroup, updateIndexes, memtable);
        return apply(update, opGroup, start, memtable, transaction, opts);
    }

    private UpdateTransaction newUpdateTransaction(PartitionUpdate update, OpOrder.Group opGroup, boolean updateIndexes, Memtable memtable)
    {
        UpdateTransaction updateTransaction = updateIndexes
                                              ? indexManager.newUpdateTransaction(update, opGroup, ApolloTime.systemClockSecondsAsInt(), memtable)
                                              : UpdateTransaction.NO_OP;

        // Some services need to be notified that a partition has been updated. In order to do that we plug
        // ourselves into the index notification system.
        return NotificationManager.wrapUpdateTransactionIfNeeded(update, updateTransaction);
    }

    /**
     * Insert/Update the column family for this key.
     * Caller is responsible for acquiring Keyspace.switchLock
     */
    private Completable apply(PartitionUpdate update, OpOrder.Group opGroup, long start, Memtable memtable, UpdateTransaction transaction, WriteOptions opts)
    {
        return memtable.put(update, transaction, opGroup, nodeSyncTracker, opts)
                 .map(timeDelta ->
                      {
                          DecoratedKey key = update.partitionKey();
                          invalidateCachedPartition(key);
                          metric.samplers.get(Sampler.WRITES).addSample(key.getKey(), key.hashCode(), 1);
                          StorageHook.instance.reportWrite(metadata.id, update);
                          metric.writeLatency.addNano(ApolloTime.approximateNanoTime() - start);

                          // CASSANDRA-11117 - certain resolution paths on memtable put can result in very
                          // large time deltas, either through a variety of sentinel timestamps (used for empty values, ensuring
                          // a minimal write, etc). This limits the time delta to the max value the histogram
                          // can bucket correctly. This also filters the Long.MAX_VALUE case where there was no previous value
                          // to update.
                          if (timeDelta < Long.MAX_VALUE)
                              metric.colUpdateTimeDeltaHistogram.update(Math.min(18165375903306L, timeDelta));

                          return 0;
                      })
                 .onErrorResumeNext(e ->
                                    {
                                        RuntimeException exc = new RuntimeException(e.getMessage()
                                                                                    + " for ks: "
                                                                                    + keyspace.getName() + ", table: " + name, e);
                                        return Single.error(exc);
                                    })
                 .toCompletable();
    }

    /**
     * @param sstables
     * @return sstables whose key range overlaps with that of the given sstables, not including itself.
     * (The given sstables may or may not overlap with each other.)
     */
    public Collection<SSTableReader> getOverlappingLiveSSTables(Iterable<SSTableReader> sstables)
    {
        logger.trace("Checking for sstables overlapping {}", sstables);

        // a normal compaction won't ever have an empty sstables list, but we create a skeleton
        // compaction controller for streaming, and that passes an empty list.
        if (!sstables.iterator().hasNext())
            return ImmutableSet.of();

        View view = data.getView();

        List<SSTableReader> sortedByFirst = Lists.newArrayList(sstables);
        Collections.sort(sortedByFirst, (o1, o2) -> o1.first.compareTo(o2.first));

        List<AbstractBounds<PartitionPosition>> bounds = new ArrayList<>();
        DecoratedKey first = null, last = null;
        /*
        normalize the intervals covered by the sstables
        assume we have sstables like this (brackets representing first/last key in the sstable);
        [   ] [   ]    [   ]   [  ]
           [   ]         [       ]
        then we can, instead of searching the interval tree 6 times, normalize the intervals and
        only query the tree 2 times, for these intervals;
        [         ]    [          ]
         */
        for (SSTableReader sstable : sortedByFirst)
        {
            if (first == null)
            {
                first = sstable.first;
                last = sstable.last;
            }
            else
            {
                if (sstable.first.compareTo(last) <= 0) // we do overlap
                {
                    if (sstable.last.compareTo(last) > 0)
                        last = sstable.last;
                }
                else
                {
                    bounds.add(AbstractBounds.bounds(first, true, last, true));
                    first = sstable.first;
                    last = sstable.last;
                }
            }
        }
        bounds.add(AbstractBounds.bounds(first, true, last, true));
        Set<SSTableReader> results = SetsFactory.newSet();

        for (AbstractBounds<PartitionPosition> bound : bounds)
            Iterables.addAll(results, view.liveSSTablesInBounds(bound.left, bound.right));

        return Sets.difference(results, ImmutableSet.copyOf(sstables));
    }

    /**
     * like getOverlappingSSTables, but acquires references before returning
     */
    public Refs<SSTableReader> getAndReferenceOverlappingLiveSSTables(Iterable<SSTableReader> sstables)
    {
        while (true)
        {
            Iterable<SSTableReader> overlapped = getOverlappingLiveSSTables(sstables);
            Refs<SSTableReader> refs = Refs.tryRef(overlapped);
            if (refs != null)
                return refs;
        }
    }

    /*
     * Called after a BinaryMemtable flushes its in-memory data, or we add a file
     * via bootstrap. This information is cached in the ColumnFamilyStore.
     * This is useful for reads because the ColumnFamilyStore first looks in
     * the in-memory store and the into the disk to find the key. If invoked
     * during recoveryMode the onMemtableFlush() need not be invoked.
     *
     * param @ filename - filename just flushed to disk
     */
    public void addSSTable(SSTableReader sstable)
    {
        assert sstable.getColumnFamilyName().equals(name);
        addSSTables(UnmodifiableArrayList.of(sstable));
    }

    public void addSSTables(Collection<SSTableReader> sstables)
    {
        data.addSSTables(sstables);
        CompactionManager.instance.submitBackground(this);
    }

    public void addSSTablesFromRestore(Collection<SSTableReader> sstables)
    {
        data.addSSTablesFromRestore(sstables);
    }

    public void addSSTablesFromStreaming(Collection<SSTableReader> sstables)
    {
        data.addSSTablesFromStreaming(sstables);
        CompactionManager.instance.submitBackground(this);
    }

    /**
     * Calculate expected file size of SSTable after compaction.
     *
     * If operation type is {@code CLEANUP} and we're not dealing with an index sstable,
     * then we calculate expected file size with checking token range to be eliminated.
     *
     * Otherwise, we just add up all the files' size, which is the worst case file
     * size for compaction of all the list of files given.
     *
     * @param sstables SSTables to calculate expected compacted file size
     * @param operation Operation type
     * @return Expected file size of SSTable after compaction
     */
    public long getExpectedCompactedFileSize(Iterable<SSTableReader> sstables, OperationType operation)
    {
        if (operation != OperationType.CLEANUP || isIndex())
        {
            return SSTableReader.getTotalBytes(sstables);
        }

        // cleanup size estimation only counts bytes for keys local to this node
        long expectedFileSize = 0;
        Collection<Range<Token>> ranges = StorageService.instance.getLocalRanges(keyspace.getName());
        for (SSTableReader sstable : sstables)
        {
            List<Pair<Long, Long>> positions = sstable.getPositionsForRanges(ranges);
            for (Pair<Long, Long> position : positions)
                expectedFileSize += position.right - position.left;
        }

        double compressionRatio = metric.compressionRatio.getValue();
        if (compressionRatio > 0d)
            expectedFileSize *= compressionRatio;

        return expectedFileSize;
    }

    /*
     *  Find the maximum size file in the list .
     */
    public SSTableReader getMaxSizeFile(Iterable<SSTableReader> sstables)
    {
        long maxSize = 0L;
        SSTableReader maxFile = null;
        for (SSTableReader sstable : sstables)
        {
            if (sstable.onDiskLength() > maxSize)
            {
                maxSize = sstable.onDiskLength();
                maxFile = sstable;
            }
        }
        return maxFile;
    }

    public CompactionManager.AllSSTableOpStatus forceCleanup(int jobs) throws ExecutionException, InterruptedException
    {
        return CompactionManager.instance.performCleanup(ColumnFamilyStore.this, jobs);
    }

    public CompactionManager.AllSSTableOpStatus scrub(boolean disableSnapshot, boolean skipCorrupted, Scrubber.OverwriteTTLMode overwriteTTLMode, boolean checkData, int jobs) throws ExecutionException, InterruptedException
    {
        return scrub(disableSnapshot, skipCorrupted, overwriteTTLMode, false, checkData, jobs);
    }

    @VisibleForTesting
    public CompactionManager.AllSSTableOpStatus scrub(boolean disableSnapshot, boolean skipCorrupted, Scrubber.OverwriteTTLMode overwriteTTLMode, boolean alwaysFail, boolean checkData, int jobs) throws ExecutionException, InterruptedException
    {
        // skip snapshot creation during scrub, SEE JIRA 5891
        if(!disableSnapshot)
            snapshotWithoutFlush("pre-scrub-" + ApolloTime.systemClockMillis());

        try
        {
            return CompactionManager.instance.performScrub(ColumnFamilyStore.this, skipCorrupted, checkData, overwriteTTLMode, jobs);
        }
        catch(Throwable t)
        {
            if (!rebuildOnFailedScrub(t))
                throw t;

            return alwaysFail ? CompactionManager.AllSSTableOpStatus.ABORTED : CompactionManager.AllSSTableOpStatus.SUCCESSFUL;
        }
    }

    /**
     * CASSANDRA-5174 : For an index cfs we may be able to discard everything and just rebuild
     * the index when a scrub fails.
     *
     * @return true if we are an index cfs and we successfully rebuilt the index
     */
    public boolean rebuildOnFailedScrub(Throwable failure)
    {
        if (!isIndex() || !SecondaryIndexManager.isIndexColumnFamilyStore(this))
            return false;

        truncateBlocking();

        logger.warn("Rebuilding index for {} because of <{}>", name, failure.getMessage());

        ColumnFamilyStore parentCfs = SecondaryIndexManager.getParentCfs(this);
        assert parentCfs.indexManager.getAllIndexColumnFamilyStores().contains(this);

        String indexName = SecondaryIndexManager.getIndexName(this);

        parentCfs.rebuildSecondaryIndex(indexName);
        return true;
    }

    public CompactionManager.AllSSTableOpStatus verify(Verifier.Options options) throws ExecutionException, InterruptedException
    {
        return CompactionManager.instance.performVerify(ColumnFamilyStore.this, options);
    }

    public CompactionManager.AllSSTableOpStatus sstablesRewrite(boolean excludeCurrentVersion, int jobs) throws ExecutionException, InterruptedException
    {
        return CompactionManager.instance.performSSTableRewrite(ColumnFamilyStore.this, excludeCurrentVersion, jobs);
    }

    public CompactionManager.AllSSTableOpStatus relocateSSTables(int jobs) throws ExecutionException, InterruptedException
    {
        return CompactionManager.instance.relocateSSTables(this, jobs);
    }

    public CompactionManager.AllSSTableOpStatus garbageCollect(TombstoneOption tombstoneOption, int jobs) throws ExecutionException, InterruptedException
    {
        return CompactionManager.instance.performGarbageCollection(this, tombstoneOption, jobs);
    }

    public void markObsolete(Collection<SSTableReader> sstables, OperationType compactionType)
    {
        assert !sstables.isEmpty();
        maybeFail(data.dropSSTables(Predicates.in(sstables), compactionType, null));
    }

    void replaceFlushed(Memtable memtable, Collection<SSTableReader> sstables)
    {
        data.replaceFlushed(memtable, sstables);
        if (sstables != null && !sstables.isEmpty())
            CompactionManager.instance.submitBackground(this);
    }

    public boolean isValid()
    {
        return valid;
    }

    /**
     * Package protected for access from the CompactionManager.
     */
    public Tracker getTracker()
    {
        return data;
    }

    public Set<SSTableReader> getLiveSSTables()
    {
        return data.getLiveSSTables();
    }

    public Iterable<SSTableReader> getSSTables(SSTableSet sstableSet)
    {
        return data.getView().select(sstableSet);
    }

    public Iterable<SSTableReader> getNoncompactingSSTables()
    {
        return data.getNoncompacting();
    }

    public Iterable<SSTableReader> getNoncompactingSSTables(Iterable<SSTableReader> candidates)
    {
        return data.getNoncompacting(candidates);
    }

    public Set<SSTableReader> getCompactingSSTables()
    {
        return data.getCompacting();
    }

    public Memtable getCurrentMemtable()
    {
        return data.getView().getCurrentMemtable();
    }

    public Iterable<Memtable> getAllMemtables()
    {
        return data.getView().getAllMemtables();
    }

    public boolean isFilterFullyCoveredBy(ClusteringIndexFilter filter,
                                          DataLimits limits,
                                          CachedPartition cached,
                                          int nowInSec,
                                          RowPurger rowPurger)
    {
        // We can use the cached value only if we know that no data it doesn't contain could be covered
        // by the query filter, that is if:
        //   1) either the whole partition is cached
        //   2) or we can ensure than any data the filter selects is in the cached partition

        // We can guarantee that a partition is fully cached if the number of rows it contains is less than
        // what we're caching. Wen doing that, we should be careful about expiring cells: we should count
        // something expired that wasn't when the partition was cached, or we could decide that the whole
        // partition is cached when it's not. This is why we use CachedPartition#cachedLiveRows.
        if (cached.cachedLiveRows() < metadata().params.get(TableParams.CACHING).rowsPerPartitionToCache())
            return true;

        // If the whole partition isn't cached, then we must guarantee that the filter cannot select data that
        // is not in the cache. We can guarantee that if either the filter is a "head filter" and the cached
        // partition has more live rows that queried (where live rows refers to the rows that are live now),
        // or if we can prove that everything the filter selects is in the cached partition based on its content.
        return (filter.isHeadFilter() && limits.hasEnoughLiveData(cached,
                                                                  nowInSec,
                                                                  filter.selectsAllPartition(),
                                                                  rowPurger))
                || filter.isFullyCoveredBy(cached);
    }

    public int gcBefore(int nowInSec)
    {
        return nowInSec - metadata().params.getInt(TableParams.GC_GRACE);
    }

    @SuppressWarnings("resource")
    public RefViewFragment selectAndReference(Function<View, Iterable<SSTableReader>> filter)
    {
        long failingSince = -1L;
        while (true)
        {
            ViewFragment view = select(filter);
            Refs<SSTableReader> refs = Refs.tryRef(view.sstables);
            if (refs != null)
                return new RefViewFragment(view.sstables, view.memtables, refs);
            if (failingSince <= 0)
            {
                failingSince = ApolloTime.approximateNanoTime();
            }
            else if (ApolloTime.approximateNanoTime() - failingSince > TimeUnit.MILLISECONDS.toNanos(100))
            {
                List<SSTableReader> released = new ArrayList<>();
                for (SSTableReader reader : view.sstables)
                    if (reader.selfRef().globalCount() == 0)
                        released.add(reader);
                NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 1, TimeUnit.SECONDS,
                                 "Spinning trying to capture readers {}, released: {}, ", view.sstables, released);
                failingSince = ApolloTime.approximateNanoTime();
            }
        }
    }

    public ViewFragment select(Function<View, Iterable<SSTableReader>> filter)
    {
        View view = data.getView();
        List<SSTableReader> sstables = Lists.newArrayList(filter.apply(view));
        return new ViewFragment(sstables, view.getAllMemtables());
    }

    // WARNING: this returns the set of LIVE sstables only, which may be only partially written
    public List<String> getSSTablesForKey(String key)
    {
        return getSSTablesForKey(key, false);
    }

    public List<String> getSSTablesForKey(String key, boolean hexFormat)
    {
        ByteBuffer keyBuffer = hexFormat ? ByteBufferUtil.hexToBytes(key) : metadata().partitionKeyType.fromString(key);
        DecoratedKey dk = decorateKey(keyBuffer);
        try (OpOrder.Group op = readOrdering.start())
        {
            List<String> files = new ArrayList<>();
            for (SSTableReader sstr : select(View.select(SSTableSet.LIVE, dk)).sstables)
            {
                // check if the key actually exists in this sstable
                if (sstr.contains(dk, Rebufferer.ReaderConstraint.NONE))
                    files.add(sstr.getFilename().getPath());
            }
            return files;
        }
    }


    public void beginLocalSampling(String sampler, int capacity)
    {
        metric.samplers.get(Sampler.valueOf(sampler)).beginSampling(capacity);
    }

    public CompositeData finishLocalSampling(String sampler, int count) throws OpenDataException
    {
        SamplerResult<ByteBuffer> samplerResults = metric.samplers.get(Sampler.valueOf(sampler))
                .finishSampling(count);
        TabularDataSupport result = new TabularDataSupport(COUNTER_TYPE);
        for (Counter<ByteBuffer> counter : samplerResults.topK)
        {
            //Not duplicating the buffer for safety because AbstractSerializer and ByteBufferUtil.bytesToHex
            //don't modify position or limit
            ByteBuffer key = counter.getItem();
            result.put(new CompositeDataSupport(COUNTER_COMPOSITE_TYPE, COUNTER_NAMES, new Object[] {
                    ByteBufferUtil.bytesToHex(key), // raw
                    counter.getCount(),  // count
                    counter.getError(),  // error
                    metadata().partitionKeyType.getString(key) })); // string
        }
        return new CompositeDataSupport(SAMPLING_RESULT, SAMPLER_NAMES, new Object[]{
                samplerResults.cardinality, result});
    }

    public boolean isCompactionDiskSpaceCheckEnabled()
    {
        return compactionSpaceCheck;
    }

    public void compactionDiskSpaceCheck(boolean enable)
    {
        compactionSpaceCheck = enable;
    }

    public void cleanupCache()
    {
        Collection<Range<Token>> ranges = StorageService.instance.getLocalRanges(keyspace.getName());

        for (Iterator<RowCacheKey> keyIter = CacheService.instance.rowCache.keyIterator();
             keyIter.hasNext(); )
        {
            RowCacheKey key = keyIter.next();
            DecoratedKey dk = decorateKey(ByteBuffer.wrap(key.key));
            if (key.sameTable(metadata()) && !Range.isInRanges(dk.getToken(), ranges))
                invalidateCachedPartition(dk);
        }

        if (metadata().isCounter())
        {
            for (Iterator<CounterCacheKey> keyIter = CacheService.instance.counterCache.keyIterator();
                 keyIter.hasNext(); )
            {
                CounterCacheKey key = keyIter.next();
                DecoratedKey dk = decorateKey(key.partitionKey());
                if (key.sameTable(metadata()) && !Range.isInRanges(dk.getToken(), ranges))
                    CacheService.instance.counterCache.remove(key);
            }
        }
    }

    public ClusteringComparator getComparator()
    {
        return metadata().comparator;
    }

    public void snapshotWithoutFlush(String snapshotName)
    {
        snapshotWithoutFlush(snapshotName, null, false, SetsFactory.newSet());
    }

    /**
     * @param ephemeral If this flag is set to true, the snapshot will be cleaned during next startup
     */
    public Set<SSTableReader> snapshotWithoutFlush(String snapshotName, Predicate<SSTableReader> predicate, boolean ephemeral, Set<SSTableReader> alreadySnapshotted)
    {
        assert alreadySnapshotted != null;
        Set<SSTableReader> snapshottedSSTables = SetsFactory.newSet();
        for (ColumnFamilyStore cfs : concatWithIndexes())
        {
            final JSONArray filesJSONArr = new JSONArray();
            try (RefViewFragment currentView = cfs.selectAndReference(View.select(SSTableSet.CANONICAL, (x) -> predicate == null || predicate.apply(x))))
            {
                for (SSTableReader ssTable : currentView.sstables)
                {
                    // As reported in DB-290, custom indexes that use a regular Cassandra table as the backing data
                    // store (such as PartitionedVertexTable in DSE) can cause duplicate hardlink errors when a snapshot
                    // is performed.  This is because the backing table is also registered as an Index CFS (see Index.getBackingTable()),
                    // so it gets snapshotted once as an index table, and once as a normal table.  We check for duplicates
                    // and skip them here to avoid that.
                    if (alreadySnapshotted.contains(ssTable))
                        continue;

                    File snapshotDirectory = Directories.getSnapshotDirectory(ssTable.descriptor, snapshotName);
                    ssTable.createLinks(snapshotDirectory.getPath()); // hard links
                    filesJSONArr.add(ssTable.descriptor.relativeFilenameFor(Component.DATA));

                    if (logger.isTraceEnabled())
                        logger.trace("Snapshot for {} keyspace data file {} created in {}", keyspace, ssTable.getFilename(), snapshotDirectory);
                    snapshottedSSTables.add(ssTable);
                }

                writeSnapshotManifest(filesJSONArr, snapshotName);
                if (!SchemaConstants.isLocalSystemKeyspace(metadata.keyspace) && !SchemaConstants.isReplicatedSystemKeyspace(metadata.keyspace))
                    writeSnapshotSchema(snapshotName);
            }
        }
        if (ephemeral)
            createEphemeralSnapshotMarkerFile(snapshotName);
        return snapshottedSSTables;
    }

    private void writeSnapshotManifest(final JSONArray filesJSONArr, final String snapshotName)
    {
        final File manifestFile = getDirectories().getSnapshotManifestFile(snapshotName);

        try
        {
            if (!manifestFile.getParentFile().exists())
                manifestFile.getParentFile().mkdirs();

            try (PrintStream out = new PrintStream(manifestFile))
            {
                final JSONObject manifestJSON = new JSONObject();
                manifestJSON.put("files", filesJSONArr);
                out.println(manifestJSON.toJSONString());
            }
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, manifestFile);
        }
    }

    private void writeSnapshotSchema(final String snapshotName)
    {
        final File schemaFile = getDirectories().getSnapshotSchemaFile(snapshotName);

        try
        {
            if (!schemaFile.getParentFile().exists())
                schemaFile.getParentFile().mkdirs();

            try (PrintStream out = new PrintStream(schemaFile))
            {
                for (String s: ColumnFamilyStoreCQLHelper.dumpReCreateStatements(metadata(),
                                                                                 keyspace.getMetadata().types))
                    out.println(s);
            }
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, schemaFile);
        }
    }

    private void createEphemeralSnapshotMarkerFile(final String snapshot)
    {
        final File ephemeralSnapshotMarker = getDirectories().getNewEphemeralSnapshotMarkerFile(snapshot);

        try
        {
            if (!ephemeralSnapshotMarker.getParentFile().exists())
                ephemeralSnapshotMarker.getParentFile().mkdirs();

            Files.createFile(ephemeralSnapshotMarker.toPath());
            logger.trace("Created ephemeral snapshot marker file on {}.", ephemeralSnapshotMarker.getAbsolutePath());
        }
        catch (IOException e)
        {
            logger.warn(String.format("Could not create marker file %s for ephemeral snapshot %s. " +
                                      "In case there is a failure in the operation that created " +
                                      "this snapshot, you may need to clean it manually afterwards.",
                                      ephemeralSnapshotMarker.getAbsolutePath(), snapshot), e);
        }
    }

    protected static void clearEphemeralSnapshots(Directories directories)
    {
        for (String ephemeralSnapshot : directories.listEphemeralSnapshots())
        {
            logger.trace("Clearing ephemeral snapshot {} leftover from previous session.", ephemeralSnapshot);
            Directories.clearSnapshot(ephemeralSnapshot, directories.getCFDirectories());
        }
    }

    public Refs<SSTableReader> getSnapshotSSTableReaders(String tag) throws IOException
    {
        Int2NullableObjectHashMap<SSTableReader> active = MapsFactory.newInt2ObjectMap();
        for (SSTableReader sstable : getSSTables(SSTableSet.CANONICAL))
            active.put(sstable.descriptor.generation, sstable);
        Map<Descriptor, Set<Component>> snapshots = getDirectories().sstableLister(Directories.OnTxnErr.IGNORE).snapshots(tag).list();
        Refs<SSTableReader> refs = new Refs<>();
        try
        {
            for (Map.Entry<Descriptor, Set<Component>> entries : snapshots.entrySet())
            {
                // Try acquire reference to an active sstable instead of snapshot if it exists,
                // to avoid opening new sstables. If it fails, use the snapshot reference instead.
                SSTableReader sstable = active.get(entries.getKey().generation);
                if (sstable == null || !refs.tryRef(sstable))
                {
                    if (logger.isTraceEnabled())
                        logger.trace("using snapshot sstable {}", entries.getKey());
                    // open without tracking hotness
                    sstable = SSTableReader.open(entries.getKey(), entries.getValue(), metadata, true, false);
                    refs.tryRef(sstable);
                    // release the self ref as we never add the snapshot sstable to DataTracker where it is otherwise released
                    sstable.selfRef().release();
                }
                else if (logger.isTraceEnabled())
                {
                    logger.trace("using active sstable {}", entries.getKey());
                }
            }
        }
        catch (FSReadError | RuntimeException e)
        {
            // In case one of the snapshot sstables fails to open,
            // we must release the references to the ones we opened so far
            refs.release();
            throw e;
        }
        return refs;
    }

    public Set<SSTableReader> snapshot(String snapshotName)
    {
        return snapshot(snapshotName, null, false, false, SetsFactory.newSet());
    }

    public Set<SSTableReader> snapshot(String snapshotName, Predicate<SSTableReader> predicate)
    {
        return snapshot(snapshotName, predicate, false, false, SetsFactory.newSet());
    }

    public Set<SSTableReader> snapshot(String snapshotName, boolean ephemeral, boolean skipFlush)
    {
        return snapshot(snapshotName, null, ephemeral, skipFlush, SetsFactory.newSet());
    }

    /**
     * @param ephemeral If this flag is set to true, the snapshot will be cleaned up during next startup
     * @param skipFlush Skip blocking flush of memtable
     * @param alreadySnapshotted the set of sstables that have already been snapshotted (to avoid duplicate hardlinks in
     *                           some edge cases)
     */
    public Set<SSTableReader> snapshot(String snapshotName, Predicate<SSTableReader> predicate, boolean ephemeral,
                                       boolean skipFlush, Set<SSTableReader> alreadySnapshotted)
    {
        if (!skipFlush)
            forceBlockingFlush();

        return snapshotWithoutFlush(snapshotName, predicate, ephemeral, alreadySnapshotted);
    }

    public boolean snapshotExists(String snapshotName)
    {
        return getDirectories().snapshotExists(snapshotName);
    }

    public Map<Descriptor, Set<Component>> getSnapshotComponents(String snapshotName)
    {
        return getDirectories().sstableLister(Directories.OnTxnErr.IGNORE).snapshots(snapshotName).list();
    }

    public long getSnapshotCreationTime(String snapshotName)
    {
        return getDirectories().snapshotCreationTime(snapshotName);
    }

    /**
     * Clear all the snapshots for a given column family.
     *
     * @param snapshotName the user supplied snapshot name. If left empty,
     *                     all the snapshots will be cleaned.
     */
    public void clearSnapshot(String snapshotName)
    {
        List<File> snapshotDirs = getDirectories().getCFDirectories();
        Directories.clearSnapshot(snapshotName, snapshotDirs);
    }
    /**
     *
     * @return  Return a map of all snapshots to space being used
     * The pair for a snapshot has true size and size on disk.
     */
    public Map<String, Pair<Long,Long>> getSnapshotDetails()
    {
        return getDirectories().getSnapshotDetails();
    }

    /**
     * @return the cached partition for @param key if it is already present in the cache.
     * Not that this will not readAndCache the parition if it is not present, nor
     * are these calls counted in cache statistics.
     *
     * Note that this WILL cause deserialization of a SerializingCache partition, so if all you
     * need to know is whether a partition is present or not, use containsCachedParition instead.
     */
    public CachedPartition getRawCachedPartition(DecoratedKey key)
    {
        if (!isRowCacheEnabled())
            return null;
        IRowCacheEntry cached = CacheService.instance.rowCache.getInternal(new RowCacheKey(metadata(), key));
        return cached == null || cached instanceof RowCacheSentinel ? null : (CachedPartition)cached;
    }

    private void invalidateCaches()
    {
        CacheService.instance.invalidateKeyCacheForCf(metadata());
        CacheService.instance.invalidateRowCacheForCf(metadata());
        invalidateCounterCache();
    }

    public void invalidateCounterCache()
    {
        if (metadata().isCounter())
            CacheService.instance.invalidateCounterCacheForCf(metadata());
    }

    public int invalidateRowCache(Collection<Bounds<Token>> boundsToInvalidate)
    {
        int invalidatedKeys = 0;
        for (Iterator<RowCacheKey> keyIter = CacheService.instance.rowCache.keyIterator();
             keyIter.hasNext(); )
        {
            RowCacheKey key = keyIter.next();
            DecoratedKey dk = decorateKey(ByteBuffer.wrap(key.key));
            if (key.sameTable(metadata()) && Bounds.isInBounds(dk.getToken(), boundsToInvalidate))
            {
                invalidateCachedPartition(dk);
                invalidatedKeys++;
            }
        }
        return invalidatedKeys;
    }

    public int invalidateCounterCache(Collection<Bounds<Token>> boundsToInvalidate)
    {
        int invalidatedKeys = 0;
        for (Iterator<CounterCacheKey> keyIter = CacheService.instance.counterCache.keyIterator();
             keyIter.hasNext(); )
        {
            CounterCacheKey key = keyIter.next();
            DecoratedKey dk = decorateKey(key.partitionKey());
            if (key.sameTable(metadata()) && Bounds.isInBounds(dk.getToken(), boundsToInvalidate))
            {
                CacheService.instance.counterCache.remove(key);
                invalidatedKeys++;
            }
        }
        return invalidatedKeys;
    }

    /**
     * @return true if @param key is contained in the row cache
     */
    public boolean containsCachedParition(DecoratedKey key)
    {
        return CacheService.instance.rowCache.getCapacity() != 0 && CacheService.instance.rowCache.containsKey(new RowCacheKey(metadata(), key));
    }

    public void invalidateCachedPartition(RowCacheKey key)
    {
        CacheService.instance.rowCache.remove(key);
    }

    public void invalidateCachedPartition(DecoratedKey key)
    {
        if (!isRowCacheEnabled())
            return;

        invalidateCachedPartition(new RowCacheKey(metadata(), key));
    }

    public ClockAndCount getCachedCounter(ByteBuffer partitionKey, Clustering clustering, ColumnMetadata column, CellPath path)
    {
        if (CacheService.instance.counterCache.getCapacity() == 0L) // counter cache disabled.
            return null;
        return CacheService.instance.counterCache.get(CounterCacheKey.create(metadata(), partitionKey, clustering, column, path));
    }

    public void putCachedCounter(ByteBuffer partitionKey, Clustering clustering, ColumnMetadata column, CellPath path, ClockAndCount clockAndCount)
    {
        if (CacheService.instance.counterCache.getCapacity() == 0L) // counter cache disabled.
            return;
        CacheService.instance.counterCache.put(CounterCacheKey.create(metadata(), partitionKey, clustering, column, path), clockAndCount);
    }

    public void forceMajorCompaction() throws InterruptedException, ExecutionException
    {
        forceMajorCompaction(false);
    }

    public void forceMajorCompaction(boolean splitOutput) throws InterruptedException, ExecutionException
    {
        CompactionManager.instance.performMaximal(this, splitOutput);
    }

    public void forceCompactionForTokenRange(Collection<Range<Token>> tokenRanges) throws ExecutionException, InterruptedException
    {
        CompactionManager.instance.forceCompactionForTokenRange(this, tokenRanges);
    }

    public static Iterable<ColumnFamilyStore> all()
    {
        List<Iterable<ColumnFamilyStore>> stores = new ArrayList<Iterable<ColumnFamilyStore>>(SchemaManager.instance.getKeyspaces().size());
        for (Keyspace keyspace : Keyspace.all())
        {
            stores.add(keyspace.getColumnFamilyStores());
        }
        return Iterables.concat(stores);
    }

    public Iterable<DecoratedKey> keySamples(Range<Token> range)
    {
        try (RefViewFragment view = selectAndReference(View.selectFunction(SSTableSet.CANONICAL)))
        {
            Iterable<DecoratedKey>[] samples = new Iterable[view.sstables.size()];
            int i = 0;
            for (SSTableReader sstable: view.sstables)
            {
                samples[i++] = sstable.getKeySamples(range);
            }
            return Iterables.concat(samples);
        }
    }

    public long estimatedKeysForRange(Range<Token> range)
    {
        try (RefViewFragment view = selectAndReference(View.selectFunction(SSTableSet.CANONICAL)))
        {
            long count = 0;
            for (SSTableReader sstable : view.sstables)
                count += sstable.estimatedKeysForRanges(Collections.singleton(range));
            return count;
        }
    }

    /**
     * For testing.  No effort is made to clear historical or even the current memtables, nor for
     * thread safety.  All we do is wipe the sstable containers clean, while leaving the actual
     * data files present on disk.  (This allows tests to easily call loadNewSSTables on them.)
     *
     * This will release references to current SSTableReader instances. Test that wishes to keep
     * references to these sstables must reference then prior to calling this method via
     * {@link SSTableReader#selfRef().ref()}.
     */
    @VisibleForTesting
    public void clearUnsafe()
    {
        for (final ColumnFamilyStore cfs : concatWithIndexes())
        {
            cfs.runWithCompactionsDisabled((Callable<Void>) () -> {
                cfs.getLiveSSTables().forEach(s -> s.selfRef().release());
                cfs.data.reset(new Memtable(new AtomicReference<>(CommitLogPosition.NONE), cfs));
                cfs.reloadCompactionStrategy(metadata().params.get(TableParams.COMPACTION), CompactionStrategyContainer.ReloadReason.FULL);
                return null;
            }, false, StopTrigger.UNIT_TESTS);
        }
    }

    /**
     * Truncate deletes the entire column family's data with no expensive tombstone creation
     */
    public void truncateBlocking()
    {
        truncateBlocking(DatabaseDescriptor.isAutoSnapshot());
    }

    /**
     * Truncate deletes the entire column family's data with no expensive tombstone creation
     */
    public void truncateBlocking(boolean snapshot)
    {
        // We have two goals here:
        // - truncate should delete everything written before truncate was invoked
        // - but not delete anything that isn't part of the snapshot we create.
        // We accomplish this by first flushing manually, then snapshotting, and
        // recording the timestamp IN BETWEEN those actions. Any sstables created
        // with this timestamp or greater time, will not be marked for delete.
        //
        // Bonus complication: since we store commit log segment position in sstable metadata,
        // truncating those sstables means we will replay any CL segments from the
        // beginning if we restart before they [the CL segments] are discarded for
        // normal reasons post-truncate.  To prevent this, we store truncation
        // position in the System keyspace.
        logger.info("Truncating {}.{}", keyspace.getName(), name);

        final long truncatedAt;
        final CommitLogPosition replayAfter;

        if (keyspace.getMetadata().params.getBoolean(KeyspaceParams.DURABLE_WRITES) || snapshot)
        {
            replayAfter = forceBlockingFlush();
            viewManager.forceBlockingFlush();
        }
        else
        {
            // just nuke the memtable data w/o writing to disk first
            viewManager.dumpMemtables();
            try
            {
                replayAfter = dumpMemtable().get();
            }
            catch (Exception e)
            {
                throw new RuntimeException(e);
            }
        }

        long now = ApolloTime.systemClockMillis();
        // make sure none of our sstables are somehow in the future (clock drift, perhaps)
        for (ColumnFamilyStore cfs : concatWithIndexes())
            for (SSTableReader sstable : cfs.getLiveSSTables())
                now = Math.max(now, sstable.maxDataAge);
        truncatedAt = now;

        Runnable truncateRunnable = new Runnable()
        {
            public void run()
            {
                logger.debug("Discarding sstable data for truncated CF + indexes");
                data.notifyTruncated(truncatedAt);

                if (snapshot)
                    snapshot(Keyspace.getTimestampedSnapshotNameWithPrefix(name, SNAPSHOT_TRUNCATE_PREFIX));

                discardSSTables(truncatedAt);

                indexManager.truncateAllIndexesBlocking(truncatedAt);
                viewManager.truncateBlocking(replayAfter, truncatedAt);

                Nodes.local().saveTruncationRecord(ColumnFamilyStore.this, truncatedAt, replayAfter);
                logger.trace("cleaning out row cache");
                invalidateCaches();
            }
        };

        runWithCompactionsDisabled(Executors.callable(truncateRunnable), true, StopTrigger.TRUNCATE);
        logger.info("Truncate of {}.{} is complete", keyspace.getName(), name);
    }

    /**
     * Drops current memtable without flushing to disk. This should only be called when truncating a column family which is not durable.
     */
    public Future<CommitLogPosition> dumpMemtable()
    {
        ColumnFamilyStore baseCFS = switchToBaseIfIsIndex("flush");

        synchronized (data)
        {
            final Flush flush = baseCFS.new Flush(true, FlushReason.USER_FORCED, baseCFS.getAllIndexColumnFamilyStores());
            flushExecutor.execute(flush);
            postFlushExecutor.execute(flush.postFlushTask);
            return flush.postFlushTask;
        }
    }

    /**
     * @deprecated use {@link this#runWithCompactionsDisabled(Callable, Predicate, Predicate, boolean, StopTrigger)}
     * or {@link this#runWithCompactionsDisabled(Callable, boolean, StopTrigger)} instead
     */
    @Deprecated
    public <V> V runWithCompactionsDisabled(Callable<V> callable, boolean interruptValidation, boolean interruptViews, TableOperation.StopTrigger trigger)
    {
        return runWithCompactionsDisabled(callable,
                                          interruptValidation ? Predicates.alwaysTrue() : OperationType.EXCEPT_VALIDATIONS,
                                          Predicates.alwaysTrue(),
                                          interruptViews,
                                          trigger);
    }

    public <V> V runWithCompactionsDisabled(Callable<V> callable, boolean interruptViews, StopTrigger trigger)
    {
        return runWithCompactionsDisabled(callable, Predicates.alwaysTrue(), Predicates.alwaysTrue(), interruptViews, trigger);
    }

    public <V> V runWithCompactionsDisabled(Callable<V> callable,
                                            Predicate<OperationType> opPredicate,
                                            Predicate<SSTableReader> readerPredicate,
                                            boolean interruptViews,
                                            StopTrigger trigger)
    {
        // synchronize so that concurrent invocations don't re-enable compactions partway through unexpectedly,
        // and so we only run one major compaction at a time
        longRunningSerializedOperationsLock.lock();
        try
        {
            Iterable<ColumnFamilyStore> selfWithAuxiliaryCfs = interruptViews
                                                               ? Iterables.concat(concatWithIndexes(), viewManager.allViewsCfs())
                                                               : concatWithIndexes();

            logger.debug("Cancelling in-progress compactions for {}.{} ({}) {}", metadata.keyspace, metadata.name,
                         debugSelfWithAuxiliaryCfs(selfWithAuxiliaryCfs), onelinerStackTrace(new Throwable()));

            try (CompactionManager.CompactionPauser paused = pauseCompactionStrategies(selfWithAuxiliaryCfs))
            {
                // interrupt in-progress compactions
                CompactionManager.instance.interruptCompactionForCFs(selfWithAuxiliaryCfs, opPredicate, readerPredicate, trigger);
                CompactionManager.instance.waitForCessation(selfWithAuxiliaryCfs, opPredicate, readerPredicate);
                // doublecheck that we finished, instead of timing out
                for (ColumnFamilyStore cfs : selfWithAuxiliaryCfs)
                {
                    if (CompactionManager.instance.isCompacting(UnmodifiableArrayList.of(cfs), opPredicate, readerPredicate))
                    {
                        logger.warn("Unable to cancel in-progress compactions for {}.{}.  Perhaps there is an unusually large row in progress somewhere, or the system is simply overloaded.", metadata.keyspace, metadata.name);
                        logger.debug("In-flight compactions: {}", cfs.getTracker().getCompacting());
                        return null;
                    }
                }
                logger.debug("Compactions successfully cancelled for {}.{}", metadata.keyspace, metadata.name);
                // run our task
                try
                {
                    return callable.call();
                }
                catch (Exception e)
                {
                    throw new RuntimeException(e);
                }
            }
        }
        finally
        {
            longRunningSerializedOperationsLock.unlock();
        }
    }

    private static CompactionManager.CompactionPauser pauseCompactionStrategies(Iterable<ColumnFamilyStore> toPause)
    {
        ArrayList<ColumnFamilyStore> successfullyPaused = new ArrayList<>();
        try
        {
            for (ColumnFamilyStore cfs : toPause)
            {
                logger.debug("Pausing compactions for {}.{}", cfs.getKeyspaceName(), cfs.getTableName());
                successfullyPaused.ensureCapacity(successfullyPaused.size() + 1); // to avoid OOM:ing after pausing the strategies
                cfs.getCompactionStrategy().pause();
                successfullyPaused.add(cfs);
            }
            return () -> maybeFail(resumeAll(null, toPause));
        }
        catch (Throwable t)
        {
            resumeAll(t, successfullyPaused);
            throw t;
        }
    }

    private static Throwable resumeAll(Throwable accumulate, Iterable<ColumnFamilyStore> cfss)
    {
        return resumeAll(accumulate, cfss, 5, TimeUnit.MINUTES);
    }

    @VisibleForTesting
    public static Throwable resumeAll(Throwable accumulate, Iterable<ColumnFamilyStore> cfss, long timeout, TimeUnit timeoutUnit)
    {
        for (ColumnFamilyStore cfs : cfss)
        {
            ReentrantReadWriteLock.WriteLock writeLock = cfs.getCompactionStrategyContainer().getWriteLock();
            try
            {
                // Needed for some tests while mocking, hacking or running unsafe operations
                if (writeLock == null || !Boolean.parseBoolean(System.getProperty(DSE_TRY_AVOID_COMPACTION_PAUSE_DEADLOCK, "true")))
                {
                    cfs.getCompactionStrategy().resume();
                    logger.debug("Resumed compactions for {}.{}", cfs.getKeyspaceName(), cfs.getTableName());
                }
                else
                {
                    // Some very long-running compaction tasks may have not cancelled/completed yet so we could
                    // deadlock here (DSP-24701). Do our best to try to resume them or log the error.
                    if (writeLock.tryLock(timeout, timeoutUnit))
                    {
                        try
                        {
                            cfs.getCompactionStrategy().resume();
                            logger.debug("Resumed compactions for {}.{}", cfs.getKeyspaceName(), cfs.getTableName());
                        }
                        finally
                        {
                            writeLock.unlock();
                        }
                    }
                    else
                    {
                        String msg = "An error occurred resuming compactions for " + cfs.getKeyspaceName() + "." +
                            cfs.getTableName() + ". Please restart the node or retry the operation if any.";
                        logger.error(msg);
                        throw new RuntimeException(msg);
                    }
                }
            }
            catch (InterruptedException e)
            {
                Thread.currentThread().interrupt();
                logger.error("Thread was interrupted while trying to resume compactions, some compactions were "
                             + "paused but not resumed. Retry to resume them.");
            }
            catch (Throwable t)
            {
                accumulate = merge(accumulate, t);
            }
        }

        return accumulate;
    }

    private static String debugSelfWithAuxiliaryCfs(Iterable<ColumnFamilyStore> selfWithAuxiliaryCfs)
    {
        StringBuilder debug = new StringBuilder();
        for (ColumnFamilyStore cfs : selfWithAuxiliaryCfs)
            debug.append(cfs.getKeyspaceName()).append('.').append(cfs.getTableName()).append(',');
        debug.setLength(debug.length() - 1);
        return debug.toString();
    }

    private static String onelinerStackTrace(Throwable t)
    {
        return ExceptionUtils.getStackTrace(t)
            .replace("java.lang.Throwable", "")
            .replaceAll("at org[.]apache[.]cassandra[.]", "at ..")
            .replaceAll("at [a-z].+\n", "")
            .replaceAll("\n|\t", " ")
            .replaceAll(" +", " ");
    }

    public LifecycleTransaction markAllCompacting(final OperationType operationType, TableOperation.StopTrigger trigger)
    {
        Callable<LifecycleTransaction> callable = () -> {
            assert data.getCompacting().isEmpty() : data.getCompacting();
            Iterable<SSTableReader> sstables = Iterables.filter(getLiveSSTables(), sstable -> !sstable.isMarkedSuspect());
            LifecycleTransaction modifier = data.tryModify(sstables, operationType);
            assert modifier != null: "something marked things compacting while compactions are disabled";
            return modifier;
        };

        return runWithCompactionsDisabled(callable, false, false, trigger);
    }

    @Override
    public String toString()
    {
        return "CFS(" +
               "Keyspace='" + keyspace.getName() + '\'' +
               ", ColumnFamily='" + name + '\'' +
               ')';
    }

    public void disableAutoCompaction()
    {
        // we don't use CompactionStrategy.pause since we don't want users flipping that on and off
        // during runWithCompactionsDisabled
        strategyContainer.disable();
    }

    @VisibleForTesting
    public void runWithoutFlushing(Runnable r)
    {
        synchronized (data)
        {
            r.run();
        }
    }

    public boolean compactionShouldBeEnabled()
    {
        return strategyContainer.getCompactionParams().isEnabled();
    }

    public void enableAutoCompaction()
    {
        enableAutoCompaction(false);
    }

    /**
     * used for tests - to be able to check things after a minor compaction
     * @param waitForFut if we should block until autocompaction is done
     */
    @VisibleForTesting
    public void enableAutoCompaction(boolean waitForFut)
    {
        strategyContainer.enable();
        CompletableFuture fut = CompactionManager.instance.submitBackground(this);
        if (waitForFut)
            FBUtilities.waitOnFuture(fut);
    }

    public boolean isAutoCompactionDisabled()
    {
        return !this.strategyContainer.isEnabled();
    }

    /**
     * Return the compaction strategy for this CFS. Even though internally the strategy container
     * implements the strategy, we would like to just expose {@link CompactionStrategy} externally.
     * This is not currently possible for the reasons explained in {@link this#getCompactionStrategyContainer()},
     * so we expose the container as well, but using a separate method, marked as deprecated.
     *
     * @return the compaction strategy for this CFS
     */
    public CompactionStrategy getCompactionStrategy()
    {
        return strategyContainer;
    }

    /**
     * The reasons for exposing the compaction strategy container are the following:
     *
     * - Unit tests
     * - Repair
     * - Tiered storage
     *
     * Eventually we would like to only expose the {@link CompactionStrategy}, so for new code call
     * {@link this#getCompactionStrategy()} instead.
     *
     * @return the compaction strategy container
     */
    @Deprecated
    public CompactionStrategyContainer getCompactionStrategyContainer()
    {
        return strategyContainer;
    }

    /**
     * This option determines if tombstones should only be removed when the sstable has been repaired.
     * Because this option was introduced in patch releases (I'm guessing), the compaction parameters were
     * abused. Eventually this option should be moved out of the compaction parameters. TODO: move it
     * to the new compaction strategy interface.
     *
     * @return true if tombstones can only be removed if the sstable has been repaired
     */
    public boolean onlyPurgeRepairedTombstones()
    {
        // Here we need to ask the CSM for the parameters in case they were changed over JMX without changing the schema,
        // for now the CSM has the up-to-date copy of the params
        CompactionParams params = strategyContainer.getCompactionParams();
        return Boolean.parseBoolean(params.options().get(CompactionStrategyOptions.ONLY_PURGE_REPAIRED_TOMBSTONES));
    }

    /**
     * @return true if the strategy locks sstables in memory (in other words is a {@link MemoryOnlyStrategy}
     */
    public boolean sstablesAreLockedInMemory()
    {
        return getCompactionParams().klass().equals(MemoryOnlyStrategy.class);
    }

    public void setCrcCheckChance(double crcCheckChance)
    {
        try
        {
            // Checking if the value is valid: building the TableParams will throw if so.
            TableParams.builder().addDouble(TableParams.CRC_CHECK_CHANCE, crcCheckChance).build();
            for (ColumnFamilyStore cfs : concatWithIndexes())
            {
                cfs.crcCheckChance.set(crcCheckChance);
                for (SSTableReader sstable : cfs.getSSTables(SSTableSet.LIVE))
                    sstable.setCrcCheckChance(crcCheckChance);
            }
        }
        catch (ConfigurationException e)
        {
            throw new IllegalArgumentException(e.getMessage());
        }
    }


    public Double getCrcCheckChance()
    {
        return crcCheckChance.value();
    }

    public void setCompactionThresholds(int minThreshold, int maxThreshold)
    {
        validateCompactionThresholds(minThreshold, maxThreshold);

        minCompactionThreshold.set(minThreshold);
        maxCompactionThreshold.set(maxThreshold);
        CompactionManager.instance.submitBackground(this);
    }

    public int getMinimumCompactionThreshold()
    {
        return minCompactionThreshold.value();
    }

    public void setMinimumCompactionThreshold(int minCompactionThreshold)
    {
        validateCompactionThresholds(minCompactionThreshold, maxCompactionThreshold.value());
        this.minCompactionThreshold.set(minCompactionThreshold);
    }

    public int getMaximumCompactionThreshold()
    {
        return maxCompactionThreshold.value();
    }

    public void setMaximumCompactionThreshold(int maxCompactionThreshold)
    {
        validateCompactionThresholds(minCompactionThreshold.value(), maxCompactionThreshold);
        this.maxCompactionThreshold.set(maxCompactionThreshold);
    }

    private void validateCompactionThresholds(int minThreshold, int maxThreshold)
    {
        if (minThreshold > maxThreshold)
            throw new RuntimeException(String.format("The min_compaction_threshold cannot be larger than the max_compaction_threshold. " +
                                                     "Min is '%d', Max is '%d'.", minThreshold, maxThreshold));

        if (maxThreshold == 0 || minThreshold == 0)
            throw new RuntimeException("Disabling compaction by setting min_compaction_threshold or max_compaction_threshold to 0 " +
                    "is deprecated, set the compaction strategy option 'enabled' to 'false' instead or use the nodetool command 'disableautocompaction'.");
    }

    // End JMX get/set.

    /**
     * This method is here for compatibility reasons, use getMeanCells() instead.
     *
     * @return - the mean number of cells in a partition.
     */
    @Deprecated
    public int getMeanEstimatedCellPerPartitionCount()
    {
        return getMeanCells();
    }

    /**
     * @return - the mean number of cells in a partition.
     */
    public int getMeanCells()
    {
        long sum = 0;
        long count = 0;
        for (SSTableReader sstable : getSSTables(SSTableSet.CANONICAL))
        {
            long n = sstable.getEstimatedCellPerPartitionCount().count();
            sum += sstable.getEstimatedCellPerPartitionCount().mean() * n;
            count += n;
        }
        return count > 0 ? (int) (sum / count) : 0;
    }

    public double getMeanPartitionSize()
    {
        long sum = 0;
        long count = 0;
        for (SSTableReader sstable : getSSTables(SSTableSet.CANONICAL))
        {
            long n = sstable.getEstimatedPartitionSize().count();
            sum += sstable.getEstimatedPartitionSize().mean() * n;
            count += n;
        }
        return count > 0 ? sum * 1.0 / count : 0;
    }

    public int getMeanRowsPerPartition()
    {
        long totalRows = 0;
        long totalPartitions = 0;
        for (SSTableReader sstable : getSSTables(SSTableSet.CANONICAL))
        {
            totalPartitions += sstable.getEstimatedPartitionSize().count();
            totalRows += sstable.getTotalRows();
        }

        return totalPartitions > 0 ? (int) (totalRows / totalPartitions) : 0;
    }

    public double sstablePartitionReadLatency()
    {
        return metric == null ? 0 : metric.sstablePartitionReadLatency.get();
    }

    public double getCompactionLatencyPerKb()
    {
        return metric == null ? 0 : metric.compactionLatencyPerKb.get();
    }

    public double getFlushLatencyPerKb()
    {
        return metric == null ? 0 : metric.flushLatencyPerKb.get();
    }

    public int getAverageRowSize()
    {
        // Average the per-sstable row size averages
        long sum = 0;
        long count = 0;
        for (SSTableReader sstable : getSSTables(SSTableSet.CANONICAL))
        {
            // We don't have tons of per-row stats currently, but we do have the total number of rows in the sstable
            // so dividing the full size by that is probably the best we can do (of course taking the total sstable
            // size includes the overhead of the partition key for each partitions, but afaik we don't have anything
            // better currently).
            sum += sstable.uncompressedLength() / sstable.getTotalRows();
            count++;
        }
        return (int)(count == 0 ? 0 : sum / count);
    }

    public int getAverageColumnSize()
    {
        return (int)(getMeanCells() > 0 ? getMeanPartitionSize() / getMeanCells() : getMeanPartitionSize());
    }

    public long estimateKeys()
    {
        long n = 0;
        for (SSTableReader sstable : getSSTables(SSTableSet.CANONICAL))
            n += sstable.estimatedKeys();
        return n;
    }

    public IPartitioner getPartitioner()
    {
        return metadata().partitioner;
    }

    public DecoratedKey decorateKey(ByteBuffer key)
    {
        return getPartitioner().decorateKey(key);
    }

    public BloomFilterTracker getBloomFilterTracker()
    {
        return bloomFilterTracker;
    }

    public long getBloomFilterFalsePositiveCount()
    {
        return bloomFilterTracker.getFalsePositiveCount();
    }

    public long getBloomFilterTruePositiveCount()
    {
        return bloomFilterTracker.getTruePositiveCount();
    }

    public long getBloomFilterTrueNegativeCount()
    {
        return bloomFilterTracker.getTrueNegativeCount();
    }

    public double getRecentBloomFilterFalsePositiveRate()
    {
        return bloomFilterTracker.getRecentFalsePositiveRate();
    }

    public double getRecentBloomFilterTruePositiveRate()
    {
        return bloomFilterTracker.getRecentTruePositiveRate();
    }

    public double getRecentBloomFilterTrueNegativeRate()
    {
        return bloomFilterTracker.getRecentTrueNegativeRate();
    }

    public double bloomFilterFpRatio()
    {
        return metric == null ? 0 : metric.bloomFilterFalseRatio.getValue();
    }

    public long getReadRequests()
    {
        return metric == null ? 0 : metric.readRequests.getCount();
    }

    public long getBytesInserted()
    {
        return metric == null ? 0 : metric.bytesInserted.getCount();
    }

    /**
     * @return the write amplification (bytes flushed + bytes compacted / bytes flushed).
     */
    public double getWA()
    {
        if (metric == null)
            return 0;

        double bytesCompacted = metric.compactionBytesWritten.getCount();
        double bytesFlushed = metric.bytesFlushed.getCount();
        return bytesFlushed <= 0 ? 0 : (bytesFlushed + bytesCompacted) / bytesFlushed;
    }

    public double getFlushSizeOnDisk()
    {
        if (metric == null)
            return 0;

        return metric.flushSizeOnDisk.get();
    }

    /** true if this CFS contains secondary index data */
    public boolean isIndex()
    {
        return metadata().isIndex();
    }

    public Iterable<ColumnFamilyStore> concatWithIndexes()
    {
        // we return the main CFS first, which we rely on for simplicity in switchMemtable(), for getting the
        // latest commit log segment position
        return Iterables.concat(Collections.singleton(this), getAllIndexColumnFamilyStores());
    }

    public Iterable<ColumnFamilyStore> getAllIndexColumnFamilyStores()
    {
        return indexManager.getAllIndexColumnFamilyStores();
    }

    public Memtable.MemoryUsage getMemoryUsage()
    {
        Memtable.MemoryUsage usage = new Memtable.MemoryUsage();
        for (Memtable m : data.getView().getAllMemtables())
            m.addMemoryUsage(usage);
        return usage;
    }

    public Memtable.MemoryUsage getMemoryUsageIncludingIndexes()
    {
        Memtable.MemoryUsage usage = getMemoryUsage();
        for (ColumnFamilyStore cfs : getAllIndexColumnFamilyStores())
            for (Memtable m : cfs.data.getView().getAllMemtables())
                m.addMemoryUsage(usage);
        return usage;
    }

    private Memtable.MemoryUsage getCurrentMemoryUsageIncludingIndexes()
    {
        Memtable.MemoryUsage usage = getTracker().getView().getCurrentMemtable().getMemoryUsage();

        for (ColumnFamilyStore indexCfs : getAllIndexColumnFamilyStores())
            indexCfs.getTracker().getView().getCurrentMemtable().addMemoryUsage(usage);
        return usage;
    }

    public List<String> getBuiltIndexes()
    {
       return indexManager.getBuiltIndexNamesBlocking();
    }

    public int[] getSSTableCountPerLevel()
    {
        return strategyContainer.getSSTableCountPerLevel();
    }

    public int getLevelFanoutSize()
    {
        return strategyContainer.getLevelFanoutSize();
    }

    public static class ViewFragment
    {
        public final List<SSTableReader> sstables;
        public final Iterable<Memtable> memtables;

        public ViewFragment(List<SSTableReader> sstables, Iterable<Memtable> memtables)
        {
            this.sstables = sstables;
            this.memtables = memtables;
        }
    }

    public static class RefViewFragment extends ViewFragment implements AutoCloseable
    {
        public final Refs<SSTableReader> refs;

        public RefViewFragment(List<SSTableReader> sstables, Iterable<Memtable> memtables, Refs<SSTableReader> refs)
        {
            super(sstables, memtables);
            this.refs = refs;
        }

        public void release()
        {
            refs.release();
        }

        public void close()
        {
            refs.release();
        }
    }

    public boolean isEmpty()
    {
        return data.getView().isEmpty();
    }

    public boolean isRowCacheEnabled()
    {

        boolean retval = metadata().params.get(TableParams.CACHING).cacheRows()
                         && CacheService.instance.rowCache.getCapacity() > 0;
        assert(!retval || !isIndex());
        return retval;
    }

    public boolean isCounterCacheEnabled()
    {
        return metadata().isCounter() && CacheService.instance.counterCache.getCapacity() > 0;
    }

    public boolean isKeyCacheEnabled()
    {
        return metadata().params.get(TableParams.CACHING).cacheKeys()
               && CacheService.instance.keyCache.getCapacity() > 0;
    }

    /**
     * Discard all SSTables that were created before given timestamp.
     *
     * Caller should first ensure that comapctions have quiesced.
     *
     * @param truncatedAt The timestamp of the truncation
     *                    (all SSTables before that timestamp are going be marked as compacted)
     */
    public void discardSSTables(long truncatedAt)
    {
        assert data.getCompacting().isEmpty() : data.getCompacting();

        List<SSTableReader> truncatedSSTables = new ArrayList<>();

        for (SSTableReader sstable : getSSTables(SSTableSet.LIVE))
        {
            if (!sstable.newSince(truncatedAt))
                truncatedSSTables.add(sstable);
        }

        if (!truncatedSSTables.isEmpty())
            markObsolete(truncatedSSTables, OperationType.UNKNOWN);
    }

    public double getDroppableTombstoneRatio()
    {
        double allDroppable = 0;
        long allColumns = 0;
        int localTime = ApolloTime.systemClockSecondsAsInt();

        for (SSTableReader sstable : getSSTables(SSTableSet.LIVE))
        {
            allDroppable += sstable.getDroppableTombstonesBefore(localTime - metadata().params.getInt(TableParams.GC_GRACE));
            allColumns += sstable.getEstimatedCellPerPartitionCount().mean() * sstable.getEstimatedCellPerPartitionCount().count();
        }
        return allColumns > 0 ? allDroppable / allColumns : 0;
    }

    public long trueSnapshotsSize()
    {
        return getDirectories().trueSnapshotsSize();
    }

    /**
     * Returns a ColumnFamilyStore by id if it exists, null otherwise
     * Differently from others, this method does not throw exception if the table does not exist.
     */
    public static ColumnFamilyStore getIfExists(TableId id)
    {
        TableMetadata metadata = SchemaManager.instance.getTableMetadata(id);

        return getIfExists(metadata);
    }

    /**
     * Returns a ColumnFamilyStore by metadata if it exists, null otherwise
     * Differently from others, this method does not throw exception if the table does not exist.
     */
    public static ColumnFamilyStore getIfExists(TableMetadata metadata)
    {
        if (metadata == null || metadata.isVirtual())
            return null;

        Keyspace keyspace = Keyspace.open(metadata.keyspace);

        return keyspace.hasColumnFamilyStore(metadata.id)
               ? keyspace.getColumnFamilyStore(metadata.id)
               : null;
    }

    public static TableMetrics metricsFor(TableId tableId)
    {
        ColumnFamilyStore cfs = getIfExists(tableId);
        return cfs == null ? null : cfs.metric;
    }

    public long getMemtablesLiveSize()
    {
        return Streams.of(data.getView().getAllMemtables())
                      .mapToLong(Memtable::getLiveDataSize)
                      .sum();
    }

    public boolean hasViews()
    {
        return !viewManager.isEmpty();
    }

    public DiskBoundaries getDiskBoundaries()
    {
        return diskBoundaryManager.getDiskBoundaries(this, directories);
    }

    public SortedLocalRanges getLocalRanges()
    {
        synchronized (this)
        {
            if (localRanges != null && !localRanges.isOutOfDate())
                return localRanges;

            localRanges = SortedLocalRanges.create(this);
            return localRanges;
        }
    }

    private ShardBoundaries cachedShardBoundaries = null;

    public ShardBoundaries localRangeSplits(int shardCount)
    {
        if (shardCount == 1 ||
            !getPartitioner().splitter().isPresent() ||
            // shard PAXOS table like any other table
            (SchemaConstants.isLocalSystemKeyspace(keyspace.getName()) && !name.equals(SystemKeyspace.PAXOS)))
            return ShardBoundaries.NONE;

        ShardBoundaries shardBoundaries = cachedShardBoundaries;
        if (shardBoundaries == null ||
            shardBoundaries.shardCount() != shardCount ||
            shardBoundaries.ringVersion != StorageService.instance.getTokenMetadata().getRingVersion())
        {
            SortedLocalRanges localRanges = getLocalRanges();
            List<PartitionPosition> positions = localRanges.split(shardCount);
            shardBoundaries = new ShardBoundaries(Lists.transform(positions.subList(0, positions.size() - 1), PartitionPosition::getToken),
                                                  localRanges.getRingVersion());
            cachedShardBoundaries = shardBoundaries;
            logger.info("Memtable shard boundaries for {}.{}: {}", keyspace.getName(), getTableName(), positions);
        }
        return shardBoundaries;
    }

    /**
     * Used by Tiered Storage on DSE
     */
    @SuppressWarnings("unused")
    public DiskBoundaries getDiskBoundaries(Directories directories)
    {
        return diskBoundaryManager.getDiskBoundaries(this, directories);
    }

    public void invalidateLocalRangesAndDiskBoundaries()
    {
        synchronized (this)
        {
            if (localRanges != null)
                localRanges.invalidate();
        }

        diskBoundaryManager.invalidate();
    }

    public boolean isCdcEnabled()
    {
        return metadata.get().params.getBoolean(TableParams.CDC);
    }

    public TableInfo getTableInfo()
    {
        return new TableInfo(hasViews(), metadata.get().isView(), getLiveSSTables().stream().anyMatch(s -> s.isRepaired()), isCdcEnabled());
    }

    public int forceMarkAllSSTablesAsUnrepaired()
    {
        return runWithCompactionsDisabled(() ->
                                          {
                                              Set<SSTableReader> repairedSSTables = getLiveSSTables().stream()
                                                                                                     .filter(SSTableReader::isRepaired)
                                                                                                     .collect(SetsFactory.collector());
                                              int mutated = this.mutateRepaired(strategyContainer.getWriteLock(),
                                                                                repairedSSTables,
                                                                                RepairInfo.NONE);
                                              logger.debug("Marked {} sstables from table {}.{} as unrepaired.",
                                                           mutated,
                                                           keyspace.getName(),
                                                           name);
                                              return mutated;
                                          },
                                          true, StopTrigger.MARK_UNREPAIRED);
    }

    public static void registerFlushSubscriber(IFlushSubscriber subscriber)
    {
        flushSubscribers.add(subscriber);
    }

    public static void unregisterFlushSubscriber(IFlushSubscriber subscriber)
    {
        flushSubscribers.remove(subscriber);
    }

    /**
     * Returns any SSTable {@link Component}s to be transferred via zero copy streaming according to the given streaming
     * sections, depending on the specific table schema (i.e. indices).
     */
    public Set<Component> getZeroCopyStreamingComponents(SSTableStreamingSections sections)
    {
        return indexManager.listIndexGroups().stream().flatMap(group -> group.getZeroCopyStreamingComponents(sections).stream()).collect(Collectors.toSet());
    }

    // TODO Create a dedicated method for mutating an SSTable's level, encompassing all that needs to be done for
    // that. For example, in addition to the actual level mutation, it's also usually needed to reload the SSTable
    // metadata, and to send a metadata change notification. This is currently implemented separately and
    // inconsistently in multiple different places. E.g. we are mutating SSTable levels in both
    // ColumnFamilyStore.loadNewSSTables and SingleSSTableLCSTask.runMayThrow, but we dispatch a metadata change
    // notification only in the latter case - that's because the notification is currently used and needed only there
    // (see DB-2256 and CASSANDRA-12526), but it's nevertheless inconsistent.

    /**
     * This method is exposed for testing only
     * NotThreadSafe
     */
    @VisibleForTesting
    public int mutateRepaired(Collection<SSTableReader> sstables, RepairInfo repairInfo) throws IOException
    {
        Set<SSTableReader> changed = SetsFactory.newSet();
        try
        {
            for (SSTableReader sstable : sstables)
            {
                sstable.descriptor.getMetadataSerializer()
                                  .mutateStats(sstable.descriptor, stats -> stats.mutateRepairedInfo(repairInfo));
                sstable.reloadSSTableMetadata();
                changed.add(sstable);
            }
        }
        finally
        {
            // if there was an exception mutating repairedAt, we should still notify for the
            // sstables that we were able to modify successfully before releasing the lock
            this.getTracker().notifySSTableRepairedStatusChanged(changed);
        }
        return changed.size();
    }

    /**
     * Mutates sstable repairedAt times and notifies listeners of the change.
     * If this method is called by CompactionStrategyManager, it should provide the writeLock, which prevents races
     * with other processes between when the metadata is changed and when sstables are moved between strategies.
     */
    public int mutateRepaired(@Nullable final ReentrantReadWriteLock.WriteLock writeLock,
                              Collection<SSTableReader> sstables,
                              RepairInfo repairInfo) throws IOException
    {
        if (writeLock == null)
            return mutateRepaired(sstables, repairInfo);

        writeLock.lock();
        try
        {
            return mutateRepaired(sstables, repairInfo);
        }
        finally
        {
            writeLock.unlock();
        }
    }

    public boolean hasPendingRepairSSTables(UUID sessionID)
    {
        return Iterables.any(data.getLiveSSTables(), pendingRepairPredicate(sessionID));
    }

    public Set<SSTableReader> getPendingRepairSSTables(UUID sessionID)
    {
        return Sets.filter(data.getLiveSSTables(), pendingRepairPredicate(sessionID));
    }

    public static Predicate<SSTableReader> pendingRepairPredicate(@Nonnull UUID sessionID)
    {
        return sstable -> sstable.repairInfo() != null &&
                          sessionID.equals(sstable.repairInfo().pendingRepair()) &&
                          RepairInfo.SSTableRepairStatus.PendingRepair == sstable.repairInfo().status();
    }

    public static Predicate<SSTableReader> nonSuspectAndNotInPredicate(Set<SSTableReader> compacting)
    {
        return sstable -> !sstable.isMarkedSuspect() && !compacting.contains(sstable);
    }
}
