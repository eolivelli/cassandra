/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index.json.lifecycle;

import java.io.IOException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.ToLongFunction;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.HashMultimap;
import com.google.common.collect.Multimaps;
import com.google.common.collect.SetMultimap;
import com.google.common.util.concurrent.Striped;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.concurrent.ImmediateExecutor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DiskBoundaries;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.builds.BuildProgress;
import org.apache.cassandra.index.json.builds.TableBuilds;
import org.apache.cassandra.index.json.builds.UnbuiltRanges;
import org.apache.cassandra.index.json.document.DedicatedPath;
import org.apache.cassandra.index.json.document.DocumentSettings;
import org.apache.cassandra.index.json.document.SortPath;
import org.apache.cassandra.index.json.engine.LuceneShards;
import org.apache.cassandra.index.json.engine.ShardEngine;
import org.apache.cassandra.index.json.engine.ShardRole;
import org.apache.cassandra.index.json.engine.TokenIntervals;
import org.apache.cassandra.index.json.journal.CodedValue;
import org.apache.cassandra.index.json.journal.FormatVersion;
import org.apache.cassandra.index.json.journal.JournalState;
import org.apache.cassandra.index.json.journal.KnownSSTable;
import org.apache.cassandra.index.json.journal.PendingEntry;
import org.apache.cassandra.index.json.journal.Shard;
import org.apache.cassandra.index.json.metrics.JsonIndexTableMetrics;
import org.apache.cassandra.index.json.read.IndexReads;
import org.apache.cassandra.index.json.read.ReadShards;
import org.apache.cassandra.index.json.read.UnbuiltTokens;
import org.apache.cassandra.index.json.shard.DirectoryView;
import org.apache.cassandra.index.json.shard.DirectoryViews;
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.shard.NodeShards;
import org.apache.cassandra.index.json.shard.ShardCommitData;
import org.apache.cassandra.index.json.shard.ShardPaths;
import org.apache.cassandra.index.json.shard.ShardSlices;
import org.apache.cassandra.index.json.shard.TableEngineSettings;
import org.apache.cassandra.index.json.vector.VectorStore;
import org.apache.cassandra.index.json.write.IndexWrites;
import org.apache.cassandra.index.json.write.IndexerPool;
import org.apache.cassandra.index.json.write.NodeFlushes;
import org.apache.cassandra.index.json.write.PlaceholderRefresh;
import org.apache.cassandra.index.json.write.RefreshScheduler;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.index.json.write.TableFlushes;
import org.apache.cassandra.index.json.write.TableQueues;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.PathUtils;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;
import org.apache.cassandra.utils.concurrent.Semaphore;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * The shards of the document index of a table on this node, open for writing and reading, with their queues, their
 * refreshes and their flushes: the writes that reach the node from {@link #open} on are indexed, visible to the readers
 * of the shards after the next refresh, and committed by the flush of their memtable (see {@link TableFlushes}).
 * <p>
 * The rows that the table holds before the queues open, and the writes whose indexer ran before, are left to the
 * {@linkplain #builds builds}, which the {@link IndexLifecycle} asks for. The {@link IndexJournal} names the shards,
 * says that the ring is pending and records the flushes (see {@link FlushRecords}), the other changes of the sstables
 * of the table and what the builds read (see {@link SSTableRecords}), by which the next start of the node opens the
 * shards with what they hold.
 * <p>
 * The sort keys of the path indexes added since are built in place, see {@link PathIndexes}.
 * <p>
 * The {@link IndexLifecycle} of the index opens it once and closes it. A truncate and the close may come from two
 * threads: each of them holds the shards from its first change of them to its last. A read may find a shard closed.
 */
public final class LiveShards implements ReadShards, JsonIndexTableMetrics.Shards
{
    private static final Logger logger = LoggerFactory.getLogger(LiveShards.class);

    private static final int MIN_SPLIT_FACTOR = 150;
    private static final int MAX_SPLIT_FACTOR = 250;

    /** By the directory of the JSON indexes of a table: see {@link #createShardUnderLock}. */
    private static final Striped<Lock> JSON_INDEXES_LOCKS = Striped.lazyWeakLock(64);

    /** The closes of dropped indexes that have not ended, by table and nonce, which name the directories deleted. */
    private static final SetMultimap<Pair<TableId, String>, Future<?>> CLOSES =
        Multimaps.synchronizedSetMultimap(HashMultimap.create());

    private final String table;
    private final String nonce;
    private final List<IndexShard> shards;
    private final List<Path> shardDirectories;
    private final List<DirectoryViews> views;
    private final List<Path> indexDirectories;
    private final IndexJournal journal;
    private final TableQueues queues;
    private final RefreshScheduler.Refreshes refreshes;
    private final TableFlushes flushes;
    private final FlushRecords records;
    private final SSTableRecords sstables;
    private final Unrecorded unrecorded;
    private final TableBuilds builds;
    private final GapBuilds gapBuilds;
    private final PathIndexes pathIndexes;
    private final PlaceholderRefresh placeholders;
    private final TableEngineSettings settings;
    private volatile DocumentSettings documents;
    private final NodeShards node;
    private final IndexWrites writes;
    private final boolean isResumed;
    /** What this opening found files of and yet left to a build of every row: 1 for the index, or some shards. */
    private final int startupRebuilds;
    /**
     * Held by what empties, replaces or closes the shards, from its first step to its last: a truncate and the close
     * exclude each other. Never taken on an indexer, refresh or commit thread.
     */
    private final Object changeLock = new Object();
    /** Held by the thread that waits for a truncate, for the time of its wait at most. */
    private final Object truncateLock = new Object();
    /** The last truncate, which may still run after its caller has given it up. Guarded by {@link #truncateLock}. */
    private Future<?> truncation = ImmediateFuture.success(null);

    private LiveShards(String table,
                       String nonce,
                       List<IndexShard> shards,
                       List<Path> shardDirectories,
                       List<DirectoryViews> views,
                       List<Path> indexDirectories,
                       IndexJournal journal,
                       TableQueues queues,
                       RefreshScheduler.Refreshes refreshes,
                       TableFlushes flushes,
                       FlushRecords records,
                       SSTableRecords sstables,
                       Unrecorded unrecorded,
                       TableBuilds builds,
                       GapBuilds gapBuilds,
                       PathIndexes pathIndexes,
                       PlaceholderRefresh placeholders,
                       TableEngineSettings settings,
                       DocumentSettings documents,
                       NodeShards node,
                       IndexWrites writes,
                       boolean isResumed,
                       int startupRebuilds)
    {
        this.table = table;
        this.nonce = nonce;
        // read by the threads of the reads
        this.shards = List.copyOf(shards);
        this.shardDirectories = shardDirectories;
        this.views = views;
        this.indexDirectories = indexDirectories;
        this.journal = journal;
        this.queues = queues;
        this.refreshes = refreshes;
        this.flushes = flushes;
        this.records = records;
        this.sstables = sstables;
        this.unrecorded = unrecorded;
        this.builds = builds;
        this.gapBuilds = gapBuilds;
        this.pathIndexes = pathIndexes;
        this.placeholders = placeholders;
        this.settings = settings;
        this.documents = documents;
        this.node = node;
        this.writes = writes;
        this.isResumed = isResumed;
        this.startupRebuilds = startupRebuilds;
    }

    /**
     * Creates the shards and the journal of the document index in the data directories of the table, opens the queues
     * of the shards and the writes of the index, and starts their refreshes and their flushes. No write is queued
     * before the journal durably names the shards.
     * <p>
     * At a start of the node it opens the shards that the last one left instead, when their journal tells what they
     * lack (see {@link StoredIndex} and {@link StartupShards}); {@link #buildPending} then asks for the builds of that.
     * Otherwise the files left are deleted first, with a warning, and the whole table is to be built.
     * <p>
     * A failure leaves nothing open, and deletes what was created but not what an earlier start left.
     *
     * @param view of a document index, whose options can be read
     * @param writes of the index, which queue nothing yet
     * @param isStart whether the node starts, and no write has reached the table yet
     * @param failed told, with the reason, when a shard fails: once
     * @param buildEnded told when a build ends
     * @param pathBuildEnded told when a build of path indexes ends
     * @param journalChanged told when {@link #journalFailure} or {@link #unrecordedChange} changes, by a thread that
     * must not wait nor take a lock
     */
    static LiveShards open(ColumnFamilyStore table,
                           IndexView view,
                           IndexWrites writes,
                           boolean isStart,
                           Consumer<String> failed,
                           Runnable buildEnded,
                           Runnable pathBuildEnded,
                           Runnable journalChanged)
    throws IOException
    {
        NodeShards node = NodeShards.node();
        IndexerPool pool = IndexerPool.node();
        String name = table.metadata().toString();
        String nonce = view.nonce();
        IndexOptions options = view.options();
        IPartitioner partitioner = table.getPartitioner();

        DiskBoundaries boundaries = table.getDiskBoundaries();
        List<Directories.DataDirectory> dataDirectories = boundaries.directories;
        for (Path directory : indexDirectories(table, nonce))
        {
            if (node.hasOpenShardIn(directory))
                throw new IOException("A shard of an index of the table is still open in " + directory);
        }

        TableEngineSettings settings = new TableEngineSettings(name, node.settings(), node::openShards);
        ShardEngine.Factory factory = new LuceneShards(settings, pool, node.merges());
        List<SortPath> sortPaths = view.keptSortPaths(table.metadata());
        Map<String, String> pathIndexesOfTable = view.pathIndexes(table.metadata());
        DocumentSettings documents = view.documentSettings(table.metadata());
        List<DedicatedPath> declared = new ArrayList<>();
        for (String path : options.dedicatedPaths().escaped())
            declared.add(new DedicatedPath(path, true, false));
        for (SortPath path : sortPaths)
            declared.add(new DedicatedPath(path.path(), true, false));
        int maxPaths = options.number(IndexOptions.MAX_PATHS);

        StoredIndex stored = StoredIndex.read(table, view, factory);
        // every file stays as it is
        if (stored.status() == StoredIndex.Status.UNSUPPORTED_FORMAT)
            throw new IOException("A file of the index has a format that this release does not read: " +
                                  stored.reason());
        boolean isResumed = isStart && stored.status() == StoredIndex.Status.USABLE;
        int rebuilt = 0;
        List<Path> indexDirectories;
        if (isResumed)
        {
            indexDirectories = indexDirectories(table, nonce);
        }
        else
        {
            if (stored.status() != StoredIndex.Status.NONE)
            {
                rebuilt = 1;
                logger.warn("JSON index {} on {} is built again from the whole table: {}", view.metadata().name, name,
                            stored.reason() == null ? "writes reached the table while it was not open"
                                                    : stored.reason());
            }
            indexDirectories = deleteFiles(table, nonce);
        }
        int bootCounter = stored.nextBootCounter();

        List<IndexShard> shards = new ArrayList<>();
        List<Path> shardDirectories = new ArrayList<>();
        List<ShardQueue> shardQueues = new ArrayList<>();
        LongSupplier viewIds = DirectoryView.ids(bootCounter);
        Map<Path, DirectoryViews> views = new LinkedHashMap<>();
        Consumer<OpenShard> opened = open -> {
            shards.add(open.shard);
            shardDirectories.add(open.directory);
            DirectoryViews ofDirectory = views.computeIfAbsent(open.dataDirectory, data -> new DirectoryViews(viewIds));
            shardQueues.add(new ShardQueue(pool, open.shard, documents, open.directory, open.dataDirectory,
                                           ofDirectory, view.limits(), sortPaths.size()));
        };
        ShardCreation creation = new ShardCreation(table, nonce, node, factory, declared, pathIndexesOfTable,
                                                   options.valuePaths().escaped(), partitioner, maxPaths,
                                                   bootCounter);
        IndexJournal journal = null;
        TableQueues queues = null;
        RefreshScheduler.Refreshes refreshes = null;
        TableFlushes flushes = null;
        FlushRecords records = null;
        SSTableRecords sstables = null;
        Unrecorded unrecorded = new Unrecorded(journalChanged);
        try
        {
            if (isResumed)
            {
                // before the shards: a boot counter that is not durable could be used again
                journal = IndexJournal.resume(table, view, dataDirectories, stored, journalChanged);
                StartupShards startup = new StartupShards(table, stored, journal, creation, documents, opened);
                rebuilt = startup.open();
            }
            else
            {
                int perDirectory = ShardSlices.initialCountPerDirectory(pool.threads(), dataDirectories.size());
                List<ShardSlices.Planned> planned = ShardSlices.plan(boundaries, partitioner, perDirectory);
                List<Shard> recorded = new ArrayList<>(planned.size());
                for (int id = 0; id < planned.size(); id++)
                {
                    ShardSlices.Planned shard = planned.get(id);
                    OpenShard created = creation.create(id, shard.slice(), dataDirectories.get(shard.directory()));
                    opened.accept(created);
                    recorded.add(created.record());
                }
                journal = IndexJournal.create(table, view, dataDirectories, recorded, bootCounter,
                                              stored.nextJournalFile(), journalChanged);
            }
            // before the first refresh
            for (Map.Entry<Path, DirectoryViews> directory : views.entrySet())
                directory.getValue().replace(List.of(), shardsIn(directory.getKey(), shardQueues));
            queues = TableQueues.of(table, view, pool, journal.bootCounter(), writes.metrics());
            queues.open(shardQueues, partitioner);
            flushes = new TableFlushes(queues, NodeFlushes.node(), journal.bootCounter(), journal::durableSequence);
            sstables = new SSTableRecords(table, journal.journal(), unrecorded);
            records = new FlushRecords(name, journal.journal(), queues, flushes, sstables, unrecorded);
            // before the first write, which a shard may drop
            queues.listenToGaps(records);
            if (sstables.hasRangesToCheck())
                // every shard that may hold a document of them has just been replaced by an empty one
                sstables.emptied(sstables.nextSequence());
            writes.open(queues);
            refreshes = RefreshScheduler.node().register(queues, settings::maxBufferedBytes, failed,
                                                         reason -> IndexReads.unavailable(table.metadata(), reason));
        }
        catch (Throwable t)
        {
            Throwable failure = t;
            if (queues != null)
            {
                writes.close();
                queues.close();
            }
            if (flushes != null)
                flushes.close(0, TimeUnit.NANOSECONDS);
            if (refreshes != null)
                refreshes.close(0, TimeUnit.NANOSECONDS);
            if (records != null)
                records.close();
            if (sstables != null)
                sstables.close();
            failure = Throwables.close(failure, views.values());
            failure = closeShards(shards, shardDirectories, node, failure);
            if (journal != null)
                journal.close(IndexJournal.MIN_CLOSE_NANOS, false);
            // those of an earlier start are for the next one
            if (!isResumed)
                failure = deleteFiles(indexDirectories, failure);
            Throwables.maybeFail(failure, IOException.class);
        }
        logger.info("JSON index {} on {} opened {} shards in {}{}", view.metadata().name, name, shards.size(),
                    indexDirectories, isResumed ? ", with what they held at the last stop" : "");
        TableBuilds builds = new TableBuilds(table, queues, view.column(), buildEnded, flushes, sstables, false);
        sstables.builtBy(builds);
        GapBuilds gapBuilds = new GapBuilds(table, queues, records, sstables, builds);
        records.builtBy(gapBuilds);
        PathIndexes pathIndexes = new PathIndexes(table, queues, flushes, view.column(), pathIndexesOfTable,
                                                  pathBuildEnded);
        if (isStart)
        {
            builds.hold();
            pathIndexes.hold();
        }
        return new LiveShards(name, nonce, shards, shardDirectories, List.copyOf(views.values()), indexDirectories,
                              journal, queues, refreshes, flushes, records, sstables, unrecorded, builds, gapBuilds,
                              pathIndexes, new PlaceholderRefresh(queues, table.getPartitioner()), settings, documents,
                              node, writes, isResumed, rebuilt);
    }

    private static List<IndexShard> shardsIn(Path dataDirectory, List<ShardQueue> queues)
    {
        List<IndexShard> shards = new ArrayList<>();
        for (ShardQueue queue : queues)
        {
            if (queue.dataDirectory().equals(dataDirectory))
                shards.add(queue.shard());
        }
        return shards;
    }

    /** Creates the shards of one opening. */
    static final class ShardCreation
    {
        private final ColumnFamilyStore table;
        private final String nonce;
        final NodeShards node;
        final ShardEngine.Factory factory;
        private final List<DedicatedPath> declared;
        private final Map<String, String> pathIndexes;
        private final List<String> valuePaths;
        final IPartitioner partitioner;
        final int maxPaths;
        final int bootCounter;

        ShardCreation(ColumnFamilyStore table,
                      String nonce,
                      NodeShards node,
                      ShardEngine.Factory factory,
                      List<DedicatedPath> declared,
                      Map<String, String> pathIndexes,
                      List<String> valuePaths,
                      IPartitioner partitioner,
                      int maxPaths,
                      int bootCounter)
        {
            this.table = table;
            this.nonce = nonce;
            this.node = node;
            this.factory = factory;
            this.declared = declared;
            this.pathIndexes = pathIndexes;
            this.valuePaths = valuePaths;
            this.partitioner = partitioner;
            this.maxPaths = maxPaths;
            this.bootCounter = bootCounter;
        }

        /**
         * @return an empty shard of the first generation, with its first commit, which names the path indexes of the
         * schema: it has no document without their sort keys
         */
        OpenShard create(long id, Range<Token> slice, Directories.DataDirectory dataDirectory) throws IOException
        {
            Path tableDirectory = ShardPaths.tableDirectory(table.getDirectories(), dataDirectory);
            Path directory = ShardPaths.shardDirectory(tableDirectory, nonce, IndexJournal.FIRST_GENERATION, id);
            int splitFactor = ThreadLocalRandom.current().nextInt(MIN_SPLIT_FACTOR, MAX_SPLIT_FACTOR + 1);
            // the role sets how the shard merges and what its queue takes: as a shard that answers, which it does
            // once the builds have read the table; the journal, which says what a restart has to build, has its
            // generation as BUILDING
            ShardCommitData first = new ShardCommitData(nonce, FormatVersion.V1_0, IndexJournal.FIRST_GENERATION,
                                                        pathIndexes, valuePaths, id, List.of(), ShardRole.SERVING,
                                                        slice, splitFactor, declared, bootCounter, 0);
            Path data = dataDirectory.location.toPath();
            // counted before it opens, so that its engine takes its share of the buffer space from the start
            node.opened(directory, data);
            try
            {
                return new OpenShard(createShardUnderLock(factory,
                                                          ShardPaths.indexDirectory(tableDirectory, nonce).getParent(),
                                                          directory, first, partitioner, maxPaths), directory, data);
            }
            catch (Throwable t)
            {
                node.closed(directory);
                throw t;
            }
        }
    }

    /** A shard that an opening has opened, before its queue. */
    static final class OpenShard
    {
        final IndexShard shard;
        final Path directory;
        final Path dataDirectory;

        OpenShard(IndexShard shard, Path directory, Path dataDirectory)
        {
            this.shard = shard;
            this.directory = directory;
            this.dataDirectory = dataDirectory;
        }

        /** @return what the journal holds of a new shard */
        Shard record()
        {
            ShardCommitData commit = shard.lastCommit();
            // as its commits say; one recorded as being built would be a target of its own in the pending set
            return new Shard(commit.shard(), commit.generation(), commit.slice(), dataDirectory.toString(),
                             commit.splitFactor(), LuceneShards.version(), CodedValue.of(Shard.State.SERVING),
                             List.of(), null, false, 0);
        }
    }

    /** @return whether these are the shards that an earlier start left, which lack what is {@link #pending} only */
    boolean isResumed()
    {
        return isResumed;
    }

    /** @return whether the builds asked for wait for {@link #startBuilds}: the node opened the shards as it started */
    boolean areBuildsHeld()
    {
        return builds.isHeld();
    }

    void startBuilds()
    {
        builds.start();
        pathIndexes.start();
        placeholders.start();
    }

    /**
     * Asks for the builds of what the shards that an earlier start left lack: the slices with a range pending, the
     * sstables pending or not known, as an offline tool leaves, and the path indexes that a shard does not name. The
     * queries that need those rows are refused, or answered as incomplete, as before the stop.
     */
    void buildPending(ColumnFamilyStore table)
    {
        Set<SSTableId> known = new HashSet<>();
        for (KnownSSTable sstable : journal.journal().read(JournalState::checkpoint).known())
            known.add(sstable.id());
        List<SSTableReader> unknown = new ArrayList<>();
        Map<SSTableId, SSTableReader> live = new HashMap<>();
        for (SSTableReader sstable : table.getTracker().getView().select(SSTableSet.CANONICAL))
        {
            live.put(sstable.descriptor.id, sstable);
            if (!known.contains(sstable.descriptor.id))
                unknown.add(sstable);
        }
        if (!unknown.isEmpty())
            logger.info("The JSON index of {} does not know {} sstables of the table, which it builds", this.table,
                        unknown.size());
        // also takes the references to those that are pending
        sstables.added(unknown, false);
        sstables.added(new ArrayList<>(live.values()), false);

        sstables.reportGapsLeft();

        Set<ShardQueue> slices = new HashSet<>();
        Map<SSTableReader, List<PendingEntry>> left = new HashMap<>();
        for (PendingEntry entry : pending())
        {
            if (entry.source() == null)
            {
                for (ShardQueue queue : queues.queues())
                {
                    if (queue.slice().intersects(entry.ranges()))
                        slices.add(queue);
                }
            }
            else if (live.containsKey(entry.source()))
            {
                left.computeIfAbsent(live.get(entry.source()), sstable -> new ArrayList<>()).add(entry);
            }
        }
        if (!slices.isEmpty())
            builds.buildSlices(slices);
        for (Map.Entry<SSTableReader, List<PendingEntry>> sstable : left.entrySet())
            buildLeft(sstable.getKey(), sstable.getValue());
        sstables.handedOver(live.values());
        pathIndexes.buildMissing();
    }

    /**
     * @param entries of the sstable
     */
    private void buildLeft(SSTableReader sstable, List<PendingEntry> entries)
    {
        TableBuilds.Coverage coverage = TableBuilds.Coverage.BY_RANGE;
        for (PendingEntry entry : entries)
        {
            if (!ReceivedSSTables.Kind.isReported(entry.cause()) && !entry.cause().is(PendingEntry.Cause.GAP))
                coverage = TableBuilds.Coverage.AWAITED;
        }
        builds.buildSSTablesLeft(List.of(sstable), coverage);
    }

    /** @return as {@link PlaceholderRefresh#refresh} */
    public Future<?> refreshPlaceholders()
    {
        return placeholders.refresh();
    }

    @Override
    public long placeholders()
    {
        return placeholders.placeholders(TokenIntervals.ALL);
    }

    @Override
    public long analysisCutDocuments()
    {
        return placeholders.analysisCuts();
    }

    @Override
    public long startupRebuilds()
    {
        return startupRebuilds;
    }

    @Override
    public long rowsReadByBuilds()
    {
        return builds.rowsRead();
    }

    /**
     * Creates one shard. The lock keeps the drop of another index of the table from deleting the directory of the JSON
     * indexes as empty between its creation and that of the directory of this index.
     *
     * @param jsonIndexes the directory of the JSON indexes of the table
     */
    private static IndexShard createShardUnderLock(ShardEngine.Factory factory,
                                                   Path jsonIndexes,
                                                   Path directory,
                                                   ShardCommitData first,
                                                   IPartitioner partitioner,
                                                   int maxPaths) throws IOException
    {
        Lock lock = JSON_INDEXES_LOCKS.get(jsonIndexes);
        lock.lock();
        try
        {
            return createShard(factory, directory, first, partitioner, maxPaths);
        }
        finally
        {
            lock.unlock();
        }
    }

    /**
     * Creates one shard; a method of its own, which the tests make fail.
     */
    private static IndexShard createShard(ShardEngine.Factory factory,
                                          Path directory,
                                          ShardCommitData first,
                                          IPartitioner partitioner,
                                          int maxPaths) throws IOException
    {
        return IndexShard.create(factory, directory, first, partitioner, maxPaths);
    }

    /**
     * Stops the builds, the refreshes, the writes and the flushes, waits for the batches that the indexer threads apply
     * and for the commits that run, and closes the shards; their files are deleted when asked. The waits share one
     * time. A shard whose batch still runs after it is failed first, so that what its batch meets on the closed shard
     * is not reported as a new failure, and then closed with the others; an interrupt ends the waits the same way, and
     * stays set. A waiting flush stops waiting.
     *
     * @param timeout for the waits
     * @param deleteFiles whether the files of the index go, as for a dropped index or table
     */
    void close(long timeout, TimeUnit unit, boolean deleteFiles)
    {
        long deadline = nanoTime() + unit.toNanos(timeout);
        stop();
        boolean refreshesEnded = refreshes.close(timeout, unit);
        boolean commitsEnded = flushes.close(Math.max(0, deadline - nanoTime()), TimeUnit.NANOSECONDS);
        // a truncate that runs ends soon, as the queues are closed
        synchronized (changeLock)
        {
            closeStopped(timeout, unit, deadline, refreshesEnded, commitsEnded, deleteFiles);
        }
    }

    private void closeStopped(long timeout,
                              TimeUnit unit,
                              long deadline,
                              boolean refreshesEnded,
                              boolean commitsEnded,
                              boolean deleteFiles)
    {
        List<ShardQueue> running = new ArrayList<>();
        for (ShardQueue queue : queues.queues())
        {
            try
            {
                if (Thread.currentThread().isInterrupted()
                    || !queue.barrier().await(Math.max(0, deadline - nanoTime()), TimeUnit.NANOSECONDS))
                    running.add(queue);
            }
            catch (InterruptedException e)
            {
                Thread.currentThread().interrupt();
                running.add(queue);
            }
        }
        if (!refreshesEnded || !commitsEnded || !running.isEmpty())
        {
            logger.warn("After {} ms, {} of {} still apply a batch{}{}; the shards are closed", unit.toMillis(timeout),
                        running, table, refreshesEnded ? "" : ", a refresh still runs",
                        commitsEnded ? "" : ", a commit still runs");
            for (ShardQueue queue : running)
                queue.fail(new IllegalStateException("The shard is closed while it applies a batch"));
        }
        // the searches that hold a view go on, those that start fail
        Throwable failure = Throwables.close(null, views);
        failure = closeShards(shards, shardDirectories, node, failure);
        // before the deletion: its threads create no file afterwards
        journal.close(Math.max(IndexJournal.MIN_CLOSE_NANOS, deadline - nanoTime()), !deleteFiles);
        if (deleteFiles)
        {
            // a batch or a refresh that was still running may have created a file meanwhile: one more attempt
            if (deleteFiles(indexDirectories, null) != null)
                failure = deleteFiles(indexDirectories, failure);
        }
        if (failure != null)
            logger.error("The shards of {} did not close cleanly", table, failure);
    }

    /**
     * Ends the builds and the reads of the placeholders, and starts none from now on. Waits for nothing.
     */
    void stopBackground()
    {
        gapBuilds.close();
        builds.close();
        pathIndexes.close();
        placeholders.close();
    }

    /**
     * Starts no build, refresh, write, flush wait or commit from now on, and drops the queued entries; waits for
     * nothing.
     */
    private void stop()
    {
        stopBackground();
        refreshes.close(0, TimeUnit.NANOSECONDS);
        records.closing();
        writes.close();
        queues.close();
        flushes.close(0, TimeUnit.NANOSECONDS);
        records.close();
        sstables.close();
    }

    /**
     * Once the index listens to the table: a flush that ended since the writes opened told nobody. A failure is logged:
     * the epochs of those flushes then stay open.
     */
    void listening(ColumnFamilyStore table)
    {
        try
        {
            recordMissedFlushes(table);
        }
        catch (OutOfMemoryError e)
        {
            throw e;
        }
        catch (Throwable t)
        {
            logger.error("The flushes of {} during the opening of its JSON index are not recorded in its journal",
                         this.table, t);
        }
    }

    private void recordMissedFlushes(ColumnFamilyStore table)
    {
        List<Long> missed = queues.epochs().openAndUnlisted();
        Set<SSTableId> known = new HashSet<>();
        for (KnownSSTable sstable : journal.journal().read(JournalState::checkpoint).known())
            known.add(sstable.id());
        try (ColumnFamilyStore.RefViewFragment live =
                 table.selectAndReference(View.select(SSTableSet.CANONICAL,
                                                      sstable -> !known.contains(sstable.descriptor.id))))
        {
            // those of memtables without a write for the index: the build that is asked for next reads them
            if (missed.isEmpty())
            {
                sstables.added(new ArrayList<>(live.sstables), false);
                sstables.handedOver(live.sstables);
            }
            else
            {
                records.listening(missed, live.sstables);
            }
        }
    }

    /**
     * @return why what the index does cannot be recorded, {@code null} when it can: it answers no query otherwise, as a
     * restart would not know what the shards miss
     */
    @Nullable
    String journalFailure()
    {
        return journal.failure();
    }

    /**
     * @return a change of the table that went on without its record, {@code null} when there is none: {@link #pending}
     * then lacks what the index lacks, which answers no query until it is built from empty shards
     */
    @Nullable
    public String unrecordedChange()
    {
        return unrecorded.change();
    }

    /** @return what the journal records of the flushes of the table */
    FlushRecords records()
    {
        return records;
    }

    /** @return what the journal records of the other changes of the sstables of the table */
    SSTableRecords sstableRecords()
    {
        return sstables;
    }

    /**
     * What the index lacks, from the moment before the table has the sstables: an entry with a source is of the rows of
     * that sstable, one without is of every row in its ranges. It means nothing while {@link #journalFailure} is not
     * null. Not for the queries: it takes the lock of the journal, for which the flushes wait, and copies the entries.
     */
    public List<PendingEntry> pending()
    {
        return sstables.pending();
    }

    /**
     * Records first in the journal which sstables have left the table.
     *
     * @return whether a build of the whole table would leave the index unable to answer: the shards may hold documents
     * that the table lacks, which a build does not remove, or lack what is not known. Not once they were emptied,
     * although that build still runs
     */
    boolean needsEmptyShards()
    {
        return unrecorded.change() != null || sstables.recordGoneAndNeedsCheck();
    }

    @Override
    @Nullable
    public Future<?> awaitVisible(Predicate<IndexShard> read, long sinceNanos, long deadlineNanos)
    {
        return refreshes.awaitVisible(read, sinceNanos, deadlineNanos);
    }

    /**
     * For a drop: what stops the shards runs here, and what waits or touches a file on a thread that closes the shards
     * of dropped indexes. Those threads are a few, so that a close held by a stuck disk does not hold those of the
     * indexes dropped later. Two indexes that are created never share a nonce, but the schema of another node can bring
     * back an index that this one dropped, with its nonce: its opening waits for the {@link #closes} of the same files.
     * A node that stops waits for them for a limited time: the next opening of the table deletes the files left, unless
     * the table was dropped too. Once those threads have stopped, the close runs here.
     *
     * @param nonce that names the directories of the index
     * @param open the shards to stop, null when none is open
     * @param close closes them and deletes their files; what it throws is logged
     * @return completed once the close has ended
     */
    static Future<?> closeLater(ColumnFamilyStore table, String nonce, @Nullable LiveShards open, Close close)
    {
        if (open != null)
            open.stop();
        Pair<TableId, String> files = Pair.create(table.metadata().id, nonce);
        AsyncPromise<Void> closed = new AsyncPromise<>();
        CLOSES.put(files, closed);
        try
        {
            Callable<Void> task = () -> {
                try
                {
                    close.run();
                }
                catch (Throwable t)
                {
                    logger.error("The shards of a dropped JSON index were not closed, or their files not deleted", t);
                    closeEnded(files, closed, t);
                    // for the handler of the uncaught exceptions, which follows the failure policies of the node
                    throw t;
                }
                closeEnded(files, closed, null);
                return null;
            };
            try
            {
                Closer.EXECUTOR.submit(task);
            }
            catch (RejectedExecutionException e)
            {
                ImmediateExecutor.INSTANCE.submit(task);
            }
        }
        catch (Throwable t)
        {
            closeEnded(files, closed, t);
            throw t;
        }
        return closed;
    }

    /**
     * Closes the shards of an index on one of the threads for that, when the node stops.
     */
    static Future<?> submitClose(Close close)
    {
        return Closer.EXECUTOR.submit(() -> {
            close.run();
            return null;
        });
    }

    /**
     * Stops the threads that close and empty shards. Waits for nothing.
     *
     * @return the executors to wait for
     */
    static List<ExecutorPlus> stopNode()
    {
        Truncates.EXECUTOR.shutdown();
        Closer.EXECUTOR.shutdown();
        return List.of(Truncates.EXECUTOR, Closer.EXECUTOR);
    }

    private static void closeEnded(Pair<TableId, String> files, AsyncPromise<Void> closed, @Nullable Throwable failure)
    {
        CLOSES.remove(files, closed);
        if (failure == null)
            closed.trySuccess(null);
        else
            closed.tryFailure(failure);
    }

    /**
     * @return the closes given to {@link #closeLater} that may still delete the files of an index with this nonce
     */
    static List<Future<?>> closes(ColumnFamilyStore table, String nonce)
    {
        synchronized (CLOSES)
        {
            return new ArrayList<>(CLOSES.get(Pair.create(table.metadata().id, nonce)));
        }
    }

    /** Closes the shards of an index and deletes their files. */
    interface Close
    {
        void run() throws IOException;
    }

    /**
     * Before a build from nothing, records that no row is indexed.
     *
     * @return whether the record is durable: else the shards must not be emptied, as a crash would leave empty ones
     * that the next start takes for whole
     */
    boolean recordEmptying(long timeout, TimeUnit unit)
    {
        return sstables.recordEmptying(unit.toNanos(timeout));
    }

    /**
     * Empties the shards for a truncate of the table or a build from nothing, see {@link TableQueues#truncate};
     * nothing once the shards close.
     * What touches a file runs on a thread of the node for truncates, and this returns after the timeout at the
     * latest: the shards that are not emptied then fail. The thread left behind goes on until the disk lets it: it
     * keeps the close of the shards waiting, and counts as work in the data directory. While it runs, the next
     * truncates fail every shard at once and take no thread, and so does one that finds no thread free.
     */
    void truncate(long timeout, TimeUnit unit)
    {
        synchronized (truncateLock)
        {
            List<Long> epochs = records.truncatedEpochs();
            gapBuilds.truncating();
            // before the queues: what a build that runs reads from now on is refused
            builds.truncate();
            pathIndexes.truncate();
            List<ShardQueue.Barrier> barriers = queues.truncating();
            if (!truncation.isDone())
            {
                queues.failTruncate("an earlier truncate still runs");
                return;
            }
            if (!Truncates.FREE.tryAcquire(1))
            {
                queues.failTruncate("the " + Truncates.THREADS + " threads for truncates are all taken");
                return;
            }
            try
            {
                truncation = Truncates.submit(() -> {
                    synchronized (changeLock)
                    {
                        long recorded = sstables.truncating();
                        // after its record, which has the ranges of the sstables no longer referenced
                        long before = sstables.nextSequence();
                        long marks = unrecorded.marks();
                        // a start whose journal lacks that record then takes the shards for newer than it
                        queues.truncate(barriers, timeout, unit, journal.bootCounter(),
                                        Math.max(journal.durableSequence(), recorded));
                        // no shard has a document of them; one that failed stays so until the node restarts
                        if (queues.failure() == null)
                        {
                            records.retire(epochs);
                            sstables.emptied(before);
                            unrecorded.clear(marks);
                            gapBuilds.truncated();
                        }
                    }
                    return null;
                });
                if (truncation.await(timeout, unit))
                    queues.failTruncate("it failed");
                else
                    queues.failTruncate("it still ran after " + unit.toMillis(timeout) + " ms");
            }
            catch (InterruptedException e)
            {
                Thread.currentThread().interrupt();
                queues.failTruncate("it was interrupted");
            }
            catch (Throwable t)
            {
                // as when no thread can be created: the queues give no entry until their shards are emptied or fail
                queues.failTruncate("it could not start: " + t);
                throw t;
            }
        }
    }

    /** The threads that empty shards for truncates, shared by the tables of the node, created with the first one. */
    static final class Truncates
    {
        /**
         * At most this many truncates empty shards at a time, those left behind by a stuck disk included, of which each
         * table has one at most.
         */
        static final int THREADS = 32;
        static final Semaphore FREE = Semaphore.newSemaphore(THREADS);
        private static final ExecutorPlus EXECUTOR = executorFactory().pooled("JsonIndexTruncate", THREADS);

        /**
         * Runs the task; the caller has taken a permit of {@link #FREE}, given back when the task ends.
         */
        static Future<?> submit(Callable<?> task)
        {
            boolean submitted = false;
            try
            {
                Future<?> future = EXECUTOR.submit(() -> {
                    try
                    {
                        return task.call();
                    }
                    catch (Throwable t)
                    {
                        logger.error("The shards of a JSON index were not emptied for a truncate", t);
                        throw t;
                    }
                    finally
                    {
                        FREE.release(1);
                    }
                });
                submitted = true;
                return future;
            }
            finally
            {
                if (!submitted)
                    FREE.release(1);
            }
        }
    }

    /** The threads that close the shards of dropped indexes, created with the first drop. */
    private static final class Closer
    {
        static final ExecutorPlus EXECUTOR = executorFactory().pooled("JsonIndexCloser", threads());

        /** A few closes held by a stuck disk do not hold the next ones; more than that do, until it answers. */
        private static int threads()
        {
            return Directories.dataDirectories.getAllDirectories().size() + 1;
        }
    }

    private static Throwable closeShards(List<IndexShard> shards,
                                         List<Path> directories,
                                         NodeShards node,
                                         @Nullable Throwable failure)
    {
        for (int i = 0; i < shards.size(); i++)
        {
            failure = Throwables.close(failure, shards.get(i));
            node.closed(directories.get(i));
        }
        return failure;
    }

    /**
     * Deletes the files of the index with this nonce in every data directory of the table, those that take no new
     * file included, and the directory of the JSON indexes of the table where it is left empty.
     *
     * @return the directories of the index, which no longer exist
     */
    static List<Path> deleteFiles(ColumnFamilyStore table, String nonce) throws IOException
    {
        List<Path> indexDirectories = indexDirectories(table, nonce);
        Throwables.maybeFail(deleteFiles(indexDirectories, null), IOException.class);
        return indexDirectories;
    }

    private static List<Path> indexDirectories(ColumnFamilyStore table, String nonce)
    {
        List<Path> indexDirectories = new ArrayList<>();
        Directories.DataDirectory[] all = Directories.dataDirectories.getDataDirectoriesFor(table.metadata());
        for (Directories.DataDirectory dataDirectory : all)
        {
            Path tableDirectory = ShardPaths.tableDirectory(table.getDirectories(), dataDirectory);
            indexDirectories.add(ShardPaths.indexDirectory(tableDirectory, nonce));
        }
        return indexDirectories;
    }

    /** @return whether a data directory of the table has files of the index */
    static boolean hasFiles(ColumnFamilyStore table, String nonce)
    {
        for (Path directory : indexDirectories(table, nonce))
        {
            if (Files.exists(directory))
                return true;
        }
        return false;
    }

    private static Throwable deleteFiles(List<Path> indexDirectories, @Nullable Throwable failure)
    {
        for (Path directory : indexDirectories)
        {
            try
            {
                if (Files.exists(directory))
                {
                    logger.info("Deleting the files of the JSON index in {}", directory);
                    PathUtils.deleteRecursive(directory);
                }
                Path jsonIndexes = directory.getParent();
                Lock lock = JSON_INDEXES_LOCKS.get(jsonIndexes);
                lock.lock();
                try
                {
                    // an index created meanwhile has its files there
                    Files.delete(jsonIndexes);
                }
                finally
                {
                    lock.unlock();
                }
            }
            catch (NoSuchFileException | DirectoryNotEmptyException e)
            {
                // nothing to delete, or another index has files there
            }
            catch (Throwable t)
            {
                failure = Throwables.merge(failure, t);
            }
        }
        return failure;
    }

    @Override
    public List<IndexShard> shards()
    {
        return shards;
    }

    @Override
    public List<DirectoryViews> views()
    {
        return views;
    }

    /** @return what the queries find. What a test sets there lasts until the pending rows change. */
    @VisibleForTesting
    public UnbuiltRanges reported()
    {
        return sstables.reported();
    }

    @Override
    public UnbuiltTokens unbuilt()
    {
        return sstables.reported().tokens();
    }

    /**
     * @return whether ranges are reported that no build is to read, as those of a stream or an import that failed once
     * the table had its sstables
     */
    public boolean hasRangesWithoutABuild()
    {
        return builds.isIdle() && sstables.isAnyReportedInTheTable();
    }

    @Override
    public int unindexedRanges()
    {
        return unbuilt().notIndexed().intervals().size();
    }

    @Override
    public int incompleteRanges()
    {
        return unbuilt().incomplete().intervals().size();
    }

    @Override
    public WrittenKeys writtenSinceRefresh(IndexShard shard)
    {
        for (ShardQueue queue : queues.queues())
        {
            if (queue.shard() == shard)
                return queue::isWrittenSinceRefresh;
        }
        // it is not open any more
        return (key, token) -> false;
    }

    @VisibleForTesting
    public TableQueues queues()
    {
        return queues;
    }

    public TableBuilds builds()
    {
        return builds;
    }

    /** @return what the builds of the path indexes of the table do */
    public BuildProgress pathBuilds()
    {
        return pathIndexes.progress();
    }

    GapBuilds gapBuilds()
    {
        return gapBuilds;
    }

    /** @return why the queries of some slices are refused after dropped writes and what ends it, null when none is */
    @Nullable
    public String lossesReason()
    {
        return gapBuilds.reason();
    }

    PathIndexes pathIndexes()
    {
        return pathIndexes;
    }

    /**
     * Takes the sort paths and the path indexes of the schema, which may have changed.
     *
     * @param view of this index
     */
    void updatePathIndexes(IndexView view, TableMetadata table)
    {
        documents = view.documentSettings(table);
        pathIndexes.update(documents, view.keptSortPaths(table).size(), view.pathIndexes(table));
    }

    /** @return the journal of the index */
    IndexJournal journal()
    {
        return journal;
    }

    public TableFlushes flushes()
    {
        return flushes;
    }

    /** @return the nonce that names the directories of the shards; the schema may say another one since */
    public String nonce()
    {
        return nonce;
    }

    @VisibleForTesting
    public List<Path> indexDirectories()
    {
        return indexDirectories;
    }

    @VisibleForTesting
    public TableEngineSettings settings()
    {
        return settings;
    }

    @Override
    public DocumentSettings documentSettings()
    {
        return documents;
    }

    @Override
    public int queueUsedPercent()
    {
        return queues.spaceFill();
    }

    @Override
    public int pressure()
    {
        return queues.reportedPressure();
    }

    @Override
    public long admissionClosedMillis()
    {
        return TimeUnit.NANOSECONDS.toMillis(queues.admissionClosedNanos());
    }

    @Override
    public long refreshLagMillis()
    {
        return TimeUnit.NANOSECONDS.toMillis(queues.refreshLagNanos());
    }

    @Override
    public long droppedEntries()
    {
        return queues.droppedEntries();
    }

    @Override
    public long droppedOverCeiling()
    {
        return queues.droppedOverCeiling();
    }

    @Override
    public int shardsWithGaps()
    {
        return (int) sum(queue -> queue.hasGaps() ? 1 : 0);
    }

    @Override
    public int slicesBeingHealed()
    {
        return gapBuilds.slices();
    }

    @Override
    public long gapFlushes()
    {
        return gapBuilds.flushes();
    }

    @Override
    public long expiredFlushWaits()
    {
        return flushes.expiredWaits();
    }

    @Override
    public long rejectedDocuments()
    {
        return sum(ShardQueue::rejectedDocuments);
    }

    @Override
    public long failedReads()
    {
        return sum(ShardQueue::failedReads);
    }

    @Override
    public int failedShards()
    {
        return (int) sum(queue -> queue.hasFailed() ? 1 : 0);
    }

    @Override
    public long failedBuilds()
    {
        return builds.failures() + pathIndexes.failedBuilds();
    }

    @Override
    public long readsInReducedMode()
    {
        return settings.readsInReducedMode();
    }

    @Override
    public long patternTermsRead()
    {
        return settings.patternTermsRead();
    }

    @Override
    public long vectorQueue()
    {
        return sumOfStores(VectorStore::queued);
    }

    @Override
    public long vectorDeadPercent()
    {
        long stored = sumOfStores(VectorStore::storedVectors);
        return stored == 0 ? 0 : 100 * (stored - sumOfStores(VectorStore::liveVectors)) / stored;
    }

    @Override
    public long vectorRecentBytes()
    {
        return sumOfStores(VectorStore::recentBytes);
    }

    @Override
    public long vectorNativeBytes()
    {
        return sumOfStores(VectorStore::nativeBytes);
    }

    @Override
    public long vectorFreezes()
    {
        return sumOfStores(VectorStore::freezes);
    }

    @Override
    public long vectorFreezeMillis()
    {
        return TimeUnit.NANOSECONDS.toMillis(sumOfStores(VectorStore::freezeNanos));
    }

    @Override
    public long vectorWaitMillis()
    {
        return TimeUnit.NANOSECONDS.toMillis(sum(ShardQueue::waitedForVectorsNanos));
    }

    @Override
    public long failedVectorStores()
    {
        return sumOfStores(store -> store.hasFailed() ? 1 : 0);
    }

    /** Those that the views of the data directories publish. */
    private long sumOfStores(ToLongFunction<VectorStore> value)
    {
        long sum = 0;
        for (DirectoryViews directory : views)
        {
            for (VectorStore store : directory.stores())
                sum += value.applyAsLong(store);
        }
        return sum;
    }

    private long sum(ToLongFunction<ShardQueue> value)
    {
        long sum = 0;
        for (ShardQueue queue : queues.queues())
            sum += value.applyAsLong(queue);
        return sum;
    }
}
