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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.function.Consumer;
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
import org.apache.cassandra.index.json.builds.TableBuilds;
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
import org.apache.cassandra.index.json.shard.IndexShard;
import org.apache.cassandra.index.json.shard.NodeShards;
import org.apache.cassandra.index.json.shard.ShardCommitData;
import org.apache.cassandra.index.json.shard.ShardPaths;
import org.apache.cassandra.index.json.shard.ShardSlices;
import org.apache.cassandra.index.json.shard.TableEngineSettings;
import org.apache.cassandra.index.json.write.IndexWrites;
import org.apache.cassandra.index.json.write.IndexerPool;
import org.apache.cassandra.index.json.write.NodeFlushes;
import org.apache.cassandra.index.json.write.RefreshScheduler;
import org.apache.cassandra.index.json.write.ShardQueue;
import org.apache.cassandra.index.json.write.TableFlushes;
import org.apache.cassandra.index.json.write.TableQueues;
import org.apache.cassandra.io.sstable.SSTableId;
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
 * of the table and what the builds read (see {@link SSTableRecords}). Nothing reads it at a start yet: the next opening
 * deletes the files of the index, its journal included, and starts again from empty shards. A startup that opens the
 * shards a journal names must not delete them.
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
    private final List<Path> indexDirectories;
    private final IndexJournal journal;
    private final TableQueues queues;
    private final RefreshScheduler.Refreshes refreshes;
    private final TableFlushes flushes;
    private final FlushRecords records;
    private final SSTableRecords sstables;
    private final Unrecorded unrecorded;
    private final TableBuilds builds;
    private final PathIndexes pathIndexes;
    private final TableEngineSettings settings;
    private volatile DocumentSettings documents;
    private final NodeShards node;
    private final IndexWrites writes;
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
                       List<Path> indexDirectories,
                       IndexJournal journal,
                       TableQueues queues,
                       RefreshScheduler.Refreshes refreshes,
                       TableFlushes flushes,
                       FlushRecords records,
                       SSTableRecords sstables,
                       Unrecorded unrecorded,
                       TableBuilds builds,
                       PathIndexes pathIndexes,
                       TableEngineSettings settings,
                       DocumentSettings documents,
                       NodeShards node,
                       IndexWrites writes)
    {
        this.table = table;
        this.nonce = nonce;
        // read by the threads of the reads
        this.shards = List.copyOf(shards);
        this.shardDirectories = shardDirectories;
        this.indexDirectories = indexDirectories;
        this.journal = journal;
        this.queues = queues;
        this.refreshes = refreshes;
        this.flushes = flushes;
        this.records = records;
        this.sstables = sstables;
        this.unrecorded = unrecorded;
        this.builds = builds;
        this.pathIndexes = pathIndexes;
        this.settings = settings;
        this.documents = documents;
        this.node = node;
        this.writes = writes;
    }

    /**
     * Creates the shards and the journal of the document index in the data directories of the table, opens the queues
     * of the shards and the writes of the index, and starts their refreshes and their flushes. No write is queued
     * before the journal durably names the shards. Files of the index left by an earlier start are deleted first.
     * <p>
     * A failure leaves nothing open and deletes what was created.
     *
     * @param view of a document index, whose options can be read
     * @param writes of the index, which queue nothing yet
     * @param failed told once, with the reason, when a shard fails or a write is dropped without being indexed
     * @param buildEnded told when a build ends
     * @param pathBuildEnded told when a build of path indexes ends
     * @param journalChanged told when {@link #journalFailure} or {@link #unrecordedChange} changes, by a thread that
     * must not wait nor take a lock
     */
    static LiveShards open(ColumnFamilyStore table,
                           IndexView view,
                           IndexWrites writes,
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
        // the journal that is left does not describe what the shards hold: see above
        List<Path> indexDirectories = deleteFiles(table, nonce);
        int perDirectory = ShardSlices.initialCountPerDirectory(pool.threads(), dataDirectories.size());
        List<ShardSlices.Planned> planned = ShardSlices.plan(boundaries, partitioner, perDirectory);

        TableEngineSettings settings = new TableEngineSettings(name, node.settings(), node::openShards);
        ShardEngine.Factory factory = new LuceneShards(settings, pool, node.merges());
        List<SortPath> sortPaths = view.keptSortPaths(table.metadata());
        Map<String, String> pathIndexesOfTable = view.sortPathIndexes(table.metadata());
        DocumentSettings documents = view.documentSettings(table.metadata());
        List<DedicatedPath> declared = new ArrayList<>();
        for (String path : options.dedicatedPaths().escaped())
            declared.add(new DedicatedPath(path, true, false));
        for (SortPath path : sortPaths)
            declared.add(new DedicatedPath(path.path(), true, false));
        int maxPaths = options.number(IndexOptions.MAX_PATHS);

        List<IndexShard> shards = new ArrayList<>(planned.size());
        List<Path> shardDirectories = new ArrayList<>(planned.size());
        List<ShardQueue> shardQueues = new ArrayList<>(planned.size());
        List<Shard> recorded = new ArrayList<>(planned.size());
        IndexJournal journal = null;
        TableQueues queues = null;
        RefreshScheduler.Refreshes refreshes = null;
        TableFlushes flushes = null;
        FlushRecords records = null;
        SSTableRecords sstables = null;
        Unrecorded unrecorded = new Unrecorded(journalChanged);
        try
        {
            for (int id = 0; id < planned.size(); id++)
            {
                ShardSlices.Planned shard = planned.get(id);
                Directories.DataDirectory dataDirectory = dataDirectories.get(shard.directory());
                Path tableDirectory = ShardPaths.tableDirectory(table.getDirectories(), dataDirectory);
                Path directory = ShardPaths.shardDirectory(tableDirectory, nonce, IndexJournal.FIRST_GENERATION, id);
                int splitFactor = ThreadLocalRandom.current().nextInt(MIN_SPLIT_FACTOR, MAX_SPLIT_FACTOR + 1);
                // the role sets how the shard merges and what its queue takes: as a shard that answers, which it does
                // once the builds have read the table; the journal, which says what a restart has to build, has its
                // generation as BUILDING
                ShardCommitData first = new ShardCommitData(nonce, FormatVersion.V1_0, IndexJournal.FIRST_GENERATION,
                                                            pathIndexesOfTable, id, List.of(), ShardRole.SERVING,
                                                            shard.slice(), splitFactor, declared,
                                                            IndexJournal.FIRST_BOOT, 0);
                Path data = dataDirectory.location.toPath();
                // counted before it opens, so that its engine takes its share of the buffer space from the start
                node.opened(directory, data);
                IndexShard created;
                try
                {
                    created = createShardUnderLock(factory,
                                                   ShardPaths.indexDirectory(tableDirectory, nonce).getParent(),
                                                   directory, first, partitioner, maxPaths);
                }
                catch (Throwable t)
                {
                    node.closed(directory);
                    throw t;
                }
                shards.add(created);
                shardDirectories.add(directory);
                // as its commits say; one recorded as being built would be a target of its own in the pending set
                recorded.add(new Shard(id, IndexJournal.FIRST_GENERATION, shard.slice(), data.toString(), splitFactor,
                                       LuceneShards.version(), CodedValue.of(Shard.State.SERVING), List.of(), null,
                                       false, 0));
                shardQueues.add(new ShardQueue(pool, created, documents, directory, data, view.limits(),
                                               sortPaths.size()));
            }
            journal = IndexJournal.create(table, view, dataDirectories, recorded, journalChanged);
            queues = TableQueues.of(table, view, pool, journal.bootCounter(), writes.metrics());
            queues.open(shardQueues, partitioner);
            flushes = new TableFlushes(queues, NodeFlushes.node(), journal.bootCounter(), journal::durableSequence);
            records = new FlushRecords(name, journal.journal(), queues, flushes, unrecorded);
            // before the first write, which a shard may drop
            queues.listenToGaps(records);
            sstables = new SSTableRecords(table, journal.journal(), unrecorded);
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
            failure = closeShards(shards, shardDirectories, node, failure);
            if (journal != null)
                journal.close(IndexJournal.MIN_CLOSE_NANOS, false);
            failure = deleteFiles(indexDirectories, failure);
            Throwables.maybeFail(failure, IOException.class);
        }
        logger.info("JSON index {} on {} opened {} shards in {}", view.metadata().name, name, shards.size(),
                    indexDirectories);
        return new LiveShards(name, nonce, shards, shardDirectories, indexDirectories, journal, queues, refreshes,
                              flushes, records, sstables, unrecorded,
                              new TableBuilds(table, queues, view.column(), buildEnded, flushes, sstables, false),
                              new PathIndexes(table, queues, flushes, view.column(), pathIndexesOfTable,
                                              pathBuildEnded),
                              settings, documents, node, writes);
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
        Throwable failure = closeShards(shards, shardDirectories, node, null);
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
     * Starts no build, refresh, write, flush wait or commit from now on, and drops the queued entries; waits for
     * nothing.
     */
    private void stop()
    {
        builds.close();
        pathIndexes.close();
        refreshes.close(0, TimeUnit.NANOSECONDS);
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
        if (missed.isEmpty())
            return;
        Set<SSTableId> known = new HashSet<>();
        for (KnownSSTable sstable : journal.journal().read(JournalState::checkpoint).known())
            known.add(sstable.id());
        try (ColumnFamilyStore.RefViewFragment live =
                 table.selectAndReference(View.select(SSTableSet.CANONICAL,
                                                      sstable -> !known.contains(sstable.descriptor.id))))
        {
            records.listening(missed, live.sstables);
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
     * @return whether a build of the whole table would leave the index unable to answer: the shards may hold documents
     * that the table lacks, which a build does not remove, or lack what is not known
     */
    boolean needsEmptyShards()
    {
        return unrecorded.change() != null || sstables.hasRangesToCheck();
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
                        sstables.truncating();
                        // after its record, which has the ranges of the sstables no longer referenced
                        long before = sstables.begin();
                        long marks = unrecorded.marks();
                        queues.truncate(barriers, timeout, unit, journal.bootCounter(),
                                        journal.durableSequence());
                        // no shard has a document of them; an index that failed stays so until it is dropped
                        if (queues.failure() == null)
                        {
                            records.retire(epochs);
                            sstables.emptied(before);
                            unrecorded.clear(marks);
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
    public TokenIntervals notIndexed()
    {
        return builds.unbuilt().tokens();
    }

    @Override
    public TokenIntervals incomplete()
    {
        return builds.unbuilt().incomplete();
    }

    @Override
    public int unindexedRanges()
    {
        return notIndexed().intervals().size();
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
        pathIndexes.update(documents, view.keptSortPaths(table).size(), view.sortPathIndexes(table));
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
    public int shardsWithGaps()
    {
        return (int) sum(queue -> queue.hasGaps() ? 1 : 0);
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

    private long sum(ToLongFunction<ShardQueue> value)
    {
        long sum = 0;
        for (ShardQueue queue : queues.queues())
            sum += value.applyAsLong(queue);
        return sum;
    }
}
