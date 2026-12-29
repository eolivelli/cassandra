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
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Lists;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.json.JsonIndex;
import org.apache.cassandra.index.json.builds.TableBuilds;
import org.apache.cassandra.index.json.journal.Journal;
import org.apache.cassandra.index.json.journal.JournalRecord;
import org.apache.cassandra.index.json.journal.JournalState;
import org.apache.cassandra.index.json.journal.Settings;
import org.apache.cassandra.index.json.metrics.JsonIndexTableMetrics;
import org.apache.cassandra.index.json.read.IndexReads;
import org.apache.cassandra.index.json.read.RunningQueries;
import org.apache.cassandra.index.json.status.IndexStatus;
import org.apache.cassandra.index.json.write.IndexWrites;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.notifications.INotification;
import org.apache.cassandra.notifications.INotificationConsumer;
import org.apache.cassandra.notifications.MemtableDiscardedNotification;
import org.apache.cassandra.notifications.SSTableAddedNotification;
import org.apache.cassandra.notifications.SSTableListChangedNotification;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaChangeListener;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.ViewMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.FutureCombiner;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * The life of a JSON index on this node: its registration, the tasks that the index manager runs, and the check of
 * its table when the index opens, at each reload of the schema of the table and when a view of the table is created
 * or dropped. While the table breaks a rule the index reports a failure with the reason, and handles no write.
 * <p>
 * The document index opens its shards in its initialization task, which the index manager runs on a thread of its own,
 * after the schema is applied and at each start of the node, or, when another index had the documents, once a reload of
 * the schema gives them to it: from then on the writes that reach the node are queued for them (see
 * {@link LiveShards}). The rows that the table holds already, and the writes whose indexer ran before, are
 * built once the shards are open (see {@link TableBuilds}). A failure to open them leaves nothing open,
 * and the index reports it as the failure of its initialization. The flush task of each memtable commits the shards
 * (see {@link org.apache.cassandra.index.json.write.TableFlushes}), and the truncate task empties them. The shards are
 * closed by the invalidate task, at the drop of the index or of its table, which stops them and leaves the waits, the
 * close and the deletion of their files to a thread of its own, and by the unload task, which closes them and keeps
 * their files. When the node stops, {@link NodeShutdown} closes them in the same way.
 * <p>
 * The index reports itself built, and so queryable, only when its shards cover the table: once they are open, the
 * writes that took no indexer before have ended, which a scheduled poll checks, and the table then has no sstable and
 * no memtable with a row, or a build has read its rows; after a truncate, the same. The tokens of an sstable that the
 * table gets other than by a flush, as streaming and imports give, are reported by the reads until its rows are built,
 * as not indexed or, for a small repair or import, as incomplete (see {@link SSTableRecords}); a bootstrap, and one
 * that the journal cannot record, make the index building again instead. A shard that fails or a write dropped without
 * being indexed makes it failed. A change of the schema of the table keeps what the index reports, unless another index
 * gets the documents: the index then closes its shards and deletes their files as at a drop, as it takes no write from
 * then on, and opens again, empty, when a later change gives it the documents back.
 * <p>
 * An inert index, outside a running node, registers and does nothing else: it opens nothing, starts nothing, listens
 * to nothing, reports nothing and deletes nothing.
 */
public final class IndexLifecycle
{
    private static final Logger logger = LoggerFactory.getLogger(IndexLifecycle.class);

    /** The directory of the table that holds the files of its JSON indexes. */
    public static final String DIRECTORY = Directories.JSON_INDEX_SUBDIR;

    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    /** How often the opening looks at the writes that started before the shards opened. */
    private static final long WRITE_POLL_MILLIS = 10;

    /** How often an opening that waits for a close looks whether its index is dropped. */
    private static final long CLOSE_POLL_NANOS = TimeUnit.MILLISECONDS.toNanos(100);

    private final Index index;
    private final ColumnFamilyStore table;
    private final IndexStatus status;
    private final Supplier<IndexWrites> writes;
    private final Supplier<IndexReads> reads;
    private final boolean inert;
    private final ViewListener viewListener = new ViewListener();
    private final AtomicBoolean listening = new AtomicBoolean();
    /** Null while the index is not registered, and for an index that is not the document index of its table. */
    @Nullable
    private volatile JsonIndexTableMetrics metrics;
    private volatile IndexView view;
    /** Why the last initialization failed; only one that succeeds clears it. */
    @Nullable
    private String initializationFailure;
    /**
     * Guards the changes of {@link #shards} and {@link #shardsClosed}, held while they open and close. Taken before
     * the monitor of this object, never while it is held.
     */
    private final Object shardsLock = new Object();
    @Nullable
    private volatile LiveShards shards;
    /** Set by the drop or the unload: nothing opens afterwards. */
    private volatile boolean shardsClosed;
    /** Whether the node stops, and has closed the shards: the status stays the last one that the other nodes know. */
    private volatile boolean unloaded;
    /**
     * Whether a check has found that the writes that started before the shards opened, which took no indexer, have
     * ended. Guarded by this.
     */
    private boolean earlierWritesEnded;
    /** Held by a rebuild while it empties the shards. Taken before the lock of this. */
    private final Object rebuildLock = new Object();
    /** Completed once the shards that the last drop closed are closed and their files deleted. */
    private volatile Future<?> closing = ImmediateFuture.success(null);
    /**
     * Whether a check has looked for the rows that the shards miss, and asked for their build, since the shards opened
     * and since the last truncate. Guarded by this.
     */
    private boolean checked;
    /**
     * The truncates, rebuilds from empty shards and closes so far, each of which voids the checks that started before.
     * Guarded by this.
     */
    private long voids;
    /** Whether the shards hold every row of the table. Guarded by this. */
    private boolean covered;
    /** Why the shards miss documents, until they are emptied. Guarded by this. */
    @Nullable
    private String shardsFailure;
    /** Since when an operator has the reads refused, null while they are served. Guarded by this. */
    @Nullable
    private String readsDisabled;
    /** Held while a switch of the reads is recorded, which can wait for a disk. Taken before the lock of this. */
    private final Object readsSwitchLock = new Object();
    /** The role of the index at the end of its last initialization, null before. Guarded by this. */
    @Nullable
    private IndexView.Role initializedRole;
    /** Whether the index stopped being the document index while its shards opened. Guarded by this. */
    private boolean roleLostWhileOpening;
    private final INotificationConsumer sstables = this::handleNotification;
    /**
     * The sstables of a bootstrap, and of the streams and imports that are not recorded, whose transactions commit,
     * until the table has them, by transaction. The index waits for them from then on: a read may find them before the
     * notification that the table has them. One that fails once the table has its sstables tells nothing, so it leaves
     * the index building until a rebuild or a truncate. Guarded by this.
     */
    private final Map<TimeUUID, Set<Descriptor>> awaited = new HashMap<>();
    /**
     * The same for the others, whose tokens alone are reported until the build. A stream that fails once the table has
     * its sstables, as when their backup fails, tells nothing: its tokens stay reported until a rebuild or a truncate.
     * Guarded by this.
     */
    private final Map<TimeUUID, Set<Descriptor>> byRange = new HashMap<>();
    /** Completed when the last initialization task ends. */
    private volatile AsyncPromise<Void> initialization = new AsyncPromise<>();

    public IndexLifecycle(Index index,
                          ColumnFamilyStore table,
                          IndexMetadata metadata,
                          IndexStatus status,
                          Supplier<IndexWrites> writes,
                          Supplier<IndexReads> reads,
                          boolean inert)
    {
        this.index = index;
        this.table = table;
        this.status = status;
        this.writes = writes;
        this.reads = reads;
        this.inert = inert;
        this.view = IndexView.of(table.metadata(), metadata);
    }

    /**
     * @return whether the index is inert: outside a running node, or on a table opened without its sstables
     */
    public boolean isInert()
    {
        return inert;
    }

    /**
     * @return the index as the schema of its table says now
     */
    public IndexView view()
    {
        return view;
    }

    /** @see Index#getIndexMetadata() */
    public IndexMetadata getIndexMetadata()
    {
        return view.metadata();
    }

    /**
     * Registers the index and its group. A live index then reports building, and listens to the views of its table.
     *
     * @see Index#register(IndexRegistry)
     */
    public void register(IndexRegistry registry, Index.Group.Key groupKey, Supplier<Index.Group> group)
    {
        registry.registerIndex(index, groupKey, group);
        if (inert || registry != table.indexManager)
            return;

        if (view.role() == IndexView.Role.PATH && view.options().laterFeature() != null)
            logger.info("JSON index {} on {} is a path index, which this release does not support: it is registered " +
                        "as not queryable", view.metadata().name, table.metadata());
        status.building();
        if (listening.compareAndSet(false, true))
        {
            Schema.instance.registerListener(viewListener);
            createMetrics();
        }
    }

    /** Of a document index, once. The registration, the reload and the drop, which releases them, never overlap. */
    private void createMetrics()
    {
        if (metrics == null && view.handlesDocuments())
            metrics = new JsonIndexTableMetrics(table.getKeyspaceName(), table.getTableName(),
                                                writes.get().metrics(), reads.get().metrics(), this::shards);
    }

    /** @see Index#unregister(IndexRegistry) */
    public void unregister(IndexRegistry registry, Index.Group.Key groupKey)
    {
        stopListening();
        registry.unregisterIndex(index, groupKey);
    }

    /**
     * Checks the table and opens the shards of a document index, and reports the index as failed if either fails. The
     * shards that the last stop of the node left are opened by this call, on the thread that opens the table.
     *
     * @see Index#getInitializationTask()
     */
    @Nullable
    public Callable<?> getInitializationTask()
    {
        if (inert)
            return null;
        AsyncPromise<Void> done = new AsyncPromise<>();
        initialization = done;
        boolean isStart = isStart();
        // before the replay of the commit log, which goes on with the documents that the shards hold
        Callable<Opening> open = isStart ? openedNow() : () -> openShards(false);
        return () -> {
            boolean checking;
            try
            {
                checkTable();
                Opening opening = open.call();
                checking = opening != null && askForBuilds(opening, done);
            }
            catch (Throwable t)
            {
                initialized("The initialization of the index failed: " + t);
                done.tryFailure(t);
                throw t;
            }
            initialized(null);
            if (!checking)
                done.trySuccess(null);
            return null;
        };
    }

    /**
     * @return completed when the last initialization task has ended, and the check of the writes that started before
     * the shards it opened has decided
     */
    @VisibleForTesting
    public Future<Void> initialization()
    {
        return initialization;
    }

    /** @return gives what this call opened, or fails as it did */
    private Callable<Opening> openedNow()
    {
        try
        {
            Opening opening = openShards(true);
            return () -> opening;
        }
        catch (Exception | Error e)
        {
            return () -> { throw e; };
        }
    }

    /**
     * Opens the shards of the document index, once, also while the table breaks a rule, which a change of the table
     * may fix.
     *
     * @param isStart see {@link #isStart()}
     * @return null when they do not open, as those of an index that is dropped
     */
    @Nullable
    private Opening openShards(boolean isStart) throws IOException, InterruptedException
    {
        while (true)
        {
            // without the lock, which the close of the shards that this index had before takes
            if (!awaitCloses(List.of(closing)))
                return null;
            Opening opening;
            synchronized (shardsLock)
            {
                if (!closing.isDone())
                    continue;
                opening = openUnderLock(isStart);
            }
            if (opening != null)
                recordReadsDisabledBefore(opening.shards);
            return opening;
        }
    }

    /** As {@link #openShards}, with the lock of the shards held. */
    @Nullable
    private Opening openUnderLock(boolean isStart) throws IOException, InterruptedException
    {
        synchronized (shardsLock)
        {
            if (shardsClosed || shards != null)
                return null;
            IndexView current = initializedView();
            if (!current.handlesDocuments())
                return null;
            LiveShards opened;
            long voids;
            try
            {
                if (!NodeShutdown.opening(this) || !awaitEarlierCloses(current.nonce()))
                    return null;
                // before the writes are queued: a truncate that comes before the shards are published finds none
                voids = voids();
                opened = LiveShards.open(table, current, writes.get(), isStart, this::shardsToldFailed,
                                         this::reportCoverage, this::reportPathIndexes, this::journalChanged);
                if (!publish(opened))
                {
                    opened.close(closeTimeoutMillis(), TimeUnit.MILLISECONDS, hasLostRoleWhileOpening());
                    return null;
                }
            }
            finally
            {
                if (shards == null)
                    NodeShutdown.closed(this);
            }
            return new Opening(opened, voids);
        }
    }

    /** Shards that opened, and the truncates seen before. */
    private static final class Opening
    {
        private final LiveShards shards;
        private final long voids;

        private Opening(LiveShards shards, long voids)
        {
            this.shards = shards;
            this.voids = voids;
        }
    }

    /**
     * Asks for the builds of what the shards lack.
     *
     * @param checked completed when the index is known to lack nothing else
     * @return whether that check started: not when the shards closed meanwhile
     */
    private boolean askForBuilds(Opening opening, AsyncPromise<Void> checked)
    {
        synchronized (shardsLock)
        {
            LiveShards opened = opening.shards;
            long voids = opening.voids;
            if (shardsClosed || shards != opened)
                return false;
            if (opened.isResumed())
            {
                // no write came before the index listened to the table; it reads files, so without the lock
                opened.buildPending(table);
                resumed();
                startBuilds(opened);
                checked.trySuccess(null);
                return true;
            }
            startBuilds(opened);
            opened.listening(table);
            if (voids == voids())
                // at once: a row written after the opening is queued, but the look at the table takes it for missed
                new WritesCheck(opened, voids, checked).run();
            else
                // a truncate that found no shards to empty
                truncateOrVoid(opened, voidChecks(), checked);
            return true;
        }
    }

    /**
     * @return whether the node starts with files of the index: its table is being opened, so no write has reached it.
     * An index that comes to an open table while the node joins is not such a one.
     */
    @VisibleForTesting
    boolean isStart()
    {
        return !StorageService.instance.isDaemonSetupCompleted()
               && view.handlesDocuments()
               && !table.keyspace.hasColumnFamilyStore(table.metadata().id)
               && LiveShards.hasFiles(table, view.nonce());
    }

    /** The shards are those of the last start: they lack what their journal says, and no write is under way. */
    private synchronized void resumed()
    {
        earlierWritesEnded = true;
        checked = true;
        reportCoverage();
    }

    /**
     * Starts the builds asked for, once the node has replayed its commit log and joined: what they would read before is
     * not whole. Until then the index refuses what waits for them.
     */
    private void startBuilds(LiveShards opened)
    {
        if (shards != opened)
            return;
        if (StorageService.instance.isDaemonSetupCompleted() || !opened.areBuildsHeld())
            opened.startBuilds();
        else
            ScheduledExecutors.optionalTasks.schedule(() -> startBuilds(opened), WRITE_POLL_MILLIS,
                                                      TimeUnit.MILLISECONDS);
    }

    /**
     * Waits for the closes of dropped indexes with the same nonce, which delete the files where the shards open, for
     * twice {@code flush_wait_timeout}: a close waits once that long for what its shards do.
     *
     * @return false when a drop or an unload came before the end of the wait, which it ends
     * @throws IOException when a close still runs after that time, as when the disk holds it
     */
    private boolean awaitEarlierCloses(String nonce) throws IOException, InterruptedException
    {
        List<Future<?>> closes;
        synchronized (this)
        {
            // the close of this index waits for its opening, and starts only after this is set
            if (shardsClosed)
                return false;
            closes = LiveShards.closes(table, nonce);
        }
        return awaitCloses(closes);
    }

    /** As {@link #awaitEarlierCloses}, for these closes. */
    private boolean awaitCloses(List<Future<?>> closes) throws IOException, InterruptedException
    {
        long timeout = 2 * closeTimeoutMillis();
        long deadline = nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeout);
        for (Future<?> close : closes)
        {
            while (!close.await(Math.min(CLOSE_POLL_NANOS, Math.max(0, deadline - nanoTime())), TimeUnit.NANOSECONDS))
            {
                if (shardsClosed)
                    return false;
                if (deadline - nanoTime() <= 0)
                    throw new IOException("After " + timeout + " ms this node still closes the index " +
                                          view.metadata().name + " that was dropped before, with the same files: " +
                                          "restart this node once its disks answer, or drop the index and create it " +
                                          "again");
            }
        }
        return !shardsClosed;
    }

    /**
     * @return false when a drop, an unload, the shutdown of the node or the loss of the documents to another index
     * came while the shards opened: they are not published
     */
    private synchronized boolean publish(LiveShards opened)
    {
        if (shardsClosed || NodeShutdown.isStopping())
            return false;
        if (roleLostWhileOpening)
        {
            missesWrites(opened);
            return false;
        }
        // before a read can find the shards
        if (settingsOf(opened).areReadsDisabled())
            refuseReads("before the index opened at " + now());
        // subscribed before the check, so that an sstable is seen by one of them
        shards = opened;
        // the schema may have changed since the shards started to open
        if (view.handlesDocuments())
            opened.updatePathIndexes(view, table.metadata());
        table.getTracker().subscribe(sstables);
        return true;
    }

    /**
     * Decides whether the shards cover the table once the writes of the node that started before they opened have
     * ended: those took no indexer, and have then put their rows in the memtables. A scheduled poll looks at a barrier
     * of the writes, so that the opening holds no thread meanwhile: a write held longer than
     * {@code write_request_timeout} is logged, and only delays the decision.
     */
    private final class WritesCheck implements Runnable
    {
        private final LiveShards opened;
        /** The {@link IndexLifecycle#voids} before the check. */
        private final long voids;
        private final AsyncPromise<Void> checked;
        private final OpOrder.Barrier barrier = Keyspace.writeOrder.newBarrier();
        private long deadline;

        WritesCheck(LiveShards opened, long voids, AsyncPromise<Void> checked)
        {
            this.opened = opened;
            this.voids = voids;
            this.checked = checked;
            barrier.issue();
            deadline = nanoTime() + DatabaseDescriptor.getWriteRpcTimeout(TimeUnit.NANOSECONDS);
        }

        private void schedule()
        {
            ScheduledExecutors.optionalTasks.schedule(this, WRITE_POLL_MILLIS, TimeUnit.MILLISECONDS);
        }

        @Override
        public void run()
        {
            try
            {
                if (shards != opened)
                {
                    ended();
                    return;
                }
                if (checkWritesWithoutIndexer(barrier))
                {
                    earlierWritesEnded(opened, voids, opened.sstableRecords().look(), holdsNoRow(table));
                    ended();
                    return;
                }
                if (nanoTime() - deadline >= 0)
                    noSpamLogger.warn("JSON index {} on {} stays building for now: writes that started before its " +
                                      "shards opened still run", view.metadata().name, table.metadata());
                schedule();
            }
            catch (Throwable t)
            {
                noSpamLogger.error("The check of the writes that started before the shards of JSON index {} on {} " +
                                   "opened failed, and is tried again: the index stays building until then",
                                   view.metadata().name, table.metadata(), t);
                schedule();
            }
        }

        private void ended()
        {
            checked.trySuccess(null);
        }
    }

    /**
     * @return whether the writes before the barrier have ended
     */
    private static boolean checkWritesWithoutIndexer(OpOrder.Barrier barrier)
    {
        return barrier.allPriorOpsAreFinished();
    }

    /**
     * @return whether the table has no sstable and no memtable, live or flushing, with a row
     */
    private static boolean holdsNoRow(ColumnFamilyStore table)
    {
        View data = table.getTracker().getView();
        if (!data.liveSSTables().isEmpty())
            return false;
        for (Memtable memtable : data.getAllMemtables())
        {
            if (!memtable.isClean())
                return false;
        }
        return true;
    }

    /** @return the view that the initialization goes by: a reload that changes it later sees the role set here */
    private synchronized IndexView initializedView()
    {
        initializedRole = view.role();
        roleLostWhileOpening = false;
        return view;
    }

    private synchronized long voids()
    {
        return voids;
    }

    /**
     * What a check that runs now finds does not count: a truncate drops queued writes whose rows may stay in the table.
     *
     * @return what a check made after the truncate starts from
     */
    private synchronized long voidChecks()
    {
        checked = false;
        awaited.clear();
        return ++voids;
    }

    private synchronized void earlierWritesEnded(LiveShards open, long voids, long looked, boolean holdsNoRow)
    {
        earlierWritesEnded = true;
        checked(open, voids, looked, holdsNoRow);
    }

    private synchronized boolean haveEarlierWritesEnded()
    {
        return earlierWritesEnded;
    }

    /**
     * Reports what a check of the rows of the table found, unless something voided it since: the shards cover a table
     * without a row, and a build of the table is asked for otherwise.
     *
     * @param open the shards when the check started
     * @param voids before the check
     * @param looked given by {@link SSTableRecords#look} before the look at the table
     */
    private synchronized void checked(LiveShards open, long voids, long looked, boolean holdsNoRow)
    {
        // what failed shards miss is not in the table: no build ends what their journal says of it
        if (voids != this.voids || shards != open || open.queues().failure() != null)
            return;
        endFailure();
        if (holdsNoRow)
        {
            open.sstableRecords().tableIsEmpty(looked);
        }
        else
        {
            open.builds().buildTable();
        }
        open.pathIndexes().buildMissing();
        checked = true;
        reportCoverage();
    }

    /**
     * Reports whether the shards hold every row of the table, but for those whose tokens the reads report, after a
     * check, an sstable added or the end of a build.
     */
    private synchronized void reportCoverage()
    {
        LiveShards open = shards;
        boolean covers = open != null && checked && shardsFailure == null && awaited.isEmpty()
                         && open.unrecordedChange() == null && open.builds().isDone();
        if (covers == covered)
            return;
        covered = covers;
        logger.info("JSON index {} on {} is {}", view.metadata().name, table.metadata(),
                    covers ? "built" : "building again: rows of the table are not indexed");
        reportStatus();
    }

    /**
     * Reports the status again, on a thread of its own: the journal tells it with its lock held.
     */
    private void journalChanged()
    {
        try
        {
            ScheduledExecutors.optionalTasks.execute(this::reportStatusAgain);
        }
        catch (RejectedExecutionException e)
        {
            logger.debug("The status of JSON index {} is not reported, the node stops", view.metadata().name, e);
        }
    }

    private synchronized void reportStatusAgain()
    {
        reportCoverage();
        reportStatus();
    }

    /**
     * Records the transaction, which waits for its record. For a stream or an import, keeps which sstables it adds and
     * whether the queries find their tokens in the reports, which the notification that the table has them does not
     * say: the index refuses every query until the others are built.
     *
     * @see Index.Group#onSSTablesCommitting
     */
    public void onSSTablesCommitting(TimeUUID transactionId,
                                     OperationType operation,
                                     @Nullable StreamOperation stream,
                                     Collection<SSTableReader> inputs,
                                     Collection<SSTableReader> outputs,
                                     @Nullable Memtable memtable)
    {
        LiveShards open = shards;
        // without shards nothing listens to the notification
        if (open == null)
            return;
        // not under the lock, for which the reads and the other transactions would wait
        if (memtable != null)
        {
            open.records().committing(transactionId, memtable, outputs);
            return;
        }
        boolean isRecorded = open.sstableRecords().committing(transactionId, operation, stream, inputs, outputs);
        if (!outputs.isEmpty())
            sstablesCommitting(open, transactionId, operation, stream, inputs, outputs, isRecorded);
    }

    private synchronized void sstablesCommitting(LiveShards open,
                                                 TimeUUID transactionId,
                                                 OperationType operation,
                                                 @Nullable StreamOperation stream,
                                                 Collection<SSTableReader> inputs,
                                                 Collection<SSTableReader> outputs,
                                                 boolean isRecorded)
    {
        // the next shards, if any, record what the table gets by themselves
        if (open != shards)
            return;
        // an import has no type of its own, and removes nothing
        if (stream != null || (operation == OperationType.UNKNOWN && inputs.isEmpty()))
        {
            // the reads find the tokens of what is recorded only
            boolean isReported = isRecorded && ReceivedSSTables.kindOf(stream).isReported();
            (isReported ? byRange : awaited).put(transactionId, descriptors(outputs));
        }
        reportCoverage();
    }

    /** @see Index.Group#onTransactionAborted(TimeUUID) */
    public synchronized void onTransactionAborted(TimeUUID transactionId)
    {
        LiveShards open = shards;
        if (open != null)
        {
            open.records().aborted(transactionId);
            open.sstableRecords().aborted(transactionId);
        }
        awaited.remove(transactionId);
        byRange.remove(transactionId);
        reportCoverage();
    }

    private static Set<Descriptor> descriptors(Iterable<SSTableReader> sstables)
    {
        Set<Descriptor> descriptors = new HashSet<>();
        for (SSTableReader sstable : sstables)
            descriptors.add(sstable.descriptor);
        return descriptors;
    }

    /**
     * Asks for the build of the rows of sstables that the table got other than by a flush. The index refuses its
     * queries until then, or only reports the tokens of those that {@link #sstablesCommitting} found reported.
     */
    private synchronized void sstablesAdded(SSTableAddedNotification notification)
    {
        Set<Descriptor> added = descriptors(notification.added);
        awaited.values().remove(added);
        boolean isReported = byRange.values().remove(added);
        LiveShards open = shards;
        if (open == null)
            return;
        List<SSTableReader> sstables = new ArrayList<>();
        for (SSTableReader sstable : notification.added)
            sstables.add(sstable);
        open.builds().buildSSTables(sstables, isReported ? TableBuilds.Coverage.BY_RANGE
                                                         : TableBuilds.Coverage.AWAITED);
        reportCoverage();
    }

    /**
     * Builds the rows of the table again, and goes on after a build that was stopped, also one of path indexes. When the
     * shards may hold documents that the table lacks, miss rows that the journal does not know of or have dropped
     * writes, they are emptied first, and the index refuses its queries until the build ends; they are not, and this
     * fails, while the journal cannot say so or when one of them has failed. That of a path index makes every document
     * of the table again.
     *
     * @return completed when they are built, or with the reason why they are not: also when they dropped writes again
     * during the build
     * @see Index#rebuild()
     */
    public Future<?> rebuild()
    {
        if (view.role() == IndexView.Role.PATH)
            return rebuildPathIndexes();
        // one that comes while another empties the shards finds them emptied, and does not end the build of the other,
        // unless a pending sstable that is too large to stay referenced was compacted during that build: its range is
        // to be checked again, so the shards are emptied again and the build of the other fails
        synchronized (rebuildLock)
        {
            return rebuildDocuments(shards);
        }
    }

    /** Guarded by {@link #rebuildLock}. */
    private Future<?> rebuildDocuments(@Nullable LiveShards open)
    {
        if (open == null || refusesRebuild(open) || !open.needsEmptyShards())
            return rebuild(open, false);
        if (open.journalFailure() != null || !open.recordEmptying(closeTimeoutMillis(), TimeUnit.MILLISECONDS))
        {
            String failure = open.journalFailure();
            return ImmediateFuture.failure(new IllegalStateException(
                "JSON index " + view.metadata().name + " on " + table.metadata() + " cannot be rebuilt: its journal " +
                "cannot record that its shards are emptied: " +
                (failure == null ? "a disk does not answer in time" : failure)));
        }
        long voids = voidChecks();
        reportCoverage();
        RunningQueries.node().end(table.metadata().id, "The JSON index is built again from empty shards");
        // not under the lock: it waits for the shards
        open.truncate(closeTimeoutMillis(), TimeUnit.MILLISECONDS);
        return rebuildEmptied(open, voids);
    }

    /** A shard that has failed is not emptied, and nothing ends the failure of the index. */
    private synchronized boolean refusesRebuild(LiveShards open)
    {
        if (!open.queues().hasFailedShard())
            return false;
        // not left to the next tick of the refreshes: this rebuild tells it
        shardsFailed(open.queues().failure());
        return true;
    }

    /** At once: the index must not be reported as built between the two. */
    private synchronized Future<?> rebuildEmptied(LiveShards open, long voids)
    {
        String failure = open.queues().failure();
        if (failure != null)
        {
            shardsFailed(failure);
            return rebuild(open, true);
        }
        if (voids != this.voids || shards != open)
            return ImmediateFuture.failure(new IllegalStateException(
                "A truncate, a drop or the close of the index ended the rebuild"));

        endFailure();
        checked = haveEarlierWritesEnded();
        // the check that ran was voided, and asks for a build of its own
        if (!checked)
            new WritesCheck(open, voids, new AsyncPromise<>()).schedule();
        return rebuild(open, true);
    }

    private synchronized Future<?> rebuild(@Nullable LiveShards open, boolean isEmptied)
    {
        if (open == null || shardsFailure != null)
            return ImmediateFuture.failure(new IllegalStateException(
                "JSON index " + view.metadata().name + " on " + table.metadata() + " cannot be rebuilt: " +
                (shardsFailure == null ? "it has no open shard" : shardsFailure)));
        // left by imports that failed, whose sstables may be in the table: the index waits for this build instead
        boolean missesRows = isEmptied || !awaited.isEmpty();
        awaited.clear();
        open.pathIndexes().retry();
        Future<?> rebuild = open.builds().rebuild(missesRows);
        reportCoverage();
        // no build reads a row for the documents of the writes that the table has lost
        return FutureCombiner.allOf(List.of(rebuild, open.refreshPlaceholders()))
                             .flatMap(ended -> missesNothing(open));
    }

    /** @return failed when the shards miss writes that they dropped during a rebuild */
    private Future<Void> missesNothing(LiveShards open)
    {
        String failure = open.queues().failure();
        return failure == null
               ? ImmediateFuture.success(null)
               : ImmediateFuture.failure(new IllegalStateException(
                   "JSON index " + view.metadata().name + " on " + table.metadata() + " failed again while it was " +
                   "rebuilt: " + failure));
    }

    private Future<?> rebuildPathIndexes()
    {
        if (view.failure() != null)
            return ImmediateFuture.failure(new IllegalStateException(
                "JSON index " + view.metadata().name + " on " + table.metadata() + " cannot be rebuilt: " +
                view.failure()));
        LiveShards open = documentShards();
        if (open == null)
            return ImmediateFuture.failure(new IllegalStateException(
                "JSON index " + view.metadata().name + " on " + table.metadata() + " cannot be rebuilt: the document " +
                "index of the table has no open shard"));
        return open.pathIndexes().rebuild();
    }

    /**
     * As {@link #shardsFailed}, with what the shards miss now: they may have been emptied, or one may have failed,
     * since the reason was read.
     */
    @VisibleForTesting
    synchronized void shardsToldFailed(String reason)
    {
        LiveShards open = shards;
        String failure = open == null ? reason : open.queues().failure();
        if (failure != null)
            shardsFailed(failure);
    }

    /**
     * The shards were emptied after they missed writes, and what the table holds is built. Guarded by this.
     */
    private void endFailure()
    {
        if (shardsFailure == null)
            return;
        logger.info("JSON index {} on {} was emptied and is built again. It had failed: {}", view.metadata().name,
                    table.metadata(), shardsFailure);
        shardsFailure = null;
        reportStatus();
    }

    /**
     * The shards miss documents: the index fails until {@link #rebuild} or a truncate empties the shards or, when one
     * of them failed, until the node restarts or the index is dropped.
     *
     * @param reason replaces an earlier one, as that a shard has failed comes after the writes that it dropped
     */
    private synchronized void shardsFailed(String reason)
    {
        // no check is voided: each looks for a failure at its end, and only what empties the shards ends one
        covered = false;
        shardsFailure = reason;
        reportStatus();
    }

    private void handleNotification(INotification notification, Object sender)
    {
        if (notification instanceof SSTableAddedNotification)
        {
            SSTableAddedNotification added = (SSTableAddedNotification) notification;
            LiveShards open = shards;
            if (open == null)
                return;
            List<SSTableReader> readers = Lists.newArrayList(added.added);
            if (added.memtable().isPresent())
                open.records().flushed(added.memtable().get(), readers);
            open.sstableRecords().added(readers, added.memtable().isPresent());
            if (!added.memtable().isPresent())
            {
                sstablesAdded(added);
                open.sstableRecords().handedOver(readers);
            }
        }
        else if (notification instanceof SSTableListChangedNotification)
        {
            LiveShards open = shards;
            if (open != null)
                open.sstableRecords().changed((SSTableListChangedNotification) notification);
        }
        else if (notification instanceof MemtableDiscardedNotification)
        {
            LiveShards open = shards;
            if (open != null)
                open.records().discarded(((MemtableDiscardedNotification) notification).memtable);
        }
    }

    /**
     * Refuses the reads of the index on this node, then ends those that run. The writes are indexed as before. In force
     * at once, also when it cannot be recorded and while no shard is open: those that open next refuse the reads too.
     *
     * @return whether it is recorded, and so survives a restart of the node. Otherwise a later checkpoint of the
     * journal, or the opening of the shards, may still record it.
     * @throws IllegalStateException when the index is not the document index of its table, or closed for good
     */
    public boolean disableReads()
    {
        synchronized (readsSwitchLock)
        {
            LiveShards open;
            synchronized (this)
            {
                if (shardsClosed || !view.handlesDocuments())
                    throw noShards();
                open = shards;
                refuseReads("since " + now());
                reportStatus();
            }
            return open != null && recordReadsDisabled(open);
        }
    }

    /**
     * Records in the journal of shards that have opened that the reads were disabled before.
     */
    private void recordReadsDisabledBefore(LiveShards opened)
    {
        synchronized (readsSwitchLock)
        {
            synchronized (this)
            {
                if (shards != opened || readsDisabled == null)
                    return;
            }
            if (!settingsOf(opened).areReadsDisabled())
                recordReadsDisabled(opened);
        }
    }

    /** Guarded by {@link #readsSwitchLock}. */
    private boolean recordReadsDisabled(LiveShards open)
    {
        try
        {
            return recordReadsDisabled(open, true) == Journal.SwitchResult.DURABLE;
        }
        catch (RuntimeException e)
        {
            logger.warn("That the reads of JSON index {} on {} are disabled is not recorded",
                        view.metadata().name, table.metadata(), e);
            return false;
        }
    }

    /**
     * Serves the reads of the index again.
     *
     * @throws IllegalStateException when no shard is open, or when it cannot be recorded: the reads stay disabled then
     */
    public void enableReads()
    {
        synchronized (readsSwitchLock)
        {
            LiveShards open;
            synchronized (this)
            {
                open = shards;
                if (open == null)
                    throw noShards();
            }
            if (settingsOf(open).areReadsDisabled()
                && recordReadsDisabled(open, false) != Journal.SwitchResult.DURABLE)
                throw new IllegalStateException("The journal of the index " + view.metadata().name + " cannot record " +
                                                "it: the reads stay disabled");
            synchronized (this)
            {
                // those that are open next go by their own journal
                if (shards != open)
                    return;
                acceptReads();
                reportStatus();
            }
        }
    }

    private IllegalStateException noShards()
    {
        return new IllegalStateException("The index " + view.metadata().name + " has no open shard on this node, and " +
                                         "serves no read: run the command again once it is open");
    }

    /** Guarded by {@link #readsSwitchLock}. */
    private static Journal.SwitchResult recordReadsDisabled(LiveShards open, boolean areDisabled)
    {
        Settings now = settingsOf(open);
        return open.journal().journal().writeSwitch(new JournalRecord.SettingsChange(
            new Settings(now.isDisabled(), areDisabled, now.areBuildsPaused(), now.overrides(), now.formatWritten())));
    }

    private static Settings settingsOf(LiveShards open)
    {
        return open.journal().journal().read(JournalState::settings);
    }

    /**
     * Guarded by this.
     *
     * @param when they were disabled, unless they are already
     */
    private void refuseReads(String when)
    {
        if (readsDisabled == null)
            readsDisabled = "reads disabled by an operator " + when;
        RunningQueries.node().refuse(table.metadata().id, readsDisabled);
    }

    private static Instant now()
    {
        return Instant.ofEpochMilli(currentTimeMillis());
    }

    /** Guarded by this. */
    private void acceptReads()
    {
        readsDisabled = null;
        RunningQueries.node().accept(table.metadata().id);
    }

    /**
     * @return the open shards, null when none is open
     */
    @Nullable
    public LiveShards shards()
    {
        return shards;
    }

    /**
     * Closes the shards, which no later initialization opens again, and deletes the files of a document index when
     * asked. The waits for what the shards still do are bounded by {@code flush_wait_timeout}. When the files are
     * deleted, as at a drop, only what stops the writes, the refreshes and the flushes runs here, which waits for
     * nothing and touches no file; the wait for an opening that runs, the other waits, the close and the deletion run
     * on a thread of their own (see {@link #closing}).
     */
    @VisibleForTesting
    public void closeShards(boolean deleteFiles) throws IOException
    {
        if (inert)
            return;
        LiveShards open = unpublish();
        IndexView current = view;
        if (!deleteFiles)
            closeUnpublished(open, current, false, closeTimeoutMillis());
        else if (open != null || (current.options() != null && current.options().isDocumentIndex()))
        {
            // the schema may have replaced the index by another one of the same name since the shards opened
            String nonce = open == null ? current.nonce() : open.nonce();
            closing = LiveShards.closeLater(table, nonce, open,
                                            () -> closeUnpublished(open, current, true, closeTimeoutMillis()));
        }
    }

    /**
     * Closes the shards and keeps their files, when the node stops.
     *
     * @param timeout for what the shards still do, which then fails
     */
    void unload(long timeout, TimeUnit unit) throws IOException
    {
        unloaded = true;
        closeUnpublished(unpublish(), view, false, unit.toMillis(timeout));
    }

    /**
     * Stops the builds of the open shards, which then miss rows until the next start of the node. Waits for nothing.
     */
    synchronized void stopBuilds()
    {
        LiveShards open = shards;
        if (open != null)
            open.stopBackground();
    }

    /**
     * Takes the shards from the index.
     *
     * @return the shards that were open, null when none was
     */
    @Nullable
    private synchronized LiveShards unpublish()
    {
        shardsClosed = true;
        return takeShards();
    }

    /** Guarded by this. */
    @Nullable
    private LiveShards takeShards()
    {
        NodeShutdown.closed(this);
        // also when none is open: the refusal is that of the table, which another index can serve
        if (readsDisabled != null)
            acceptReads();
        LiveShards open = shards;
        if (open == null)
            return null;
        table.getTracker().unsubscribe(sstables);
        awaited.clear();
        voids++;
        shards = null;
        covered = false;
        reportStatus();
        return open;
    }

    /**
     * Waits for the opening that runs, if any, which closes the shards it cannot publish.
     */
    private void closeUnpublished(@Nullable LiveShards open,
                                  IndexView current,
                                  boolean deleteFiles,
                                  long timeoutMillis) throws IOException
    {
        synchronized (shardsLock)
        {
            if (open != null)
                open.close(timeoutMillis, TimeUnit.MILLISECONDS, deleteFiles);
            else if (deleteFiles)
                LiveShards.deleteFiles(table, current.nonce());
        }
    }

    private static long closeTimeoutMillis()
    {
        return DatabaseDescriptor.getRawConfig().json_index.flush_wait_timeout.toMilliseconds();
    }

    /**
     * @return completed once the shards that the last drop closed are closed and their files deleted
     */
    @VisibleForTesting
    public Future<?> closing()
    {
        return closing;
    }

    /** @see Index#getMetadataReloadTask(IndexMetadata) */
    @Nullable
    public Callable<?> getMetadataReloadTask(IndexMetadata metadata)
    {
        if (inert)
        {
            view = IndexView.of(table.metadata(), metadata);
            return null;
        }
        return () -> {
            checkTable(metadata);
            createMetrics();
            // by the executor that initializes the indexes: the opening can wait, and this thread applies the schema
            if (becameDocumentIndex())
                table.indexManager.buildIndex(index);
            return null;
        };
    }

    /** @return whether the last initialization opened no shards as another index had the documents, which now has not */
    private synchronized boolean becameDocumentIndex()
    {
        return view.handlesDocuments() && shards == null && !shardsClosed
               && initializedRole != null && initializedRole != IndexView.Role.DOCUMENT;
    }

    /**
     * Computes the view of the index again from the schema, and reports building, or failed with the reason: the
     * failure of the last initialization, or else the rule that the table breaks.
     */
    @VisibleForTesting
    public void checkTable()
    {
        checkTable(view.metadata());
    }

    private synchronized boolean hasLostRoleWhileOpening()
    {
        return roleLostWhileOpening;
    }

    /**
     * Records that the shards lack writes from now on, for a start that finds their files: the node may stop before
     * they are deleted.
     */
    private void missesWrites(LiveShards open)
    {
        // no build that starts later ends the record
        open.stopBackground();
        SSTableRecords.recordUnknown(open.journal().journal(), table.getPartitioner());
    }

    /**
     * An index that stops being the document index queues no write from then on: its shards are closed and their files
     * deleted, as at a drop, and it opens again if it becomes the document index later.
     */
    private void checkTable(IndexMetadata metadata)
    {
        LiveShards lost;
        AsyncPromise<Void> closed = new AsyncPromise<>();
        synchronized (this)
        {
            IndexView current = IndexView.of(table.metadata(), metadata);
            boolean losesRole = view.handlesDocuments() && !current.handlesDocuments();
            if (losesRole && shards != null)
                // before the first write that is not queued
                missesWrites(shards);
            view = current;
            lost = losesRole ? loseRole() : null;
            if (lost != null)
                closing = closed;
            if (shards != null && view.handlesDocuments())
                shards.updatePathIndexes(view, table.metadata());
            reportStatus();
        }
        if (lost != null)
            closeLost(lost, closed);
    }

    /**
     * Guarded by this.
     *
     * @return the shards to close, null when none is open
     */
    @Nullable
    private LiveShards loseRole()
    {
        if (initializedRole != null)
            initializedRole = view.role();
        roleLostWhileOpening = true;
        LiveShards open = takeShards();
        // the document index has the names; this one takes them back with the documents
        if (metrics != null)
            metrics.release();
        metrics = null;
        // those that open next are other ones
        byRange.clear();
        earlierWritesEnded = false;
        checked = false;
        shardsFailure = null;
        return open;
    }

    private void closeLost(LiveShards lost, AsyncPromise<Void> closed)
    {
        logger.warn("JSON index {} on {} is not the document index any more: its files are deleted",
                    view.metadata().name, table.metadata());
        try
        {
            LiveShards.closeLater(table, lost.nonce(), lost,
                                  () -> closeUnpublished(lost, view, true, closeTimeoutMillis()))
                      .addListener(() -> closed.trySuccess(null));
        }
        catch (Throwable t)
        {
            closed.trySuccess(null);
            throw t;
        }
    }

    /**
     * Judges a status that any replica reports, this one or another: a built document index can be queried, and so can
     * one whose status is unknown, as when it is left out of the gossiped statuses for their size: the replica checks
     * its own status at every read. This node reports built only when its shards cover the table. The same holds for a
     * path index, which this node reports built when the documents of the shards have its fields: the sorts that use it
     * need the document index too.
     *
     * @see Index#isQueryable(Index.Status)
     */
    public boolean isQueryable(Index.Status status)
    {
        IndexView current = view;
        return (status == Index.Status.BUILD_SUCCEEDED || status == Index.Status.UNKNOWN)
               && (current.handlesDocuments() || current.addsSortPath());
    }

    private synchronized void initialized(@Nullable String failure)
    {
        initializationFailure = failure;
        reportStatus();
    }

    /**
     * Reports failed with the reason, else that the reads are disabled when they are, else built when the shards of the
     * document index cover the table, else building. A path index is built when the shards of the document index have
     * it. Nothing is reported once the node has closed the shards to stop. Guarded by this.
     */
    private void reportStatus()
    {
        if (unloaded)
            return;
        IndexView current = view;
        if (current.handlesDocuments())
            reportPathIndexes();
        String failure = initializationFailure != null ? initializationFailure : current.failure();
        if (failure == null)
            failure = shardsFailure;
        LiveShards open = shards;
        if (failure == null && open != null)
            failure = open.journalFailure();
        if (failure != null)
            status.failed(failure, readsDisabled);
        else if (readsDisabled != null)
            status.readsDisabled(readsDisabled);
        else if (covered && current.handlesDocuments() && shards != null)
            status.built();
        else if (current.addsSortPath() && isPathIndexBuilt(current.nonce()))
            status.built();
        else
            status.building();
    }

    private boolean isPathIndexBuilt(String nonce)
    {
        LiveShards open = documentShards();
        return open != null && open.pathIndexes().isBuilt(nonce);
    }

    /**
     * @return the open shards of the document index of the table, null when none is open
     */
    @Nullable
    private LiveShards documentShards()
    {
        for (Index other : table.indexManager.listIndexes())
        {
            if (other instanceof JsonIndex && ((JsonIndex) other).lifecycle().view().handlesDocuments())
                return ((JsonIndex) other).lifecycle().shards();
        }
        return null;
    }

    /**
     * Has the path indexes of the table report their status again. Their lifecycles take no lock of another one.
     */
    private void reportPathIndexes()
    {
        if (unloaded)
            return;
        for (Index other : table.indexManager.listIndexes())
        {
            if (other instanceof JsonIndex && ((JsonIndex) other).lifecycle().view().addsSortPath())
                ((JsonIndex) other).lifecycle().reportStatusAgain();
        }
    }

    /**
     * Closes the shards and deletes the files of the index, at the drop of the index or of its table.
     *
     * @see Index#getInvalidateTask()
     */
    public Callable<?> getInvalidateTask()
    {
        return () -> {
            stopListening();
            closeShards(true);
            return null;
        };
    }

    /**
     * Closes the shards and keeps their files.
     *
     * @see Index#getUnloadTask()
     */
    public Callable<?> getUnloadTask()
    {
        return () -> {
            stopListening();
            closeShards(false);
            return null;
        };
    }

    private Void stopListening()
    {
        if (listening.compareAndSet(true, false))
        {
            Schema.instance.unregisterListener(viewListener);
            // before an index created next on the table registers its own
            if (metrics != null)
                metrics.release();
        }
        return null;
    }

    /** @see Index#getBlockingFlushTask() */
    @Nullable
    public Callable<?> getBlockingFlushTask()
    {
        return null;
    }

    /**
     * As {@link #getBlockingFlushTask(Memtable, BooleanSupplier)}, with the sstable writers taken as finished.
     *
     * @see Index#getBlockingFlushTask(Memtable)
     */
    @Nullable
    public Callable<?> getBlockingFlushTask(Memtable memtable)
    {
        return getBlockingFlushTask(memtable, () -> true);
    }

    /**
     * The flush task of the open shards (see {@link org.apache.cassandra.index.json.write.TableFlushes}); none when
     * no shard is open.
     *
     * @see Index#getBlockingFlushTask(Memtable, BooleanSupplier)
     */
    @Nullable
    public Callable<?> getBlockingFlushTask(Memtable memtable, BooleanSupplier sstablesWritten)
    {
        LiveShards open = shards;
        return open == null ? null : open.flushes().task(memtable, sstablesWritten);
    }

    /**
     * Empties the open shards after the table dropped its truncated sstables (see {@link LiveShards#truncate}); a shard
     * that cannot be emptied fails. The shards then cover the table if it holds no row, and a build reads the rows
     * that it holds; while writes that started before the shards opened may still run, a new check of them decides. The
     * task never throws: the table saves its truncation record after it.
     *
     * @see Index#getTruncateTask(long)
     */
    @Nullable
    public Callable<?> getTruncateTask(long truncatedAt)
    {
        if (inert)
            return null;
        return () -> {
            truncate();
            return null;
        };
    }

    /**
     * Without the lock of the shards, for which a drop would wait: the shards close only once their truncate has ended.
     */
    private void truncate()
    {
        // before the look at the shards: those that are opening are then truncated once they are published
        long voids = voidChecks();
        LiveShards open = shards;
        if (open != null)
            truncateOrVoid(open, voids, new AsyncPromise<>());
    }

    /**
     * As {@link #truncate(LiveShards, long, AsyncPromise)}, but a failure is logged and leaves the index building.
     */
    private void truncateOrVoid(LiveShards open, long voids, AsyncPromise<Void> checked)
    {
        try
        {
            truncate(open, voids, checked);
        }
        catch (Throwable t)
        {
            logger.error("The truncate of JSON index {} on {} failed", view.metadata().name, table.metadata(), t);
            voidChecks();
            reportCoverage();
            checked.trySuccess(null);
        }
    }

    /**
     * @param checked completed once the check of the table after the truncate, if any, has ended
     */
    private void truncate(LiveShards open, long voids, AsyncPromise<Void> checked)
    {
        long timeout = DatabaseDescriptor.getRawConfig().json_index.flush_wait_timeout.toMilliseconds();
        open.truncate(timeout, TimeUnit.MILLISECONDS);
        // else dropped meanwhile
        if (shards == open)
        {
            // not left to the next tick of the refreshes, until which the index would be reported as built
            String failure = open.queues().failure();
            if (failure != null)
            {
                shardsFailed(failure);
            }
            else if (haveEarlierWritesEnded())
            {
                checked(open, voids, open.sstableRecords().look(), holdsNoRow(table));
            }
            else
            {
                new WritesCheck(open, voids, checked).schedule();
                return;
            }
        }
        checked.trySuccess(null);
    }

    /** @see Index#getPreJoinTask(boolean) */
    @Nullable
    public Callable<?> getPreJoinTask(boolean hadBootstrap)
    {
        return null;
    }

    /** @see Index#shouldSkipInitialization() */
    public boolean shouldSkipInitialization()
    {
        return false;
    }

    /** @see Index#getBackingTable() */
    public Optional<ColumnFamilyStore> getBackingTable()
    {
        return Optional.empty();
    }

    /**
     * Every JSON index owns the directory of the JSON indexes of its table, an inert one and a path index included,
     * so that nothing deletes it while a JSON index is in the schema.
     *
     * @see Index#ownsDirectory(String)
     */
    public boolean ownsDirectory(String name)
    {
        return DIRECTORY.equals(name);
    }

    /** @see Index#dependsOn(ColumnMetadata) */
    public boolean dependsOn(ColumnMetadata column)
    {
        ColumnMetadata documents = view.column();
        return documents != null && documents.name.equals(column.name);
    }

    /** @see Index#validateCreateView(TableMetadata) */
    public void validateCreateView(TableMetadata metadata)
    {
        StatementRules.validateCreateView(metadata);
    }

    /** @see Index#validateAlterTable(TableMetadata, TableMetadata) */
    public void validateAlterTable(TableMetadata current, TableMetadata updated)
    {
        StatementRules.validateAlterTable(current, updated, view.handlesDocuments());
    }

    /**
     * Checks the table again when a view of it is created or dropped, which does not reload the table.
     */
    private final class ViewListener implements SchemaChangeListener
    {
        @Override
        public void onCreateView(ViewMetadata created)
        {
            if (created.baseTableId.equals(table.metadata().id))
                checkTable();
        }

        @Override
        public void onDropView(ViewMetadata dropped, boolean dropData)
        {
            if (dropped.baseTableId.equals(table.metadata().id))
                checkTable();
        }
    }
}
