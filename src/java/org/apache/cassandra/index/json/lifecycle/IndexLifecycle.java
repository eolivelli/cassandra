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
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.json.metrics.JsonIndexTableMetrics;
import org.apache.cassandra.index.json.status.IndexStatus;
import org.apache.cassandra.index.json.write.IndexWrites;
import org.apache.cassandra.notifications.INotification;
import org.apache.cassandra.notifications.INotificationConsumer;
import org.apache.cassandra.notifications.MemtableDiscardedNotification;
import org.apache.cassandra.notifications.SSTableAddedNotification;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaChangeListener;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.ViewMetadata;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * The life of a JSON index on this node: its registration, the tasks that the index manager runs, and the check of
 * its table when the index opens, at each reload of the schema of the table and when a view of the table is created
 * or dropped. While the table breaks a rule the index reports a failure with the reason, and handles no write.
 * <p>
 * The document index opens its shards in its initialization task, which the index manager runs on a thread of its own,
 * after the schema is applied: from then on the writes that reach the node are queued for them (see
 * {@link LiveShards}). The rows that the table holds already, and the writes whose indexer ran before, are not indexed:
 * a build or a scan of existing data starts only once the shards are open. A failure to open them leaves nothing open,
 * and the index reports it as the failure of its initialization. The flush task of each memtable commits the shards
 * (see {@link org.apache.cassandra.index.json.write.TableFlushes}), and the truncate task empties them. The shards are
 * closed by the invalidate task, at the drop of the index or of its table, which stops them and leaves the waits, the
 * close and the deletion of their files to a thread of its own, and by the unload task, which closes them and keeps
 * their files. Nothing closes them when the node shuts down: the process ends with them.
 * <p>
 * The index reports itself built, and so queryable, only when its shards cover the table: once they are open, the
 * writes that took no indexer before have ended, which a scheduled poll checks, and the table then has no sstable and
 * no memtable with a row; after a truncate, when the table holds no row. Without
 * a build, nothing covers a table that holds rows: the index stays building. An sstable that the table gets other than
 * by a flush, as streaming and imports give, makes it building again; a shard that fails or a write dropped without
 * being indexed makes it failed. A change of the schema of the table keeps what the index reports.
 * <p>
 * An inert index, outside a running node, registers and does nothing else: it opens nothing, starts nothing, listens
 * to nothing, reports nothing and deletes nothing.
 */
public final class IndexLifecycle
{
    private static final Logger logger = LoggerFactory.getLogger(IndexLifecycle.class);

    /** The directory of the table that holds the files of its JSON indexes. */
    public static final String DIRECTORY = Directories.JSON_INDEX_SUBDIR;

    @VisibleForTesting
    static final String LOST_DOCUMENT_ROLE = "The index stopped being the document index of the table while its " +
                                             "shards were open, so they miss writes: drop and create it again";

    @VisibleForTesting
    static final String BECAME_DOCUMENT_INDEX = "The index became the document index of the table after it was " +
                                                "initialized, so its shards are not open: drop and create it again";

    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    /** How often the opening looks at the writes that started before the shards opened. */
    private static final long WRITE_POLL_MILLIS = 10;

    /** How often an opening that waits for a close looks whether its index is dropped. */
    private static final long CLOSE_POLL_NANOS = TimeUnit.MILLISECONDS.toNanos(100);

    private final Index index;
    private final ColumnFamilyStore table;
    private final IndexStatus status;
    private final Supplier<IndexWrites> writes;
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
    /**
     * Whether a check has found that the writes that started before the shards opened, which took no indexer, have
     * ended. Guarded by this.
     */
    private boolean earlierWritesEnded;
    /** Completed once the shards that the last drop closed are closed and their files deleted. */
    private volatile Future<?> closing = ImmediateFuture.success(null);
    /** Whether the shards hold every row of the table. Guarded by this. */
    private boolean covered;
    /** The events that made the shards miss rows of the table so far. Guarded by this. */
    private long uncoveringEvents;
    /** Why the shards miss documents for good; nothing clears it. Guarded by this. */
    @Nullable
    private String shardsFailure;
    /** The role of the index at the end of its last initialization, null before. Guarded by this. */
    @Nullable
    private IndexView.Role initializedRole;
    private final INotificationConsumer sstables = this::handleNotification;
    /** Completed when the last initialization task ends. */
    private volatile AsyncPromise<Void> initialization = new AsyncPromise<>();

    public IndexLifecycle(Index index,
                          ColumnFamilyStore table,
                          IndexMetadata metadata,
                          IndexStatus status,
                          Supplier<IndexWrites> writes,
                          boolean inert)
    {
        this.index = index;
        this.table = table;
        this.status = status;
        this.writes = writes;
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

        if (view.role() == IndexView.Role.PATH)
            logger.info("JSON index {} on {} is a path index, which this release does not support: it is registered " +
                        "as not queryable", view.metadata().name, table.metadata());
        status.building();
        if (listening.compareAndSet(false, true))
        {
            Schema.instance.registerListener(viewListener);
            if (view.handlesDocuments())
                metrics = new JsonIndexTableMetrics(table.getKeyspaceName(), table.getTableName(),
                                                    writes.get().metrics(), this::shards);
        }
    }

    /** @see Index#unregister(IndexRegistry) */
    public void unregister(IndexRegistry registry, Index.Group.Key groupKey)
    {
        stopListening();
        registry.unregisterIndex(index, groupKey);
    }

    /**
     * Checks the table and opens the shards of a document index, and reports the index as failed if either fails.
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
        return () -> {
            boolean checking;
            try
            {
                checkTable();
                checking = openShards(done);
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

    /**
     * Opens the shards of the document index, once, also while the table breaks a rule, which a change of the table
     * may fix, and starts the check that decides whether they cover the table.
     *
     * @param checked completed once the check of the writes that started before the shards opened decides
     * @return whether the shards opened, and that check started
     */
    private boolean openShards(AsyncPromise<Void> checked) throws IOException, InterruptedException
    {
        synchronized (shardsLock)
        {
            IndexView current = view;
            if (shardsClosed || shards != null)
                return false;
            initializedWith(current.role());
            if (!current.handlesDocuments() || !awaitEarlierCloses(current.nonce()))
                return false;
            // before the writes are queued: a truncate that comes before the shards are published empties nothing
            long events = uncoveringEvents();
            LiveShards opened = LiveShards.open(table, current, writes.get(), this::shardsFailed);
            if (!publish(opened))
            {
                opened.close(closeTimeoutMillis(), TimeUnit.MILLISECONDS, false);
                return false;
            }
            new WritesCheck(opened, events, checked).start();
            return true;
        }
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
     * @return false when a drop or an unload came while the shards opened: they are not published
     */
    private synchronized boolean publish(LiveShards opened)
    {
        if (shardsClosed)
            return false;
        // subscribed before the check, which an sstable added meanwhile then makes fail
        table.getTracker().subscribe(sstables);
        shards = opened;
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
        /** The events that made the shards miss rows before the check. */
        private final long events;
        private final AsyncPromise<Void> checked;
        private final OpOrder.Barrier barrier = Keyspace.writeOrder.newBarrier();
        private long deadline;

        WritesCheck(LiveShards opened, long events, AsyncPromise<Void> checked)
        {
            this.opened = opened;
            this.events = events;
            this.checked = checked;
        }

        void start()
        {
            barrier.issue();
            deadline = nanoTime() + DatabaseDescriptor.getWriteRpcTimeout(TimeUnit.NANOSECONDS);
            schedule();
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
                    earlierWritesEnded(events, holdsNoRow(table));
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
                logger.error("The check of the writes that started before the shards of JSON index {} on {} opened " +
                             "failed: the index stays building", view.metadata().name, table.metadata(), t);
                ended();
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

    private synchronized void initializedWith(IndexView.Role role)
    {
        initializedRole = role;
    }

    private synchronized long uncoveringEvents()
    {
        return uncoveringEvents;
    }

    /**
     * What a check that runs now finds does not count: a truncate drops queued writes whose rows may stay in the table.
     *
     * @return the events that a check made after the truncate starts from
     */
    private synchronized long voidChecks()
    {
        return ++uncoveringEvents;
    }

    private synchronized void earlierWritesEnded(long events, boolean holdsEveryRow)
    {
        earlierWritesEnded = true;
        covered(events, holdsEveryRow);
    }

    private synchronized boolean haveEarlierWritesEnded()
    {
        return earlierWritesEnded;
    }

    /**
     * Reports what a check of the rows of the table found, unless an event made the shards miss rows since.
     *
     * @param events the events that made the shards miss rows before the check
     * @param holdsEveryRow what the check found
     */
    private synchronized void covered(long events, boolean holdsEveryRow)
    {
        if (events != uncoveringEvents)
            return;
        covered = holdsEveryRow;
        reportStatus();
    }

    /**
     * The shards miss rows of the table from now on, until a build covers them again.
     */
    private synchronized void uncovered(String reason)
    {
        uncoveringEvents++;
        if (!covered)
            return;
        covered = false;
        logger.info("JSON index {} on {} is building again: {}", view.metadata().name, table.metadata(), reason);
        reportStatus();
    }

    /**
     * The shards miss documents for good: the index fails until it is dropped and created again.
     */
    private synchronized void shardsFailed(String reason)
    {
        uncoveringEvents++;
        covered = false;
        if (shardsFailure == null)
            shardsFailure = reason;
        reportStatus();
    }

    private void handleNotification(INotification notification, Object sender)
    {
        if (notification instanceof SSTableAddedNotification
            && !((SSTableAddedNotification) notification).memtable().isPresent())
        {
            uncovered("the table got sstables whose rows are not indexed");
        }
        else if (notification instanceof MemtableDiscardedNotification)
        {
            LiveShards open = shards;
            if (open != null)
                open.flushes().epochEnded(((MemtableDiscardedNotification) notification).memtable);
        }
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
            closeUnpublished(open, current, false);
        else if (open != null || (current.options() != null && current.options().isDocumentIndex()))
        {
            // the schema may have replaced the index by another one of the same name since the shards opened
            String nonce = open == null ? current.nonce() : open.nonce();
            closing = LiveShards.closeLater(table, nonce, open, () -> closeUnpublished(open, current, true));
        }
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
        LiveShards open = shards;
        if (open == null)
            return null;
        table.getTracker().unsubscribe(sstables);
        uncovered("its shards are closed");
        shards = null;
        return open;
    }

    /**
     * Waits for the opening that runs, if any, which closes the shards it cannot publish.
     */
    private void closeUnpublished(@Nullable LiveShards open, IndexView current, boolean deleteFiles) throws IOException
    {
        synchronized (shardsLock)
        {
            if (open != null)
                open.close(closeTimeoutMillis(), TimeUnit.MILLISECONDS, deleteFiles);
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
            return null;
        };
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

    /**
     * An index whose shards are open and that stops being the document index queues no write from then on: its shards
     * miss writes for good, so it fails, also once it is the document index again.
     */
    private synchronized void checkTable(IndexMetadata metadata)
    {
        view = IndexView.of(table.metadata(), metadata);
        if (shards != null && !view.handlesDocuments() && shardsFailure == null)
        {
            uncoveringEvents++;
            covered = false;
            shardsFailure = LOST_DOCUMENT_ROLE;
        }
        reportStatus();
    }

    /**
     * Judges a status that any replica reports, this one or another: a built document index can be queried, and so can
     * one whose status is unknown, as when it is left out of the gossiped statuses for their size: the replica checks
     * its own status at every read. This node reports built only when its shards cover the table.
     *
     * @see Index#isQueryable(Index.Status)
     */
    public boolean isQueryable(Index.Status status)
    {
        return (status == Index.Status.BUILD_SUCCEEDED || status == Index.Status.UNKNOWN) && view.handlesDocuments();
    }

    private synchronized void initialized(@Nullable String failure)
    {
        initializationFailure = failure;
        reportStatus();
    }

    /**
     * Reports failed with the reason, else built when the shards of the document index cover the table, else
     * building. Guarded by this.
     */
    private void reportStatus()
    {
        IndexView current = view;
        String failure = initializationFailure != null ? initializationFailure : current.failure();
        if (failure == null)
            failure = shardsFailure;
        if (failure == null && current.handlesDocuments() && shards == null && !shardsClosed
            && initializedRole != null && initializedRole != IndexView.Role.DOCUMENT)
            failure = BECAME_DOCUMENT_INDEX;
        if (failure != null)
            status.failed(failure);
        else if (covered && current.handlesDocuments() && shards != null)
            status.built();
        else
            status.building();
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
     * that cannot be emptied fails. The shards then cover the table if it holds no row; while writes that started
     * before the shards opened may still run, a new check of them decides. The task never throws: the table saves its
     * truncation record after it.
     *
     * @see Index#getTruncateTask(long)
     */
    @Nullable
    public Callable<?> getTruncateTask(long truncatedAt)
    {
        if (inert)
            return null;
        return () -> {
            try
            {
                truncate();
            }
            catch (Throwable t)
            {
                logger.error("The truncate of JSON index {} on {} failed", view.metadata().name, table.metadata(), t);
                uncovered("its truncate failed");
            }
            return null;
        };
    }

    /**
     * Without the lock of the shards, for which a drop would wait: the shards close only once their truncate has ended.
     */
    private void truncate()
    {
        // before the look at the shards: the check of those that are opening then does not report them as built
        long events = voidChecks();
        LiveShards open = shards;
        if (open == null)
            return;
        long timeout = DatabaseDescriptor.getRawConfig().json_index.flush_wait_timeout.toMilliseconds();
        open.truncate(timeout, TimeUnit.MILLISECONDS);
        // dropped meanwhile
        if (shards != open)
            return;
        // not left to the next tick of the refreshes, until which the index would be reported as built
        String failure = open.queues().failure();
        if (failure != null)
            shardsFailed(failure);
        else if (haveEarlierWritesEnded())
            covered(events, holdsNoRow(table));
        else
            new WritesCheck(open, events, new AsyncPromise<>()).start();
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
