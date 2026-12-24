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
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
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
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;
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
 * (see {@link org.apache.cassandra.index.json.write.TableFlushes}). The shards are closed by the invalidate task, at
 * the drop of the index or of its table, which deletes their files, and by the unload task, which keeps them. Nothing
 * closes them when the node shuts down: the process ends with them.
 * <p>
 * The index reports itself built, and so queryable, only when its shards cover the table: once they are open, the
 * writes that took no indexer before have ended, and the table then has no sstable and no memtable with a row. Without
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

    private static final long WRITE_POLL_NANOS = TimeUnit.MILLISECONDS.toNanos(1);

    private final Index index;
    private final ColumnFamilyStore table;
    private final IndexStatus status;
    private final Supplier<IndexWrites> writes;
    private final boolean inert;
    private final ViewListener viewListener = new ViewListener();
    private final AtomicBoolean listening = new AtomicBoolean();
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
            Schema.instance.registerListener(viewListener);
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
            try
            {
                checkTable();
                openShards();
            }
            catch (Throwable t)
            {
                initialized("The initialization of the index failed: " + t);
                done.tryFailure(t);
                throw t;
            }
            initialized(null);
            done.trySuccess(null);
            return null;
        };
    }

    /**
     * @return completed when the last initialization task has ended
     */
    @VisibleForTesting
    public Future<Void> initialization()
    {
        return initialization;
    }

    /**
     * Opens the shards of the document index, once, also while the table breaks a rule, which a change of the table
     * may fix, and decides whether they cover the table.
     */
    private void openShards() throws IOException
    {
        synchronized (shardsLock)
        {
            IndexView current = view;
            if (shardsClosed || shards != null)
                return;
            initializedWith(current.role());
            if (!current.handlesDocuments())
                return;
            shards = LiveShards.open(table, current, writes.get(), this::shardsFailed);
            // subscribed before the check, which an sstable added meanwhile then makes fail
            table.getTracker().subscribe(sstables);
            long events = uncoveringEvents();
            boolean ended = awaitWritesWithoutIndexer(DatabaseDescriptor.getWriteRpcTimeout(TimeUnit.NANOSECONDS));
            if (!ended)
                logger.warn("JSON index {} on {} stays building: writes that started before its shards opened " +
                            "still run", current.metadata().name, table.metadata());
            covered(events, ended && holdsNoRow(table));
        }
    }

    /**
     * Waits for the writes of the node that started before: those that took no indexer, before the shards opened,
     * have then put their rows in the memtables.
     *
     * @return false when one still runs after the timeout, or the thread is interrupted
     */
    private static boolean awaitWritesWithoutIndexer(long timeoutNanos)
    {
        OpOrder.Barrier barrier = Keyspace.writeOrder.newBarrier();
        barrier.issue();
        long deadline = nanoTime() + timeoutNanos;
        while (!barrier.allPriorOpsAreFinished())
        {
            if (nanoTime() - deadline >= 0 || Thread.currentThread().isInterrupted())
                return false;
            // the barrier can only be awaited without a bound; a write takes about a millisecond
            LockSupport.parkNanos(WRITE_POLL_NANOS);
        }
        return true;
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
     * @param events the events that made the shards miss rows before the check
     * @param holdsEveryRow what the check found
     */
    private synchronized void covered(long events, boolean holdsEveryRow)
    {
        covered = holdsEveryRow && events == uncoveringEvents;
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
     * asked. The waits for what the shards still do are bounded by {@code flush_wait_timeout}.
     */
    @VisibleForTesting
    public void closeShards(boolean deleteFiles) throws IOException
    {
        if (inert)
            return;
        synchronized (shardsLock)
        {
            shardsClosed = true;
            LiveShards open = shards;
            try
            {
                if (open != null)
                {
                    table.getTracker().unsubscribe(sstables);
                    uncovered("its shards are closed");
                    long timeout = DatabaseDescriptor.getRawConfig().json_index.flush_wait_timeout.toMilliseconds();
                    open.close(timeout, TimeUnit.MILLISECONDS, deleteFiles);
                }
                else if (deleteFiles && view.options() != null && view.options().isDocumentIndex())
                {
                    LiveShards.deleteFiles(table, view.nonce());
                }
            }
            finally
            {
                shards = null;
            }
        }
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
     * Judges a status that any replica reports, this one or another: a built document index can be queried. This node
     * reports built only when its shards cover the table.
     *
     * @see Index#isQueryable(Index.Status)
     */
    public boolean isQueryable(Index.Status status)
    {
        return status == Index.Status.BUILD_SUCCEEDED && view.handlesDocuments();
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
            Schema.instance.unregisterListener(viewListener);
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
     * Nothing yet: the documents of the truncated rows stay in the shards. A query reads the row of each match and
     * checks it, so it returns no truncated row; only its estimates and the size of its pages see the documents.
     *
     * @see Index#getTruncateTask(long)
     */
    @Nullable
    public Callable<?> getTruncateTask(long truncatedAt)
    {
        return null;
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
