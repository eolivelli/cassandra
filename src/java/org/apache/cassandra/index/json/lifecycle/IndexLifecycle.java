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

import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.json.status.IndexStatus;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaChangeListener;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.ViewMetadata;

/**
 * The life of a JSON index on this node: its registration, the tasks that the index manager runs, and the check of
 * its table when the index opens, at each reload of the schema of the table and when a view of the table is created
 * or dropped. While the table breaks a rule the index reports a failure with the reason, and handles no write.
 * <p>
 * An inert index, outside a running node, registers and does nothing else: it opens nothing, starts nothing, listens
 * to nothing and reports nothing.
 */
public final class IndexLifecycle
{
    private static final Logger logger = LoggerFactory.getLogger(IndexLifecycle.class);

    /** The directory of the table that holds the files of its JSON indexes. */
    public static final String DIRECTORY = "json_index";

    private final Index index;
    private final ColumnFamilyStore table;
    private final IndexStatus status;
    private final boolean inert;
    private final ViewListener viewListener = new ViewListener();
    private final AtomicBoolean listening = new AtomicBoolean();
    private volatile IndexView view;
    /** Why the last initialization failed; only one that succeeds clears it. */
    @Nullable
    private String initializationFailure;

    public IndexLifecycle(Index index,
                          ColumnFamilyStore table,
                          IndexMetadata metadata,
                          IndexStatus status,
                          boolean inert)
    {
        this.index = index;
        this.table = table;
        this.status = status;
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
     * Checks the table, and reports the index as failed if the check fails.
     *
     * @see Index#getInitializationTask()
     */
    @Nullable
    public Callable<?> getInitializationTask()
    {
        if (inert)
            return null;
        return () -> {
            try
            {
                checkTable();
            }
            catch (Throwable t)
            {
                initialized("The initialization of the index failed: " + t);
                throw t;
            }
            initialized(null);
            return null;
        };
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

    private synchronized void checkTable(IndexMetadata metadata)
    {
        view = IndexView.of(table.metadata(), metadata);
        reportStatus();
    }

    private synchronized void initialized(@Nullable String failure)
    {
        initializationFailure = failure;
        reportStatus();
    }

    private void reportStatus()
    {
        String failure = initializationFailure != null ? initializationFailure : view.failure();
        if (failure != null)
            status.failed(failure);
        else
            status.building();
    }

    /** @see Index#getInvalidateTask() */
    public Callable<?> getInvalidateTask()
    {
        return this::stopListening;
    }

    /** @see Index#getUnloadTask() */
    public Callable<?> getUnloadTask()
    {
        return this::stopListening;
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

    /** @see Index#getBlockingFlushTask(Memtable) */
    @Nullable
    public Callable<?> getBlockingFlushTask(Memtable memtable)
    {
        return null;
    }

    /** @see Index#getBlockingFlushTask(Memtable, BooleanSupplier) */
    @Nullable
    public Callable<?> getBlockingFlushTask(Memtable memtable, BooleanSupplier sstablesWritten)
    {
        return null;
    }

    /** @see Index#getTruncateTask(long) */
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
