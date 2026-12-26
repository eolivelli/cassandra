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

package org.apache.cassandra.index.json;

import java.util.Collection;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.WriteContext;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.json.builds.IndexBuilds;
import org.apache.cassandra.index.json.journal.SSTableEvents;
import org.apache.cassandra.index.json.shard.TableShards;
import org.apache.cassandra.index.json.snapshot.IndexSnapshots;
import org.apache.cassandra.index.transactions.IndexTransaction;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableFlushObserver;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.TimeUUID;

/**
 * The JSON indexes of one table, which share its logical index. Writes and queries go to the document index of the
 * table; the other methods to the delegates of the table. Every method is forwarded.
 */
public class JsonIndexGroup implements Index.Group
{
    public static final Index.Group.Key KEY = new Index.Group.Key(JsonIndexGroup.class);

    private final Set<JsonIndex> indexes = new CopyOnWriteArraySet<>();
    private final IndexBuilds builds = new IndexBuilds();
    private final TableShards shards = new TableShards();
    private final SSTableEvents events = new SSTableEvents();
    private final IndexSnapshots snapshots = new IndexSnapshots();

    /**
     * @return the document index of the table, null if the group has none
     */
    @Nullable
    private JsonIndex documentIndex()
    {
        for (JsonIndex index : indexes)
        {
            if (index.view().handlesDocuments())
                return index;
        }
        return null;
    }

    @Override
    public Set<JsonIndex> getIndexes()
    {
        return Collections.unmodifiableSet(indexes);
    }

    @Override
    public void addIndex(Index index)
    {
        indexes.add((JsonIndex) index);
    }

    @Override
    public void removeIndex(Index index)
    {
        indexes.remove(index);
    }

    @Override
    public boolean containsIndex(Index index)
    {
        return indexes.contains(index);
    }

    @Override
    public boolean isSingleton()
    {
        return false;
    }

    // writes and queries, by the document index

    @Override
    public Index.Indexer indexerFor(Predicate<Index> indexSelector,
                                    DecoratedKey key,
                                    RegularAndStaticColumns columns,
                                    long nowInSec,
                                    WriteContext context,
                                    IndexTransaction.Type transactionType,
                                    Memtable memtable)
    {
        JsonIndex document = documentIndex();
        if (document == null || !indexSelector.test(document))
            return null;
        return document.writes().indexerFor(indexSelector, key, columns, nowInSec, context, transactionType, memtable);
    }

    @Override
    public boolean handles(IndexTransaction.Type type)
    {
        JsonIndex document = documentIndex();
        return document != null && document.writes().handles(type);
    }

    @Override
    public Index.QueryPlan queryPlanFor(RowFilter rowFilter)
    {
        return queryPlanFor(rowFilter, false);
    }

    @Override
    public Index.QueryPlan queryPlanFor(RowFilter filter, boolean singlePartition)
    {
        // a custom expression names its index, which may be a path index
        for (JsonIndex index : indexes)
        {
            Index.QueryPlan plan = index.reads().queryPlanFor(filter, singlePartition);
            if (plan != null)
                return plan;
        }
        return null;
    }

    @Override
    public boolean supportsMultipleContains()
    {
        JsonIndex document = documentIndex();
        return document != null && document.reads().supportsMultipleContains();
    }

    @Override
    public boolean supportsDisjunction()
    {
        JsonIndex document = documentIndex();
        return document != null && document.reads().supportsDisjunction();
    }

    // builds

    @Override
    public SSTableFlushObserver getFlushObserver(Descriptor descriptor,
                                                 LifecycleNewTracker tracker,
                                                 TableMetadata tableMetadata,
                                                 long keyCount)
    {
        return builds.getFlushObserver(descriptor, tracker, tableMetadata, keyCount);
    }

    @Override
    public Set<Component> componentsForNewSSTable()
    {
        return builds.componentsForNewSSTable();
    }

    @Override
    public Set<Component> activeComponents(SSTableReader sstable)
    {
        return builds.activeComponents(sstable);
    }

    @Override
    public boolean validateSSTableAttachedIndexes(Collection<SSTableReader> sstables,
                                                  boolean throwOnIncomplete,
                                                  boolean validateChecksum)
    {
        return builds.validateSSTableAttachedIndexes(sstables, throwOnIncomplete, validateChecksum);
    }

    @Override
    public boolean supportsL0Shards()
    {
        return builds.supportsL0Shards();
    }

    // shards

    @Override
    public void invalidate()
    {
        shards.invalidate();
    }

    @Override
    public void unload()
    {
        shards.unload();
    }

    @Override
    public void onCleanup(Collection<Range<Token>> keptRanges)
    {
        shards.onCleanup(keptRanges);
    }

    // journal

    @Override
    public boolean observesSSTableTransactions()
    {
        return events.observesSSTableTransactions();
    }

    @Override
    public void onSSTablesCommitting(TimeUUID transactionId,
                                     OperationType operation,
                                     @Nullable StreamOperation stream,
                                     Collection<SSTableReader> inputs,
                                     Collection<SSTableReader> outputs,
                                     @Nullable Memtable memtable)
    {
        events.onSSTablesCommitting(transactionId, operation, stream, inputs, outputs, memtable);
        JsonIndex index = documentIndex();
        if (index != null)
            index.lifecycle().onSSTablesCommitting(transactionId, operation, stream, inputs, outputs, memtable);
    }

    @Override
    public void onTransactionAborted(TimeUUID transactionId)
    {
        events.onTransactionAborted(transactionId);
        JsonIndex index = documentIndex();
        if (index != null)
            index.lifecycle().onTransactionAborted(transactionId);
    }

    @Override
    public boolean requiresCompactionCallbacks()
    {
        return events.requiresCompactionCallbacks();
    }

    // snapshots

    @Override
    public Index.IndexSnapshot beginSnapshot(String tag)
    {
        return snapshots.beginSnapshot(tag);
    }
}
