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

package org.apache.cassandra.index.json.write;

import javax.annotation.Nullable;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.index.Index;

/**
 * The handle of one partition update, from before the write to its completion, and its indexer. The outcome of the
 * memtable put decides what is queued:
 * <ul>
 * <li>the put returned: the entry is queued, once whatever callbacks the memtable made, or dropped when it found no
 * room;</li>
 * <li>the put failed after it started: a refresh entry is queued instead, as the memtable may hold the write;</li>
 * <li>the put failed before it started, or the write never reached the memtable: what the entry was charged is given
 * back.</li>
 * </ul>
 * An update with neither a cell of the column nor a deletion has a handle without an entry, which queues nothing.
 * <p>
 * Confined to the write thread.
 */
final class PreparedEntry implements Index.PreparedWrite, Index.Indexer
{
    private final TableQueues table;
    @Nullable
    private final QueueEntry entry;
    private final boolean reserved;
    private final boolean replayed;
    private final boolean admitted;
    private boolean started;
    private boolean completed;

    PreparedEntry(TableQueues table, @Nullable QueueEntry entry, boolean reserved, boolean replayed, boolean admitted)
    {
        this.table = table;
        this.entry = entry;
        this.reserved = reserved;
        this.replayed = replayed;
        this.admitted = admitted;
    }

    /** @return the queues that the handle was prepared on */
    TableQueues table()
    {
        return table;
    }

    @Nullable
    QueueEntry entry()
    {
        return entry;
    }

    boolean isReserved()
    {
        return reserved;
    }

    /**
     * The handle was taken back for the put into this memtable.
     */
    Index.Indexer indexer(Memtable memtable)
    {
        if (entry != null)
            entry.setEpoch(table.epochOf(memtable));
        return this;
    }

    @Override
    public void begin()
    {
        started = true;
    }

    @Override
    public void completed(boolean success)
    {
        if (completed)
            return;
        completed = true;
        if (entry == null)
            return;
        if (success)
        {
            if (reserved)
                table.enqueue(entry, replayed || admitted);
            else
                table.dropWithGap(entry);
            return;
        }
        table.release(entry);
        if (started)
            table.enqueueRefresh(entry.key(), entry.epoch());
    }

    /**
     * A handle that was taken and not completed counts as failed.
     */
    @Override
    public void writeContextClosed()
    {
        completed(false);
    }

    /**
     * The handle was not taken back: the write never reached the memtable.
     */
    void abort()
    {
        if (completed)
            return;
        completed = true;
        if (entry != null)
            table.release(entry);
    }

    /**
     * The indexer of a write that has no handle, because the index became writable during the write: a refresh entry
     * once the memtable may hold the write.
     */
    static Index.Indexer withoutHandle(TableQueues table, DecoratedKey key, Memtable memtable)
    {
        long epoch = table.epochOf(memtable);
        return new Index.Indexer()
        {
            private boolean started;
            private boolean completed;

            @Override
            public void begin()
            {
                started = true;
            }

            @Override
            public void completed(boolean success)
            {
                if (completed)
                    return;
                completed = true;
                if (success || started)
                    table.enqueueRefresh(key, epoch);
            }
        };
    }
}
