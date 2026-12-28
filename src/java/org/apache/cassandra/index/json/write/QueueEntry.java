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

import java.nio.ByteBuffer;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.schema.ColumnMetadata;

/**
 * What a queue holds for a key: a write entry, with the version and the value or deletion of a write, or a refresh
 * entry, with the key only.
 * <p>
 * An entry owns its heap memory: it never points into a memtable, whose memory can be freed after a flush, nor into a
 * pooled buffer. A value or key on heap is kept when its array is not more than twice its bytes, otherwise it is
 * copied. Its bytes are charged to a space before it is queued and given back once, when it is applied or dropped.
 */
public final class QueueEntry
{
    /** The heap of an entry beside its key and value. */
    @VisibleForTesting
    static final long OVERHEAD = 128;

    public enum Kind
    {
        WRITE, REFRESH
    }

    private final Kind kind;
    private final DecoratedKey key;
    private final boolean isDeletion;
    private final long timestamp;
    private final long localDeletionTime;
    private final int ttl;
    @Nullable
    private final ByteBuffer value;
    private final long bytes;

    /**
     * Of the memtable of the write, 0 when none. Set once, before the entry is queued; of a refresh entry that stands
     * for several requests, the lowest epoch of their writes.
     */
    private long epoch;
    /** Of a refresh entry, the highest epoch of the writes that it stands for, 0 when none. Guarded by the queue. */
    long highestEpoch;
    /**
     * Of a refresh entry whose read was not started, {@link IndexerPool#readResumes} before it was tried.
     * Guarded by the queue.
     */
    long notStartedAt;
    /** Set once, before the entry is queued. */
    private boolean rewrites;
    /** Set by the queue. */
    long sequence;
    /** When it was queued, in nanoseconds. Set by the queue. */
    long enqueuedNanos;
    /** When it was queued, in the time of the {@link WaitClock} of the pool. Set by the queue. */
    long waitsSince;
    /** Set by the queue. */
    Lane lane;
    /** What the entry is charged to, set by the queue. */
    @Nullable
    QueueSpace.Share charge;

    private QueueEntry(Kind kind,
                       DecoratedKey key,
                       boolean isDeletion,
                       long timestamp,
                       long localDeletionTime,
                       int ttl,
                       @Nullable ByteBuffer value,
                       long valueBytes)
    {
        this.kind = kind;
        this.key = key;
        this.isDeletion = isDeletion;
        this.timestamp = timestamp;
        this.localDeletionTime = localDeletionTime;
        this.ttl = ttl;
        this.value = value;
        this.bytes = OVERHEAD + heapBytes(key.getKey()) + valueBytes;
    }

    /**
     * The entry of an update, from its cell of the column and its deletions: the winner of the two, a deletion when the
     * timestamps are equal.
     *
     * @return null when the update has neither
     */
    @Nullable
    public static QueueEntry of(PartitionUpdate update, ColumnMetadata column)
    {
        DeletionTime deletion = update.partitionLevelDeletion();
        Cell<?> cell = null;
        for (Row row : update.rows())
        {
            if (row.deletion().time().supersedes(deletion))
                deletion = row.deletion().time();
            Cell<?> found = row.getCell(column);
            if (found != null)
                cell = found;
        }

        DecoratedKey key = owned(update.partitionKey());
        if (cell != null && (deletion.isLive() || cell.timestamp() > deletion.markedForDeleteAt()))
            return of(key, cell);
        if (deletion.isLive())
            return null;
        return of(key, deletion);
    }

    /**
     * @return the write entry of a cell of the column
     */
    static QueueEntry of(DecoratedKey key, Cell<?> cell)
    {
        if (cell.isTombstone())
            return new QueueEntry(Kind.WRITE, owned(key), true, cell.timestamp(), cell.localDeletionTime(), 0, null, 0);
        ByteBuffer value = own(cell.buffer());
        return new QueueEntry(Kind.WRITE, owned(key), false, cell.timestamp(),
                              cell.isExpiring() ? cell.localDeletionTime() : Cell.NO_DELETION_TIME,
                              cell.isExpiring() ? cell.ttl() : 0, value, heapBytes(value));
    }

    /**
     * @return the write entry of a deletion of the partition or of its row
     */
    static QueueEntry of(DecoratedKey key, DeletionTime deletion)
    {
        return new QueueEntry(Kind.WRITE, owned(key), true, deletion.markedForDeleteAt(), deletion.localDeletionTime(),
                              0, null, 0);
    }

    public static QueueEntry refresh(DecoratedKey key, long epoch)
    {
        QueueEntry entry = new QueueEntry(Kind.REFRESH, owned(key), false, 0, 0, 0, null, 0);
        entry.setEpoch(epoch);
        entry.highestEpoch = epoch;
        return entry;
    }

    private static DecoratedKey owned(DecoratedKey key)
    {
        ByteBuffer bytes = key.getKey();
        ByteBuffer owned = own(bytes);
        return owned == bytes ? key : new BufferDecoratedKey(key.getToken(), owned);
    }

    /**
     * @return the buffer itself when it is on heap with an array of at most twice its bytes, else a copy on heap
     */
    @VisibleForTesting
    static ByteBuffer own(ByteBuffer buffer)
    {
        if (buffer.hasArray() && buffer.array().length <= 2L * buffer.remaining())
            return buffer;
        ByteBuffer copy = ByteBuffer.allocate(buffer.remaining());
        copy.put(buffer.duplicate());
        copy.flip();
        return copy;
    }

    /** @return the heap that an owned buffer keeps */
    private static long heapBytes(ByteBuffer owned)
    {
        return owned.array().length;
    }

    void setEpoch(long epoch)
    {
        this.epoch = epoch;
    }

    /**
     * Makes a write entry replace the document of its own version, which is skipped otherwise: that document may lack
     * the fields of a path index that was added after it was made.
     */
    public void setRewrites()
    {
        rewrites = true;
    }

    boolean rewrites()
    {
        return rewrites;
    }

    public Kind kind()
    {
        return kind;
    }

    public DecoratedKey key()
    {
        return key;
    }

    public long epoch()
    {
        return epoch;
    }

    /** @return of a refresh entry, the highest epoch of the writes that it stands for, 0 when none */
    public long highestEpoch()
    {
        return highestEpoch;
    }

    /** Of a write entry: whether it deletes the document. */
    public boolean isDeletion()
    {
        return isDeletion;
    }

    public long timestamp()
    {
        return timestamp;
    }

    /** {@link Cell#NO_DELETION_TIME} for a value that does not expire. */
    public long localDeletionTime()
    {
        return localDeletionTime;
    }

    public int ttl()
    {
        return ttl;
    }

    /**
     * @return the value of a write entry that is not a deletion, which must not be changed; null otherwise
     */
    @Nullable
    public ByteBuffer value()
    {
        return value == null ? null : value.duplicate();
    }

    /** @return when the entry was queued, in nanoseconds of {@code Clock.Global.nanoTime} */
    public long enqueuedNanos()
    {
        return enqueuedNanos;
    }

    /** @return the heap that the entry keeps */
    public long bytes()
    {
        return bytes;
    }

    /** @return the bytes of the value, 0 when there is none */
    long valueBytes()
    {
        return value == null ? 0 : value.remaining();
    }

    @Override
    public String toString()
    {
        return kind + " " + key + (kind == Kind.WRITE ? (isDeletion ? " deletion@" : " value@") + timestamp : "") +
               " epoch " + epoch;
    }
}
