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

package org.apache.cassandra.index.json.builds;

import java.util.Collections;
import java.util.List;
import java.util.function.Predicate;

import org.apache.cassandra.db.compaction.AbstractTableOperation;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.utils.TimeUUID;

/**
 * The base of the operations of the JSON index on the files of a shard: builds, merges, splits and purge. They are
 * listed with the type {@link OperationType#INDEX_MAINTENANCE} and count bytes; the space they write is reserved in
 * the data directory that holds their shard. No operation on the sstables of the table stops them, also when they name
 * no sstable: they are stopped by the user, by type or by id, by the index itself, and by the shutdown of the
 * compaction manager when the node drains; {@link #trigger()} tells these apart.
 */
public abstract class IndexOperation extends AbstractTableOperation
{
    private final TableMetadataRef table;
    private final File dataDirectory;
    private final File shardDirectory;
    private final TimeUUID id = TimeUUID.Generator.nextTimeUUID();
    private volatile Bytes bytes;

    /**
     * @param table the indexed table
     * @param dataDirectory the data directory of the table that holds the shard, which exists while the table does
     * @param shardDirectory the directory of the shard that the operation writes to, shown to the user
     * @param totalBytes the bytes the operation expects to process
     */
    protected IndexOperation(TableMetadataRef table, File dataDirectory, File shardDirectory, long totalBytes)
    {
        this.table = table;
        this.dataDirectory = dataDirectory;
        this.shardDirectory = shardDirectory;
        this.bytes = new Bytes(0, totalBytes);
    }

    /**
     * Updates the progress of the operation.
     *
     * @param completedBytes the bytes processed so far
     * @param totalBytes the bytes the operation expects to process, which may change while it runs
     */
    protected void progress(long completedBytes, long totalBytes)
    {
        bytes = new Bytes(completedBytes, totalBytes);
    }

    /** @return the share of the bytes that is processed, from 0 to 1 */
    double fractionDone()
    {
        Bytes current = bytes;
        return current.total == 0 ? 0 : Math.min(1, (double) current.completed / current.total);
    }

    @Override
    public Progress getProgress()
    {
        Bytes current = bytes;
        return new ShardProgress(table, current.completed, current.total, id, dataDirectory, shardDirectory);
    }

    @Override
    public boolean isGlobal()
    {
        return false;
    }

    /**
     * @return false: an operation on the sstables of the table never stops this one
     */
    @Override
    public boolean shouldStop(Predicate<SSTableReader> predicate)
    {
        return false;
    }

    /** The bytes processed and to process, read together. */
    private static final class Bytes
    {
        private final long completed;
        private final long total;

        private Bytes(long completed, long total)
        {
            this.completed = completed;
            this.total = total;
        }
    }

    /** The progress of an operation that writes to its shard, whatever sstables it reads. */
    private static final class ShardProgress extends OperationProgress
    {
        private static final long serialVersionUID = 1L;

        private final String dataDirectory;

        private ShardProgress(TableMetadataRef table, long completed, long total, TimeUUID id, File dataDirectory,
                              File shardDirectory)
        {
            super(table.get(), OperationType.INDEX_MAINTENANCE, completed, total, Unit.BYTES, id,
                  Collections.emptySet(), shardDirectory.toString());
            this.dataDirectory = dataDirectory.toString();
        }

        @Override
        public List<File> getTargetDirectories()
        {
            return Collections.singletonList(new File(dataDirectory));
        }
    }
}
