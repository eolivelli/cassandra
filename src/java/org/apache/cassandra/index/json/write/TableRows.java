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

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.db.CellSourceIdentifier;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BaseRowIterator;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.index.json.model.DocumentVersion;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.FBUtilities;

/**
 * The rows of a table of the node: a full-partition read of the column of the documents, through memtables and
 * sstables, without the read path of clients, so without the removal of purgeable tombstones, tombstone thresholds or
 * client metrics. Each source notes the versions it supplies, so the read knows which one holds the winner.
 */
class TableRows implements BaseRows
{
    private final ColumnFamilyStore table;
    private final ColumnMetadata column;
    private final MemtableEpochs epochs;

    TableRows(ColumnFamilyStore table, ColumnMetadata column, MemtableEpochs epochs)
    {
        this.table = table;
        this.column = column;
        this.epochs = epochs;
    }

    @Override
    public Set<Path> directoriesOf(DecoratedKey key)
    {
        Set<Path> directories = new HashSet<>();
        for (SSTableReader sstable : table.select(View.select(SSTableSet.LIVE, key)).sstables)
            directories.add(table.getDirectories().getDataDirectoryForFile(sstable.descriptor).location.toPath());
        return directories;
    }

    @Override
    public long gcBefore(long nowInSeconds)
    {
        return table.gcBefore(nowInSeconds);
    }

    @Override
    @Nullable
    public QueueEntry read(DecoratedKey key)
    {
        SinglePartitionReadCommand command =
            SinglePartitionReadCommand.create(table.metadata(),
                                              FBUtilities.nowInSeconds(),
                                              ColumnFilter.selection(RegularAndStaticColumns.of(column)),
                                              RowFilter.none(),
                                              DataLimits.NONE,
                                              key,
                                              new ClusteringIndexSliceFilter(Slices.ALL, false));
        Map<CellSourceIdentifier, List<DocumentVersion>> sources = new IdentityHashMap<>();
        QueueEntry entry;
        // the view is selected once the read order group has started, so that no flush discards its memtables and no
        // compaction releases its sstables while they are read
        try (ReadExecutionController controller = command.executionController())
        {
            ColumnFamilyStore.ViewFragment view = table.select(View.select(SSTableSet.LIVE, key));
            try (UnfilteredRowIterator partition = command.queryMemtableAndDisk(table, view,
                                                                                source -> versionsOf(source, sources),
                                                                                controller))
            {
                entry = QueueEntry.of(PartitionUpdate.fromIterator(partition, command.columnFilter()), column);
            }
        }
        if (entry == null)
            return null;
        afterRead();
        entry.setEpoch(epochOf(VersionRules.versionOf(entry), sources));
        return entry;
    }

    /** Runs between the read and the numbering of the epoch of its source. */
    @VisibleForTesting
    void afterRead()
    {
    }

    private Versions versionsOf(CellSourceIdentifier source, Map<CellSourceIdentifier, List<DocumentVersion>> sources)
    {
        return new Versions(sources.computeIfAbsent(source, ignored -> new ArrayList<>()));
    }

    /**
     * @return 0 when an sstable holds the version, or a memtable that the table no longer lists, whose flush has ended
     * or which a truncate or a drop discarded; otherwise the epoch of the oldest memtable that holds it
     */
    private long epochOf(DocumentVersion version, Map<CellSourceIdentifier, List<DocumentVersion>> sources)
    {
        long epoch = Long.MAX_VALUE;
        for (Map.Entry<CellSourceIdentifier, List<DocumentVersion>> source : sources.entrySet())
        {
            if (!source.getValue().contains(version))
                continue;
            if (!(source.getKey() instanceof Memtable))
                return 0;
            long sourceEpoch = epochs.epochOfSource((Memtable) source.getKey());
            if (sourceEpoch == 0)
                return 0;
            epoch = Math.min(epoch, sourceEpoch);
        }
        if (epoch == Long.MAX_VALUE)
            throw new IllegalStateException("No source of " + table.metadata() + " holds the version " + version +
                                            " that its read gives");
        return epoch;
    }

    /**
     * Notes the versions that a source supplies: its deletions and the cells of the column.
     */
    private final class Versions extends Transformation<BaseRowIterator<?>>
    {
        private final List<DocumentVersion> versions;

        Versions(List<DocumentVersion> versions)
        {
            this.versions = versions;
        }

        @Override
        protected DeletionTime applyToDeletion(DeletionTime deletion)
        {
            add(deletion);
            return deletion;
        }

        @Override
        protected Row applyToRow(Row row)
        {
            add(row.deletion().time());
            Cell<?> cell = row.getCell(column);
            if (cell != null)
                versions.add(VersionRules.versionOf(cell));
            return row;
        }

        private void add(DeletionTime deletion)
        {
            if (!deletion.isLive())
                versions.add(VersionRules.versionOf(deletion));
        }
    }
}
