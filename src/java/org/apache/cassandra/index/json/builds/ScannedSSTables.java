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

import java.util.BitSet;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.index.json.write.QueueEntry;
import org.apache.cassandra.index.json.write.TableQueues;
import org.apache.cassandra.io.sstable.format.SSTableReader;

/**
 * The sstables that a scan merges, and whether the table can have another row of a key than what they give:
 * <ul>
 * <li>one of them that has the key is no longer in the table. The compaction may have purged a deletion that the scan
 * finds, after which the table shows older rows; or the row that the scan finds, with a deletion that an earlier build
 * read;</li>
 * <li>or a compaction that already ran when the scan started reads one that has the key, and the scan finds a deletion
 * that may be purged, which hides what another one has: the compaction may not have seen that one.</li>
 * </ul>
 * The row of such a key has to be read from the table. That read does not depend on these sstables, so it is the last
 * one of the key, whatever is compacted meanwhile.
 * <p>
 * Used by the thread of the scan.
 */
final class ScannedSSTables implements UnfilteredPartitionIterators.MergeListener
{
    private final ColumnFamilyStore table;
    private final TableQueues queues;
    private final List<SSTableReader> sstables;
    /** Those that are looked at: they may have left the table, or do later. */
    private final BitSet watched = new BitSet();
    /** Those that a compaction read when the scan started. */
    private final BitSet compacting = new BitSet();
    /** The watched ones that the table did not have at the last look. */
    private final BitSet gone = new BitSet();
    /** Those that have the key of the last partition. */
    private final BitSet present = new BitSet();
    /** That of the last look. */
    private View view;

    /**
     * @param sstables in the order of the merge
     * @param settled those chosen by the scan as all that the table had in its slice, which need no look: together
     * they give each row as the table had it, whatever is compacted later
     * @param compactingBefore those that compactions read before the settled ones were chosen
     */
    ScannedSSTables(ColumnFamilyStore table,
                    TableQueues queues,
                    List<SSTableReader> sstables,
                    Set<SSTableReader> settled,
                    Set<SSTableReader> compactingBefore)
    {
        this.table = table;
        this.queues = queues;
        this.sstables = sstables;
        for (int i = 0; i < sstables.size(); i++)
        {
            SSTableReader sstable = sstables.get(i);
            watched.set(i, !settled.contains(sstable));
            compacting.set(i, compactingBefore.contains(sstable));
        }
    }

    @Override
    public UnfilteredRowIterators.MergeListener getRowMergeListener(DecoratedKey key,
                                                                    List<UnfilteredRowIterator> versions)
    {
        for (int i = 0; i < versions.size(); i++)
            present.set(i, versions.get(i) != null);
        return null;
    }

    /**
     * @param entry what the scan has found for the key of the last partition
     * @return whether the row is to be read from the table instead
     */
    boolean mayDiffer(QueueEntry entry)
    {
        lookForGone();
        return present.intersects(gone)
               || present.cardinality() > 1 && present.intersects(compacting) && queues.mayBePurged(entry);
    }

    private void lookForGone()
    {
        View current = table.getTracker().getView();
        if (watched.isEmpty() || current == view)
            return;
        view = current;
        // an sstable that is compacted is there until the end, also when a part of the result is open early
        Set<SSTableReader> there = new HashSet<>();
        for (SSTableReader sstable : current.select(SSTableSet.CANONICAL))
            there.add(sstable);
        for (int i = watched.nextSetBit(0); i >= 0; i = watched.nextSetBit(i + 1))
            gone.set(i, !there.contains(sstables.get(i)));
    }
}
