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

package org.apache.cassandra.service.reads.range;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.EmptyIterators;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ClusteringIndexNamesFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.PartitionIterators;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.service.reads.ReplicaFilteringProtection;
import org.apache.cassandra.service.reads.range.StopPositionCoordinator.Attempt;
import org.apache.cassandra.service.reads.range.StopPositionCoordinator.Piece;
import org.apache.cassandra.service.reads.range.StopPositionCoordinator.Place;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.btree.BTreeSet;

/**
 * Replica filtering protection for the rows that a {@link StopPositionCoordinator} takes up to its frontier, when the
 * plan {@linkplain Index.QueryPlan#batchesCompletionReads() batches the completion reads}: as
 * {@link ReplicaFilteringProtection}, it reads from each silent replica the rows that others returned, merges them with
 * those the replica returned and applies the row filter of the query to the result.
 * <p>
 * The partitions of all the ranges are taken in windows, in token order. The completion reads of a window are sent
 * together, and its rows are given back to the reservation of the coordinator before the next window is read. A window
 * always takes the first partition to complete, and ends before the next one whose rows do not fit in the reservation.
 * It also ends at the partitions that the page may still need, which double at each window so that rows that no longer
 * match do not cost one window each.
 * <p>
 * The size of the rows that a silent replica has is not known before it answers: a read is expected to give as many
 * bytes as a replica that returned the partition did, and at least what
 * {@link StopPositionCoordinator#expectedCompletion()} tells from the windows before. So the partitions to complete in a
 * window start at a few and double, up to {@link #MAX_WINDOW} and {@link Index#partitionKeysReadWindow()}, after each
 * window whose reads gave no more than was expected. When the rows become larger all at once, one window passes the reservation, by what its
 * reads give beyond their expected bytes.
 */
final class BatchedReplicaFilteringProtection extends AbstractIterator<RowIterator> implements PartitionIterator
{
    /** The most partitions to complete in a window: it bounds what a window can take beyond the reservation. */
    @VisibleForTesting
    static final int MAX_WINDOW = 32;

    /** The read of the rows of a partition that a place is silent about. The coordinator guards its changing fields. */
    static final class CompletionRead
    {
        final Place place;
        final SinglePartitionReadCommand command;
        // the rows it asks for by name
        final int rows;
        long expectedBytes;
        // the attempt it was sent to, null until it is sent and after a failure
        @Nullable
        Attempt asked;
        boolean answered;
        @Nullable
        ImmutableBTreePartition partition;
        long bytes;

        private CompletionRead(Place place, SinglePartitionReadCommand command, int rows)
        {
            this.place = place;
            this.command = command;
            this.rows = rows;
        }
    }

    private final StopPositionCoordinator coordinator;
    private final PartitionRangeReadCommand command;
    private final List<Piece> pieces;
    private final StopPositionCoordinator.ConsumedRows consumed;
    private final int maxIncomplete;
    private final TableMetrics metrics;

    private int nextPiece;
    // the rows of each place of the current piece, and the position in them
    private Piece piece;
    private List<List<ImmutableBTreePartition>> rows;
    private int[] positions;
    // a partition that did not fit in the last window
    @Nullable
    private Partition postponed;
    private long maxPartitions;
    // the most rows, returned and read, of a window
    private long mostRows;

    private PartitionIterator window;
    private DecoratedKey windowEnd;

    BatchedReplicaFilteringProtection(StopPositionCoordinator coordinator,
                                      PartitionRangeReadCommand command,
                                      List<Piece> pieces,
                                      StopPositionCoordinator.ConsumedRows consumed)
    {
        this.coordinator = coordinator;
        this.command = command;
        this.pieces = pieces;
        this.consumed = consumed;
        int window = command.indexQueryPlan().getFirst().partitionKeysReadWindow();
        this.maxIncomplete = Math.max(1, Math.min(MAX_WINDOW, window));
        this.metrics = ColumnFamilyStore.metricsFor(command.metadata().id);
    }

    @Override
    protected RowIterator computeNext()
    {
        while (true)
        {
            if (window != null)
            {
                if (window.hasNext())
                    return window.next();
                window.close();
                window = null;
                consumed.consumedUpTo(windowEnd);
            }
            List<Partition> partitions = nextWindow();
            if (partitions.isEmpty())
                return endOfData();
            complete(partitions);
            window = merge(partitions);
            windowEnd = partitions.get(partitions.size() - 1).key;
        }
    }

    private List<Partition> nextWindow()
    {
        maxPartitions = Math.max(coordinator.rowsMissing(), 2 * maxPartitions);
        List<Partition> partitions = new ArrayList<>();
        int incomplete = 0;
        int most = Math.min(maxIncomplete, coordinator.completionWindow());
        long largestRead = coordinator.expectedCompletion();
        while (partitions.size() < maxPartitions && incomplete < most)
        {
            Partition partition = postponed == null ? nextPartition() : postponed;
            postponed = null;
            if (partition == null)
                break;
            if (!partition.isComplete())
            {
                if (!coordinator.takeForCompletion(partition.expectBytes(largestRead), incomplete == 0))
                {
                    postponed = partition;
                    break;
                }
                incomplete++;
            }
            partitions.add(partition);
        }
        return partitions;
    }

    private void complete(List<Partition> partitions)
    {
        List<CompletionRead> reads = new ArrayList<>();
        for (Partition partition : partitions)
        {
            for (CompletionRead read : partition.reads)
            {
                if (read != null)
                    reads.add(read);
            }
        }
        if (!reads.isEmpty())
        {
            Tracing.trace("Completing {} partitions with {} reads for replica filtering protection",
                          partitions.size(), reads.size());
            coordinator.complete(reads, metrics.replicaFilteringProtectionRequests);
            long expected = 0;
            long given = 0;
            long largest = 0;
            for (CompletionRead read : reads)
            {
                consumed.add(read);
                expected += read.expectedBytes;
                given += read.bytes;
                largest = Math.max(largest, read.bytes);
            }
            coordinator.completedWindow(largest, given <= expected, maxIncomplete);
        }
        long rows = 0;
        for (Partition partition : partitions)
            rows += partition.rowCount();
        mostRows = Math.max(mostRows, rows);
    }

    /**
     * Merges the partitions of a window, those of each range together.
     */
    private PartitionIterator merge(List<Partition> partitions)
    {
        List<PartitionIterator> merged = new ArrayList<>();
        int from = 0;
        while (from < partitions.size())
        {
            Piece of = partitions.get(from).piece;
            List<List<ImmutableBTreePartition>> completed = new ArrayList<>(of.range.places.length);
            for (int place = 0; place < of.range.places.length; place++)
                completed.add(new ArrayList<>());
            int to = from;
            for (; to < partitions.size() && partitions.get(to).piece == of; to++)
            {
                for (int place = 0; place < completed.size(); place++)
                {
                    ImmutableBTreePartition version = partitions.get(to).completed(place);
                    if (version != null)
                        completed.get(place).add(version);
                }
            }
            merged.add(coordinator.resolveCompleted(of.range, completed));
            from = to;
        }
        return PartitionIterators.concat(merged);
    }

    /**
     * @return the next partition that a place holds, with the version of each place, or {@code null} after the last one
     */
    @Nullable
    private Partition nextPartition()
    {
        while (true)
        {
            if (piece == null)
            {
                if (nextPiece == pieces.size())
                    return null;
                piece = pieces.get(nextPiece++);
                rows = new ArrayList<>(piece.range.places.length);
                for (Place place : piece.range.places)
                    rows.add(piece.rows(place));
                positions = new int[rows.size()];
            }
            DecoratedKey key = null;
            for (int i = 0; i < positions.length; i++)
            {
                if (positions[i] == rows.get(i).size())
                    continue;
                DecoratedKey next = rows.get(i).get(positions[i]).partitionKey();
                if (key == null || next.compareTo(key) < 0)
                    key = next;
            }
            if (key == null)
            {
                piece = null;
                continue;
            }
            ImmutableBTreePartition[] versions = new ImmutableBTreePartition[positions.length];
            for (int i = 0; i < positions.length; i++)
            {
                List<ImmutableBTreePartition> held = rows.get(i);
                if (positions[i] == held.size() || !held.get(positions[i]).partitionKey().equals(key))
                    continue;
                // only the window refers to it from now on
                versions[i] = held.set(positions[i], null);
                positions[i]++;
            }
            return new Partition(piece, key, versions);
        }
    }

    @Override
    public void close()
    {
        if (window != null)
            window.close();
        metrics.rfpRowsCachedPerQuery.update(mostRows);
    }

    /** The versions of a partition that the places returned, and the reads that complete them. */
    private final class Partition
    {
        final Piece piece;
        final DecoratedKey key;
        private final ImmutableBTreePartition[] versions;
        private final long returnedBytes;
        // for each place, its read, or null if it is not silent
        final CompletionRead[] reads;
        private int silent;

        Partition(Piece piece, DecoratedKey key, ImmutableBTreePartition[] versions)
        {
            this.piece = piece;
            this.key = key;
            this.versions = versions;
            this.reads = new CompletionRead[versions.length];
            int answered = 0;
            for (ImmutableBTreePartition version : versions)
            {
                if (version != null)
                    answered++;
            }
            this.returnedBytes = piece.bytesByKey.get(key) / answered;
            if (versions.length > 1)
                findSilentPlaces();
        }

        private void findSilentPlaces()
        {
            List<UnfilteredRowIterator> iterators = new ArrayList<>(versions.length);
            for (ImmutableBTreePartition version : versions)
                iterators.add(version == null ? EmptyIterators.unfilteredRow(command.metadata(), key, false)
                                              : version.unfilteredIterator());
            SilentPlaces silentPlaces = new SilentPlaces(versions.length);
            try (UnfilteredRowIterator merged = UnfilteredRowIterators.merge(iterators, silentPlaces))
            {
                while (merged.hasNext())
                    merged.next();
            }
            for (int i = 0; i < reads.length; i++)
            {
                BTreeSet<Clustering<?>> silentRows = silentPlaces.rows(i);
                if (silentRows == null)
                    continue;
                ClusteringIndexFilter filter = silentPlaces.toFetch(i, key, silentRows);
                SinglePartitionReadCommand read = SinglePartitionReadCommand.create(command.metadata(),
                                                                                    command.nowInSec(),
                                                                                    command.columnFilter(),
                                                                                    RowFilter.none(),
                                                                                    DataLimits.NONE,
                                                                                    key,
                                                                                    filter);
                reads[i] = new CompletionRead(piece.range.places[i], read, silentRows.size());
                silent++;
            }
        }

        boolean isComplete()
        {
            return silent == 0;
        }

        /**
         * Sets the bytes that each of its reads is expected to give: as many as a place that returned rows did, or as
         * the largest completion read.
         *
         * @return the bytes that they are expected to give together
         */
        long expectBytes(long largestRead)
        {
            long bytes = 0;
            for (CompletionRead read : reads)
            {
                if (read == null)
                    continue;
                read.expectedBytes = Math.max(returnedBytes, largestRead);
                bytes += read.expectedBytes;
            }
            return bytes;
        }

        /**
         * @return the rows that the places returned, and those that its reads gave
         */
        long rowCount()
        {
            long rows = 0;
            for (int i = 0; i < versions.length; i++)
            {
                if (versions[i] != null)
                    rows += versions[i].rowCount();
                if (reads[i] != null && reads[i].partition != null)
                    rows += reads[i].partition.rowCount();
            }
            return rows;
        }

        /**
         * @return the rows that a place returned merged with those read from it, or {@code null} without any
         */
        @Nullable
        ImmutableBTreePartition completed(int place)
        {
            ImmutableBTreePartition returned = versions[place];
            ImmutableBTreePartition read = reads[place] == null ? null : reads[place].partition;
            if (read == null || returned == null)
                return read == null ? returned : read;
            try (UnfilteredRowIterator merged = UnfilteredRowIterators.merge(Arrays.asList(returned.unfilteredIterator(),
                                                                                           read.unfilteredIterator())))
            {
                return ImmutableBTreePartition.create(merged);
            }
        }
    }

    /**
     * Finds, for each place, the rows it is silent about: those that it did not return and that do not merge to
     * nothing, and those for which it returned no value of a column that has one after the merge.
     */
    private final class SilentPlaces implements UnfilteredRowIterators.MergeListener
    {
        private final List<BTreeSet.Builder<Clustering<?>>> clusterings;
        private final boolean[] entirePartition;

        SilentPlaces(int places)
        {
            clusterings = new ArrayList<>(places);
            for (int i = 0; i < places; i++)
                clusterings.add(null);
            entirePartition = new boolean[places];
        }

        @Override
        public void onMergedRows(Row merged, Row[] versions)
        {
            if (merged.isEmpty())
                return;
            for (int i = 0; i < versions.length; i++)
            {
                if (!isSilent(merged, versions[i]))
                    continue;
                if (clusterings.get(i) == null)
                    clusterings.set(i, BTreeSet.builder(command.metadata().comparator));
                // a static row that is completed can make any row of the partition match
                if (merged.isStatic())
                    entirePartition[i] = command.rowFilter().hasStaticExpression();
                else
                    clusterings.get(i).add(merged.clustering());
            }
        }

        private boolean isSilent(Row merged, @Nullable Row version)
        {
            if (version == null || (merged.isStatic() && version.isEmpty()))
                return true;
            for (ColumnData column : merged)
            {
                if (version.getColumnData(column.column()) == null)
                    return true;
            }
            return false;
        }

        /**
         * @return the rows that the place is silent about, none if only about the static one, or {@code null} if it is
         * not silent
         */
        @Nullable
        BTreeSet<Clustering<?>> rows(int place)
        {
            BTreeSet.Builder<Clustering<?>> silent = clusterings.get(place);
            return silent == null ? null : silent.build();
        }

        /**
         * @param silent the rows that the place is silent about
         * @return what to read from it
         */
        ClusteringIndexFilter toFetch(int place, DecoratedKey key, BTreeSet<Clustering<?>> silent)
        {
            return entirePartition[place] ? command.clusteringIndexFilter(key)
                                          : new ClusteringIndexNamesFilter(silent, command.isReversed());
        }

        @Override
        public void onMergedPartitionLevelDeletion(DeletionTime mergedDeletion, DeletionTime[] versions)
        {
        }

        @Override
        public void onMergedRangeTombstoneMarkers(RangeTombstoneMarker merged, RangeTombstoneMarker[] versions)
        {
        }

        @Override
        public void close()
        {
        }
    }
}
