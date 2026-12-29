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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.CassandraWriteContext;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.WriteContext;
import org.apache.cassandra.db.WriteOptions;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.json.lifecycle.IndexView;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.DocumentValidator;
import org.apache.cassandra.index.json.model.InvalidJsonException;
import org.apache.cassandra.index.json.metrics.WriteMetrics;
import org.apache.cassandra.index.json.space.ParseBounds;
import org.apache.cassandra.index.json.space.ParseSpace;
import org.apache.cassandra.index.transactions.IndexTransaction;
import org.apache.cassandra.locator.AbstractReplicationStrategy;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * The writes of a JSON index: the admission and the validation of the writes that this node coordinates, and the
 * indexers of the writes that reach it, which queue their entries for the open shards of the table. Only the document
 * index of a table handles them, and an inert index none.
 */
public final class IndexWrites
{
    private final Index index;
    private final Supplier<IndexView> view;
    private final boolean inert;
    private final Supplier<ParseSpace> space;
    private final WriteMetrics metrics = new WriteMetrics();
    private final ReplicaPressures pressures = new ReplicaPressures();
    /** Null while no shard is open. */
    @Nullable
    private volatile TableQueues queues;

    /**
     * @param index the index whose writes these are, which takes its handles back from the write context
     * @param view the index as the schema says now
     * @param space the space of the validation
     */
    public IndexWrites(Index index, Supplier<IndexView> view, boolean inert, Supplier<ParseSpace> space)
    {
        this.index = index;
        this.view = view;
        this.inert = inert;
        this.space = space;
    }

    /**
     * The writes are queued for these shards from now on: a write prepared before has no handle, and queues a refresh
     * entry when it completes. Once.
     *
     * @param queues opened with the shards of the table
     */
    public synchronized void open(TableQueues queues)
    {
        Preconditions.checkArgument(queues.hasShards(), "%s has no shard", queues);
        Preconditions.checkState(this.queues == null, "The writes of %s are queued already", queues);
        this.queues = queues;
    }

    /**
     * No write is queued from now on, and the queues are {@linkplain TableQueues#close closed}.
     *
     * @return the queues that were open, whose barriers the caller waits for before it closes the shards; null when
     * none was
     */
    @Nullable
    public synchronized TableQueues close()
    {
        TableQueues current = queues;
        queues = null;
        if (current != null)
            current.close();
        return current;
    }

    /**
     * @return the queues of the open shards, null while none is open
     */
    @Nullable
    public TableQueues queues()
    {
        return queues;
    }

    public WriteMetrics metrics()
    {
        return metrics;
    }

    @Nullable
    private TableQueues writableQueues()
    {
        TableQueues current = queues;
        return current == null || inert || !view.get().handlesDocuments() ? null : current;
    }

    /**
     * Refuses the write as overloaded when more than half of the replicas of its key in the datacenter of this node
     * are at or over {@code admission_high_mark}, those that are down, whose index has failed or whose shard of the key
     * misses writes that it dropped included once one is: this node, when it is one of them, by its own shard; another
     * replica by what it reported last, for {@code admission_pressure_ttl}. One replica is enough when it asks for it,
     * as it has little room left, unless it is down or its index has failed. Nothing is persisted on any replica then,
     * and nothing is hinted. Nothing is refused when {@code json_index.skip_validation} is true.
     *
     * @see Index#admitWrite(DecoratedKey, ClientState)
     */
    public void admitWrite(DecoratedKey key)
    {
        IndexView current = view.get();
        if (!checksWrites(current))
            return;

        int highMark = DatabaseDescriptor.getRawConfig().json_index.admission_high_mark;
        String overload = overload(key, current.column().ksName, highMark);
        if (overload != null)
        {
            metrics.writesRefused.mark();
            throw new OverloadedException("The JSON index " + current.metadata().name + ' ' + overload);
        }
    }

    private boolean checksWrites(IndexView current)
    {
        return !inert && current.handlesDocuments() && !DatabaseDescriptor.getRawConfig().json_index.skip_validation;
    }

    /**
     * Rejects a document that is not valid JSON, is over a limit of the index or breaks one of its rules. Before it
     * parses a document it takes a permit for the heap of the parse from the space of the validation, and waits for it
     * at most until the deadline of the request; then it refuses the write as overloaded. A text over
     * {@code max_document_bytes} is rejected without a permit. Nothing is checked when
     * {@code json_index.skip_validation} is true.
     *
     * @param deadlineNanos the deadline of the request, the same for every update of a statement or a batch
     * @see Index#validate(PartitionUpdate, ClientState, long)
     */
    public void validate(PartitionUpdate update, ClientState state, long deadlineNanos)
    {
        IndexView current = view.get();
        if (!checksWrites(current))
            return;

        for (Row row : update.rows())
        {
            Cell<?> cell = row.getCell(current.column());
            if (cell != null && !cell.isTombstone())
                validate(cell.buffer(), current, deadlineNanos);
        }
    }

    /**
     * As {@link #validate(PartitionUpdate, ClientState, long)}, for an update without a request: the wait is bounded
     * by the write timeout from now.
     *
     * @see Index#validate(PartitionUpdate, ClientState)
     */
    public void validate(PartitionUpdate update, ClientState state)
    {
        validate(update, state, nanoTime() + DatabaseDescriptor.getWriteRpcTimeout(TimeUnit.NANOSECONDS));
    }

    /**
     * @return how the replicas of the key in the datacenter of this node are overloaded, null when they are not: one
     * has little room left, or {@link #isOverloaded(int, int, int)}, where a replica that is down, whose index has
     * failed or which is under the mark and whose shard misses writes counts apart, every other by its pressure
     */
    @Nullable
    private String overload(DecoratedKey key, String keyspace, int highMark)
    {
        TableQueues current = writableQueues();
        ShardQueue own = current == null ? null : current.queueOf(key);
        boolean isSelfOver = own != null && own.reportedPressure() >= highMark;
        long now = nanoTime();
        long ttl = pressureTtlNanos();
        // most writes end here, without a look at the replicas
        if (!isSelfOver && pressures.isEmpty(now, ttl))
            return null;

        AbstractReplicationStrategy strategy = Keyspace.open(keyspace).getReplicationStrategy();
        List<InetAddressAndPort> over = new ArrayList<>();
        List<InetAddressAndPort> under = new ArrayList<>();
        List<InetAddressAndPort> withoutRoom = new ArrayList<>();
        for (Replica replica : strategy.getNaturalReplicasForToken(key.getToken()))
        {
            InetAddressAndPort endpoint = replica.endpoint();
            if (!isInLocalDatacenter(endpoint))
                continue;
            boolean isOver = replica.isSelf() ? isSelfOver
                                              : pressures.percent(endpoint, key.getToken(), now, ttl) >= highMark;
            (isOver ? over : under).add(endpoint);
            if (isOver && (replica.isSelf() ? own.closesAdmission()
                                            : pressures.refusesAlone(endpoint, key.getToken(), now, ttl)))
                withoutRoom.add(endpoint);
        }
        // the lookups below take a lock of the node
        if (over.isEmpty())
            return null;
        String name = view.get().metadata().name;
        Predicate<InetAddressAndPort> isDownOrFailed = replica ->
            !FailureDetector.instance.isAlive(replica) ||
            IndexStatusManager.instance.getIndexStatus(replica, keyspace, name) == Index.Status.BUILD_FAILED;
        Predicate<InetAddressAndPort> isHealing = replica ->
            own != null && replica.equals(FBUtilities.getBroadcastAddressAndPort())
            ? own.missesWrites()
            : pressures.isHealing(replica, key.getToken(), now, ttl);
        if (count(withoutRoom, isDownOrFailed) < withoutRoom.size())
            return "has little room left for more writes on a replica of the key";
        int unavailable = count(over, isDownOrFailed);
        // one that is over the mark and misses writes builds them only once fewer writes come
        return isOverloaded(over.size() - unavailable, unavailable + count(under, isDownOrFailed.or(isHealing)),
                            over.size() + under.size())
               ? "is overloaded, misses writes, has failed or is down on more than half of the replicas of the key in " +
                 "the datacenter"
               : null;
    }

    private static int count(List<InetAddressAndPort> replicas, Predicate<InetAddressAndPort> counts)
    {
        int count = 0;
        for (InetAddressAndPort replica : replicas)
        {
            if (counts.test(replica))
                count++;
        }
        return count;
    }

    /**
     * Decides which replicas count as overloaded. One that is down, whose index has failed or whose shard misses writes
     * that it dropped serves no query of the key, so the others must be kept from failing too: it counts once another
     * is over the mark, and never alone, or the writes would be refused until it is back. That an index is being built
     * otherwise counts for nothing. One whose shard misses writes and is over the mark counts as the others over it: it
     * builds their rows only once its pressure falls.
     *
     * @param overMark the other replicas, with a pressure at or over the mark
     * @param unavailable the replicas that serve no query of the key, but those counted in the first ones
     * @param replicas all the replicas of the key in the datacenter
     * @return whether more than half of the replicas count
     */
    @VisibleForTesting
    static boolean isOverloaded(int overMark, int unavailable, int replicas)
    {
        return overMark > 0 && 2L * (overMark + unavailable) > replicas;
    }

    private static boolean isInLocalDatacenter(InetAddressAndPort endpoint)
    {
        return DatabaseDescriptor.getLocalDataCenter()
                                 .equals(DatabaseDescriptor.getEndpointSnitch().getDatacenter(endpoint));
    }

    private static long pressureTtlNanos()
    {
        return TimeUnit.MILLISECONDS.toNanos(
            DatabaseDescriptor.getRawConfig().json_index.admission_pressure_ttl.toMilliseconds());
    }

    private void validate(ByteBuffer document, IndexView current, long deadline)
    {
        DocumentLimits limits = current.limits();
        if (document.remaining() > limits.maxDocumentBytes)
            throw invalid(current, "The document has " + document.remaining() + " bytes, more than " +
                                   limits.maxDocumentBytes);

        long bound = ParseBounds.NODE.tree(document.remaining(), limits.maxParsedValues);
        ParseSpace.Permit permit;
        try
        {
            permit = space.get().acquire(bound, Math.max(0, deadline - nanoTime()), TimeUnit.NANOSECONDS);
        }
        catch (InterruptedException e)
        {
            throw new UncheckedInterruptedException(e);
        }
        if (permit == null)
        {
            metrics.writesRefused.mark();
            throw new OverloadedException("The JSON index " + current.metadata().name + " has no space to validate " +
                                          "the document in time");
        }
        try (ParseSpace.Permit taken = permit)
        {
            DocumentValidator.validate(document, limits, current.vectorPaths(), current.options().indexedPaths());
        }
        catch (InvalidJsonException e)
        {
            throw invalid(current, e.getMessage());
        }
    }

    private static InvalidRequestException invalid(IndexView current, String reason)
    {
        return new InvalidRequestException("Invalid document for the JSON index " + current.metadata().name + ": " +
                                           reason);
    }

    /**
     * The indexer of an update of the write path: it takes back the handle of {@link #prepareWrite}, notes the epoch
     * of the memtable and queues the entry when the write completes. An update without a handle, or with one of queues
     * closed since, gets a refresh entry.
     *
     * @see Index#indexerFor
     */
    @Nullable
    public Index.Indexer indexerFor(DecoratedKey key,
                                    RegularAndStaticColumns columns,
                                    long nowInSec,
                                    WriteContext context,
                                    IndexTransaction.Type transactionType,
                                    Memtable memtable)
    {
        TableQueues current = writableQueues();
        // the updates of builds and of rebuild_index have no memtable, and are not followed
        if (current == null || memtable == null || !handles(transactionType))
            return null;
        Index.PreparedWrite handle = context instanceof CassandraWriteContext
                                     ? ((CassandraWriteContext) context).takePreparedWrite(index)
                                     : null;
        if (handle instanceof PreparedEntry)
        {
            PreparedEntry prepared = (PreparedEntry) handle;
            if (prepared.table() == current)
                return prepared.indexer(memtable);
            // prepared on queues closed since: they give its bytes back, and the current ones read the row
            prepared.abort();
        }
        return PreparedEntry.withoutHandle(current, key, memtable);
    }

    /** @see Index.Group#indexerFor */
    @Nullable
    public Index.Indexer indexerFor(Predicate<Index> indexSelector,
                                    DecoratedKey key,
                                    RegularAndStaticColumns columns,
                                    long nowInSec,
                                    WriteContext context,
                                    IndexTransaction.Type transactionType,
                                    Memtable memtable)
    {
        return indexerFor(key, columns, nowInSec, context, transactionType, memtable);
    }

    /**
     * Only the updates of the write path: compactions and cleanups are not followed.
     *
     * @see Index.Group#handles(IndexTransaction.Type)
     */
    public boolean handles(IndexTransaction.Type type)
    {
        return type == IndexTransaction.Type.UPDATE;
    }

    /** @see Index#preparesWrites() */
    public boolean preparesWrites()
    {
        return !inert;
    }

    /**
     * Makes the entry of the update on the write thread, and charges it to the share of the table when there is
     * room. Never waits.
     *
     * @return null while no shard is open, or for an index that does not handle the documents
     * @see Index#prepareWrite
     */
    @Nullable
    public Index.PreparedWrite prepareWrite(PartitionUpdate update, WriteOptions options)
    {
        TableQueues current = writableQueues();
        return current == null ? null : current.prepare(update, waitsForRoom(options));
    }

    /**
     * @return whether a write with these options waits for room in the queue: only those of the commit log replay,
     * when nothing else uses the mutation stage. Every other write is applied and never waits: what finds no room is
     * dropped, and its shard has a gap.
     */
    static boolean waitsForRoom(WriteOptions options)
    {
        return options == WriteOptions.FOR_COMMITLOG_REPLAY;
    }

    /** @see Index#abortWrite */
    public void abortWrite(Index.PreparedWrite prepared)
    {
        if (prepared instanceof PreparedEntry)
            ((PreparedEntry) prepared).abort();
    }

    /**
     * @return the pressure on the shard of the key, null when it is under {@code admission_high_mark} and the shard
     * misses no write that it dropped
     * @see Index#reportedPressure
     */
    @Nullable
    public Index.ReportedPressure reportedPressure(PartitionUpdate update)
    {
        TableQueues current = writableQueues();
        if (current == null)
            return null;
        ShardQueue queue = current.queueOf(update.partitionKey());
        int percent = queue.reportedPressure();
        boolean servesReads = !queue.missesWrites();
        if (servesReads && percent < DatabaseDescriptor.getRawConfig().json_index.admission_high_mark)
            return null;
        return new Index.ReportedPressure(queue.slice(), percent, queue.closesAdmission(), servesReads);
    }

    /**
     * Keeps the pressure for the admission of the next writes, unless the replica is in another datacenter.
     *
     * @see Index#onReplicaPressure
     */
    public void onReplicaPressure(InetAddressAndPort replica, Index.ReportedPressure pressure)
    {
        if (isInLocalDatacenter(replica))
            pressures.add(replica, pressure, nanoTime(), pressureTtlNanos());
    }

    /** @return whether no replica has reported a pressure lately that this node counts */
    @VisibleForTesting
    public boolean knowsNoPressure()
    {
        return pressures.isEmpty(nanoTime(), pressureTtlNanos());
    }

    /** @see Index#notifyIndexerAboutRowsInFullyExpiredSSTables() */
    public boolean notifyIndexerAboutRowsInFullyExpiredSSTables()
    {
        return false;
    }
}
