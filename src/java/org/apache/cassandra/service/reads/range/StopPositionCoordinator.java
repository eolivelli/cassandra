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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.PriorityQueue;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.IntConsumer;
import java.util.function.LongSupplier;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.MultiRangeReadCommand;
import org.apache.cassandra.db.MultiRangeReadResponse;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.partitions.AbstractUnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.PartitionIterators;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.ExpectedReadFailure;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexReadRequest;
import org.apache.cassandra.index.IndexReadResult;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.net.ReadRequestCallback;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.ExecutionTimeSensorAccumulator;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.reads.DataResolver;
import org.apache.cassandra.service.reads.repair.NoopReadRepair;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.service.reads.thresholds.WarningContext;
import org.apache.cassandra.service.reads.thresholds.WarningsSnapshot;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.NoSpamLogger;

import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * Coordinates a range read grouped by replica for a query plan whose replicas report where they stopped
 * ({@link Index.QueryPlan#usesStopPositions()}).
 * <p>
 * Each replica contacted for the ranges of the round is an <em>attempt</em>: its ranges, the position up to which it
 * has answered them and at most one unanswered request. A request carries the row and byte limits of the replica in
 * an {@link IndexReadRequest}, and the answer says in its {@link IndexReadResult} where the replica stopped: every
 * match up to its stop token is in the answer. As soon as an attempt has answered, it is asked again, from its own
 * stop position and for the ranges it has left, unless the rows received up to that position would fill the page.
 * <p>
 * The <em>frontier</em> is the lowest stop position of the attempts that have not completed their ranges. Every
 * place of every range has answered up to it, so the rows up to the frontier are merged, range by range, and emitted;
 * the rows after it are held. A place without rows up to the frontier takes part in the merge with an empty answer,
 * so that replica filtering protection asks it about the rows of the other places. The rows held, the rows emitted
 * and not yet consumed, and the byte limits of the unanswered requests are taken from a {@link RowReservation}, which
 * belongs to the coordinator of one round. An attempt at the frontier gets its request once its first byte limit is
 * free: rows held after the frontier are discarded for it, the furthest token first, except the first token that each
 * attempt holds after the frontier. The attempt that held them moves back to just before their token, its rows after
 * that position are discarded and the answer it still owes is ignored; it is continued when the frontier reaches it.
 * When nothing can be discarded, the request waits until the rows held up to the frontier have been consumed and no
 * other request whose answer will be used is unanswered, and is then sent.
 * <p>
 * An ignored answer is dropped: its rows, its warnings and its index read result are not used, and it cannot fail the
 * read; a request that fails does, ignored or not. Short-read protection is not used: the continuations replace it.
 * A failed attempt fails the read.
 */
public class StopPositionCoordinator extends AbstractIterator<RowIterator> implements PartitionIterator
{
    private static final Logger logger = LoggerFactory.getLogger(StopPositionCoordinator.class);

    /** Sends the requests of a coordinator and hands it their answers. */
    interface Transport
    {
        /**
         * Sends a request. Its answer goes to {@link StopPositionCoordinator#onAnswer}, a failure to
         * {@link StopPositionCoordinator#onFailure}, on any thread.
         */
        void send(StopPositionCoordinator coordinator, Request request);
    }

    private final PartitionRangeReadCommand command;
    private final List<RangeState> ranges;
    private final Map<InetAddressAndPort, Attempt> attempts;
    private final Transport transport;
    private final Dispatcher.RequestTime requestTime;
    private final QueryInfoTracker.ReadTracker readTracker;
    private final int rowsWanted;
    private final long expectedBytes;
    private final IntConsumer onRangesComplete;
    private final LongSupplier clock;
    private final ExecutionTimeSensorAccumulator execTimeAccumulator;
    private final RequestSensors requestSensors;
    private final int vnodeRanges;

    // guarded by this
    private RowReservation reservation;
    private final Map<InetAddressAndPort, RequestFailureReason> failures = new HashMap<>();
    private WarningContext warnings;
    @Nullable
    private PartitionPosition emittedUpTo;
    private boolean emittedAll;
    private int rangesEmitted;
    private int answers;
    private boolean started;
    private boolean closed;
    private long firstByteLimit;
    // the bytes of the rows emitted that the consumer has not consumed yet
    private long unconsumedBytes;
    private int discardedTokens;
    private int discardedWhileUnanswered;
    private int ignoredAnswers;

    // read by the scheduler, written by the thread that consumes the rows
    private volatile int rowsEmitted;
    // the rows taken to be emitted and not consumed yet: for each range, those of the place that holds the most
    private volatile long rowsPending;

    private PartitionIterator piece;

    /**
     * @param command the range read
     * @param replicaPlans the ranges of the round, in token order
     * @param rowsWanted the rows that the round should return at most
     * @param expectedBytes the bytes that the round is expected to hold, to size its first reservation
     * @param onRangesComplete called with the vnode ranges completed each time ranges are emitted to their end
     */
    StopPositionCoordinator(PartitionRangeReadCommand command,
                            List<ReplicaPlan.ForRangeRead> replicaPlans,
                            int rowsWanted,
                            long expectedBytes,
                            Transport transport,
                            Dispatcher.RequestTime requestTime,
                            QueryInfoTracker.ReadTracker readTracker,
                            IntConsumer onRangesComplete,
                            LongSupplier clock)
    {
        assert !replicaPlans.isEmpty();
        this.command = command;
        this.rowsWanted = Math.max(1, rowsWanted);
        this.expectedBytes = expectedBytes;
        this.transport = transport;
        this.requestTime = requestTime;
        this.readTracker = readTracker;
        this.onRangesComplete = onRangesComplete;
        this.clock = clock;
        this.requestSensors = RequestTracker.instance.get();

        ranges = new ArrayList<>(replicaPlans.size());
        attempts = new LinkedHashMap<>();
        int vnodes = 0;
        for (ReplicaPlan.ForRangeRead plan : replicaPlans)
        {
            RangeState range = new RangeState(ranges.size(), plan, command.forSubRange(plan.range(), ranges.isEmpty()));
            ranges.add(range);
            vnodes += plan.vnodeCount();
            for (Replica replica : plan.contacts())
            {
                Attempt attempt = attempts.computeIfAbsent(replica.endpoint(), Attempt::new);
                attempt.add(range);
                range.places.add(attempt);
            }
            range.heldRows = new long[range.places.size()];
        }
        vnodeRanges = vnodes;
        execTimeAccumulator = new ExecutionTimeSensorAccumulator(attempts.size());
    }

    /**
     * @return a coordinator that sends its requests through messaging
     */
    static StopPositionCoordinator overMessaging(PartitionRangeReadCommand command,
                                                 List<ReplicaPlan.ForRangeRead> replicaPlans,
                                                 int rowsWanted,
                                                 long expectedBytes,
                                                 Dispatcher.RequestTime requestTime,
                                                 QueryInfoTracker.ReadTracker readTracker,
                                                 IntConsumer onRangesComplete)
    {
        return new StopPositionCoordinator(command, replicaPlans, rowsWanted, expectedBytes,
                                           MessagingTransport.instance, requestTime, readTracker, onRangesComplete,
                                           Clock.Global::nanoTime);
    }

    int vnodeRanges()
    {
        return vnodeRanges;
    }

    int endpoints()
    {
        return attempts.size();
    }

    PartitionRangeReadCommand command()
    {
        return command;
    }

    /**
     * Reserves the first bytes of the read and sends the first requests. If sending throws, the coordinator is closed.
     * When the floor of the reservation does not become free in time, nothing is sent and it fails: with
     * {@link OverloadedException} in the first round of a page, since then no request of the statement has been sent and
     * another coordinator may be tried, and with a read failure of reason {@link RequestFailureReason#INDEX_OVERLOADED}
     * in a later round.
     *
     * @param firstRound whether this is the first round of the page
     */
    void start(boolean firstRound)
    {
        Index.QueryPlan plan = command.indexQueryPlan();
        Index.RowSpace space = plan == null ? null : plan.rowSpace();
        RowReservation started = RowReservation.start(space, expectedBytes, clock, deadlineNanos());
        if (started == null)
        {
            if (!firstRound)
            {
                throw new ReadFailureException(consistencyLevel(), 0, blockFor(), false,
                                               Collections.singletonMap(FBUtilities.getBroadcastAddressAndPort(),
                                                                        RequestFailureReason.INDEX_OVERLOADED));
            }
            OverloadedException overloaded = new OverloadedException(
                String.format("The coordinator could not reserve %s in %s for the rows of an index read",
                              FBUtilities.prettyPrintMemory(RowReservation.FLOOR), space.name()));
            ExpectedReadFailure.logAtLimitedRate(overloaded);
            throw overloaded;
        }
        List<Request> toSend;
        synchronized (this)
        {
            reservation = started;
            this.started = true;
            firstByteLimit = Math.max(RowReservation.FLOOR, reservation.free() / attempts.size());
            toSend = schedule();
        }
        try
        {
            send(toSend);
        }
        catch (Throwable t)
        {
            close();
            throw t;
        }
    }

    private void send(List<Request> requests)
    {
        for (Request request : requests)
        {
            Tracing.trace("Sending a range read with stop positions to {} for {} ranges, limits {}",
                          request.attempt.endpoint, request.ranges.size(), request.limits);
            transport.send(this, request);
        }
    }

    @Override
    protected RowIterator computeNext()
    {
        while (true)
        {
            if (piece != null)
            {
                if (piece.hasNext())
                    return piece.next();
                piece.close();
                piece = null;
            }

            List<Piece> next = null;
            List<Request> toSend;
            int completed = 0;
            synchronized (this)
            {
                toSend = schedule();
                if (toSend.isEmpty())
                {
                    while (true)
                    {
                        throwIfFailed();
                        if (emittedAll)
                            break;
                        PartitionPosition frontier = frontier();
                        if (frontier == null || emittedUpTo == null || frontier.compareTo(emittedUpTo) > 0)
                        {
                            int before = rangesEmitted;
                            next = takePiece(frontier);
                            completed = rangesEmitted - before;
                            break;
                        }
                        toSend = schedule();
                        if (!toSend.isEmpty())
                            break;
                        long left = deadlineNanos() - clock.getAsLong();
                        if (left <= 0)
                            throw failure(true);
                        try
                        {
                            TimeUnit.NANOSECONDS.timedWait(this, left);
                        }
                        catch (InterruptedException e)
                        {
                            Thread.currentThread().interrupt();
                            throw failure(true);
                        }
                    }
                }
            }
            send(toSend);
            if (completed > 0)
                onRangesComplete.accept(completed);
            if (next != null)
                piece = resolve(next);
            else if (toSend.isEmpty() && emittedAll)
            {
                updateCoordinatorWarnings();
                return endOfData();
            }
        }
    }

    private long deadlineNanos()
    {
        return requestTime.computeDeadline(DatabaseDescriptor.getRangeRpcTimeout(NANOSECONDS));
    }

    private void throwIfFailed()
    {
        if (!failures.isEmpty())
            throw failure(false);
    }

    /**
     * @return the exception that ends the read, classified as a read callback does: an abort for a warning threshold
     * aborted by a replica, a timeout when the deadline passed or every failure is a timeout, a failure otherwise
     */
    private RuntimeException failure(boolean deadlinePassed)
    {
        int received = Math.min(blockFor(), placesAnswered());
        boolean dataPresent = received > 0;
        Map<InetAddressAndPort, RequestFailureReason> reasons = new HashMap<>(failures);
        boolean timedOut = reasons.isEmpty() ? deadlinePassed : RequestCallback.isTimeout(reasons);
        WarningsSnapshot snapshot = updateCoordinatorWarnings();
        if (snapshot != null)
            snapshot.maybeAbort(command, consistencyLevel(), received, blockFor(), dataPresent, reasons);
        return timedOut ? new ReadTimeoutException(consistencyLevel(), received, blockFor(), dataPresent)
                        : new ReadFailureException(consistencyLevel(), received, blockFor(), dataPresent, reasons);
    }

    private synchronized int placesAnswered()
    {
        int places = 0;
        for (Attempt attempt : attempts.values())
        {
            if (attempt.answers > 0)
                places++;
        }
        return places;
    }

    @Nullable
    private WarningsSnapshot updateCoordinatorWarnings()
    {
        WarningContext context;
        synchronized (this)
        {
            context = warnings;
        }
        if (context == null)
            return null;
        WarningsSnapshot snapshot = context.snapshot();
        if (!snapshot.isEmpty())
            CoordinatorWarnings.update(command, snapshot);
        return snapshot;
    }

    private ConsistencyLevel consistencyLevel()
    {
        return ranges.get(0).plan.consistencyLevel();
    }

    private int blockFor()
    {
        return ranges.get(0).plan.readQuorum();
    }

    /**
     * @return the lowest stop position of the attempts that have not completed their ranges, or {@code null} when they
     * all have
     */
    @Nullable
    private PartitionPosition frontier()
    {
        PartitionPosition frontier = null;
        for (Attempt attempt : attempts.values())
        {
            if (!attempt.complete && (frontier == null || attempt.answeredUpTo.compareTo(frontier) < 0))
                frontier = attempt.answeredUpTo;
        }
        return frontier;
    }

    /**
     * Takes the rows held up to the frontier, or all of them when it is {@code null}, and moves the emitted position
     * there. Their bytes stay in use until they are consumed.
     */
    private List<Piece> takePiece(@Nullable PartitionPosition frontier)
    {
        Map<Integer, Piece> byRange = new TreeMap<>();
        for (RangeState range : ranges)
        {
            // every place of a range answered up to the frontier, also those without rows
            if (!range.emitted && (frontier == null || range.start.compareTo(frontier) < 0))
                byRange.put(range.index, new Piece(range));
        }
        for (Attempt attempt : attempts.values())
        {
            NavigableMap<PartitionPosition, Held> rows = attempt.held;
            if (frontier != null)
                rows = rows.headMap(frontier, true);
            for (Iterator<Held> it = rows.values().iterator(); it.hasNext(); )
            {
                Held held = it.next();
                byRange.computeIfAbsent(held.range.index, i -> new Piece(ranges.get(i)))
                       .add(attempt.endpoint, held);
                held.range.addHeldRows(attempt, -held.rows);
                unconsumedBytes += held.bytes;
                it.remove();
            }
        }

        int completed = 0;
        for (RangeState range : ranges)
        {
            if (!range.emitted && (frontier == null || range.endsAtOrBefore(frontier)))
            {
                range.emitted = true;
                completed += range.plan.vnodeCount();
            }
        }
        rangesEmitted += completed;
        long pending = 0;
        for (Piece piece : byRange.values())
            pending += piece.mostRows();
        rowsPending = pending;
        if (frontier == null)
            emittedAll = true;
        else
            emittedUpTo = frontier;
        return new ArrayList<>(byRange.values());
    }

    /**
     * Merges the rows of each place of each range, in token order. Every contacted place of a range has an answer,
     * empty if it holds no rows there, so that replica filtering protection asks it about the rows of the other places.
     */
    private PartitionIterator resolve(List<Piece> pieces)
    {
        List<PartitionIterator> merged = new ArrayList<>(pieces.size());
        ConsumedRows consumed = new ConsumedRows();
        for (Piece piece : pieces)
        {
            PieceResolver resolver = new PieceResolver(piece.range.command, piece.range.plan, requestTime, readTracker);
            for (Replica place : piece.range.plan.contacts())
            {
                List<ImmutableBTreePartition> rows = piece.rows.get(place.endpoint());
                ReadResponse response = new HeldResponse(rows == null ? Collections.emptyList() : rows);
                resolver.preprocess(Message.remoteResponse(place.endpoint(), Verb.RANGE_RSP, Message.NO_PARAMS,
                                                           response));
            }
            consumed.add(piece);
            merged.add(resolver.resolve());
        }
        return Transformation.apply(PartitionIterators.concat(merged), consumed);
    }

    /**
     * Counts the rows given to the consumer, after the merge, and gives back the bytes of the rows held for a partition
     * once the consumer has closed it, with those of the partitions before it that the merge dropped; the rest when
     * the piece is closed.
     */
    private final class ConsumedRows extends Transformation<RowIterator>
    {
        private final NavigableMap<PartitionPosition, Long> bytesByKey = new TreeMap<>();
        @Nullable
        private PartitionPosition current;

        void add(Piece piece)
        {
            for (Map.Entry<PartitionPosition, Long> key : piece.bytesByKey.entrySet())
                bytesByKey.merge(key.getKey(), key.getValue(), Long::sum);
        }

        @Override
        protected RowIterator applyToPartition(RowIterator partition)
        {
            current = partition.partitionKey();
            return Transformation.apply(partition, this);
        }

        @Override
        protected Row applyToRow(Row row)
        {
            rowsEmitted++;
            if (rowsPending > 0)
                rowsPending--;
            return row;
        }

        @Override
        protected void onPartitionClose()
        {
            if (current != null)
                consumed(bytesByKey.headMap(current, true));
        }

        @Override
        protected void onClose()
        {
            rowsPending = 0;
            consumed(bytesByKey);
        }

        private void consumed(NavigableMap<PartitionPosition, Long> keys)
        {
            long bytes = 0;
            for (long size : keys.values())
                bytes += size;
            keys.clear();
            if (bytes > 0)
                onConsumed(bytes);
        }
    }

    private void onConsumed(long bytes)
    {
        List<Request> toSend;
        synchronized (this)
        {
            if (closed)
                return;
            unconsumedBytes -= bytes;
            reservation.give(bytes);
            toSend = schedule();
            notifyAll();
        }
        send(toSend);
    }

    /**
     * Chooses the attempts to ask now and takes the byte limits of their requests.
     *
     * @return the requests to send, out of the lock
     */
    private List<Request> schedule()
    {
        if (!started || closed || !failures.isEmpty())
            return Collections.emptyList();

        PartitionPosition frontier = frontier();
        if (frontier == null)
            return Collections.emptyList();

        HeldRowCounts heldRows = new HeldRowCounts();
        List<Attempt> candidates = new ArrayList<>();
        List<Attempt> ahead = new ArrayList<>();
        for (Attempt attempt : attempts.values())
        {
            if (attempt.complete || attempt.unanswered != null)
                continue;
            boolean atFrontier = attempt.answeredUpTo.compareTo(frontier) == 0;
            // an attempt that moved back is continued when the frontier reaches it
            if (attempt.movedBack && !atFrontier)
                continue;
            if (attempt.answers > 0 && rowsEmitted + rowsPending + heldRows.upTo(attempt.answeredUpTo) >= rowsWanted)
                continue;
            if (atFrontier)
                candidates.add(attempt);
            else
                ahead.add(attempt);
        }
        // the attempts at the frontier first
        candidates.addAll(ahead);

        Discards discards = null;
        List<Request> requests = new ArrayList<>(candidates.size());
        int remaining = candidates.size();
        for (Attempt attempt : candidates)
        {
            boolean atFrontier = attempt.answeredUpTo.compareTo(frontier) == 0;
            long first = firstByteLimit;
            long byteLimit = attempt.answers == 0 ? first : Math.max(first, reservation.free() / remaining);
            remaining--;

            boolean taken = reservation.tryTake(byteLimit);
            if (!taken && byteLimit > first)
            {
                byteLimit = first;
                taken = reservation.tryTake(byteLimit);
            }
            if (!taken && atFrontier)
            {
                byteLimit = first;
                if (discards == null)
                    discards = new Discards(frontier);
                while (!taken && discards.discardOne())
                {
                    heldRows.invalidate();
                    taken = reservation.tryTake(byteLimit);
                }
                // rows up to the frontier leave the space once they are consumed: the request waits for that first
                if (!taken && unconsumedBytes == 0 && !holdsRowsUpTo(frontier) && !hasUnansweredUsedRequest())
                {
                    reservation.take(byteLimit);
                    taken = true;
                }
            }
            if (!taken)
                continue;

            attempt.movedBack = false;
            requests.add(attempt.request(byteLimit, rowLimit(attempt, heldRows)));
            if (discards != null)
                discards.anyUnanswered = true;
        }
        return requests;
    }

    private boolean holdsRowsUpTo(PartitionPosition frontier)
    {
        for (Attempt attempt : attempts.values())
        {
            if (!attempt.held.headMap(frontier, true).isEmpty())
                return true;
        }
        return false;
    }

    private boolean hasUnansweredUsedRequest()
    {
        for (Attempt attempt : attempts.values())
        {
            if (attempt.unanswered != null && !attempt.unanswered.ignored)
                return true;
        }
        return false;
    }

    /**
     * The first row limit of an attempt is its share of the page with a margin of half; each continuation asks for four
     * times the rows of the previous one, at most the rows still missing with the same margin.
     */
    private int rowLimit(Attempt attempt, HeldRowCounts heldRows)
    {
        long limit;
        if (attempt.answers == 0)
        {
            long share = (long) rowsWanted * attempt.ranges.size() / ranges.size();
            limit = share + share / 2;
        }
        else
        {
            long missing = Math.max(1, rowsWanted - rowsEmitted - rowsPending - heldRows.upTo(attempt.answeredUpTo));
            limit = Math.min(4L * attempt.lastRowLimit, missing + missing / 2);
        }
        return (int) Math.max(1, Math.min(Integer.MAX_VALUE, limit));
    }

    /**
     * The rows held up to a position: for each range, those of the place that holds the most. The counts of the ranges
     * are summed once per scheduling, when first needed.
     */
    private final class HeldRowCounts
    {
        // the rows held in the ranges before each range
        private long[] before;

        void invalidate()
        {
            before = null;
        }

        long upTo(PartitionPosition position)
        {
            if (before == null)
            {
                before = new long[ranges.size() + 1];
                for (int i = 0; i < ranges.size(); i++)
                    before[i + 1] = before[i] + ranges.get(i).mostHeldRows();
            }
            int range = rangeAt(position);
            return range < 0 ? 0 : before[range] + ranges.get(range).mostHeldRowsUpTo(position);
        }
    }

    /**
     * @return the index of the last range that starts at or before the position, or -1 if there is none
     */
    private int rangeAt(PartitionPosition position)
    {
        int low = 0;
        int high = ranges.size() - 1;
        int found = -1;
        while (low <= high)
        {
            int middle = (low + high) >>> 1;
            if (ranges.get(middle).start.compareTo(position) <= 0)
            {
                found = middle;
                low = middle + 1;
            }
            else
            {
                high = middle - 1;
            }
        }
        return found;
    }

    /**
     * Discards, one token at a time, the rows of the furthest token held after the frontier, except the first token
     * that each attempt holds after it, and moves the attempt that held them back to just before that token. The
     * attempts are ordered once by their last token held; only the attempt that discards changes.
     */
    private final class Discards
    {
        private final PartitionPosition frontier;
        private final PriorityQueue<Attempt> byLastToken;
        boolean anyUnanswered;

        Discards(PartitionPosition frontier)
        {
            this.frontier = frontier;
            this.byLastToken = new PriorityQueue<>(Math.max(1, attempts.size()),
                                                   (a, b) -> b.lastToken().compareTo(a.lastToken()));
            for (Attempt attempt : attempts.values())
            {
                if (canDiscard(attempt))
                    byLastToken.add(attempt);
                if (attempt.unanswered != null)
                    anyUnanswered = true;
            }
        }

        private boolean canDiscard(Attempt attempt)
        {
            Map.Entry<PartitionPosition, Held> first = attempt.held.higherEntry(frontier);
            return first != null && !attempt.lastToken().equals(first.getKey().getToken());
        }

        /**
         * @return false if there was nothing to discard
         */
        boolean discardOne()
        {
            Attempt furthest = byLastToken.poll();
            if (furthest == null)
                return false;
            PartitionPosition position = furthest.lastToken().minKeyBound();
            if (position.compareTo(frontier) < 0)
                position = frontier;
            furthest.moveBack(position);
            discardedTokens++;
            if (anyUnanswered)
                discardedWhileUnanswered++;
            if (canDiscard(furthest))
                byLastToken.add(furthest);
            return true;
        }
    }

    /**
     * Takes the answer of a request. An answer to an ignored request is dropped.
     *
     * @param params the parameters of the answer, with its warnings and its index read result
     * @param rowsByRange the partitions of the answer for each range of the request, in its order; not read if the
     * request is ignored
     */
    void onAnswer(Request request, InetAddressAndPort from, Map<ParamType, Object> params,
                  List<List<ImmutableBTreePartition>> rowsByRange)
    {
        List<Request> toSend;
        synchronized (this)
        {
            if (closed || request.answered)
                return;
            request.answered = true;
            Attempt attempt = request.attempt;
            answers++;
            attempt.unanswered = null;
            reservation.give(request.byteLimit);
            if (request.ignored)
            {
                ignoredAnswers++;
            }
            else
            {
                RequestFailureReason reason = answerFailure(request, from, params);
                if (reason != null)
                {
                    failures.put(from, reason);
                    notifyAll();
                    return;
                }
                take(request, rowsByRange, ((IndexReadResult) params.get(ParamType.INDEX_READ_RESULT)).stopPosition);
            }
            toSend = schedule();
            notifyAll();
        }
        send(toSend);
    }

    /**
     * @return why an answer that is not ignored fails the read: a warning threshold aborted by the replica, an index
     * read result that is missing, malformed, refused by the plan or that does not move past the position asked from;
     * {@code null} if it does not
     */
    @Nullable
    private RequestFailureReason answerFailure(Request request, InetAddressAndPort from, Map<ParamType, Object> params)
    {
        if (WarningContext.isSupported(params.keySet()))
        {
            RequestFailureReason reason = updateWarnings(params, from);
            if (reason != null)
                return reason;
        }
        IndexReadResult result = (IndexReadResult) params.get(ParamType.INDEX_READ_RESULT);
        RequestFailureReason reason = readResultFailure(command.indexQueryPlan(), from, result, request.bounds());
        if (reason != null)
            return reason;
        Token stop = result.stopPosition;
        if (stop != null && stop.maxKeyBound().compareTo(request.attempt.answeredUpTo) <= 0)
        {
            // a replica always moves past one token: an answer that does not would be asked again forever
            NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 1, TimeUnit.SECONDS,
                             "Failing the answer of {}: it stopped at {}, not after the position asked from",
                             from, stop);
            return RequestFailureReason.UNKNOWN;
        }
        return null;
    }

    /**
     * Holds the rows of an answer up to its stop position and moves its attempt there, or completes it.
     */
    private void take(Request request, List<List<ImmutableBTreePartition>> rowsByRange, @Nullable Token stop)
    {
        Attempt attempt = request.attempt;
        // a stop at the greatest token has passed every token
        PartitionPosition upTo = stop == null || stop.equals(stop.getPartitioner().getMaximumToken())
                                 ? null
                                 : stop.maxKeyBound();
        for (int i = 0; i < rowsByRange.size(); i++)
        {
            RangeState range = request.ranges.get(i);
            for (ImmutableBTreePartition partition : rowsByRange.get(i))
            {
                // a replica answers up to its stop position; anything after it is asked again
                if (upTo != null && partition.partitionKey().compareTo(upTo) > 0)
                    continue;
                attempt.hold(range, partition);
            }
        }
        attempt.answers++;
        attempt.lastRowLimit = request.limits.rowLimit;
        if (upTo == null)
            attempt.complete = true;
        else
            attempt.answeredUpTo = upTo;
        if (!attempt.endIsMinimum() && attempt.answeredUpTo.compareTo(attempt.end()) >= 0)
            attempt.complete = true;
    }

    /**
     * Takes the failure of a request: it fails the read.
     */
    void onFailure(Request request, InetAddressAndPort from, RequestFailureReason reason)
    {
        synchronized (this)
        {
            if (closed)
                return;
            if (!request.answered)
            {
                request.answered = true;
                request.attempt.unanswered = null;
                reservation.give(request.byteLimit);
            }
            failures.put(from, reason);
            notifyAll();
        }
    }

    private synchronized RequestFailureReason updateWarnings(Map<ParamType, Object> params, InetAddressAndPort from)
    {
        if (warnings == null)
            warnings = new WarningContext();
        return warnings.updateCounters(params, from);
    }

    @Override
    public void close()
    {
        boolean first;
        synchronized (this)
        {
            // nothing is sent once closed, also while the piece gives back its bytes
            first = !closed;
            closed = true;
        }
        try
        {
            if (piece != null)
                piece.close();
        }
        finally
        {
            synchronized (this)
            {
                if (reservation != null)
                    reservation.close();
                notifyAll();
            }
            // every replica once, with the times of all its answers, whether its attempt completed or not
            if (first && requestSensors != null)
            {
                for (Attempt attempt : attempts.values())
                    attempt.flushExecutionTime();
            }
        }
    }

    @VisibleForTesting
    synchronized int discardedTokens()
    {
        return discardedTokens;
    }

    @VisibleForTesting
    synchronized int discardedWhileUnanswered()
    {
        return discardedWhileUnanswered;
    }

    @VisibleForTesting
    synchronized int ignoredAnswers()
    {
        return ignoredAnswers;
    }

    @VisibleForTesting
    synchronized long firstByteLimit()
    {
        return firstByteLimit;
    }

    /**
     * @return the bytes in use: those of the rows held, of the rows emitted and not consumed, and the byte limits of
     * the unanswered requests
     */
    @VisibleForTesting
    synchronized long accountedBytes()
    {
        long bytes = heldBytes() + unconsumedBytes;
        for (Attempt attempt : attempts.values())
        {
            if (attempt.unanswered != null)
                bytes += attempt.unanswered.byteLimit;
        }
        return bytes;
    }

    /**
     * @return the bytes that the reservation has in use, or -1 if it is closed or not started
     */
    @VisibleForTesting
    synchronized long usedBytes()
    {
        return reservation == null || reservation.isClosed() ? -1 : reservation.used();
    }

    @VisibleForTesting
    synchronized long heldBytes()
    {
        long bytes = 0;
        for (Attempt attempt : attempts.values())
        {
            for (Held held : attempt.held.values())
                bytes += held.bytes;
        }
        return bytes;
    }

    /**
     * Intersects the sub-ranges of a result with the ranges that its request asked: a sub-range that the replica joined
     * can span tokens between them.
     */
    static IndexReadResult intersect(IndexReadResult result, List<AbstractBounds<PartitionPosition>> asked)
    {
        if (result.notIndexed.isEmpty() && result.incomplete.isEmpty())
            return result;
        List<Range<Token>> askedTokens = new ArrayList<>(asked.size());
        for (AbstractBounds<PartitionPosition> bounds : asked)
            askedTokens.add(tokenRange(bounds));
        return new IndexReadResult(result.stopPosition,
                                   intersect(result.notIndexed, askedTokens),
                                   intersect(result.incomplete, askedTokens),
                                   result.queuedMillis);
    }

    private static List<Range<Token>> intersect(List<Range<Token>> reported, List<Range<Token>> asked)
    {
        List<Range<Token>> kept = new ArrayList<>();
        for (Range<Token> range : reported)
        {
            for (Range<Token> bound : asked)
                kept.addAll(range.intersectionWith(bound));
        }
        return kept;
    }

    /**
     * @return the tokens of a key range: those of its left bound are included when keys of that token may be in it
     */
    private static Range<Token> tokenRange(AbstractBounds<PartitionPosition> bounds)
    {
        Token left = bounds.left.getToken();
        Token right = bounds.right.getToken();
        boolean leftTokenIncluded = bounds.left.kind() != PartitionPosition.Kind.MAX_BOUND && !left.isMinimum();
        if (leftTokenIncluded && left instanceof Murmur3Partitioner.LongToken)
            left = new Murmur3Partitioner.LongToken(((Murmur3Partitioner.LongToken) left).token - 1);
        return new Range<>(left, right);
    }

    /** A range of the round, with its places. */
    private static final class RangeState
    {
        final int index;
        final ReplicaPlan.ForRangeRead plan;
        final PartitionRangeReadCommand command;
        final AbstractBounds<PartitionPosition> bounds;
        final PartitionPosition start;
        // the attempts of the contacted places, and the rows that each holds in the range
        final List<Attempt> places = new ArrayList<>();
        long[] heldRows;
        boolean emitted;

        RangeState(int index, ReplicaPlan.ForRangeRead plan, PartitionRangeReadCommand command)
        {
            this.index = index;
            this.plan = plan;
            this.command = command;
            this.bounds = command.dataRange().keyRange();
            this.start = bounds.inclusiveLeft() ? bounds.left.getToken().minKeyBound() : bounds.left;
        }

        boolean endIsMinimum()
        {
            return bounds.right.isMinimum();
        }

        void addHeldRows(Attempt place, int rows)
        {
            heldRows[places.indexOf(place)] += rows;
        }

        long mostHeldRows()
        {
            long most = 0;
            for (long rows : heldRows)
                most = Math.max(most, rows);
            return most;
        }

        /**
         * @return the rows held in the range up to the position by the place that holds the most there
         */
        long mostHeldRowsUpTo(PartitionPosition position)
        {
            long most = 0;
            for (Attempt place : places)
            {
                long rows = 0;
                for (Held held : place.held.subMap(start, true, position, true).values())
                {
                    if (held.range == this)
                        rows += held.rows;
                }
                most = Math.max(most, rows);
            }
            return most;
        }

        boolean endsAtOrBefore(PartitionPosition position)
        {
            return !endIsMinimum() && bounds.right.compareTo(position) <= 0;
        }

        /**
         * @return the command for the part of the range after the given position
         */
        PartitionRangeReadCommand after(PartitionPosition position)
        {
            PartitionRangeReadCommand asked = position.compareTo(start) <= 0
                                              ? command
                                              : command.forSubRange(AbstractBounds.bounds(position, false,
                                                                                          bounds.right,
                                                                                          bounds.inclusiveRight()),
                                                                    false);
            return asked.withUpdatedLimit(asked.limits().withCountedLimit(DataLimits.NO_LIMIT));
        }
    }

    /** One replica for the ranges it holds a place for. */
    final class Attempt
    {
        final InetAddressAndPort endpoint;
        final List<RangeState> ranges = new ArrayList<>();
        final NavigableMap<PartitionPosition, Held> held = new TreeMap<>();
        private final Map<Context, Map<Type, Double>> executionTimes = new HashMap<>();
        PartitionPosition answeredUpTo;
        boolean complete;
        boolean movedBack;
        int answers;
        int lastRowLimit;
        @Nullable
        Request unanswered;

        Attempt(InetAddressAndPort endpoint)
        {
            this.endpoint = endpoint;
        }

        void add(RangeState range)
        {
            if (ranges.isEmpty())
                answeredUpTo = range.start;
            ranges.add(range);
        }

        PartitionPosition end()
        {
            return ranges.get(ranges.size() - 1).bounds.right;
        }

        /**
         * @return the token of the last row held; only called when rows are held
         */
        Token lastToken()
        {
            return held.lastKey().getToken();
        }

        boolean endIsMinimum()
        {
            return ranges.get(ranges.size() - 1).endIsMinimum();
        }

        void hold(RangeState range, ImmutableBTreePartition partition)
        {
            Held previous = held.remove(partition.partitionKey());
            if (previous != null)
            {
                previous.range.addHeldRows(this, -previous.rows);
                reservation.give(previous.bytes);
            }
            Held kept = new Held(range, partition);
            held.put(partition.partitionKey(), kept);
            range.addHeldRows(this, kept.rows);
            reservation.take(kept.bytes);
        }

        /**
         * Takes the position as the stop position: the rows held after it are discarded, and the answer still owed
         * is ignored.
         */
        void moveBack(PartitionPosition position)
        {
            if (!complete && answeredUpTo.compareTo(position) <= 0)
                return;
            for (Held discarded : held.tailMap(position, false).values())
            {
                discarded.range.addHeldRows(this, -discarded.rows);
                reservation.give(discarded.bytes);
            }
            held.tailMap(position, false).clear();
            answeredUpTo = position;
            complete = false;
            movedBack = true;
            if (unanswered != null)
                unanswered.ignored = true;
        }

        Request request(long byteLimit, int rowLimit)
        {
            List<RangeState> asked = new ArrayList<>(ranges.size());
            List<PartitionRangeReadCommand> commands = new ArrayList<>(ranges.size());
            for (RangeState range : ranges)
            {
                if (range.endsAtOrBefore(answeredUpTo))
                    continue;
                asked.add(range);
                commands.add(range.after(answeredUpTo));
            }
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(Math.max(0, clock.getAsLong()
                                                                           - requestTime.startedAtNanos()));
            Request request = new Request(this, asked, commands, new IndexReadRequest(rowLimit, byteLimit,
                                                                                         elapsedMillis), byteLimit);
            unanswered = request;
            return request;
        }

        synchronized void accumulateExecutionTime(Context context, Type type, double value)
        {
            executionTimes.computeIfAbsent(context, c -> new HashMap<>()).merge(type, value, Double::sum);
        }

        /**
         * Adds the execution times of all the answers of the replica, once, when the read ends.
         */
        void flushExecutionTime()
        {
            Map<Context, Map<Type, Double>> times;
            synchronized (this)
            {
                times = new HashMap<>(executionTimes);
            }
            for (Map.Entry<Context, Map<Type, Double>> context : times.entrySet())
            {
                for (Map.Entry<Type, Double> type : context.getValue().entrySet())
                    execTimeAccumulator.accumulate(context.getKey(), type.getKey(), type.getValue());
            }
            execTimeAccumulator.onResponse(requestSensors);
        }
    }

    /** The rows of one partition held for a place. */
    private static final class Held
    {
        final RangeState range;
        final ImmutableBTreePartition partition;
        final long bytes;
        final int rows;

        Held(RangeState range, ImmutableBTreePartition partition)
        {
            this.range = range;
            this.partition = partition;
            long bytes = 0;
            Row staticRow = partition.staticRow();
            if (staticRow != null && !staticRow.isEmpty())
                bytes += staticRow.dataSize();
            int rows = 0;
            try (UnfilteredRowIterator iterator = partition.unfilteredIterator())
            {
                while (iterator.hasNext())
                {
                    Unfiltered unfiltered = iterator.next();
                    if (unfiltered.isRow())
                    {
                        bytes += ((Row) unfiltered).dataSize();
                        rows++;
                    }
                }
            }
            this.bytes = bytes;
            this.rows = rows;
        }
    }

    /** A request to one replica for the ranges it has left. */
    static final class Request
    {
        final Attempt attempt;
        final List<RangeState> ranges;
        final List<PartitionRangeReadCommand> commands;
        final IndexReadRequest limits;
        final long byteLimit;
        // the attempt moved back after the request was sent: its answer is not used
        volatile boolean ignored;
        // the request was answered or failed; guarded by the coordinator
        boolean answered;

        private Request(Attempt attempt, List<RangeState> ranges, List<PartitionRangeReadCommand> commands,
                        IndexReadRequest limits, long byteLimit)
        {
            this.attempt = attempt;
            this.ranges = ranges;
            this.commands = commands;
            this.limits = limits;
            this.byteLimit = byteLimit;
        }

        InetAddressAndPort endpoint()
        {
            return attempt.endpoint;
        }

        List<AbstractBounds<PartitionPosition>> bounds()
        {
            List<AbstractBounds<PartitionPosition>> bounds = new ArrayList<>(commands.size());
            for (PartitionRangeReadCommand asked : commands)
                bounds.add(asked.dataRange().keyRange());
            return bounds;
        }
    }

    /** The rows of the places of one range, up to the frontier, and their bytes by partition. */
    private static final class Piece
    {
        final RangeState range;
        final Map<InetAddressAndPort, List<ImmutableBTreePartition>> rows = new HashMap<>();
        final Map<PartitionPosition, Long> bytesByKey = new HashMap<>();
        final Map<InetAddressAndPort, Long> rowsByPlace = new HashMap<>();

        Piece(RangeState range)
        {
            this.range = range;
        }

        void add(InetAddressAndPort place, Held held)
        {
            rows.computeIfAbsent(place, p -> new ArrayList<>()).add(held.partition);
            bytesByKey.merge(held.partition.partitionKey(), held.bytes, Long::sum);
            rowsByPlace.merge(place, (long) held.rows, Long::sum);
        }

        long mostRows()
        {
            long most = 0;
            for (long rows : rowsByPlace.values())
                most = Math.max(most, rows);
            return most;
        }
    }

    /** The rows held for a place, handed to the merge as they are. */
    private static final class HeldResponse extends ReadResponse
    {
        private final List<ImmutableBTreePartition> partitions;

        HeldResponse(List<ImmutableBTreePartition> partitions)
        {
            this.partitions = partitions;
        }

        @Override
        public UnfilteredPartitionIterator makeIterator(ReadCommand command)
        {
            return new ListPartitions(command.metadata(), partitions);
        }

        @Override
        public ByteBuffer digest(ReadCommand command)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public ByteBuffer repairedDataDigest()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isRepairedDigestConclusive()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean mayIncludeRepairedDigest()
        {
            return false;
        }

        @Override
        public boolean isDigestResponse()
        {
            return false;
        }
    }

    private static final class ListPartitions extends AbstractUnfilteredPartitionIterator
    {
        private final TableMetadata metadata;
        private final Iterator<ImmutableBTreePartition> partitions;

        ListPartitions(TableMetadata metadata, List<ImmutableBTreePartition> partitions)
        {
            this.metadata = metadata;
            this.partitions = partitions.iterator();
        }

        @Override
        public TableMetadata metadata()
        {
            return metadata;
        }

        @Override
        public boolean hasNext()
        {
            return partitions.hasNext();
        }

        @Override
        public UnfilteredRowIterator next()
        {
            return partitions.next().unfilteredIterator();
        }
    }

    /**
     * Merges the rows of the places of a range without short-read protection: the continuations replace it.
     */
    private static final class PieceResolver extends DataResolver<EndpointsForRange, ReplicaPlan.ForRangeRead>
    {
        PieceResolver(ReadCommand command, ReplicaPlan.ForRangeRead plan, Dispatcher.RequestTime requestTime,
                      QueryInfoTracker.ReadTracker readTracker)
        {
            super(command, ReplicaPlan.shared(plan), NoopReadRepair.instance, requestTime, readTracker);
        }

        @Override
        protected UnfilteredPartitionIterator shortReadProtectedResponse(int i, ResolveContext context,
                                                                         @Nullable Runnable onShortRead)
        {
            return responses.get(i).payload.makeIterator(command);
        }
    }

    /**
     * Sends the requests as multi-range reads, each with its {@link IndexReadRequest}.
     */
    static final class MessagingTransport implements Transport
    {
        static final MessagingTransport instance = new MessagingTransport();

        @Override
        public void send(StopPositionCoordinator coordinator, Request request)
        {
            MultiRangeReadCommand multiRange = MultiRangeReadCommand.forSubrangeCommands(request.commands);
            Message<ReadCommand> message = multiRange.createMessage(false, coordinator.requestTime)
                                                     .withParam(ParamType.INDEX_READ_REQUEST, request.limits);
            MessagingService.instance().sendWithCallback(message, request.endpoint(),
                                                         new Callback(coordinator, request, multiRange));
        }
    }

    /**
     * Splits the answer of a replica by range, checks its index read result and hands both to the coordinator.
     */
    private static final class Callback implements ReadRequestCallback<ReadResponse>
    {
        private final StopPositionCoordinator coordinator;
        private final Request request;
        private final MultiRangeReadCommand multiRange;

        Callback(StopPositionCoordinator coordinator, Request request, MultiRangeReadCommand multiRange)
        {
            this.coordinator = coordinator;
            this.request = request;
            this.multiRange = multiRange;
        }

        @Override
        public Context sensorsContext()
        {
            return Context.from(coordinator.command);
        }

        @Override
        public RequestSensors getRequestSensors()
        {
            return coordinator.requestSensors;
        }

        @Override
        public void accumulateExecutionTimeSensor(Context context, Type type, double value)
        {
            request.attempt.accumulateExecutionTime(context, type, value);
        }

        @Override
        public void onResponse(Message<ReadResponse> response)
        {
            try
            {
                // the rows of an ignored answer are not read
                List<List<ImmutableBTreePartition>> rowsByRange = request.ignored ? Collections.emptyList()
                                                                                  : rowsByRange(response.payload);
                coordinator.onAnswer(request, response.from(), response.header.params(), rowsByRange);
            }
            catch (Throwable t)
            {
                JVMStabilityInspector.inspectThrowable(t);
                NoSpamLogger.log(logger, NoSpamLogger.Level.ERROR, 1, TimeUnit.SECONDS,
                                 "Failing the answer of {}: it could not be taken", response.from(), t);
                coordinator.onFailure(request, response.from(), RequestFailureReason.UNKNOWN);
            }
        }

        private List<List<ImmutableBTreePartition>> rowsByRange(ReadResponse payload)
        {
            List<List<ImmutableBTreePartition>> rowsByRange = new ArrayList<>(request.commands.size());
            MultiRangeReadResponse answer = (MultiRangeReadResponse) payload;
            for (PartitionRangeReadCommand asked : request.commands)
            {
                List<ImmutableBTreePartition> rows = new ArrayList<>();
                ReadResponse subrange = answer.subrangeResponse(multiRange, asked.dataRange().keyRange());
                try (UnfilteredPartitionIterator partitions = subrange.makeIterator(asked))
                {
                    while (partitions.hasNext())
                    {
                        try (UnfilteredRowIterator partition = partitions.next())
                        {
                            rows.add(ImmutableBTreePartition.create(partition));
                        }
                    }
                }
                rowsByRange.add(rows);
            }
            return rowsByRange;
        }

        @Override
        public void onFailure(InetAddressAndPort from, RequestFailureReason failureReason)
        {
            coordinator.onFailure(request, from, failureReason);
        }

        @Override
        public boolean invokeOnFailure()
        {
            return true;
        }

        @Override
        public boolean trackLatencyForSnitch(Verb responseVerb, boolean isTimeout)
        {
            return true;
        }
    }

    /**
     * @return the reason for which an answer fails: it has no index read result, or one that is malformed, or the plan
     * refuses it or fails to take it; {@code null} if the plan accepts it. The plan is handed the result with its
     * sub-ranges intersected with the ranges asked.
     */
    @Nullable
    static RequestFailureReason readResultFailure(@Nullable Index.QueryPlan plan,
                                                  InetAddressAndPort from,
                                                  @Nullable IndexReadResult result,
                                                  List<AbstractBounds<PartitionPosition>> asked)
    {
        if (result == null)
        {
            NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 1, TimeUnit.SECONDS,
                             "Failing the answer of {}: it has no index read result", from);
            return RequestFailureReason.UNKNOWN;
        }
        if (result.isMalformed())
        {
            NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 1, TimeUnit.SECONDS,
                             "Failing the answer of {} with a malformed index read result: {}",
                             from, result.malformedReason());
            return RequestFailureReason.UNKNOWN;
        }
        if (plan == null)
            return null;
        try
        {
            return plan.onReadResult(from, intersect(result, asked));
        }
        catch (Throwable t)
        {
            JVMStabilityInspector.inspectThrowable(t);
            NoSpamLogger.log(logger, NoSpamLogger.Level.ERROR, 1, TimeUnit.SECONDS,
                             "Failing the answer of {}: the index query plan failed to take its result", from, t);
            return RequestFailureReason.UNKNOWN;
        }
    }
}
