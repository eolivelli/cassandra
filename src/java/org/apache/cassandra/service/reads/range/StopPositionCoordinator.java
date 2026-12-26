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
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NoSuchElementException;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.IntConsumer;
import java.util.function.LongSupplier;

import javax.annotation.Nullable;

import com.codahale.metrics.Meter;
import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ExecutorLocals;
import org.apache.cassandra.concurrent.ScheduledExecutors;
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
import org.apache.cassandra.gms.FailureDetector;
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
import org.apache.cassandra.service.reads.ReadReadiness;
import org.apache.cassandra.service.reads.range.BatchedReplicaFilteringProtection.CompletionRead;
import org.apache.cassandra.service.reads.repair.NoopReadRepair;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.service.reads.thresholds.WarningContext;
import org.apache.cassandra.service.reads.thresholds.WarningsSnapshot;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.Closeable;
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
 * other request whose answer will be used is unanswered, and is then sent beyond the space; it does not wait for the
 * request of a slow attempt when each range that attempt has left has a substitute.
 * <p>
 * An ignored answer is dropped: its rows, its warnings and its index read result are not used, and it cannot fail the
 * read; a request that fails does, ignored or not. Short-read protection is not used: the continuations replace it.
 * <p>
 * A level that reads N replicas gives every range N <em>places</em>. When the plan {@linkplain
 * Index.QueryPlan#retriesPerRange() retries per range}, an attempt that fails with a retriable reason is replaced, for
 * each of its places, by a <em>substitute</em>: a replica of the range that the read has not contacted for it yet,
 * which takes all the ranges of the place, those completed included, from the stop position of the attempt it
 * replaces; the rows that the replaced attempt gave are kept. A range that a replica reports not indexed, or
 * incomplete when the plan refuses it as {@link RequestFailureReason#INDEX_RANGE_INCOMPLETE}, is read from a substitute
 * alone, from the position the answer started at, and the rows of the replica there are dropped. An attempt that does
 * not answer in three times the time its part of the ring is expected to take gets substitutes too, once per range,
 * and stays open: the first answer for a place wins it. When a range has no replica left the read fails. Otherwise a
 * failed attempt fails the read.
 * <p>
 * When the plan {@linkplain Index.QueryPlan#batchesCompletionReads() batches the completion reads}, the rows taken up
 * to the frontier go through a {@link BatchedReplicaFilteringProtection}, whose reads the coordinator sends. Their
 * bytes are taken from the reservation, with the priority of a request at the frontier. Each is sent to the replica of
 * the attempt that holds the place; one that fails, or whose replica is down, is a failure of that attempt, also when
 * it had completed its ranges, and the read is sent to its substitute.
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

        /**
         * Sends a completion read to the replica of an attempt. Its answer goes to
         * {@link StopPositionCoordinator#onCompletion}, a failure to
         * {@link StopPositionCoordinator#onCompletionFailure}, on any thread.
         */
        void sendCompletion(StopPositionCoordinator coordinator, CompletionRead read, Attempt attempt);

        /**
         * @return whether the node sees the replica up
         */
        default boolean isAlive(InetAddressAndPort endpoint)
        {
            return FailureDetector.instance.isAlive(endpoint);
        }

        /**
         * Runs the check of slow attempts every {@code periodNanos} after {@code delayNanos}, until the returned future
         * is cancelled. The check takes the lock of the coordinator and sends requests, so it must not run on
         * {@link ScheduledExecutors#scheduledFastTasks}, whose thread advances the approximate clock of the node.
         */
        default ScheduledFuture<?> scheduleSlowChecks(Runnable check, long delayNanos, long periodNanos)
        {
            return ScheduledExecutors.scheduledTasks.scheduleWithFixedDelay(check, delayNanos, periodNanos,
                                                                            NANOSECONDS);
        }
    }

    /** The fewest nanoseconds after which an attempt counts as slow. */
    @VisibleForTesting
    static final long MIN_SLOW_NANOS = TimeUnit.MILLISECONDS.toNanos(100);
    /**
     * The fewest nanoseconds that must be left before the deadline for an attempt to be retried: with less, the read
     * fails with the failure of the attempt, a timeout as such.
     */
    @VisibleForTesting
    static final long MIN_RETRY_NANOS = TimeUnit.MILLISECONDS.toNanos(100);
    /** The most partitions that the first window of completion reads completes: the size of the answers is unknown. */
    @VisibleForTesting
    static final int FIRST_COMPLETION_WINDOW = 4;
    private static final long SLOW_CHECK_PERIOD_NANOS = MIN_SLOW_NANOS / 4;
    // the answers whose times give the expected time of an attempt, the most recent ones
    private static final int MAX_TIMED_ANSWERS = 1024;

    private final PartitionRangeReadCommand command;
    private final List<RangeState> ranges;
    // every attempt, closed ones included, in the order they were made
    private final List<Attempt> attempts;
    private final int endpoints;
    private final boolean retries;
    private final boolean batchesCompletionReads;
    private final int maxMovedAttempts;
    private final long maxReadinessWaitNanos;
    private final Transport transport;
    private final Dispatcher.RequestTime requestTime;
    private final QueryInfoTracker.ReadTracker readTracker;
    private final long expectedBytes;
    private final IntConsumer onRangesComplete;
    private final LongSupplier clock;
    private final RequestSensors requestSensors;
    private final int vnodeRanges;

    // guarded by this
    // grows when the consumer reads past it
    private int rowsWanted;
    private RowReservation reservation;
    private final Map<InetAddressAndPort, RequestFailureReason> failures = new HashMap<>();
    // why other replicas were asked in place of these; only reported when the read fails
    private final Map<InetAddressAndPort, RequestFailureReason> replaced = new HashMap<>();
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
    private int slowMoves;
    private int discardedOfReplaced;
    // the largest row received
    private long largestRow;
    // for the answers used, their time without the time they were queued, per part of the ring asked
    private final ArrayDeque<Double> nanosPerRing = new ArrayDeque<>();
    @Nullable
    private ScheduledFuture<?> slowChecks;

    // read by the scheduler, written by the thread that consumes the rows
    private volatile int rowsEmitted;
    // the rows taken to be emitted and not consumed yet: for each range, those of the place that holds the most
    private volatile long rowsPending;

    // only used by the thread that consumes the rows
    private PartitionIterator piece;
    // the most partitions to complete in the next window of completion reads
    private int completionWindow = FIRST_COMPLETION_WINDOW;
    // the bytes that a completion read of the next window is expected to give at least
    private long expectedCompletion;

    /**
     * @param command the range read
     * @param replicaPlans the ranges of the round, in token order
     * @param rowsWanted the rows that the round should return, to size its requests; a consumer can read more, as a
     * limit on groups does to know that its last group has ended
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
        Map<InetAddressAndPort, Attempt> byEndpoint = new LinkedHashMap<>();
        int vnodes = 0;
        for (ReplicaPlan.ForRangeRead plan : replicaPlans)
        {
            RangeState range = new RangeState(ranges.size(), plan, command.forSubRange(plan.range(), ranges.isEmpty()));
            ranges.add(range);
            vnodes += plan.vnodeCount();
            for (Place place : range.places)
            {
                Attempt attempt = byEndpoint.computeIfAbsent(place.label, e -> new Attempt(e, false));
                attempt.add(place);
                attempt.open(place);
            }
        }
        attempts = new ArrayList<>(byEndpoint.values());
        endpoints = attempts.size();
        vnodeRanges = vnodes;
        Index.QueryPlan plan = command.indexQueryPlan();
        retries = plan != null && plan.retriesPerRange();
        batchesCompletionReads = plan != null && plan.batchesCompletionReads() && plan.rowSpace() != null;
        maxMovedAttempts = retries ? plan.maxMovedAttempts() : 0;
        maxReadinessWaitNanos = retries ? Math.max(0, plan.maxReadinessWaitNanos()) : 0;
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

    /**
     * @return the endpoints of the first attempts
     */
    int endpoints()
    {
        return endpoints;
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
            firstByteLimit = Math.max(RowReservation.FLOOR, reservation.free() / endpoints);
            toSend = schedule();
        }
        try
        {
            send(toSend);
            if (retries && maxMovedAttempts > 0)
            {
                // the check traces and sends for this statement
                ExecutorLocals locals = ExecutorLocals.current();
                Runnable check = () -> {
                    try (Closeable ignored = locals.get())
                    {
                        checkSlowAttempts();
                    }
                };
                // nothing is slow before the first delay
                ScheduledFuture<?> checks = transport.scheduleSlowChecks(check, MIN_SLOW_NANOS,
                                                                         SLOW_CHECK_PERIOD_NANOS);
                boolean cancel;
                synchronized (this)
                {
                    slowChecks = checks;
                    cancel = closed;
                }
                if (cancel)
                    checks.cancel(false);
            }
        }
        catch (Throwable t)
        {
            close();
            throw t;
        }
    }

    /**
     * Sends requests from a thread that does not consume the rows: a failure to send fails the read, which would wait
     * for the answers otherwise.
     */
    private void sendOrFail(List<Request> requests)
    {
        try
        {
            send(requests);
        }
        catch (Throwable t)
        {
            JVMStabilityInspector.inspectThrowable(t);
            NoSpamLogger.log(logger, NoSpamLogger.Level.ERROR, 1, TimeUnit.SECONDS,
                             "Failing an index read: its requests could not be sent", t);
            synchronized (this)
            {
                fail(FBUtilities.getBroadcastAddressAndPort(), RequestFailureReason.UNKNOWN);
                notifyAll();
            }
        }
    }

    private void send(List<Request> requests)
    {
        for (Request request : requests)
        {
            Tracing.trace("Sending a range read with stop positions to {} for {} ranges, limits {}",
                          request.attempt.endpoint, request.places.size(), request.limits);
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
                // the consumer has all the rows it was expected to want and asks for more: one row at a time, which
                // suits groups of one row
                if (rowsEmitted >= rowsWanted && rowsPending == 0)
                    rowsWanted = rowsEmitted + 1;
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
                        awaitEventOrFail();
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

    /**
     * Waits for an event until the deadline, under the lock; the read fails when it has passed.
     */
    private void awaitEventOrFail()
    {
        long left = deadlineNanos() - clock.getAsLong();
        if (left <= 0)
            throw failure(true);
        try
        {
            awaitEvent(left);
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
            throw failure(true);
        }
    }

    /**
     * Waits for an answer, a failure or a change of the attempts, under the lock.
     */
    @VisibleForTesting
    void awaitEvent(long nanos) throws InterruptedException
    {
        TimeUnit.NANOSECONDS.timedWait(this, nanos);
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
        Map<InetAddressAndPort, RequestFailureReason> reasons;
        boolean timedOut;
        synchronized (this)
        {
            timedOut = failures.isEmpty() ? deadlinePassed : RequestCallback.isTimeout(failures);
            reasons = new HashMap<>(replaced);
            reasons.putAll(failures);
        }
        WarningsSnapshot snapshot = updateCoordinatorWarnings();
        if (snapshot != null)
            snapshot.maybeAbort(command, consistencyLevel(), received, blockFor(), dataPresent, reasons);
        return timedOut ? new ReadTimeoutException(consistencyLevel(), received, blockFor(), dataPresent)
                        : new ReadFailureException(consistencyLevel(), received, blockFor(), dataPresent, reasons);
    }

    /**
     * @return the replicas that answered, without those that failed later, as at a completion read
     */
    @VisibleForTesting
    synchronized int placesAnswered()
    {
        int places = 0;
        for (Attempt attempt : attempts)
        {
            InetAddressAndPort endpoint = attempt.endpoint;
            if (attempt.answers > 0 && !failures.containsKey(endpoint) && !replaced.containsKey(endpoint))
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
     * @return the lowest stop position of the open attempts that have not completed their ranges, or {@code null} when
     * they all have
     */
    @Nullable
    private PartitionPosition frontier()
    {
        PartitionPosition frontier = null;
        for (Attempt attempt : attempts)
        {
            if (attempt.isOpen() && !attempt.complete
                && (frontier == null || attempt.answeredUpTo.compareTo(frontier) < 0))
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
        // the rows that closed attempts gave are kept too
        for (Attempt attempt : attempts)
        {
            NavigableMap<PartitionPosition, Held> rows = attempt.held;
            if (frontier != null)
                rows = rows.headMap(frontier, true);
            for (Iterator<Held> it = rows.values().iterator(); it.hasNext(); )
            {
                Held held = it.next();
                byRange.computeIfAbsent(held.place.range.index, i -> new Piece(ranges.get(i))).add(held);
                held.place.heldRows -= held.rows;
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
     * Merges the rows of each place of each range, in token order. Every place of a range has an answer, empty if it
     * holds no rows there, so that replica filtering protection asks it about the rows of the other places. The answer
     * of a place carries the replica of the attempt that holds it last.
     */
    private PartitionIterator resolve(List<Piece> pieces)
    {
        ConsumedRows consumed = new ConsumedRows();
        for (Piece piece : pieces)
            consumed.add(piece);
        if (batchesCompletionReads && !pieces.isEmpty()
            && resolver(pieces.get(0).range).needsReplicaFilteringProtection())
        {
            return Transformation.apply(new BatchedReplicaFilteringProtection(this, command, pieces, consumed),
                                        consumed);
        }
        List<PartitionIterator> merged = new ArrayList<>(pieces.size());
        for (Piece piece : pieces)
        {
            List<List<ImmutableBTreePartition>> rows = new ArrayList<>(piece.range.places.length);
            for (Place place : piece.range.places)
                rows.add(piece.rows(place));
            merged.add(resolver(piece.range, rows, false).resolve());
        }
        return Transformation.apply(PartitionIterators.concat(merged), consumed);
    }

    private PieceResolver resolver(RangeState range)
    {
        return new PieceResolver(range.command, range.plan, requestTime, readTracker);
    }

    /**
     * @param rows the rows of each place of the range, in key order
     * @param completed whether the rows are completed: they are then read once, and removed from their list as they are
     */
    private PieceResolver resolver(RangeState range, List<List<ImmutableBTreePartition>> rows, boolean completed)
    {
        PieceResolver resolver = resolver(range);
        for (int i = 0; i < range.places.length; i++)
        {
            ReadResponse response = new HeldResponse(rows.get(i), completed);
            resolver.preprocess(Message.remoteResponse(range.places[i].label, Verb.RANGE_RSP, Message.NO_PARAMS,
                                                       response));
        }
        return resolver;
    }

    /**
     * Merges rows that were completed: they go through the row filter, and no replica is asked about them.
     *
     * @param rows the rows of each place of the range, in key order; a partition is removed once it is merged, since
     * its bytes are given back before those that follow it are consumed
     */
    PartitionIterator resolveCompleted(RangeState range, List<List<ImmutableBTreePartition>> rows)
    {
        return resolver(range, rows, true).resolveCompleted();
    }

    /**
     * @return the rows that the round still has to return, at least 1
     */
    int rowsMissing()
    {
        return Math.max(1, rowsWanted - rowsEmitted);
    }

    /**
     * Takes the bytes that the completion reads of a partition are expected to need, which stay in use until its rows
     * are consumed: the rows held after the frontier are discarded for them, as for a request at the frontier.
     *
     * @param first whether the partition is the first one of its window, which gets its bytes whatever is free
     * @return false if the bytes are not free
     */
    synchronized boolean takeForCompletion(long bytes, boolean first)
    {
        boolean taken = reservation.tryTake(bytes);
        PartitionPosition frontier = taken ? null : frontier();
        if (frontier != null)
        {
            // rows are not discarded, to be read again, when that cannot be enough
            if (!first && !reservation.canHold(bytes, bytesHeldAfter(frontier)))
                return false;
            Discards discards = new Discards(frontier);
            while (!taken && discards.discardOne())
                taken = reservation.tryTake(bytes);
        }
        if (!taken)
        {
            if (!first)
                return false;
            reservation.take(bytes);
        }
        unconsumedBytes += bytes;
        return true;
    }

    private long bytesHeldAfter(PartitionPosition position)
    {
        long bytes = 0;
        for (Attempt attempt : attempts)
        {
            for (Held held : attempt.held.tailMap(position, false).values())
                bytes += held.bytes;
        }
        return bytes;
    }

    /**
     * @return the bytes that a completion read is expected to give at least, 0 before the first window
     */
    long expectedCompletion()
    {
        return expectedCompletion;
    }

    /**
     * @return the most partitions to complete in a window, when the space and the page allow them
     */
    int completionWindow()
    {
        return completionWindow;
    }

    /**
     * Sizes the next window of completion reads after one that is answered.
     *
     * @param largest the most bytes that one of its reads gave; one large partition is forgotten by halves
     * @param grow whether to double the partitions to complete in a window, up to {@code most}
     */
    void completedWindow(long largest, boolean grow, int most)
    {
        expectedCompletion = Math.max(largest, expectedCompletion / 2);
        if (grow)
            completionWindow = (int) Math.min(most, 2L * completionWindow);
    }

    /**
     * Sends completion reads and waits until all of them are answered, by the replicas they are sent to or by their
     * substitutes, or the read fails.
     *
     * @param sent marked with every read sent, those sent again to a substitute included
     */
    void complete(List<CompletionRead> reads, Meter sent)
    {
        while (true)
        {
            List<CompletionRead> completions;
            List<Request> toSend;
            synchronized (this)
            {
                while (true)
                {
                    throwIfFailed();
                    completions = assign(reads);
                    throwIfFailed();
                    // the substitutes that it made may have ranges to read
                    toSend = schedule();
                    if (!completions.isEmpty() || !toSend.isEmpty())
                        break;
                    if (areAnswered(reads))
                        return;
                    awaitEventOrFail();
                }
            }
            send(toSend);
            sent.mark(completions.size());
            for (CompletionRead read : completions)
            {
                Tracing.trace("Requesting {} rows in partition {} from {} for replica filtering protection",
                              read.rows, read.command.partitionKey(), read.asked.endpoint);
                transport.sendCompletion(this, read, read.asked);
            }
        }
    }

    private static boolean areAnswered(List<CompletionRead> reads)
    {
        for (CompletionRead read : reads)
        {
            if (!read.answered)
                return false;
        }
        return true;
    }

    /**
     * Gives the completion reads that are not sent, or that failed, the attempt that holds their place. An attempt
     * whose replica is down fails first, so that its substitutes are asked.
     *
     * @return the reads to send, out of the lock; none if the read failed
     */
    private List<CompletionRead> assign(List<CompletionRead> reads)
    {
        List<CompletionRead> unsent = new ArrayList<>();
        for (CompletionRead read : reads)
        {
            if (!read.answered && read.asked == null)
                unsent.add(read);
        }
        Set<Attempt> alive = new HashSet<>();
        for (int i = 0; i < unsent.size(); )
        {
            Attempt holder = holder(unsent.get(i).place, unsent);
            if (holder == null)
                return Collections.emptyList();
            if (!alive.contains(holder))
            {
                if (!transport.isAlive(holder.endpoint))
                {
                    onCompletionFailed(holder, holder.endpoint, RequestFailureReason.NODE_DOWN);
                    if (!failures.isEmpty())
                        return Collections.emptyList();
                    // the reads before were given other attempts, which are up
                    continue;
                }
                alive.add(holder);
            }
            unsent.get(i).asked = holder;
            i++;
        }
        return unsent;
    }

    /**
     * @param unsent the reads not sent: their places without an open attempt get substitutes together, so that a
     * replica stands for more of them
     * @return the attempt that holds the place, or {@code null} if its last one failed and no replica is left
     */
    @Nullable
    private Attempt holder(Place place, List<CompletionRead> unsent)
    {
        if (place.open.isEmpty())
        {
            // the attempt failed after the range was emitted, when no substitute was needed
            Set<Place> alone = new LinkedHashSet<>();
            for (CompletionRead read : unsent)
            {
                if (read.place.open.isEmpty())
                    alone.add(read.place);
            }
            InetAddressAndPort failed = place.label;
            if (!retryTimeLeft() || !substitute(new ArrayList<>(alone), place.range.bounds.right, true, false, false))
            {
                fail(failed, replaced.get(failed));
                return null;
            }
        }
        for (Attempt attempt : place.open)
        {
            if (attempt.endpoint.equals(place.label))
                return attempt;
        }
        // the attempt that answered failed, and the one opened when it was slow has not answered yet
        return place.last();
    }

    /**
     * @return whether the read waits for the answer of the attempt
     */
    synchronized boolean isAsked(CompletionRead read, Attempt attempt)
    {
        return !closed && !read.answered && read.asked == attempt;
    }

    /**
     * Takes the answer of a completion read. That of a replica that is no longer asked for it is dropped.
     *
     * @param partition the rows of the replica, or {@code null} if it has none
     * @param bytes the size of the rows
     */
    void onCompletion(CompletionRead read, Attempt attempt, InetAddressAndPort from, Map<ParamType, Object> params,
                      @Nullable ImmutableBTreePartition partition, long bytes)
    {
        List<Request> toSend;
        synchronized (this)
        {
            if (!isAsked(read, attempt))
                return;
            RequestFailureReason reason = WarningContext.isSupported(params.keySet()) ? updateWarnings(params, from)
                                                                                      : null;
            if (reason != null)
            {
                fail(from, reason);
            }
            else
            {
                reservation.give(read.expectedBytes);
                reservation.take(bytes);
                unconsumedBytes += bytes - read.expectedBytes;
                read.partition = partition;
                read.bytes = bytes;
                // last: when the space throws, the read is failed as not answered
                read.answered = true;
            }
            toSend = schedule();
            notifyAll();
        }
        sendOrFail(toSend);
    }

    /**
     * Takes the failure of a completion read: one that is retried is sent again by {@link #complete}, to a substitute.
     */
    void onCompletionFailure(CompletionRead read, Attempt attempt, InetAddressAndPort from,
                             RequestFailureReason reason)
    {
        List<Request> toSend;
        synchronized (this)
        {
            if (!isAsked(read, attempt))
                return;
            read.asked = null;
            onCompletionFailed(attempt, from, reason);
            toSend = schedule();
            notifyAll();
        }
        sendOrFail(toSend);
    }

    /**
     * Replaces the attempt of a completion read that failed, if it was not replaced already, or fails the read.
     */
    private void onCompletionFailed(Attempt attempt, InetAddressAndPort from, RequestFailureReason reason)
    {
        if (!isRetriable(reason))
            fail(from, reason);
        else if (attempt.isOpen())
            onAttemptFailed(attempt, from, reason);
    }

    /**
     * Counts the rows given to the consumer, after the merge, and gives back the bytes of the rows held for a partition
     * once the consumer has closed it, with those of the partitions before it that the merge dropped; the rest when
     * the piece is closed.
     */
    final class ConsumedRows extends Transformation<RowIterator>
    {
        private final NavigableMap<PartitionPosition, Long> bytesByKey = new TreeMap<>();
        @Nullable
        private PartitionPosition current;

        void add(Piece piece)
        {
            for (Map.Entry<PartitionPosition, Long> key : piece.bytesByKey.entrySet())
                bytesByKey.merge(key.getKey(), key.getValue(), Long::sum);
        }

        /**
         * Adds the bytes that a completion read gave for a partition.
         */
        void add(CompletionRead read)
        {
            bytesByKey.merge(read.command.partitionKey(), read.bytes, Long::sum);
        }

        /**
         * Gives back the bytes of the partitions up to the key, consumed or dropped by the merge.
         */
        void consumedUpTo(PartitionPosition key)
        {
            consumed(bytesByKey.headMap(key, true));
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
                consumedUpTo(current);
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
        for (Attempt attempt : attempts)
        {
            if (!attempt.isOpen() || attempt.complete || attempt.unanswered != null)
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
            // a substitute may go under the floor, down to the largest row received, but only at the frontier: ahead of
            // it, it would take the space that is discarded for the attempts at the frontier again and again
            long least = atFrontier && attempt.substitute && largestRow > 0 && largestRow < first ? largestRow : first;
            long byteLimit = attempt.answers == 0 ? first : Math.max(first, reservation.free() / remaining);
            remaining--;

            boolean taken = reservation.tryTake(byteLimit);
            if (!taken && byteLimit > first)
            {
                byteLimit = first;
                taken = reservation.tryTake(byteLimit);
            }
            if (!taken && least < first && reservation.free() >= least)
            {
                byteLimit = reservation.free();
                taken = reservation.tryTake(byteLimit);
            }
            if (!taken && atFrontier)
            {
                byteLimit = least;
                if (discards == null)
                    discards = new Discards(frontier);
                while (!taken && discards.discardOne())
                {
                    heldRows.invalidate();
                    taken = reservation.tryTake(byteLimit);
                }
                // rows up to the frontier leave the space once they are consumed: the request waits for that first
                if (!taken && unconsumedBytes == 0 && !holdsRowsUpTo(frontier) && !mustWaitForAnswer())
                {
                    // reserved whatever is free: under the floor it would only take more requests
                    byteLimit = first;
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
        for (Attempt attempt : attempts)
        {
            if (!attempt.held.headMap(frontier, true).isEmpty())
                return true;
        }
        return false;
    }

    /**
     * @return whether a request whose answer will be used is unanswered; that of a slow attempt does not count when
     * each range it has left has a substitute, which could not be sent otherwise; those of the substitutes do
     */
    private boolean mustWaitForAnswer()
    {
        for (Attempt attempt : attempts)
        {
            if (attempt.hasUnansweredUsedRequest() && !attempt.isSubstitutedWhereUnfinished())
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
            long share = (long) rowsWanted * attempt.places.size() / ranges.size();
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
     * that each attempt, closed ones included, holds after it, and moves the attempt that held them back to just before
     * that token, as {@link #moveBack(Attempt, PartitionPosition)} says. The attempts are ordered by their
     * last token held, again after a discard that moved more than one attempt.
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
            fill();
            for (Attempt attempt : attempts)
            {
                if (attempt.unanswered != null)
                    anyUnanswered = true;
            }
        }

        private void fill()
        {
            byLastToken.clear();
            for (Attempt attempt : attempts)
            {
                if (canDiscard(attempt))
                    byLastToken.add(attempt);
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
            int moved = moveBack(furthest, position);
            discardedTokens++;
            if (anyUnanswered)
                discardedWhileUnanswered++;
            if (moved > 1)
                fill();
            else if (canDiscard(furthest))
                byLastToken.add(furthest);
            return true;
        }
    }

    /**
     * Moves an attempt back to a position, and with it every open attempt of a place whose rows that discards. The
     * other attempts that gave rows for a place that moves back, closed ones included, discard those after the
     * position too, since they are read again.
     *
     * @return the attempts that discarded rows or moved
     */
    private int moveBack(Attempt first, PartitionPosition position)
    {
        Set<Attempt> moved = new HashSet<>();
        ArrayDeque<Attempt> work = new ArrayDeque<>();
        work.add(first);
        while (!work.isEmpty())
        {
            Attempt attempt = work.poll();
            Set<Place> discarded = attempt.moveBack(position);
            if (discarded == null)
                continue;
            moved.add(attempt);
            // what the attempt reads again is not kept from the others that gave rows there
            for (Place place : attempt.openPlaces())
            {
                for (Attempt holder : place.holders)
                {
                    if (holder != attempt && holder.discard(place, position))
                    {
                        moved.add(holder);
                        discarded.add(place);
                    }
                }
            }
            for (Place place : discarded)
                work.addAll(place.open);
        }
        return moved.size();
    }

    /**
     * Takes the answer of a request. An answer to an ignored request, or of an attempt closed for all its places, is
     * dropped.
     *
     * @param params the parameters of the answer, with its warnings and its index read result
     * @param rowsByRange the partitions of the answer for each place of the request, in its order; not read if the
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
            if (request.ignored || !attempt.isOpen())
                ignoredAnswers++;
            else
                takeAnswer(request, from, params, rowsByRange);
            toSend = schedule();
            notifyAll();
        }
        sendOrFail(toSend);
    }

    /**
     * Takes an answer that is not ignored: it fails the read, it is retried, or its rows are held, those of the ranges
     * that it reports not indexed, or incomplete when the plan refuses that, apart, which are retried alone.
     */
    private void takeAnswer(Request request, InetAddressAndPort from, Map<ParamType, Object> params,
                            List<List<ImmutableBTreePartition>> rowsByRange)
    {
        Attempt attempt = request.attempt;
        if (WarningContext.isSupported(params.keySet()))
        {
            RequestFailureReason reason = updateWarnings(params, from);
            if (reason != null)
            {
                fail(from, reason);
                return;
            }
        }
        IndexReadResult result = (IndexReadResult) params.get(ParamType.INDEX_READ_RESULT);
        RequestFailureReason reason = readResultFailure(command.indexQueryPlan(), from, result, request.bounds());
        boolean incompleteRetried = retries && reason == RequestFailureReason.INDEX_RANGE_INCOMPLETE;
        if (reason != null && !incompleteRetried)
        {
            if (isRetriable(reason))
                onAttemptFailed(attempt, from, reason);
            else
                fail(from, reason);
            return;
        }
        Token stop = result.stopPosition;
        if (stop != null && stop.maxKeyBound().compareTo(request.from) <= 0)
        {
            // a replica always moves past one token: an answer that does not would be asked again forever
            NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 1, TimeUnit.SECONDS,
                             "Failing the answer of {}: it stopped at {}, not after the position asked from",
                             from, stop);
            fail(from, RequestFailureReason.UNKNOWN);
            return;
        }
        Map<Place, RequestFailureReason> reported = retries ? reportedPlaces(request, result, incompleteRetried)
                                                            : Collections.emptyMap();
        if (incompleteRetried && !reported.containsValue(RequestFailureReason.INDEX_RANGE_INCOMPLETE))
        {
            fail(from, reason);
            return;
        }
        recordTime(request, result);
        take(request, rowsByRange, stop, reported.keySet());
        // substituted together, so that a replica gets one request for all the ranges it takes over
        List<Place> alone = new ArrayList<>(reported.size());
        for (Map.Entry<Place, RequestFailureReason> entry : reported.entrySet())
        {
            Place place = entry.getKey();
            replaced.put(from, entry.getValue());
            attempt.close(place);
            if (!place.open.isEmpty())
                continue;
            if (!retryTimeLeft() || place.range.uncontacted(Collections.emptySet()) == null)
            {
                fail(from, entry.getValue());
                return;
            }
            alone.add(place);
        }
        substitute(alone, request.from, false, false, false);
    }

    /**
     * @return the places of the request whose range intersects a sub-range that the answer reports not indexed, or
     * incomplete if {@code incomplete}, with the reason to fail the read when no other replica is left for them
     */
    private Map<Place, RequestFailureReason> reportedPlaces(Request request, IndexReadResult result, boolean incomplete)
    {
        if (result.notIndexed.isEmpty() && (!incomplete || result.incomplete.isEmpty()))
            return Collections.emptyMap();
        IndexReadResult kept = intersect(result, request.bounds());
        Map<Place, RequestFailureReason> reported = new LinkedHashMap<>();
        for (int i = 0; i < request.places.size(); i++)
        {
            Range<Token> asked = tokenRange(request.commands.get(i).dataRange().keyRange());
            if (intersects(kept.notIndexed, asked))
                reported.put(request.places.get(i), RequestFailureReason.INDEX_NOT_AVAILABLE);
            else if (incomplete && intersects(kept.incomplete, asked))
                reported.put(request.places.get(i), RequestFailureReason.INDEX_RANGE_INCOMPLETE);
        }
        return reported;
    }

    private static boolean intersects(List<Range<Token>> reported, Range<Token> asked)
    {
        for (Range<Token> range : reported)
        {
            if (range.intersects(asked))
                return true;
        }
        return false;
    }

    /**
     * @return whether a failure of an attempt is retried on other replicas
     */
    private boolean isRetriable(RequestFailureReason reason)
    {
        if (!retries)
            return false;
        switch (reason)
        {
            case INDEX_NOT_AVAILABLE:
            case INDEX_BUILD_IN_PROGRESS:
            case INDEX_OVERLOADED:
            // a replica that has not applied the schema of the table yet
            case UNKNOWN_TABLE:
            case INCOMPATIBLE_SCHEMA:
            // a lost connection fails the request with a timeout
            case TIMEOUT:
            case NODE_DOWN:
                return true;
            default:
                return false;
        }
    }

    private void fail(InetAddressAndPort from, RequestFailureReason reason)
    {
        failures.put(from, reason);
    }

    /**
     * Holds the rows of an answer up to its stop position and moves its attempt there, or completes it. The answer wins
     * the places that another attempt also holds; the rows of the places it lost, or that are retried, are dropped.
     */
    private void take(Request request, List<List<ImmutableBTreePartition>> rowsByRange, @Nullable Token stop,
                      Set<Place> retried)
    {
        Attempt attempt = request.attempt;
        // a stop at the greatest token has passed every token
        PartitionPosition upTo = stop == null || stop.equals(stop.getPartitioner().getMaximumToken())
                                 ? null
                                 : stop.maxKeyBound();
        for (int i = 0; i < rowsByRange.size(); i++)
        {
            Place place = request.places.get(i);
            if (retried.contains(place) || !place.open.contains(attempt))
                continue;
            // the first answer for a place wins it
            for (Attempt other : new ArrayList<>(place.open))
            {
                if (other != attempt)
                    other.close(place);
            }
            place.label = attempt.endpoint;
            for (ImmutableBTreePartition partition : rowsByRange.get(i))
            {
                // a replica answers up to its stop position; anything after it is asked again
                if (upTo != null && partition.partitionKey().compareTo(upTo) > 0)
                    continue;
                attempt.hold(place, partition);
            }
        }
        attempt.answers++;
        attempt.lastRowLimit = request.limits.rowLimit;
        if (upTo == null)
            attempt.complete = true;
        else
            attempt.answeredUpTo = upTo;
        attempt.updateComplete();
    }

    /**
     * Records the time of an answer, without the time it was queued, per part of the ring it was asked for.
     */
    private void recordTime(Request request, IndexReadResult result)
    {
        if (!retries || request.ringPart <= 0)
            return;
        long nanos = clock.getAsLong() - request.sentAtNanos - TimeUnit.MILLISECONDS.toNanos(result.queuedMillis);
        if (nanosPerRing.size() == MAX_TIMED_ANSWERS)
            nanosPerRing.removeFirst();
        nanosPerRing.addLast(Math.max(0, nanos) / request.ringPart);
    }

    /**
     * Takes the failure of a request. Without retries it fails the read. With them, a failure of an attempt closed for
     * all its places is dropped, a retriable one replaces the attempt by substitutes, and any other fails the read.
     */
    void onFailure(Request request, InetAddressAndPort from, RequestFailureReason reason)
    {
        List<Request> toSend;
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
            if (!retries)
                fail(from, reason);
            else if (request.attempt.isOpen())
            {
                if (isRetriable(reason))
                    onAttemptFailed(request.attempt, from, reason);
                else
                    fail(from, reason);
            }
            toSend = schedule();
            notifyAll();
        }
        sendOrFail(toSend);
    }

    /**
     * Replaces a failed attempt: it is closed for all its places, and each place that has no other open attempt gets a
     * substitute, from the stop position of the attempt. The read fails when a place has no replica left, or when too
     * little time is left for another attempt.
     */
    private void onAttemptFailed(Attempt attempt, InetAddressAndPort from, RequestFailureReason reason)
    {
        List<Place> places = attempt.openPlaces();
        // closing the places can complete the attempt
        boolean complete = attempt.complete;
        replaced.put(from, reason);
        for (Place place : places)
            attempt.close(place);
        List<Place> alone = new ArrayList<>(places.size());
        for (Place place : places)
        {
            if (place.open.isEmpty() && !place.range.emitted)
                alone.add(place);
        }
        if (alone.isEmpty())
            return;
        if (!retryTimeLeft() || !substitute(alone, attempt.answeredUpTo, complete, attempt.movedBack, false))
        {
            fail(from, reason);
        }
    }

    /**
     * @return whether at least {@link #MIN_RETRY_NANOS} are left before the deadline
     */
    private boolean retryTimeLeft()
    {
        return deadlineNanos() - clock.getAsLong() >= MIN_RETRY_NANOS;
    }

    /**
     * Gives the places substitutes: for each, a replica of its range that the read has not contacted for it yet,
     * grouped by replica into new attempts from the position.
     *
     * @param complete whether the substitutes start complete, as the attempt they replace
     * @param movedBack whether the substitutes wait for the frontier, as the attempt they replace
     * @param slow whether the places are moved for being slow: a place without a replica left is then not moved
     * @return false if a place has no replica left and {@code slow} is false
     */
    private boolean substitute(List<Place> places, PartitionPosition position, boolean complete, boolean movedBack,
                               boolean slow)
    {
        Map<InetAddressAndPort, Attempt> byEndpoint = new LinkedHashMap<>();
        for (Place place : places)
        {
            InetAddressAndPort endpoint = place.range.uncontacted(byEndpoint.keySet());
            if (endpoint == null)
            {
                if (slow)
                    continue;
                return false;
            }
            place.range.contacted.add(endpoint);
            byEndpoint.computeIfAbsent(endpoint, e -> new Attempt(e, true)).add(place);
        }
        for (Attempt substitute : byEndpoint.values())
        {
            substitute.answeredUpTo = position;
            substitute.complete = complete;
            substitute.movedBack = movedBack;
            for (Place place : substitute.places)
            {
                substitute.open(place);
                if (!slow)
                    place.label = substitute.endpoint;
            }
            substitute.updateComplete();
            attempts.add(substitute);
            Tracing.trace("Substituting {} for {} ranges{}", substitute.endpoint, substitute.places.size(),
                          slow ? " of a slow replica" : "");
        }
        return true;
    }

    /**
     * Gives substitutes to the attempts that have waited for their answer more than three times the time it is expected
     * to take, at least {@link #MIN_SLOW_NANOS}, while at most {@link Index.QueryPlan#maxMovedAttempts()} replicas
     * owe an answer, however many attempts each has, and enough time is left for a retry. A place is moved from the
     * attempt opened last for it, a slow substitute included, and only to a replica not contacted for its range yet, so
     * at most as often as the range has replicas; the slow attempts stay open.
     */
    @VisibleForTesting
    void checkSlowAttempts()
    {
        List<Request> toSend;
        synchronized (this)
        {
            if (!started || closed || !failures.isEmpty() || !retryTimeLeft())
                return;
            // an attempt whose request is ignored waits for its answer too before it is continued
            List<Attempt> waiting = new ArrayList<>();
            Set<InetAddressAndPort> replicas = new HashSet<>();
            for (Attempt attempt : attempts)
            {
                if (attempt.isOpen() && attempt.unanswered != null)
                {
                    waiting.add(attempt);
                    replicas.add(attempt.endpoint);
                }
            }
            if (waiting.isEmpty() || replicas.size() > maxMovedAttempts)
                return;
            long now = clock.getAsLong();
            double median = medianNanosPerRing();
            for (Attempt attempt : waiting)
            {
                Request request = attempt.unanswered;
                if (now - request.sentAtNanos <= slowAfterNanos(request, median))
                    continue;
                List<Place> movable = new ArrayList<>();
                for (Place place : attempt.openPlaces())
                {
                    if (place.last() == attempt && !place.range.emitted)
                        movable.add(place);
                }
                int before = attempts.size();
                substitute(movable, attempt.answeredUpTo, false, attempt.movedBack, true);
                if (attempts.size() > before)
                    slowMoves++;
            }
            toSend = schedule();
            notifyAll();
        }
        sendOrFail(toSend);
    }

    /**
     * @return the time after which a request is slow: three times the median time per part of the ring of the answers
     * so far times its part, at least {@link #MIN_SLOW_NANOS}, or a third of the timeout of the statement without
     * answers; plus the time that the readiness of the index may hold it back
     */
    private long slowAfterNanos(Request request, double medianNanosPerRing)
    {
        long timeout = requestTime.computeTimeout(requestTime.startedAtNanos(),
                                                  DatabaseDescriptor.getRangeRpcTimeout(NANOSECONDS));
        long expected = medianNanosPerRing < 0
                        ? timeout / 3
                        : Math.max(MIN_SLOW_NANOS, (long) Math.min(Long.MAX_VALUE / 2,
                                                                   3 * medianNanosPerRing * request.ringPart));
        return expected + maxReadinessWaitNanos;
    }

    /**
     * @return the median of the times per part of the ring of the answers so far, or -1 without answers
     */
    private double medianNanosPerRing()
    {
        if (nanosPerRing.isEmpty())
            return -1;
        double[] times = new double[nanosPerRing.size()];
        int i = 0;
        for (double time : nanosPerRing)
            times[i++] = time;
        Arrays.sort(times);
        return times[times.length / 2];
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
        ScheduledFuture<?> checks;
        synchronized (this)
        {
            // nothing is sent once closed, also while the piece gives back its bytes
            first = !closed;
            closed = true;
            checks = slowChecks;
        }
        if (checks != null)
            checks.cancel(false);
        try
        {
            if (piece != null)
                piece.close();
        }
        finally
        {
            List<Attempt> all;
            synchronized (this)
            {
                if (reservation != null)
                    reservation.close();
                notifyAll();
                all = new ArrayList<>(attempts);
            }
            if (first && requestSensors != null)
                flushExecutionTimes(all);
        }
    }

    /**
     * Adds the execution times of every replica once, with the times of all its answers in all its attempts.
     */
    private void flushExecutionTimes(List<Attempt> all)
    {
        Map<InetAddressAndPort, Map<Context, Map<Type, Double>>> byEndpoint = new LinkedHashMap<>();
        for (Attempt attempt : all)
        {
            Map<Context, Map<Type, Double>> times = byEndpoint.computeIfAbsent(attempt.endpoint, e -> new HashMap<>());
            for (Map.Entry<Context, Map<Type, Double>> context : attempt.executionTimes().entrySet())
            {
                Map<Type, Double> types = times.computeIfAbsent(context.getKey(), c -> new HashMap<>());
                for (Map.Entry<Type, Double> type : context.getValue().entrySet())
                    types.merge(type.getKey(), type.getValue(), Double::sum);
            }
        }
        ExecutionTimeSensorAccumulator accumulator = new ExecutionTimeSensorAccumulator(byEndpoint.size());
        for (Map<Context, Map<Type, Double>> times : byEndpoint.values())
        {
            for (Map.Entry<Context, Map<Type, Double>> context : times.entrySet())
            {
                for (Map.Entry<Type, Double> type : context.getValue().entrySet())
                    accumulator.accumulate(context.getKey(), type.getKey(), type.getValue());
            }
            accumulator.onResponse(requestSensors);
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
     * @return the partitions discarded of ranges that an attempt had completed before it was replaced
     */
    @VisibleForTesting
    synchronized int discardedOfReplaced()
    {
        return discardedOfReplaced;
    }

    /**
     * @return the slow attempts that got substitutes
     */
    @VisibleForTesting
    synchronized int slowMoves()
    {
        return slowMoves;
    }

    /**
     * @return the attempts made, closed ones included
     */
    @VisibleForTesting
    synchronized int attemptCount()
    {
        return attempts.size();
    }

    /**
     * @return the bytes in use: those of the rows held, of the rows emitted and not consumed, and the byte limits of
     * the unanswered requests
     */
    @VisibleForTesting
    synchronized long accountedBytes()
    {
        long bytes = heldBytes() + unconsumedBytes;
        for (Attempt attempt : attempts)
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
        for (Attempt attempt : attempts)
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

    /**
     * @return the part of the ring that the tokens of a key range cover, 0 for a range within one token
     */
    private static double ringPart(AbstractBounds<PartitionPosition> bounds)
    {
        Token left = bounds.left.getToken();
        Token right = bounds.right.getToken();
        if (left.equals(right) && !left.isMinimum())
            return 0;
        return left.size(right);
    }

    /** A range of the round, with its places. */
    static final class RangeState
    {
        final int index;
        final ReplicaPlan.ForRangeRead plan;
        final PartitionRangeReadCommand command;
        final AbstractBounds<PartitionPosition> bounds;
        final PartitionPosition start;
        final Place[] places;
        // the replicas that the read contacted for the range, at any place
        final Set<InetAddressAndPort> contacted = new HashSet<>();
        boolean emitted;

        RangeState(int index, ReplicaPlan.ForRangeRead plan, PartitionRangeReadCommand command)
        {
            this.index = index;
            this.plan = plan;
            this.command = command;
            this.bounds = command.dataRange().keyRange();
            this.start = bounds.inclusiveLeft() ? bounds.left.getToken().minKeyBound() : bounds.left;
            this.places = new Place[plan.contacts().size()];
            int i = 0;
            for (Replica replica : plan.contacts())
            {
                places[i] = new Place(this, replica.endpoint());
                contacted.add(replica.endpoint());
                i++;
            }
        }

        boolean endIsMinimum()
        {
            return bounds.right.isMinimum();
        }

        /**
         * @return a candidate of the range that the read has not contacted for it: one of {@code preferred} if there is
         * one, so that one attempt takes more places, otherwise the first in the order of the plan
         */
        @Nullable
        InetAddressAndPort uncontacted(Set<InetAddressAndPort> preferred)
        {
            for (InetAddressAndPort endpoint : preferred)
            {
                if (!contacted.contains(endpoint) && plan.readCandidates().contains(endpoint))
                    return endpoint;
            }
            for (Replica replica : plan.readCandidates())
            {
                if (!contacted.contains(replica.endpoint()))
                    return replica.endpoint();
            }
            return null;
        }

        long mostHeldRows()
        {
            long most = 0;
            for (Place place : places)
                most = Math.max(most, place.heldRows);
            return most;
        }

        /**
         * @return the rows held in the range up to the position by the place that holds the most there
         */
        long mostHeldRowsUpTo(PartitionPosition position)
        {
            long most = 0;
            for (Place place : places)
            {
                long rows = 0;
                for (Attempt holder : place.holders)
                {
                    for (Held held : holder.held.subMap(start, true, position, true).values())
                    {
                        if (held.place == place)
                            rows += held.rows;
                    }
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

    /**
     * One of the replicas that a range is read from at the consistency level: the attempts open for it, one or two
     * while a slow attempt and its substitute compete, every attempt that was open for it, and the rows held for it.
     */
    static final class Place
    {
        final RangeState range;
        final List<Attempt> open = new ArrayList<>(2);
        final List<Attempt> holders = new ArrayList<>(1);
        // the replica of the attempt that holds the place last, which its answer to the merge carries
        InetAddressAndPort label;
        long heldRows;

        Place(RangeState range, InetAddressAndPort label)
        {
            this.range = range;
            this.label = label;
        }

        /**
         * @return the open attempt that was opened last
         */
        Attempt last()
        {
            return open.get(open.size() - 1);
        }
    }

    /** One replica for the places it holds. */
    final class Attempt
    {
        final InetAddressAndPort endpoint;
        // a substitute may ask for less than the floor
        final boolean substitute;
        // the places given to the attempt, in token order, also those it was closed for since
        final List<Place> places = new ArrayList<>();
        final NavigableMap<PartitionPosition, Held> held = new TreeMap<>();
        private final Map<Context, Map<Type, Double>> executionTimes = new HashMap<>();
        PartitionPosition answeredUpTo;
        boolean complete;
        boolean movedBack;
        int answers;
        int lastRowLimit;
        // the places this attempt is open for
        private int openPlaces;
        @Nullable
        Request unanswered;

        Attempt(InetAddressAndPort endpoint, boolean substitute)
        {
            this.endpoint = endpoint;
            this.substitute = substitute;
        }

        void add(Place place)
        {
            if (places.isEmpty())
                answeredUpTo = place.range.start;
            places.add(place);
            place.holders.add(this);
        }

        void open(Place place)
        {
            place.open.add(this);
            openPlaces++;
        }

        /**
         * Closes the attempt for a place: its rows there are kept. Closed for all its places, its answer is not used.
         */
        void close(Place place)
        {
            if (!place.open.remove(this))
                return;
            openPlaces--;
            if (openPlaces == 0)
            {
                if (unanswered != null)
                    unanswered.ignored = true;
            }
            else
            {
                updateComplete();
            }
        }

        boolean isOpen()
        {
            return openPlaces > 0;
        }

        List<Place> openPlaces()
        {
            List<Place> open = new ArrayList<>(openPlaces);
            for (Place place : places)
            {
                if (place.open.contains(this))
                    open.add(place);
            }
            return open;
        }

        boolean hasUnansweredUsedRequest()
        {
            return unanswered != null && !unanswered.ignored;
        }

        /**
         * @return whether each place that the attempt is open for, and whose range it has not finished, has another
         * attempt that was opened after it
         */
        boolean isSubstitutedWhereUnfinished()
        {
            for (Place place : places)
            {
                if (place.open.contains(this) && place.last() == this && !place.range.endsAtOrBefore(answeredUpTo))
                    return false;
            }
            return true;
        }

        /**
         * Completes the attempt when no place it is open for has a range left after its stop position.
         */
        void updateComplete()
        {
            if (complete)
                return;
            for (Place place : places)
            {
                if (place.open.contains(this) && !place.range.endsAtOrBefore(answeredUpTo))
                    return;
            }
            complete = true;
        }

        /**
         * @return the token of the last row held; only called when rows are held
         */
        Token lastToken()
        {
            return held.lastKey().getToken();
        }

        void hold(Place place, ImmutableBTreePartition partition)
        {
            Held previous = held.remove(partition.partitionKey());
            if (previous != null)
            {
                previous.place.heldRows -= previous.rows;
                reservation.give(previous.bytes);
            }
            Held kept = new Held(place, partition);
            held.put(partition.partitionKey(), kept);
            place.heldRows += kept.rows;
            reservation.take(kept.bytes);
            largestRow = Math.max(largestRow, kept.largestRow);
        }

        /**
         * Takes the position as the stop position, if the attempt is open: the rows held after it are discarded, and
         * the answer still owed is ignored. An open attempt whose stop position is at or before the position does not
         * change; a closed one only discards its rows after it.
         *
         * @return the places whose rows were discarded, or {@code null} if the attempt did not change
         */
        @Nullable
        Set<Place> moveBack(PartitionPosition position)
        {
            NavigableMap<PartitionPosition, Held> after = held.tailMap(position, false);
            boolean moves = isOpen() && (complete || answeredUpTo.compareTo(position) > 0);
            if (!moves && after.isEmpty())
                return null;
            Set<Place> discarded = new HashSet<>();
            for (Held row : after.values())
            {
                discarded(row);
                discarded.add(row.place);
            }
            after.clear();
            if (moves)
            {
                answeredUpTo = position;
                complete = false;
                movedBack = true;
                if (unanswered != null)
                    unanswered.ignored = true;
                // the rows may be of places it is closed for, and the others finished
                updateComplete();
            }
            return discarded;
        }

        /**
         * Discards the rows held for a place after the position.
         *
         * @return whether there were any
         */
        boolean discard(Place place, PartitionPosition position)
        {
            boolean any = false;
            for (Iterator<Held> it = held.tailMap(position, false).values().iterator(); it.hasNext(); )
            {
                Held row = it.next();
                if (row.place != place)
                    continue;
                discarded(row);
                it.remove();
                any = true;
            }
            return any;
        }

        private void discarded(Held row)
        {
            row.place.heldRows -= row.rows;
            reservation.give(row.bytes);
            if (!row.place.open.contains(this) && row.place.range.endsAtOrBefore(answeredUpTo))
                discardedOfReplaced++;
        }

        Request request(long byteLimit, int rowLimit)
        {
            List<Place> asked = new ArrayList<>(places.size());
            List<PartitionRangeReadCommand> commands = new ArrayList<>(places.size());
            double ringPart = 0;
            for (Place place : places)
            {
                if (!place.open.contains(this) || place.range.endsAtOrBefore(answeredUpTo))
                    continue;
                asked.add(place);
                PartitionRangeReadCommand after = place.range.after(answeredUpTo);
                commands.add(after);
                ringPart += ringPart(after.dataRange().keyRange());
            }
            assert !asked.isEmpty() : "a request without ranges";
            long now = clock.getAsLong();
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(Math.max(0, now - requestTime.startedAtNanos()));
            Request request = new Request(this, asked, commands, new IndexReadRequest(rowLimit, byteLimit,
                                                                                         elapsedMillis), byteLimit,
                                          answeredUpTo, now, ringPart);
            unanswered = request;
            return request;
        }

        synchronized void accumulateExecutionTime(Context context, Type type, double value)
        {
            executionTimes.computeIfAbsent(context, c -> new HashMap<>()).merge(type, value, Double::sum);
        }

        synchronized Map<Context, Map<Type, Double>> executionTimes()
        {
            return new HashMap<>(executionTimes);
        }
    }

    /** The rows of one partition held for a place. */
    static final class Held
    {
        final Place place;
        final ImmutableBTreePartition partition;
        final long bytes;
        final int rows;
        final long largestRow;

        Held(Place place, ImmutableBTreePartition partition)
        {
            this.place = place;
            this.partition = partition;
            long bytes = 0;
            long largest = 0;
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
                        int size = ((Row) unfiltered).dataSize();
                        bytes += size;
                        largest = Math.max(largest, size);
                        rows++;
                    }
                }
            }
            this.bytes = bytes;
            this.rows = rows;
            this.largestRow = largest;
        }
    }

    /** A request to one replica for the places it has left. */
    static final class Request
    {
        final Attempt attempt;
        final List<Place> places;
        final List<PartitionRangeReadCommand> commands;
        final IndexReadRequest limits;
        final long byteLimit;
        // the stop position of the attempt when the request was made
        final PartitionPosition from;
        final long sentAtNanos;
        // the part of the ring that the request asks
        final double ringPart;
        // the attempt moved back, or was closed for all its places, after the request was sent: its answer is not used
        volatile boolean ignored;
        // the request was answered or failed; guarded by the coordinator
        boolean answered;

        private Request(Attempt attempt, List<Place> places, List<PartitionRangeReadCommand> commands,
                        IndexReadRequest limits, long byteLimit, PartitionPosition from, long sentAtNanos,
                        double ringPart)
        {
            this.attempt = attempt;
            this.places = places;
            this.commands = commands;
            this.limits = limits;
            this.byteLimit = byteLimit;
            this.from = from;
            this.sentAtNanos = sentAtNanos;
            this.ringPart = ringPart;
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
    static final class Piece
    {
        final RangeState range;
        final Map<Place, List<ImmutableBTreePartition>> rows = new HashMap<>();
        final Map<PartitionPosition, Long> bytesByKey = new HashMap<>();
        final Map<Place, Long> rowsByPlace = new HashMap<>();

        Piece(RangeState range)
        {
            this.range = range;
        }

        void add(Held held)
        {
            rows.computeIfAbsent(held.place, p -> new ArrayList<>()).add(held.partition);
            bytesByKey.merge(held.partition.partitionKey(), held.bytes, Long::sum);
            rowsByPlace.merge(held.place, (long) held.rows, Long::sum);
        }

        /**
         * @return the rows of a place in key order: the attempts that held it give rows of disjoint positions
         */
        List<ImmutableBTreePartition> rows(Place place)
        {
            List<ImmutableBTreePartition> held = rows.get(place);
            if (held == null)
                return Collections.emptyList();
            held.sort((a, b) -> a.partitionKey().compareTo(b.partitionKey()));
            assert strictlyIncreasing(held) : "a place holds a partition twice";
            return held;
        }

        private static boolean strictlyIncreasing(List<ImmutableBTreePartition> partitions)
        {
            for (int i = 1; i < partitions.size(); i++)
            {
                if (partitions.get(i - 1).partitionKey().compareTo(partitions.get(i).partitionKey()) >= 0)
                    return false;
            }
            return true;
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
        private final boolean readOnce;

        HeldResponse(List<ImmutableBTreePartition> partitions, boolean readOnce)
        {
            this.partitions = partitions;
            this.readOnce = readOnce;
        }

        @Override
        public UnfilteredPartitionIterator makeIterator(ReadCommand command)
        {
            return new ListPartitions(command.metadata(), partitions, readOnce);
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
        private final List<ImmutableBTreePartition> partitions;
        private final boolean readOnce;
        private int next;

        /**
         * @param readOnce whether the list stops referring to a partition once it is returned
         */
        ListPartitions(TableMetadata metadata, List<ImmutableBTreePartition> partitions, boolean readOnce)
        {
            this.metadata = metadata;
            this.partitions = partitions;
            this.readOnce = readOnce;
        }

        @Override
        public TableMetadata metadata()
        {
            return metadata;
        }

        @Override
        public boolean hasNext()
        {
            return next < partitions.size();
        }

        @Override
        public UnfilteredRowIterator next()
        {
            if (!hasNext())
                throw new NoSuchElementException();
            ImmutableBTreePartition partition = readOnce ? partitions.set(next, null) : partitions.get(next);
            next++;
            return partition.unfilteredIterator();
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

        @Override
        protected boolean needsReplicaFilteringProtection()
        {
            return super.needsReplicaFilteringProtection();
        }

        @Override
        protected PartitionIterator resolveCompleted()
        {
            return super.resolveCompleted();
        }
    }

    /**
     * Sends the requests as multi-range reads, each with its {@link IndexReadRequest}.
     */
    static class MessagingTransport implements Transport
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

        @Override
        public void sendCompletion(StopPositionCoordinator coordinator, CompletionRead read, Attempt attempt)
        {
            // with the timeout of a single-partition read from now, not from the start of the statement, so that a
            // replica that does not answer is replaced before the deadline
            long expiresAt = coordinator.clock.getAsLong() + DatabaseDescriptor.getReadRpcTimeout(NANOSECONDS);
            Message<ReadCommand> message = Message.builder(read.command.createMessage(false, coordinator.requestTime))
                                                  .withExpiresAt(Math.min(coordinator.deadlineNanos(), expiresAt))
                                                  .build();
            MessagingService.instance().sendWithCallback(message, attempt.endpoint,
                                                         new CompletionCallback(coordinator, read, attempt));
        }
    }

    /**
     * Records the execution times of the answers of an attempt.
     */
    private abstract static class AttemptCallback implements ReadRequestCallback<ReadResponse>
    {
        final StopPositionCoordinator coordinator;
        final Attempt attempt;

        AttemptCallback(StopPositionCoordinator coordinator, Attempt attempt)
        {
            this.coordinator = coordinator;
            this.attempt = attempt;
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
            attempt.accumulateExecutionTime(context, type, value);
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

        /**
         * Fails an answer that could not be taken, which would leave the read to time out otherwise.
         */
        void failAnswer(InetAddressAndPort from, Throwable t)
        {
            JVMStabilityInspector.inspectThrowable(t);
            NoSpamLogger.log(logger, NoSpamLogger.Level.ERROR, 1, TimeUnit.SECONDS,
                             "Failing the answer of {}: it could not be taken", from, t);
            onFailure(from, RequestFailureReason.UNKNOWN);
        }
    }

    /**
     * Hands the rows that a replica answers to a completion read to the coordinator.
     */
    private static final class CompletionCallback extends AttemptCallback
    {
        private final CompletionRead read;

        CompletionCallback(StopPositionCoordinator coordinator, CompletionRead read, Attempt attempt)
        {
            super(coordinator, attempt);
            this.read = read;
        }

        @Override
        public void onResponse(Message<ReadResponse> response)
        {
            try
            {
                // the rows of an answer that is not used are not read
                if (!coordinator.isAsked(read, attempt))
                    return;
                ImmutableBTreePartition partition = null;
                try (UnfilteredPartitionIterator partitions = response.payload.makeIterator(read.command))
                {
                    if (partitions.hasNext())
                    {
                        try (UnfilteredRowIterator rows = partitions.next())
                        {
                            partition = ImmutableBTreePartition.create(rows);
                        }
                    }
                }
                long bytes = partition == null ? 0 : new Held(read.place, partition).bytes;
                coordinator.onCompletion(read, attempt, response.from(), response.header.params(), partition, bytes);
            }
            catch (Throwable t)
            {
                failAnswer(response.from(), t);
            }
        }

        @Override
        public void onFailure(InetAddressAndPort from, RequestFailureReason failureReason)
        {
            coordinator.onCompletionFailure(read, attempt, from, failureReason);
        }
    }

    /**
     * Splits the answer of a replica by range, checks its index read result and hands both to the coordinator.
     */
    private static final class Callback extends AttemptCallback
    {
        private final Request request;
        private final MultiRangeReadCommand multiRange;

        Callback(StopPositionCoordinator coordinator, Request request, MultiRangeReadCommand multiRange)
        {
            super(coordinator, request.attempt);
            this.request = request;
            this.multiRange = multiRange;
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
                failAnswer(response.from(), t);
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
        public boolean trackLatencyForSnitch(Verb responseVerb, boolean isTimeout)
        {
            return !ReadReadiness.mayHold(coordinator.command);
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
