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

package org.apache.cassandra.index.json.read;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import org.apache.cassandra.concurrent.ImmediateExecutor;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.JsonIndexOptions;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.exceptions.ExpectedReadFailure;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.exceptions.TableNotFoundException;
import org.apache.cassandra.index.IndexExpressionUnavailableException;
import org.apache.cassandra.index.IndexOverloadedException;
import org.apache.cassandra.index.json.engine.OperationStoppedException;
import org.apache.cassandra.index.json.space.SearchSpace;
import org.apache.cassandra.net.JsonIndexVerbs;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.Future;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;
import static org.apache.cassandra.concurrent.ScheduledExecutors.scheduledFastTasks;
import static org.apache.cassandra.net.Verb.JSON_INDEX_SEARCH_REQ;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;

/**
 * The searches that this node runs for the coordinators of sorted queries and counts, by any table. The thread that
 * receives a message only hands the search over. A search of a query that waits for a refresh holds no thread and no
 * slot meanwhile.
 * <p>
 * A count takes no slot, as few of them run at once; the others wait until their deadline, without a thread.
 */
public final class NodeSearches implements ReplicaRequests.Searches
{
    private static final Logger logger = LoggerFactory.getLogger(NodeSearches.class);

    /** A request costs at least this part of what one for all the ranges of the node does. */
    private static final long MIN_COST = SearchExecutor.SLOT / 8;

    private static final int MAX_CANCELLED = 1024;

    private final SearchExecutor executor;
    private final Function<ColumnFamilyStore, IndexReads> indexes;
    private final SearchSpace space;
    private final Predicate<Keyspace> awaitsHints;
    private final LongSupplier clock;
    private final CountQueue counts =
        new CountQueue(() -> DatabaseDescriptor.getRawConfig().json_index.aggregation_max_concurrent,
                       () -> DatabaseDescriptor.getRawConfig().json_index.aggregation_max_queued);
    private volatile boolean stopped;
    private final Map<TimeUUID, Search> searches = new ConcurrentHashMap<>();
    /** The last searches cancelled, until no request of theirs can come any more. */
    private final Cache<TimeUUID, Boolean> cancelled =
        Caffeine.newBuilder()
                .maximumSize(MAX_CANCELLED)
                .expireAfter(new OldestRequest())
                .executor(ImmediateExecutor.INSTANCE)
                .build();

    /**
     * @param indexes gives the reads of the document index of a table, null when it has none
     * @param space for the memory of the searches
     * @param awaitsHints whether this node waits for hints of the tables of a keyspace
     * @param clock in nanoseconds, the approximate clock of the deadlines of the messages
     */
    @VisibleForTesting
    NodeSearches(SearchExecutor executor,
                 Function<ColumnFamilyStore, IndexReads> indexes,
                 SearchSpace space,
                 Predicate<Keyspace> awaitsHints,
                 LongSupplier clock)
    {
        this.executor = executor;
        this.indexes = indexes;
        this.space = space;
        this.awaitsHints = awaitsHints;
        this.clock = clock;
    }

    /** How long a request can come after its cancellation, by the timeouts at that time. */
    private static final class OldestRequest implements Expiry<TimeUUID, Boolean>
    {
        @Override
        public long expireAfterCreate(TimeUUID id, Boolean value, long now)
        {
            long count = DatabaseDescriptor.getRawConfig().json_index.aggregation_timeout.to(TimeUnit.NANOSECONDS);
            return Math.max(JSON_INDEX_SEARCH_REQ.expiresAfterNanos(), count);
        }

        @Override
        public long expireAfterUpdate(TimeUUID id, Boolean value, long now, long left)
        {
            return expireAfterCreate(id, value, now);
        }

        @Override
        public long expireAfterRead(TimeUUID id, Boolean value, long now, long left)
        {
            return left;
        }
    }

    /**
     * Answers the messages of the coordinators from now on. Calls after the first one change nothing.
     *
     * @param indexes gives the reads of the document index of a table, null when it has none
     */
    public static void install(Function<ColumnFamilyStore, IndexReads> indexes)
    {
        Node.install(indexes);
    }

    /**
     * @return the searches of this node, once {@link #install} was called
     */
    static NodeSearches node()
    {
        return Node.searches;
    }

    private static final class Node
    {
        @Nullable
        private static volatile NodeSearches searches;
        @Nullable
        private static ExecutorService threads;

        static synchronized void install(Function<ColumnFamilyStore, IndexReads> indexes)
        {
            if (searches != null)
                return;
            JsonIndexOptions settings = DatabaseDescriptor.getRawConfig().json_index;
            int count = settings.search_threads;
            threads = executorFactory().pooled("JsonIndexSearch", count);
            SearchExecutor executor = new SearchExecutor(threads, count, settings.search_max_concurrent);
            NodeSearches installed = new NodeSearches(executor, indexes, SearchSpace.node(),
                                                      AwaitedHints.install()::isAwaited, approxTime::now);
            JsonIndexVerbs.installSearch(SortRequest.serializer, SortAnswer.serializer, installed::receive);
            JsonIndexVerbs.installCancel(TimeUUID.Serializer.instance, message -> installed.cancel(message.payload));
            searches = installed;
        }

        static synchronized List<ExecutorService> stop()
        {
            if (searches == null)
                return List.of();
            searches.stopped = true;
            threads.shutdown();
            return List.of(threads);
        }
    }

    /**
     * Refuses the searches from now on and stops their threads. Waits for nothing.
     *
     * @return the executor to wait for
     */
    public static List<ExecutorService> stopNode()
    {
        return Node.stop();
    }

    /** Where the end of a search goes: one call at most, and none when it was cancelled or its time was over. */
    interface Reply
    {
        void answer(SortAnswer answer);

        void failure(RequestFailureReason reason);
    }

    private void receive(Message<SortRequest> message)
    {
        search(message.payload, message.expiresAtNanos(), new Reply()
        {
            @Override
            public void answer(SortAnswer answer)
            {
                MessagingService.instance().send(message.responseWith(answer), message.respondTo());
            }

            @Override
            public void failure(RequestFailureReason reason)
            {
                MessagingService.instance().send(message.failureResponse(reason), message.respondTo());
            }
        });
    }

    /**
     * @param deadline after which nobody waits for the answer
     */
    @Override
    public void search(SortRequest request, long deadline, Reply reply)
    {
        if (stopped)
        {
            reply.failure(RequestFailureReason.INDEX_NOT_AVAILABLE);
            return;
        }
        Search search = new Search(request, deadline, reply);
        searches.put(request.id, search);
        // after the search can be found: a cancellation looks for it after it is remembered
        if (cancelled.getIfPresent(request.id) != null)
        {
            searches.remove(request.id);
            return;
        }
        search.start();
    }

    /**
     * Ends the search if it is still there, or when it comes, as a large request can come after its cancellation; it
     * gives no answer.
     */
    @Override
    public void cancel(TimeUUID id)
    {
        cancelled.put(id, Boolean.TRUE);
        Search search = searches.get(id);
        if (search != null)
            search.cancel();
    }

    /** @return how many have not ended */
    @VisibleForTesting
    int size()
    {
        return searches.size();
    }

    private final class Search
    {
        private final SortRequest request;
        private final long deadline;
        private final Reply reply;
        private volatile boolean isCancelled;
        /** Whether it has waited for as long as it may; it goes on if it has a thread. */
        private volatile boolean isOverdue;
        private volatile long submittedNanos;
        /** Refuses it when it has waited too long. */
        @Nullable
        private volatile ScheduledFuture<?> timeout;
        /** Set by the thread that prepares it. */
        @Nullable
        private volatile ReplicaSearch search;
        /** What it waits for: its preparation, then its tasks. */
        @Nullable
        private volatile SearchExecutor.Request submitted;
        /** Runs a count, in {@link #counts}; null for a sort. */
        @Nullable
        private final Runnable count;
        /** Whether it is one of the counts that run. Used by the threads that prepare it, in turn. */
        private boolean isAdmitted;
        /** Whether the search waited for what the query wants to see. Used by the threads that prepare it, in turn. */
        private boolean isReady;
        /** Whether this node waited for hints at some time since the search came. As {@link #isReady}. */
        private boolean nodeAwaitsHints;
        /** The refresh that it waits for, without a thread; null when it does not. Guarded by this. */
        @Nullable
        private Future<?> parkedFor;

        Search(SortRequest request, long deadline, Reply reply)
        {
            this.request = request;
            this.deadline = deadline;
            this.reply = reply;
            this.count = request.kind == SortRequest.Kind.COUNT ? this::startAdmitted : null;
        }

        private boolean isStopped()
        {
            return isCancelled || clock.getAsLong() >= deadline;
        }

        void start()
        {
            submittedNanos = nanoTime();
            if (count == null)
            {
                long wait = DatabaseDescriptor.getRawConfig().json_index.search_queue_timeout.toMilliseconds();
                timeout = scheduledFastTasks.schedule(this::refuse, wait, TimeUnit.MILLISECONDS);
            }
            else
            {
                // it leaves its place to another one, also when its coordinator is gone
                timeout = scheduledFastTasks.schedule(this::cancel, Math.max(0, deadline - clock.getAsLong()),
                                                      TimeUnit.NANOSECONDS);
            }
            submitPreparation();
        }

        private void startAdmitted()
        {
            isAdmitted = true;
            submitPreparation();
        }

        private void submitPreparation()
        {
            // it takes no slot until its cost is known
            submit(0, List.of(this::prepare), refused -> {
                if (refused != null)
                    end(refused);
            });
        }

        /**
         * Locked, so that the preparation does not submit its tasks before its own request is known.
         */
        private synchronized void submit(long cost, List<Runnable> tasks, Consumer<Throwable> ended)
        {
            submitted = executor.submit(cost, tasks, ended);
            // what came before could not withdraw it
            if (isCancelled)
                withdraw(new OperationStoppedException());
            else if (isOverdue)
                withdraw(overdue());
        }

        /**
         * Adds a task to those of the search, for one of them. Locked, since that one can run before its request is
         * known.
         */
        private synchronized void add(Runnable task)
        {
            executor.add(submitted, task);
        }

        private void prepare()
        {
            try
            {
                if (isStopped())
                    throw new OperationStoppedException();
                TableMetadata metadata = Schema.instance.getTableMetadata(request.table);
                ColumnFamilyStore table = metadata == null ? null : IndexReads.storeOf(metadata);
                if (table == null)
                    throw new TableNotFoundException(request.table);
                IndexReads index = indexes.apply(table);
                if (index == null)
                    throw IndexReads.unavailable(table.metadata(), "it has no JSON index on this node");
                // the wait can start while the search waits for its turn
                nodeAwaitsHints |= awaitsHints.test(table.keyspace);
                if (!isReady)
                {
                    Future<?> visible = isLeftToOthers() ? null : index.readiness(table, request, deadline);
                    isReady = true;
                    if (visible != null)
                    {
                        park(visible);
                        return;
                    }
                }
                if (count != null && !isAdmitted && !isLeftToOthers())
                {
                    awaitOtherCounts();
                    return;
                }
                ReplicaSearch prepared = count != null
                                         ? index.countSearch(table, request, nodeAwaitsHints, this::isStopped)
                                         : index.sortSearch(table, request, nodeAwaitsHints, space,
                                                            executor.maxActivePerRequest(), this::isStopped);
                search = prepared;
                List<Runnable> tasks = prepared.tasks(this::add);
                if (tasks.isEmpty())
                {
                    finish(null);
                    return;
                }
                long cost = count != null
                            ? 0
                            : Math.max(MIN_COST, Math.round(prepared.shareOfNode() * SearchExecutor.SLOT));
                submit(cost, tasks, this::finish);
                // one that has a thread sees it by itself
                prepared.onEnd(() -> withdraw(prepared.ended()));
            }
            catch (Throwable t)
            {
                end(t);
            }
        }

        /** @return whether the answer only says that others are to be searched, so that it waits for nothing */
        private boolean isLeftToOthers()
        {
            return nodeAwaitsHints && !request.acceptIncomplete;
        }

        /**
         * Gives the thread back until few enough other counts run, then prepares again: what the index lacks can have
         * changed.
         */
        private void awaitOtherCounts()
        {
            if (!counts.enter(count, request.mayWait))
                throw new IndexOverloadedException(request.mayWait
                                                   ? "json_index.aggregation_max_queued counts wait already"
                                                   : "The node has no room for the copy of a count that is slow");
            // what came before did not find it there
            if (isCancelled)
                endWaiting();
        }

        private void endWaiting()
        {
            if (count != null && counts.withdraw(count))
                end(new OperationStoppedException());
        }

        /**
         * Gives the thread back until the shards show the writes that the query waits for, then prepares again. That
         * time is not one of waiting for a thread.
         */
        private void park(Future<?> visible)
        {
            synchronized (this)
            {
                parkedFor = visible;
                isOverdue = false;
                timeout.cancel(false);
            }
            visible.addListener(() -> {
                if (unpark() == null)
                    return;
                if (visible.isSuccess())
                    start();
                else
                    end(visible.cause());
            });
            // what came before did not find it parked
            if (isCancelled)
                endParked();
        }

        /**
         * @return what it waited for, null when it is not parked, or not any more
         */
        @Nullable
        private synchronized Future<?> unpark()
        {
            Future<?> visible = parkedFor;
            parkedFor = null;
            return visible;
        }

        private void endParked()
        {
            Future<?> visible = unpark();
            if (visible == null)
                return;
            // another read can wait in its place
            visible.cancel(false);
            end(new OperationStoppedException());
        }

        private RuntimeException overdue()
        {
            return new IndexOverloadedException("A sorted query waited for the threads and the slots of the searches " +
                                                "of this node longer than search_queue_timeout");
        }

        private void refuse()
        {
            synchronized (this)
            {
                // the timer and the refresh it waits for can come together
                if (parkedFor != null)
                    return;
                isOverdue = true;
            }
            withdraw(overdue());
        }

        void cancel()
        {
            isCancelled = true;
            withdraw(new OperationStoppedException());
            endParked();
            endWaiting();
        }

        /**
         * Ends the search if it waits. One that runs ends by itself.
         */
        private void withdraw(RuntimeException reason)
        {
            SearchExecutor.Request request = submitted;
            if (request != null && executor.withdraw(request))
                end(reason);
        }

        /**
         * @param refused why it had no thread for a task, or null
         */
        private void finish(@Nullable Throwable refused)
        {
            if (refused != null)
            {
                end(refused);
                return;
            }
            SortAnswer answer;
            try
            {
                answer = search.answer(submittedNanos);
            }
            catch (Throwable t)
            {
                end(t);
                return;
            }
            end(null);
            try
            {
                reply.answer(answer);
            }
            catch (Throwable t)
            {
                // the coordinator does not have to wait for its deadline
                fail(t);
            }
        }

        /**
         * @param failure to answer, null when there is an answer
         */
        private void end(@Nullable Throwable failure)
        {
            searches.remove(request.id, this);
            ScheduledFuture<?> timeout = this.timeout;
            if (timeout != null)
                timeout.cancel(false);
            if (search != null)
                search.close();
            if (count != null)
                counts.leave(count);
            if (failure != null && !(failure instanceof OperationStoppedException))
                fail(failure);
        }

        private void fail(Throwable failure)
        {
            if (stopped && failure instanceof RejectedExecutionException)
                failure = new IndexExpressionUnavailableException("The node stops: it searches no JSON index");
            if (failure instanceof ExpectedReadFailure)
            {
                ExpectedReadFailure.logAtLimitedRate(failure);
            }
            else
            {
                JVMStabilityInspector.inspectThrowable(failure);
                String place = search == null ? "the table " + request.table : search.place();
                NoSpamLogger.log(logger, NoSpamLogger.Level.ERROR, place, 1, TimeUnit.MINUTES,
                                 "A search of the JSON index failed in {}", place, failure);
            }
            if (!isStopped())
                reply.failure(RequestFailureReason.forException(failure));
        }
    }
}
