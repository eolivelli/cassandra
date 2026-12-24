/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.service.pager;

import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.AbstractIterator;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;

import javax.annotation.Nonnull;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.*;
import org.apache.cassandra.db.rows.*;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.partitions.*;
import org.apache.cassandra.exceptions.RequestValidationException;
import org.apache.cassandra.exceptions.RequestExecutionException;
import org.apache.cassandra.service.ClientState;

/**
 * Pager over a list of SinglePartitionReadQuery.
 *
 * Note that this is not easy to make efficient. Indeed, we need to page the first query fully before
 * returning results from the next one, but if the result returned by each query is small (compared to pageSize),
 * paging the queries one at a time under-performs compared to parallelizing. On the other, if we parallelize
 * and each query raised pageSize results, we'll end up with queries.size() * pageSize results in memory, which
 * defeats the purpose of paging.
 *
 * By default, we keep it simple (somewhat) and just do one query at a time. Provided that we make sure to not
 * create a pager unless we need to, this is probably fine. Though if we later want to get fancy, we could use the
 * cfs meanPartitionSize to decide if parallelizing some of the query might be worth it while being confident we don't
 * blow out memory.
 * <p>
 * With a window of more than one partition, the partitions that no page has read yet are read a window at a time, in
 * parallel, each up to the rows left in the page: at most a window times the page in memory. A partition read whole
 * that fits in the page is returned from there, and so is the first partition of a window when it fills the page;
 * any other that does not fit is read again by its own pager, and the rest of the window is dropped. The windows of a
 * page grow as the page takes them, from one partition on a table with clustering columns, and from as many as the page
 * has rows on a table without. This holds for pages and limits counted in rows without {@code GROUP BY}, in clustering
 * order; the others are read one query at a time.
 */
public class MultiPartitionPager<T extends SinglePartitionReadQuery> implements QueryPager
{
    private static final Logger logger = LoggerFactory.getLogger(MultiPartitionPager.class);

    private static final SinglePartitionPager[] NO_PAGERS = new SinglePartitionPager[0];

    // a pager per queried partition
    @Nonnull
    private final SinglePartitionPager[] pagers;

    // user limit
    private final DataLimits limit;

    private final long nowInSec;

    // the number of rows left to be returned according to the user limits (those provided in query)
    // when remaining reaches 0, the pager is considered exhausted
    private int remaining;

    // the index of the current single partition pager
    private int current;

    // how many partitions are read at once
    private final int window;

    // the index of the first pager that has read nothing, from which the partitions can be read a window at a time
    private int firstUnread;

    public MultiPartitionPager(SinglePartitionReadQuery.Group<T> group, PagingState state, ProtocolVersion protocolVersion)
    {
        this(group, state, protocolVersion, 1);
    }

    /**
     * @param window how many partitions are read at once, at least 1; more than 1 needs a group of
     * {@link SinglePartitionReadCommand}
     */
    public MultiPartitionPager(SinglePartitionReadQuery.Group<T> group,
                               PagingState state,
                               ProtocolVersion protocolVersion,
                               int window)
    {
        if (window < 1)
            throw new IllegalArgumentException("The window of a pager must be at least 1, not " + window);
        this.limit = group.limits();
        this.nowInSec = group.nowInSec();
        this.window = window;

        int i = 0;
        // If it's not the beginning (state != null), we need to find where we were and skip previous queries
        // since they are done.
        if (state != null)
            for (; i < group.queries.size(); i++)
                if (group.queries.get(i).partitionKey().getKey().equals(state.partitionKey))
                    break;

        if (i >= group.queries.size())
        {
            pagers = NO_PAGERS;
            return;
        }

        pagers = new SinglePartitionPager[group.queries.size() - i];
        // 'i' is on the first non exhausted pager for the previous page (or the first one)
        T query = group.queries.get(i);
        pagers[0] = query.getPager(state, protocolVersion);

        // Following ones haven't been started yet
        for (int j = i + 1; j < group.queries.size(); j++)
            pagers[j - i] = group.queries.get(j).getPager(null, protocolVersion);

        remaining = state == null ? limit.count() : state.remaining;
        // without a row mark, no page has read the partition of the state
        firstUnread = state == null || state.rowMark == null ? 0 : 1;
    }

    private MultiPartitionPager(SinglePartitionPager[] pagers,
                                DataLimits limit,
                                long nowInSec,
                                int remaining,
                                int current,
                                int window,
                                int firstUnread)
    {
        this.pagers = pagers;
        this.limit = limit;
        this.nowInSec = nowInSec;
        this.remaining = remaining;
        this.current = current;
        this.window = window;
        this.firstUnread = firstUnread;
    }

    public QueryPager withUpdatedLimit(DataLimits newLimits)
    {
        SinglePartitionPager[] newPagers = Arrays.copyOf(pagers, pagers.length);
        if (newPagers[current] != null)
            newPagers[current] = newPagers[current].withUpdatedLimit(newLimits);

        return new MultiPartitionPager<T>(newPagers,
                                          newLimits,
                                          nowInSec,
                                          remaining,
                                          current,
                                          window,
                                          firstUnread);
    }

    public PagingState state()
    {
        // Sets current to the first non-exhausted pager
        if (isExhausted())
            return null;

        PagingState state = pagers[current].state();
        return new PagingState(pagers[current].key(), state == null ? null : state.rowMark, remaining, pagers[current].remainingInPartition());
    }

    public boolean isExhausted()
    {
        assert remaining >= 0;
        if (remaining == 0)
            return true;

        while (current < pagers.length)
        {
            // a pager is dropped once a window has read its partition whole
            if (pagers[current] != null && !pagers[current].isExhausted())
                return false;

            current++;
        }
        return true;
    }

    public ReadExecutionController executionController()
    {
        // Note that for all pagers, the only difference is the partition key to which it applies, so in practice we
        // can use any of the sub-pager ReadOrderGroup group to protect the whole pager
        for (int i = current; i < pagers.length; i++)
        {
            if (pagers[i] != null)
                return pagers[i].executionController();
        }
        throw new AssertionError("Shouldn't be called on an exhausted pager");
    }

    @SuppressWarnings("resource") // iter closed via countingIter
    @Override
    public PartitionIterator fetchPage(PageSize pageSize, ConsistencyLevel consistency, ClientState clientState, Dispatcher.RequestTime requestTime) throws RequestValidationException, RequestExecutionException
    {
        return new PagersIterator(pageSize, consistency, clientState, null, requestTime);
    }

    public PartitionIterator fetchPageInternal(PageSize pageSize, ReadExecutionController executionController) throws RequestValidationException, RequestExecutionException
    {
        return new PagersIterator(pageSize, null, null, executionController, Dispatcher.RequestTime.forImmediateExecution());
    }

    /**
     * This is an iterator over RowIterators (subsequent partitions). It starts from {@link #pagers} at {@link #current}
     * and make sure that the overall amount of data does not exceed the provided {@link PagersIterator#pageSize}.
     * This means that it can cut the row iteration in the first partition or return multiple partitions and cut the
     * row iterator in n-th partition. It will update the {@link #current} index and {@link #remaining} as it goes.
     */
    private class PagersIterator extends AbstractIterator<RowIterator> implements PartitionIterator
    {
        private final PageSize pageSize;
        private PartitionIterator partitionIterator;
        private boolean closed;
        private final Dispatcher.RequestTime requestTime;

        // For "normal" queries
        private final ConsistencyLevel consistency;
        private final ClientState clientState;

        // For internal queries
        private final ReadExecutionController executionController;

        private int countedRows;
        private int countedBytes;
        private int counted;

        // how many partitions the next window reads, 0 before the first one, then twice as many after each window that
        // the page takes
        private int nextWindow;
        // the partitions that a window read and the page returns, counted already
        private final Deque<FilteredPartition> readByWindow = new ArrayDeque<>();
        // whether partitionIterator stands for partitions of a window rather than a page of the current pager
        private boolean fromWindow;

        public PagersIterator(PageSize pageSize, ConsistencyLevel consistency, ClientState clientState, ReadExecutionController executionController, Dispatcher.RequestTime requestTime)
        {
            this.pageSize = pageSize;
            this.consistency = consistency;
            this.clientState = clientState;
            this.executionController = executionController;
            this.requestTime = requestTime;

            if (logger.isTraceEnabled())
                logger.trace("Fetching a new page - created {}", this);
        }

        protected RowIterator computeNext()
        {
            if (!readByWindow.isEmpty())
                return readByWindow.poll().rowIterator();
            while (partitionIterator == null || !partitionIterator.hasNext())
            {
                DataLimits.Counter lastPageCounter = null;
                if (partitionIterator != null && !fromWindow)
                {
                    // we've just reached the end of partition,
                    // let's close the row iterator and update the global counters
                    partitionIterator.close();

                    lastPageCounter = pagers[current].getLastCounter();
                    countedRows += lastPageCounter.rowsCounted();
                    countedBytes += lastPageCounter.bytesCounted();
                    counted += lastPageCounter.counted();
                    remaining -= lastPageCounter.counted();
                }

                // We are done if:
                // - we have reached the page size,
                // - or in the case of GROUP BY if the current pager is not exhausted - which means that we read all the rows withing the limit before exhausting the pager
                boolean isDone = pageSize.isCompleted(countedRows, PageSize.PageUnit.ROWS)
                                 || pageSize.isCompleted(countedBytes, PageSize.PageUnit.BYTES)
                                 || limit.count() <= counted
                                 || limit.bytes() <= countedBytes
                                 || (partitionIterator != null && limit.isGroupByLimit() && !pagers[current].isExhausted());

                // isExhausted() will sets us on the first non-exhausted pager
                if (isDone || isExhausted())
                {
                    closed = true;
                    return endOfData();
                }

                if (readsByWindow())
                {
                    readWindow();
                    // counted already: the end of the last of them is not the end of a pager's page
                    partitionIterator = EmptyIterators.partition();
                    fromWindow = true;
                    if (!readByWindow.isEmpty())
                        return readByWindow.poll().rowIterator();
                    // a window without rows: the next one, or the pager of the partition that did not fit
                    continue;
                }
                fromWindow = false;
                firstUnread = Math.max(firstUnread, current + 1);

                // we will update the limits for the current pager before using it so that we can be sure we don't fetch
                // more than remaining or more than what was left to be fetched according to the recently set limits
                // (for example in case of groups paging) - that later limit is just the limit which was set minus what
                // we counted so far
                int newCountedLimit = Math.max(0, Math.min(remaining, limit.count() - counted));
                // this works exactly the same way as above - it is required for the limits imposed by Guardrails,
                // whihc are set on the query
                int newBytesLimit = Math.max(0, limit.bytes() - countedBytes);

                DataLimits updatedLimit = pagers[current].limits.withCountedLimit(newCountedLimit).withBytesLimit(newBytesLimit);
                pagers[current] = pagers[current].withUpdatedLimit(updatedLimit);

                PageSize remainingPagePart = pageSize.withDecreasedRows(countedRows)
                                                     .withDecreasedBytes(countedBytes);

                partitionIterator = consistency == null
                                    ? pagers[current].fetchPageInternal(remainingPagePart, executionController)
                                    : pagers[current].fetchPage(remainingPagePart, consistency, clientState, requestTime);
            }
            return partitionIterator.next();
        }

        public void close()
        {
            readByWindow.clear();
            if (partitionIterator != null && !closed)
                partitionIterator.close();
        }

        /**
         * Whether the next partitions can be read a window at a time: they have not been read, the page and the
         * limits count rows only, and the rows come in clustering order, as a read partition returns them.
         */
        private boolean readsByWindow()
        {
            return window > 1
                   && current >= firstUnread
                   && current + 1 < pagers.length
                   && pageSize.getUnit() == PageSize.PageUnit.ROWS
                   && limit.bytes() == DataLimits.NO_LIMIT
                   && !limit.isGroupByLimit()
                   && pagers[current].query instanceof SinglePartitionReadCommand
                   && !((SinglePartitionReadCommand) pagers[current].query).isReversed();
        }

        /**
         * Reads the partitions of the next window in parallel, each up to the rows left in the page, and keeps, in
         * order, those that fit in the page, until the first that does not.
         * <ul>
         *   <li>A partition is whole when it has fewer rows than asked, only static data, or one row without
         *   clustering: its pager is dropped.</li>
         *   <li>The first partition of the window, when it fills the page, is cut: its pager resumes after its last
         *   row.</li>
         *   <li>Any other partition that does not fit stops the window: its pager reads it, and the next windows
         *   start after it. The rows read for it and for the rest of the window, at most a window times the rows
         *   left in the page, are dropped.</li>
         * </ul>
         * With clustering columns, where a partition can be larger than the page, the first window of a page reads
         * one partition, so partitions larger than the page are read one at a time and nothing is dropped. Without,
         * a partition has one row at most, and the first window reads as many as the rows left in the page. Each
         * window that the page takes doubles the next one.
         */
        private void readWindow()
        {
            int rows = Math.max(0, Math.min(Math.min(remaining, limit.count() - counted),
                                            pageSize.rows() - countedRows));
            if (nextWindow == 0)
                nextWindow = pagers[current].query.metadata().clusteringColumns().isEmpty()
                             ? Math.min(window, rows)
                             : 1;
            int end = Math.min(pagers.length, current + nextWindow);
            List<SinglePartitionReadCommand> commands = new ArrayList<>(end - current);
            for (int i = current; i < end; i++)
            {
                SinglePartitionReadCommand command = (SinglePartitionReadCommand) pagers[i].query;
                commands.add(command.withUpdatedLimit(command.limits().withCountedLimit(rows)));
            }
            DataLimits windowLimits = limit.withCountedLimit(rows);
            // each partition up to the rows, which the limits of the group must not cut across partitions
            SinglePartitionReadCommand.Group group =
            SinglePartitionReadCommand.Group.create(commands, limit.withCountedLimit(DataLimits.NO_LIMIT));
            boolean selectsFullPartition = group.selectsFullPartition();
            boolean strictLiveness = group.metadata().enforceStrictLiveness();
            Map<DecoratedKey, FilteredPartition> read = new HashMap<>();
            Map<DecoratedKey, DataLimits.Counter> counters = new HashMap<>();
            // the internal read of a group ends when the limit of its first partition does: they are read one by one
            int reads = consistency == null ? commands.size() : 1;
            for (int i = 0; i < reads; i++)
            {
                try (PartitionIterator partitions = consistency == null
                                                    ? commands.get(i).executeInternal(executionController)
                                                    : group.execute(consistency, clientState, requestTime))
                {
                    while (partitions.hasNext())
                    {
                        DataLimits.Counter counter = windowLimits.newCounter(nowInSec, true, selectsFullPartition,
                                                                             strictLiveness);
                        // the counter counts a partition of static data when the iterator it transforms closes
                        try (RowIterator counted = counter.applyTo(partitions.next()))
                        {
                            read.put(counted.partitionKey(), FilteredPartition.create(counted));
                            counters.put(counted.partitionKey(), counter);
                        }
                    }
                }
            }
            int left = rows;
            for (int i = current; i < end; i++)
            {
                SinglePartitionPager pager = pagers[i];
                DecoratedKey key = pager.query.partitionKey();
                FilteredPartition partition = read.get(key);
                DataLimits.Counter counter = counters.get(key);
                int partitionRows = counter == null ? 0 : counter.counted();
                Row last = partition == null ? null : partition.lastRow();
                boolean whole = partitionRows < rows || last == null || last.clustering().isEmpty();
                if (partitionRows > left || (!whole && i > current))
                {
                    firstUnread = Math.max(firstUnread, i + 1);
                    return;
                }
                if (counter != null)
                {
                    readByWindow.add(partition);
                    countedRows += counter.rowsCounted();
                    counted += counter.counted();
                    remaining -= counter.counted();
                }
                left -= partitionRows;
                firstUnread = Math.max(firstUnread, i + 1);
                if (whole)
                {
                    pagers[i] = null;
                    continue;
                }
                // the page is full: the pager of the partition goes on after its last row
                PagingState state = new PagingState(key.getKey(),
                                                    PagingState.RowMark.create(pager.query.metadata(), last,
                                                                               pager.protocolVersion),
                                                    remaining,
                                                    limit.perPartitionCount() - partitionRows);
                pagers[i] = new SinglePartitionPager(pager.query, state, pager.protocolVersion);
                return;
            }
            nextWindow = nextWindow > window / 2 ? window : nextWindow * 2;
        }

        @Override
        public String toString()
        {
            return new StringJoiner(", ", PagersIterator.class.getSimpleName() + "[", "]")
                   .add("pageSize=" + pageSize)
                   .add("closed=" + closed)
                   .add("countedRows=" + countedRows)
                   .add("countedBytes=" + countedBytes)
                   .add("counted=" + counted)
                   .toString();
        }
    }

    public int maxRemaining()
    {
        return remaining;
    }

    @Override
    public String toString()
    {
        return new StringJoiner(", ", MultiPartitionPager.class.getSimpleName() + "[", "]")
               .add("current=" + current)
               .add("pagers.length=" + pagers.length)
               .add("limit=" + limit)
               .add("remaining=" + remaining)
               .toString();
    }
}
