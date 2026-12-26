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

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.function.Consumer;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

/**
 * The threads of the searches that other nodes ask for, which take turns between the requests: one request has at most
 * half of the threads. A request also takes a part of the slots of the node while it runs, by its cost, and waits for
 * it when there is not enough left. Those that wait are admitted in the order in which they came.
 */
final class SearchExecutor
{
    /** The cost of a request for all the ranges of the node. */
    static final long SLOT = 1L << 10;

    private final Executor threads;
    private final int maxActive;
    private final int maxActivePerRequest;
    private long free;
    private int active;
    private final Deque<Request> waiting = new ArrayDeque<>();
    /** Those admitted that have a task left to start; the next one to have a thread is the first. */
    private final Deque<Request> running = new ArrayDeque<>();

    /**
     * @param threads runs {@code maxActive} tasks at once
     * @param slots at least 1
     */
    SearchExecutor(Executor threads, int maxActive, int slots)
    {
        this.threads = threads;
        this.maxActive = maxActive;
        this.maxActivePerRequest = Math.max(1, maxActive / 2);
        this.free = slots * SLOT;
    }

    /**
     * @return how many tasks of a request run at once at most
     */
    int maxActivePerRequest()
    {
        return maxActivePerRequest;
    }

    /**
     * The tasks of a request, which can run at the same time.
     */
    static final class Request
    {
        private final long cost;
        private final Deque<Runnable> tasks;
        private final Consumer<Throwable> ended;
        private int active;
        private boolean isStarted;
        /** Why a task had no thread, null when each had one. */
        @Nullable
        private Throwable failure;

        private Request(long cost, List<Runnable> tasks, Consumer<Throwable> ended)
        {
            this.cost = cost;
            this.tasks = new ArrayDeque<>(tasks);
            this.ended = ended;
        }
    }

    /**
     * @param cost at most {@link #SLOT}. A request that costs nothing never waits for the others
     * @param tasks at least one
     * @param ended called once by the thread of the last task, not when the request is {@link #withdraw withdrawn}.
     * It gets null, or why a task was refused a thread: the tasks after that one do not run, and a request of which
     * none has run can end in the thread that submits this or another one
     */
    Request submit(long cost, List<Runnable> tasks, Consumer<Throwable> ended)
    {
        Request request = new Request(cost, tasks, ended);
        List<Request> refused;
        synchronized (this)
        {
            if (cost == 0)
                running.add(request);
            else
                waiting.add(request);
            refused = startNext();
        }
        end(refused);
        return request;
    }

    @VisibleForTesting
    synchronized boolean isWaiting(Request request)
    {
        return waiting.contains(request);
    }

    /**
     * @return whether no task of the request had started, and none will
     */
    boolean withdraw(Request request)
    {
        List<Request> refused;
        synchronized (this)
        {
            if (request.isStarted)
                return false;
            if (!waiting.remove(request))
            {
                // admitted, without a thread yet
                if (!running.remove(request))
                    return false;
                free += request.cost;
            }
            // it may have been the one that the others wait for
            refused = startNext();
        }
        end(refused);
        return true;
    }

    /**
     * Adds a task to a request. To be called by one of its tasks, so that the request has not ended.
     */
    void add(Request request, Runnable task)
    {
        List<Request> refused;
        synchronized (this)
        {
            // a task was refused: none runs after it
            if (request.failure != null)
                return;
            if (request.tasks.isEmpty())
                running.add(request);
            request.tasks.add(task);
            refused = startNext();
        }
        end(refused);
    }

    private static void end(List<Request> refused)
    {
        for (Request request : refused)
            request.ended.accept(request.failure);
    }

    /**
     * @return the requests that got no thread and have no task running, for the caller to end without the lock
     */
    private List<Request> startNext()
    {
        List<Request> refused = new ArrayList<>(0);
        admit();
        int skipped = 0;
        while (active < maxActive && skipped < running.size())
        {
            Request request = running.poll();
            if (request.active == maxActivePerRequest)
            {
                running.add(request);
                skipped++;
                continue;
            }
            skipped = 0;
            if (!start(request))
            {
                if (request.active == 0)
                {
                    free += request.cost;
                    refused.add(request);
                    admit();
                }
            }
            else if (!request.tasks.isEmpty())
                running.add(request);
        }
        return refused;
    }

    private void admit()
    {
        while (!waiting.isEmpty() && waiting.peek().cost <= free)
        {
            Request request = waiting.poll();
            free -= request.cost;
            running.add(request);
        }
    }

    /**
     * @return false when there is no thread for the next task of the request, which has no task left then
     */
    private boolean start(Request request)
    {
        Runnable task = request.tasks.poll();
        request.isStarted = true;
        try
        {
            threads.execute(() -> run(request, task));
        }
        catch (Throwable t)
        {
            request.failure = t;
            request.tasks.clear();
            return false;
        }
        request.active++;
        active++;
        return true;
    }

    private void run(Request request, Runnable task)
    {
        try
        {
            task.run();
        }
        finally
        {
            boolean isLast;
            List<Request> refused;
            synchronized (this)
            {
                active--;
                request.active--;
                isLast = request.active == 0 && request.tasks.isEmpty();
                if (isLast)
                    free += request.cost;
                refused = startNext();
            }
            try
            {
                if (isLast)
                    request.ended.accept(request.failure);
            }
            finally
            {
                end(refused);
            }
        }
    }
}
