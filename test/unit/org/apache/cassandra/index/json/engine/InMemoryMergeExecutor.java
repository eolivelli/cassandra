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

package org.apache.cassandra.index.json.engine;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Runs each merge at once, on the thread that submits it and at full speed. A merge submitted while a merge runs on
 * the thread runs after it, before the first submission returns.
 */
public class InMemoryMergeExecutor implements MergeExecutor
{
    private final MergeGuard guard;
    private final Set<MergeTask> merges = new LinkedHashSet<>();
    private boolean shutdown;

    public InMemoryMergeExecutor(MergeGuard guard)
    {
        this.guard = guard;
    }

    /** The merges submitted by the merges that run on the thread. */
    private final ThreadLocal<ArrayDeque<MergeTask>> nested = new ThreadLocal<>();

    @Override
    public void submit(MergeTask task)
    {
        if (!add(task))
        {
            task.stop();
            return;
        }
        ArrayDeque<MergeTask> queued = nested.get();
        if (queued != null)
        {
            queued.add(task);
            return;
        }
        queued = new ArrayDeque<>();
        nested.set(queued);
        try
        {
            for (MergeTask next = task; next != null; next = queued.poll())
                runSubmitted(next);
        }
        finally
        {
            nested.remove();
        }
    }

    private void runSubmitted(MergeTask task)
    {
        try
        {
            if (task.isStopped())
                return;
            if (!guard.tryStart(task))
            {
                task.stop();
                return;
            }
            try
            {
                task.run(bytes -> {});
            }
            finally
            {
                guard.ended(task);
            }
        }
        finally
        {
            remove(task);
        }
    }

    private synchronized boolean add(MergeTask task)
    {
        return !shutdown && merges.add(task);
    }

    private synchronized void remove(MergeTask task)
    {
        merges.remove(task);
        notifyAll();
    }

    @Override
    public synchronized Collection<MergeTask> merges()
    {
        return List.copyOf(merges);
    }

    /**
     * It has no rate to share.
     */
    @Override
    public void setEffectiveBacklogLimit(int segments)
    {
    }

    @Override
    public synchronized boolean shutdown(long timeout, TimeUnit unit) throws InterruptedException
    {
        shutdown = true;
        for (MergeTask task : new ArrayList<>(merges))
            task.stop();
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        while (!merges.isEmpty())
        {
            long left = deadline - System.nanoTime();
            if (left <= 0)
                return false;
            TimeUnit.NANOSECONDS.timedWait(this, left);
        }
        return true;
    }
}
