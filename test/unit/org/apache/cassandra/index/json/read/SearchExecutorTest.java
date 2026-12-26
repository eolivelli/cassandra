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
import java.util.concurrent.RejectedExecutionException;

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class SearchExecutorTest
{
    private static final long SLOT = SearchExecutor.SLOT;

    /** The tasks given to the threads that have not run. */
    private final Deque<Runnable> started = new ArrayDeque<>();
    /** What ran and which requests ended, in order. */
    private final List<String> log = new ArrayList<>();

    private SearchExecutor executor(int threads, int slots)
    {
        return new SearchExecutor(started::add, threads, slots);
    }

    private SearchExecutor.Request submit(SearchExecutor executor, String name, long cost, int tasks)
    {
        List<Runnable> all = new ArrayList<>();
        for (int i = 0; i < tasks; i++)
        {
            String task = name + i;
            all.add(() -> log.add(task));
        }
        return executor.submit(cost, all, failure -> log.add(name + " ended"));
    }

    /** Runs the first tasks started, in order. */
    private void run(int tasks)
    {
        for (int i = 0; i < tasks; i++)
            started.poll().run();
    }

    private void runAll()
    {
        while (!started.isEmpty())
            started.poll().run();
    }

    @Test
    public void requestTakesHalfOfTheThreads()
    {
        SearchExecutor executor = executor(4, 8);
        submit(executor, "a", SLOT, 5);
        assertThat(started).hasSize(2);
        submit(executor, "b", SLOT, 5);
        assertThat(started).hasSize(4);
        submit(executor, "c", SLOT, 1);
        assertThat(started).hasSize(4);
        runAll();
        assertThat(log).hasSize(5 + 5 + 1 + 3);
        assertThat(log.subList(0, 4)).containsExactly("a0", "a1", "b0", "b1");
        // c had its turn although a and b came first and have tasks left
        assertThat(log.indexOf("c0")).isLessThan(log.indexOf("a4")).isLessThan(log.indexOf("b4"));
    }

    @Test
    public void taskAddsAnotherOne()
    {
        SearchExecutor executor = executor(4, 1);
        List<SearchExecutor.Request> request = new ArrayList<>();
        Runnable adds = () -> {
            executor.add(request.get(0), () -> log.add("added 1"));
            executor.add(request.get(0), () -> log.add("added 2"));
            log.add("added both");
        };
        request.add(executor.submit(SLOT, List.of(adds), failure -> log.add("ended " + failure)));
        submit(executor, "b", SLOT, 1);
        started.poll().run();
        // the second one waits for a thread of the request, whose slot is not free
        assertThat(log).containsExactly("added both");
        assertThat(started).hasSize(2);
        runAll();
        assertThat(log).containsExactly("added both", "added 1", "added 2", "ended null", "b0", "b ended");
    }

    @Test
    public void requestAloneRunsEveryTaskOnOneThread()
    {
        SearchExecutor executor = executor(1, 1);
        submit(executor, "a", SLOT, 3);
        assertThat(started).hasSize(1);
        runAll();
        assertThat(log).containsExactly("a0", "a1", "a2", "a ended");
    }

    @Test
    public void requestsWaitInOrderForTheirPartOfTheSlots()
    {
        SearchExecutor executor = executor(8, 1);
        SearchExecutor.Request half = submit(executor, "half", SLOT / 2, 1);
        SearchExecutor.Request whole = submit(executor, "whole", SLOT, 1);
        SearchExecutor.Request small = submit(executor, "small", SLOT / 8, 1);
        assertThat(executor.isWaiting(half)).isFalse();
        assertThat(executor.isWaiting(whole)).isTrue();
        // there is room for it, but it came after
        assertThat(executor.isWaiting(small)).isTrue();
        run(1);
        assertThat(executor.isWaiting(whole)).isFalse();
        assertThat(executor.isWaiting(small)).isTrue();
        runAll();
        assertThat(log).containsExactly("half0", "half ended", "whole0", "whole ended", "small0", "small ended");
    }

    @Test
    public void requestWithoutACostDoesNotWait()
    {
        SearchExecutor executor = executor(8, 1);
        submit(executor, "a", SLOT, 1);
        submit(executor, "b", SLOT, 1);
        assertThat(executor.isWaiting(submit(executor, "free", 0, 1))).isFalse();
        run(2);
        assertThat(log).containsExactly("a0", "a ended", "free0", "free ended");
        runAll();
    }

    @Test
    public void withdrawnRequestDoesNotRunAndLetsTheNextOneIn()
    {
        SearchExecutor executor = executor(8, 1);
        SearchExecutor.Request half = submit(executor, "half", SLOT / 2, 1);
        SearchExecutor.Request whole = submit(executor, "whole", SLOT, 1);
        SearchExecutor.Request small = submit(executor, "small", SLOT / 2, 1);
        assertThat(executor.withdraw(half)).isFalse();
        assertThat(executor.withdraw(whole)).isTrue();
        assertThat(executor.withdraw(whole)).isFalse();
        assertThat(executor.isWaiting(small)).isFalse();
        runAll();
        assertThat(log).containsExactly("half0", "half ended", "small0", "small ended");
    }

    @Test
    public void failedTaskGivesItsThreadAndItsSlotBack()
    {
        SearchExecutor executor = executor(2, 1);
        executor.submit(SLOT, List.of(() -> { throw new IllegalStateException("failed"); }),
                        failure -> log.add("failed ended"));
        submit(executor, "next", SLOT, 1);
        try
        {
            run(1);
        }
        catch (IllegalStateException e)
        {
            log.add(e.getMessage());
        }
        runAll();
        assertThat(log).containsExactly("failed ended", "failed", "next0", "next ended");
    }

    @Test
    public void admittedRequestWithoutAThreadCanBeWithdrawn()
    {
        SearchExecutor executor = executor(1, 2);
        submit(executor, "a", SLOT, 2);
        SearchExecutor.Request b = submit(executor, "b", SLOT, 1);
        SearchExecutor.Request c = submit(executor, "c", SLOT, 1);
        assertThat(executor.isWaiting(b)).isFalse();
        assertThat(executor.isWaiting(c)).isTrue();
        assertThat(executor.withdraw(b)).isTrue();
        assertThat(executor.isWaiting(c)).isFalse();
        assertThat(executor.withdraw(b)).isFalse();
        runAll();
        assertThat(log).containsExactlyInAnyOrder("a0", "a1", "a ended", "c0", "c ended");
        assertThat(executor.withdraw(c)).isFalse();
    }

    @Test
    public void refusedTaskEndsItsRequestAndGivesItsThreadAndItsSlotBack()
    {
        boolean[] isRefused = { true };
        SearchExecutor executor = new SearchExecutor(task -> {
            if (isRefused[0])
                throw new RejectedExecutionException("no thread");
            started.add(task);
        }, 1, 1);
        executor.submit(SLOT, List.of(() -> log.add("task")), failure -> log.add(failure.getMessage()));
        assertThat(log).containsExactly("no thread");

        // one of a request that has another one running, and one of a request that comes after
        isRefused[0] = false;
        executor.submit(SLOT, List.of(() -> log.add("first"), () -> log.add("second")),
                        failure -> log.add("ended: " + failure.getMessage()));
        executor.submit(SLOT, List.of(() -> log.add("third")), failure -> log.add("next: " + failure.getMessage()));
        isRefused[0] = true;
        log.clear();
        runAll();
        assertThat(log).containsExactly("first", "ended: no thread", "next: no thread");

        isRefused[0] = false;
        submit(executor, "last", SLOT, 1);
        runAll();
        assertThat(log).endsWith("last0", "last ended");
    }
}
