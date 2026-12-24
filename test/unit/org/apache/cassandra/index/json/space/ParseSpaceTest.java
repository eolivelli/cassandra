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

package org.apache.cassandra.index.json.space;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.Test;

import org.awaitility.Awaitility;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ParseSpaceTest
{
    @Test
    public void testPermitsAreGivenBackOnce() throws InterruptedException
    {
        ParseSpace space = new ParseSpace(100);
        ParseSpace.Permit first = space.acquire(60, 0, TimeUnit.SECONDS);
        assertThat(first.bytes()).isEqualTo(60);
        assertThat(space.available()).isEqualTo(40);

        // not enough left, and no time to wait
        assertThat(space.acquire(50, 0, TimeUnit.SECONDS)).isNull();
        assertThat(space.waiting()).isZero();

        first.close();
        first.close();
        assertThat(space.available()).isEqualTo(100);

        // a request for more than the space takes the whole space
        try (ParseSpace.Permit all = space.acquire(1_000, 0, TimeUnit.SECONDS))
        {
            assertThat(all.bytes()).isEqualTo(100);
            assertThat(space.available()).isZero();
        }
        assertThat(space.available()).isEqualTo(100);
        assertThat(space.capacity()).isEqualTo(100);

        assertThatThrownBy(() -> new ParseSpace(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> space.acquire(-1, 0, TimeUnit.SECONDS)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testRequestsAreServedInOrder() throws Exception
    {
        ParseSpace space = new ParseSpace(100);
        ParseSpace.Permit held = space.acquire(90, 0, TimeUnit.SECONDS);

        CompletableFuture<ParseSpace.Permit> large = acquireAsync(space, 80);
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> space.waiting() == 1);

        // a small request that fits does not overtake the large one that waits
        assertThat(space.acquire(5, 0, TimeUnit.SECONDS)).isNull();
        CompletableFuture<ParseSpace.Permit> small = acquireAsync(space, 5);
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> space.waiting() == 2);
        assertThat(small).isNotDone();

        held.close();
        ParseSpace.Permit largePermit = large.get(1, TimeUnit.MINUTES);
        ParseSpace.Permit smallPermit = small.get(1, TimeUnit.MINUTES);
        assertThat(space.available()).isEqualTo(15);
        largePermit.close();
        smallPermit.close();
        assertThat(space.available()).isEqualTo(100);
        assertThat(space.waiting()).isZero();
    }

    @Test
    public void testTimeoutLetsTheNextRequestGo() throws Exception
    {
        ParseSpace space = new ParseSpace(100);
        ParseSpace.Permit held = space.acquire(50, 0, TimeUnit.SECONDS);

        // the first request times out while it waits: the one behind it, which fits, goes
        CompletableFuture<ParseSpace.Permit> blocked = acquireAsync(space, 100, 3_000);
        Awaitility.await().pollInterval(1, TimeUnit.MILLISECONDS).atMost(1, TimeUnit.MINUTES)
                  .until(() -> space.waiting() == 1);
        CompletableFuture<ParseSpace.Permit> next = acquireAsync(space, 10);
        Awaitility.await().pollInterval(1, TimeUnit.MILLISECONDS).atMost(1, TimeUnit.MINUTES)
                  .until(() -> space.waiting() == 2 || blocked.isDone());
        assertThat(blocked.get(1, TimeUnit.MINUTES)).isNull();
        next.get(1, TimeUnit.MINUTES).close();
        held.close();
        assertThat(space.available()).isEqualTo(100);
    }

    @Test
    public void testInterruptedRequestHasNoPermit() throws Exception
    {
        ParseSpace space = new ParseSpace(100);
        ParseSpace.Permit held = space.acquire(100, 0, TimeUnit.SECONDS);
        CompletableFuture<Throwable> failure = new CompletableFuture<>();
        Thread waiter = new Thread(() -> {
            try
            {
                space.acquire(10, 1, TimeUnit.HOURS);
                failure.complete(null);
            }
            catch (Throwable t)
            {
                failure.complete(t);
            }
        });
        waiter.start();
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> space.waiting() == 1);
        waiter.interrupt();
        assertThat(failure.get(1, TimeUnit.MINUTES)).isInstanceOf(InterruptedException.class);
        assertThat(space.waiting()).isZero();
        held.close();
        assertThat(space.available()).isEqualTo(100);
    }

    private static CompletableFuture<ParseSpace.Permit> acquireAsync(ParseSpace space, long bytes)
    {
        return acquireAsync(space, bytes, TimeUnit.HOURS.toMillis(1));
    }

    private static CompletableFuture<ParseSpace.Permit> acquireAsync(ParseSpace space, long bytes, long timeoutMillis)
    {
        CompletableFuture<ParseSpace.Permit> permit = new CompletableFuture<>();
        Thread thread = new Thread(() -> {
            try
            {
                permit.complete(space.acquire(bytes, timeoutMillis, TimeUnit.MILLISECONDS));
            }
            catch (Throwable t)
            {
                permit.completeExceptionally(t);
            }
        });
        thread.setDaemon(true);
        thread.start();
        return permit;
    }

    /**
     * A request without a time limit keeps its place until it is granted: a later request that would fit does not
     * overtake it. Cancelled and woken up, it leaves the queue with nothing.
     */
    @Test
    public void testRequestWithoutTimeLimitKeepsItsPlace() throws Exception
    {
        ParseSpace space = new ParseSpace(100);
        ParseSpace.Permit held = space.acquire(40, 0, TimeUnit.SECONDS);
        AtomicBoolean cancelled = new AtomicBoolean();
        CompletableFuture<ParseSpace.Permit> large =
            CompletableFuture.supplyAsync(() -> acquire(space, 100, cancelled));
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> space.waiting() == 1);
        CompletableFuture<ParseSpace.Permit> small = CompletableFuture.supplyAsync(() -> {
            try
            {
                return space.acquire(10, 1, TimeUnit.MINUTES);
            }
            catch (InterruptedException e)
            {
                throw new AssertionError(e);
            }
        });
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> space.waiting() == 2);
        // a wake-up without a cancellation changes nothing
        space.wakeUp();
        assertThat(space.waiting()).isEqualTo(2);

        held.close();
        ParseSpace.Permit granted = large.get(1, TimeUnit.MINUTES);
        assertThat(granted.bytes()).isEqualTo(100);
        assertThat(small).isNotDone();
        granted.close();
        small.get(1, TimeUnit.MINUTES).close();

        held = space.acquire(100, 0, TimeUnit.SECONDS);
        CompletableFuture<ParseSpace.Permit> stopped =
            CompletableFuture.supplyAsync(() -> acquire(space, 1, cancelled));
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> space.waiting() == 1);
        cancelled.set(true);
        space.wakeUp();
        assertThat(stopped.get(1, TimeUnit.MINUTES)).isNull();
        assertThat(space.waiting()).isZero();
        assertThat(acquire(space, 0, cancelled)).isNull();
        held.close();
        assertThat(space.available()).isEqualTo(100);
    }

    private static ParseSpace.Permit acquire(ParseSpace space, long bytes, AtomicBoolean cancelled)
    {
        try
        {
            return space.acquire(bytes, cancelled::get);
        }
        catch (InterruptedException e)
        {
            throw new AssertionError(e);
        }
    }
}
