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

package org.apache.cassandra.service.reads;

import java.util.concurrent.TimeUnit;

import org.apache.commons.lang3.exception.ExceptionUtils;

import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.locator.ReplicaPlan;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.service.QueryInfoTracker;

import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.cassandra.db.ConsistencyLevel.LOCAL_QUORUM;
import static org.apache.cassandra.locator.ReplicaUtils.full;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class ReadExecutorTest
{
    static Keyspace ks;
    static ColumnFamilyStore cfs;
    static EndpointsForToken targets;
    static Token dummy;

    @BeforeClass
    public static void setUpClass() throws Throwable
    {
        SchemaLoader.loadSchema();
        SchemaLoader.createKeyspace("Foo", KeyspaceParams.simple(3), SchemaLoader.standardCFMD("Foo", "Bar"));
        ks = Keyspace.open("Foo");
        cfs = ks.getColumnFamilyStore("Bar");
        dummy = Murmur3Partitioner.instance.getMinimumToken();
        targets = EndpointsForToken.of(dummy,
                full(InetAddressAndPort.getByName("127.0.0.255")),
                full(InetAddressAndPort.getByName("127.0.0.254")),
                full(InetAddressAndPort.getByName("127.0.0.253"))
        );
        cfs.sampleReadLatencyMicros = 0;
    }

    @Before
    public void resetCounters() throws Throwable
    {
        cfs.sampleReadLatencyMicros = 0;
        cfs.metric.speculativeInsufficientReplicas.dec(cfs.metric.speculativeInsufficientReplicas.getCount());
        cfs.metric.speculativeRetries.dec(cfs.metric.speculativeRetries.getCount());
        cfs.metric.speculativeFailedRetries.dec(cfs.metric.speculativeFailedRetries.getCount());
    }

    /**
     * If speculation would have been beneficial but could not be attempted due to lack of replicas
     * count that it occured
     */
    @Test
    public void testUnableToSpeculate() throws Throwable
    {
        assertEquals(0, cfs.metric.speculativeInsufficientReplicas.getCount());
        assertEquals(0, ks.metric.speculativeInsufficientReplicas.getCount());
        AbstractReadExecutor executor = new AbstractReadExecutor.NeverSpeculatingReadExecutor(cfs, new MockSinglePartitionReadCommand(), plan(targets, LOCAL_QUORUM), Dispatcher.RequestTime.forImmediateExecution(), true, noopReadTracker());
        executor.maybeTryAdditionalReplicas();
        try
        {
            executor.awaitResponses();
            fail();
        }
        catch (ReadTimeoutException e)
        {
            //expected
        }
        assertEquals(1, cfs.metric.speculativeInsufficientReplicas.getCount());
        assertEquals(1, ks.metric.speculativeInsufficientReplicas.getCount());

        //Shouldn't increment
        executor = new AbstractReadExecutor.NeverSpeculatingReadExecutor(cfs, new MockSinglePartitionReadCommand(), plan(targets, LOCAL_QUORUM), Dispatcher.RequestTime.forImmediateExecution(), false, noopReadTracker());
        executor.maybeTryAdditionalReplicas();
        try
        {
            executor.awaitResponses();
            fail();
        }
        catch (ReadTimeoutException e)
        {
            //expected
        }
        assertEquals(1, cfs.metric.speculativeInsufficientReplicas.getCount());
        assertEquals(1, ks.metric.speculativeInsufficientReplicas.getCount());
    }

    /**
     *  Test that speculation when it is attempted is countedc, and when it succeed
     *  no failure is counted.
     */
    @Test
    public void testSpeculateSucceeded() throws Throwable
    {
        assertEquals(0, cfs.metric.speculativeRetries.getCount());
        assertEquals(0, cfs.metric.speculativeFailedRetries.getCount());
        assertEquals(0, ks.metric.speculativeRetries.getCount());
        assertEquals(0, ks.metric.speculativeFailedRetries.getCount());
        AbstractReadExecutor executor = new AbstractReadExecutor.SpeculatingReadExecutor(cfs, new MockSinglePartitionReadCommand(DAYS.toMillis(365)), plan(LOCAL_QUORUM, targets, targets.subList(0, 2)), Dispatcher.RequestTime.forImmediateExecution(), noopReadTracker());
        executor.maybeTryAdditionalReplicas();
        new Thread()
        {
            @Override
            public void run()
            {
                //Failures end the read promptly but don't require mock data to be suppleid
                executor.handler.onFailure(targets.get(0).endpoint(), RequestFailureReason.READ_TOO_MANY_TOMBSTONES);
                executor.handler.onFailure(targets.get(1).endpoint(), RequestFailureReason.READ_TOO_MANY_TOMBSTONES);
                executor.handler.condition.signalAll();
            }
        }.start();

        try
        {
            executor.awaitResponses();
            fail();
        }
        catch (ReadFailureException e)
        {
            //expected
        }
        assertEquals(1, cfs.metric.speculativeRetries.getCount());
        assertEquals(0, cfs.metric.speculativeFailedRetries.getCount());
        assertEquals(1, ks.metric.speculativeRetries.getCount());
        assertEquals(0, ks.metric.speculativeFailedRetries.getCount());

    }

    /**
     * Test that speculation failure statistics are incremented if speculation occurs
     * and the read still times out.
     */
    @Test
    public void testSpeculateFailed() throws Throwable
    {
        assertEquals(0, cfs.metric.speculativeRetries.getCount());
        assertEquals(0, cfs.metric.speculativeFailedRetries.getCount());
        assertEquals(0, ks.metric.speculativeRetries.getCount());
        assertEquals(0, ks.metric.speculativeFailedRetries.getCount());
        AbstractReadExecutor executor = new AbstractReadExecutor.SpeculatingReadExecutor(cfs, new MockSinglePartitionReadCommand(), plan(LOCAL_QUORUM, targets, targets.subList(0, 2)), Dispatcher.RequestTime.forImmediateExecution(), noopReadTracker());
        executor.maybeTryAdditionalReplicas();
        try
        {
            executor.awaitResponses();
            fail();
        }
        catch (ReadTimeoutException e)
        {
            //expected
        }
        assertEquals(1, cfs.metric.speculativeRetries.getCount());
        assertEquals(1, cfs.metric.speculativeFailedRetries.getCount());
        assertEquals(1, ks.metric.speculativeRetries.getCount());
        assertEquals(1, ks.metric.speculativeFailedRetries.getCount());
    }

    /**
     * Test that an async speculative execution racing with a local errored request does not violate assertions.
     * CASSANDRA-16097
     */
    @Test
    public void testRaceWithNonSpeculativeFailure()
    {
        MockSinglePartitionReadCommand command = new MockSinglePartitionReadCommand(TimeUnit.DAYS.toMillis(365));
        ReplicaPlan.ForTokenRead plan = plan(ConsistencyLevel.LOCAL_ONE, targets, targets.subList(0, 1));
        AbstractReadExecutor executor = new AbstractReadExecutor.SpeculatingReadExecutor(cfs, command, plan, Dispatcher.RequestTime.forImmediateExecution(), noopReadTracker());

        // Issue an initial request against the first endpoint...
        executor.executeAsync();

        // ...and then force a speculative retry against another endpoint.
        cfs.sampleReadLatencyMicros = 0L;
        executor.maybeTryAdditionalReplicas();

        new Thread(() ->
                   {
                       // Fail the first request. When this fails the number of contacts has already been increased
                       // to 2, so the failure won't actally signal. However...
                       executor.handler.onFailure(targets.get(0).endpoint(), RequestFailureReason.READ_TOO_MANY_TOMBSTONES);

                       // ...speculative retries are fired after a short wait, and it is possible for the failure to
                       // reach the handler just before one is fired and the number of contacts incremented...
                       executor.handler.condition.signalAll();
                   }).start();

        try
        {
            // ...but by the time we await for results, the number of contacts may already have been incremented.
            // If we rely only on the number of failures and the number of nodes blocked for, compared to the number
            // of contacts, we may not recognize that the query has failed.
            executor.awaitResponses();
            fail("Awaiting responses did not throw a ReadFailureException as expected.");
        }
        catch (Throwable t)
        {
            assertSame(ExceptionUtils.getStackTrace(t), ReadFailureException.class, t.getClass());
            assertTrue(t.getMessage().contains(RequestFailureReason.READ_TOO_MANY_TOMBSTONES.name()));
        }
    }

    /**
     * A replica that fails will not answer: another one is asked at once, not after the time that a slow one is given.
     */
    @Test(timeout = 60000)
    public void testFailureIsNotWaitedFor()
    {
        AbstractReadExecutor executor = speculatingAfterAnHour();
        whileWaiting(() -> executor.handler.onFailure(targets.get(0).endpoint(), RequestFailureReason.INDEX_NOT_AVAILABLE));
        executor.maybeTryAdditionalReplicas();
        assertEquals(targets.endpoints(), executor.replicaPlan().contacts().endpoints());
        assertEquals(1, cfs.metric.speculativeRetries.getCount());

        // no quorum is left
        executor.handler.onFailure(targets.get(1).endpoint(), RequestFailureReason.INDEX_NOT_AVAILABLE);
        assertFails(executor, 2);
    }

    /**
     * No other replica is asked for a read that has failed on too many already.
     */
    @Test(timeout = 60000)
    public void testNoSpeculationWithoutQuorum()
    {
        AbstractReadExecutor executor = speculatingAfterAnHour();
        executor.handler.onFailure(targets.get(0).endpoint(), RequestFailureReason.INDEX_NOT_AVAILABLE);
        executor.handler.onFailure(targets.get(1).endpoint(), RequestFailureReason.INDEX_NOT_AVAILABLE);
        executor.maybeTryAdditionalReplicas();
        assertNotSpeculated(executor);
        assertFails(executor, 2);
    }

    /**
     * Another replica would fail in the same way: it is not asked at once, and not at all when the read ends before.
     */
    @Test(timeout = 60000)
    public void testFailureOfTheDataAsksNoOtherReplica()
    {
        AbstractReadExecutor executor = speculatingAfterAnHour();
        executor.handler.onFailure(targets.get(0).endpoint(), RequestFailureReason.READ_TOO_MANY_TOMBSTONES);
        whileWaiting(() -> executor.handler.onFailure(targets.get(1).endpoint(), RequestFailureReason.READ_TOO_MANY_TOMBSTONES));
        executor.maybeTryAdditionalReplicas();
        assertNotSpeculated(executor);
        assertFails(executor, 2);
    }

    /**
     * The wait for the slow replicas ends when the responses arrive.
     */
    @Test(timeout = 60000)
    public void testResponsesEndTheWait()
    {
        AbstractReadExecutor executor = speculatingAfterAnHour();
        whileWaiting(() -> respond(executor, 0, 1));
        executor.maybeTryAdditionalReplicas();
        assertNotSpeculated(executor);
    }

    /**
     * A failure that leaves enough of the contacted replicas is not a lack of replicas.
     */
    @Test(timeout = 60000)
    public void testFailureWithEnoughReplicasIsNotInsufficient()
    {
        AbstractReadExecutor executor = executorAfterAnHour(targets, false);
        executor.handler.onFailure(targets.get(0).endpoint(), RequestFailureReason.INDEX_NOT_AVAILABLE);
        whileWaiting(() -> respond(executor, 1, 2));
        executor.maybeTryAdditionalReplicas();
        assertEquals(0, cfs.metric.speculativeInsufficientReplicas.getCount());
    }

    private AbstractReadExecutor speculatingAfterAnHour()
    {
        return executorAfterAnHour(targets.subList(0, 2), true);
    }

    private AbstractReadExecutor executorAfterAnHour(EndpointsForToken contacts, boolean speculating)
    {
        cfs.sampleReadLatencyMicros = HOURS.toMicros(1);
        long now = System.nanoTime();
        // the deadline of the client, which counts from the first time, is later than the speculation
        Dispatcher.RequestTime requestTime = new Dispatcher.RequestTime(now + DAYS.toNanos(1), now);
        MockSinglePartitionReadCommand command = new MockSinglePartitionReadCommand(DAYS.toMillis(1));
        ReplicaPlan.ForTokenRead plan = plan(LOCAL_QUORUM, targets, contacts);
        return speculating
               ? new AbstractReadExecutor.SpeculatingReadExecutor(cfs, command, plan, requestTime, noopReadTracker())
               : new AbstractReadExecutor.NeverSpeculatingReadExecutor(cfs, command, plan, requestTime, true, noopReadTracker());
    }

    /**
     * Runs the action in another thread once this one waits.
     */
    private static void whileWaiting(Runnable action)
    {
        Thread waiter = Thread.currentThread();
        Thread thread = new Thread(() -> {
            while (waiter.getState() != Thread.State.TIMED_WAITING)
                Thread.yield();
            action.run();
        });
        thread.setDaemon(true);
        thread.start();
    }

    private static void respond(AbstractReadExecutor executor, int... replicas)
    {
        for (int replica : replicas)
        {
            ReadResponse response = Mockito.mock(ReadResponse.class);
            executor.handler.onResponse(Message.builder(Verb.READ_RSP, response).from(targets.get(replica).endpoint()).build());
        }
    }

    private static void assertNotSpeculated(AbstractReadExecutor executor)
    {
        assertEquals(2, executor.replicaPlan().contacts().size());
        assertEquals(0, cfs.metric.speculativeRetries.getCount());
    }

    private static void assertFails(AbstractReadExecutor executor, int failures)
    {
        try
        {
            executor.awaitResponses();
            fail();
        }
        catch (ReadFailureException e)
        {
            assertEquals(failures, e.failureReasonByEndpoint.size());
        }
    }

    public static class MockSinglePartitionReadCommand extends SinglePartitionReadCommand
    {
        private final long timeout;

        MockSinglePartitionReadCommand()
        {
            this(0);
        }

        MockSinglePartitionReadCommand(long timeout)
        {
            super(false, 0, false, cfs.metadata(), 0, null, null, null, Util.dk("ry@n_luvs_teh_y@nk33z"), null, null, false, null);
            this.timeout = timeout;
        }

        @Override
        public long getTimeout(TimeUnit unit)
        {
            return unit.convert(timeout, MILLISECONDS);
        }

        @Override
        public Message createMessage(boolean trackRepairedData, Dispatcher.RequestTime requestTime)
        {
            return Message.out(Verb.ECHO_REQ, NoPayload.noPayload);
        }
    }

    private ReplicaPlan.ForTokenRead plan(EndpointsForToken targets, ConsistencyLevel consistencyLevel)
    {
        return plan(consistencyLevel, targets, targets);
    }

    private ReplicaPlan.ForTokenRead plan(ConsistencyLevel consistencyLevel, EndpointsForToken natural, EndpointsForToken selected)
    {
        return new ReplicaPlan.ForTokenRead(ks, ks.getReplicationStrategy(), consistencyLevel, natural, selected);
    }

    private QueryInfoTracker.ReadTracker noopReadTracker()
    {
        return QueryInfoTracker.ReadTracker.NOOP;
    }
}
