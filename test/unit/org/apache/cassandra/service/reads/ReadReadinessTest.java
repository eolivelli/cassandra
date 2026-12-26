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

package org.apache.cassandra.service.reads;

import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;

import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadCommandVerbHandler;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexOverloadedException;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaUtils;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessageFlag;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.tracing.TraceState;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

/**
 * The reads that their index holds back, on the coordinator's own replica and on another one.
 */
public class ReadReadinessTest extends CQLTester
{
    private static final int WAIT_MS = 10_000;

    private final AsyncPromise<Void> readiness = new AsyncPromise<>();
    private final BlockingQueue<Message<?>> answers = new LinkedBlockingQueue<>();
    private InetAddressAndPort peer;
    private HeldRead command;

    @Before
    public void setUp() throws Throwable
    {
        peer = InetAddressAndPort.getByName("127.0.0.2");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        execute("INSERT INTO %s (k, v) VALUES (1, 1)");
        command = new HeldRead((SinglePartitionReadCommand) parseReadCommand("SELECT * FROM %s WHERE k = 1"), readiness);
        MessagingService.instance().outboundSink.add((message, to) -> {
            if (!to.equals(peer))
                return true;
            answers.add(message);
            return false;
        });
    }

    @After
    public void tearDown()
    {
        MessagingService.instance().outboundSink.clear();
        ClientWarn.instance.resetWarnings();
    }

    @Test
    public void testRemoteReadWaits() throws Exception
    {
        ClientWarn.instance.captureWarnings();
        ClientWarn.State warnings = ClientWarn.instance.get();
        ReadCommandVerbHandler.instance.doVerb(message(nanoTime() + TimeUnit.MINUTES.toNanos(1)));
        assertThat(command.executions).isZero();
        assertThat(answers).isEmpty();

        complete(null);
        Message<?> answer = answers.poll(WAIT_MS, TimeUnit.MILLISECONDS);
        assertThat(answer).isNotNull();
        assertThat(answer.payload).isInstanceOf(ReadResponse.class);
        assertThat(command.executions).isEqualTo(1);
        assertThat(command.asked).isEqualTo(1);
        assertThat(command.thread).startsWith("ReadStage");
        assertThat(command.warnings).isSameAs(warnings);
    }

    @Test
    public void testRemoteReadFails() throws Exception
    {
        ReadCommandVerbHandler.instance.doVerb(message(nanoTime() + TimeUnit.MINUTES.toNanos(1)));
        complete(new IndexOverloadedException("over the limit"));
        Message<?> answer = answers.poll(WAIT_MS, TimeUnit.MILLISECONDS);
        assertThat(answer).isNotNull();
        assertThat(answer.payload).isEqualTo(RequestFailureReason.INDEX_OVERLOADED);
        assertThat(command.executions).isZero();
    }

    @Test
    public void testRemoteReadExpires() throws Exception
    {
        ReadCommandVerbHandler.instance.doVerb(message(nanoTime() - TimeUnit.MINUTES.toNanos(1)));
        complete(null);
        awaitReadStage();
        assertThat(command.executions).isZero();
        assertThat(answers).isEmpty();
    }

    @Test
    public void testLocalReadWaits() throws Exception
    {
        ClientWarn.instance.captureWarnings();
        ClientWarn.State warnings = ClientWarn.instance.get();
        ReadCallback<?, ?> handler = localRead(Dispatcher.RequestTime.forImmediateExecution());
        awaitReadStage();
        assertThat(command.executions).isZero();
        verify(handler, never()).response(any(ReadResponse.class));

        complete(null);
        verify(handler, timeout(WAIT_MS)).response(any(ReadResponse.class));
        assertThat(command.executions).isEqualTo(1);
        assertThat(command.asked).isEqualTo(1);
        assertThat(command.warnings).isSameAs(warnings);
        verify(handler, never()).onFailure(any(), any());
    }

    @Test
    public void testLocalReadFails()
    {
        ReadCallback<?, ?> handler = localRead(Dispatcher.RequestTime.forImmediateExecution());
        complete(new IndexOverloadedException("over the limit"));
        verify(handler, timeout(WAIT_MS)).onFailure(eq(FBUtilities.getBroadcastAddressAndPort()),
                                                    eq(RequestFailureReason.INDEX_OVERLOADED));
        assertThat(command.executions).isZero();
    }

    /** The parameters that other reads left on the threads of the read stage are not those of the answer. */
    @Test
    public void testAnswerHasTheParametersOfItsRead() throws Exception
    {
        boolean enabled = DatabaseDescriptor.getReadThresholdsEnabled();
        DataStorageSpec.LongBytesBound threshold = DatabaseDescriptor.getLocalReadSizeWarnThreshold();
        try
        {
            DatabaseDescriptor.setReadThresholdsEnabled(true);
            DatabaseDescriptor.setLocalReadSizeWarnThreshold(new DataStorageSpec.LongBytesBound("1B"));
            ReadCommandVerbHandler.instance.doVerb(message(nanoTime() + TimeUnit.MINUTES.toNanos(1)));
            for (int i = 0; i < 2000; i++)
            {
                ReadCommand other = parseReadCommand("SELECT * FROM %s WHERE k = 1");
                other.trackWarnings();
                localRead(other, Dispatcher.RequestTime.forImmediateExecution());
            }
            awaitReadStage();
            complete(null);
            Message<?> answer = answers.poll(WAIT_MS, TimeUnit.MILLISECONDS);
            assertThat(answer).isNotNull();
            assertThat(answer.header.params()).doesNotContainKey(ParamType.LOCAL_READ_SIZE_WARN);
        }
        finally
        {
            DatabaseDescriptor.setReadThresholdsEnabled(enabled);
            DatabaseDescriptor.setLocalReadSizeWarnThreshold(threshold);
        }
    }

    @Test
    public void testReadKeepsItsTraceAndItsSensors()
    {
        RequestSensors sensors = Mockito.mock(RequestSensors.class);
        ReadCallback<?, ?> handler = Mockito.mock(ReadCallback.class);
        Tracing.instance.newSession(ClientState.forInternalCalls(), Tracing.TraceType.QUERY);
        TraceState trace = Tracing.instance.get();
        try
        {
            RequestTracker.instance.set(sensors);
            new StorageProxy.LocalReadRunnable(command, handler, Dispatcher.RequestTime.forImmediateExecution()).run();
        }
        finally
        {
            RequestTracker.instance.set(null);
            Tracing.instance.stopSession();
        }
        assertThat(command.executions).isZero();
        complete(null);
        verify(handler, timeout(WAIT_MS)).response(any(ReadResponse.class));
        assertThat(command.sensors).isSameAs(sensors);
        assertThat(trace).isNotNull();
        assertThat(command.trace).isSameAs(trace);
    }

    /** A read dropped at its deadline answers the coordinator, which may wait for longer. */
    @Test
    public void testLocalReadExpires() throws Exception
    {
        long timeoutMs = DatabaseDescriptor.getReadRpcTimeout(TimeUnit.MILLISECONDS);
        ReadCallback<?, ?> handler = localRead(Dispatcher.RequestTime.forImmediateExecution());
        awaitReadStage();
        try
        {
            DatabaseDescriptor.setReadRpcTimeout(0);
            complete(null);
            verify(handler, timeout(WAIT_MS)).onFailure(eq(FBUtilities.getBroadcastAddressAndPort()),
                                                        eq(RequestFailureReason.TIMEOUT));
        }
        finally
        {
            DatabaseDescriptor.setReadRpcTimeout(timeoutMs);
        }
        assertThat(command.executions).isZero();
    }

    /** The time that a read is held back makes it no slow query, and moves no deadline. */
    @Test
    public void testHeldTimeIsNotSlow() throws Exception
    {
        long slow = DatabaseDescriptor.getSlowQueryTimeout(TimeUnit.NANOSECONDS);
        assertThat(slow).isPositive();
        long before = nanoTime();
        Message<ReadCommand> message = message(before + TimeUnit.MINUTES.toNanos(1));
        ReadCommandVerbHandler.instance.doVerb(message);
        long held = nanoTime();
        Awaitility.await().until(() -> nanoTime() - held > TimeUnit.MILLISECONDS.toNanos(10));
        complete(null);
        assertThat(answers.poll(WAIT_MS, TimeUnit.MILLISECONDS)).isNotNull();
        assertThat(command.slowTimeoutNanos()).isBetween(slow + TimeUnit.MILLISECONDS.toNanos(10),
                                                         slow + nanoTime() - before);
        assertThat(command.timeoutNanos()).isEqualTo(message.expiresAtNanos() - message.createdAtNanos());
    }

    /** The replicas are not ordered by how long their indexes hold the reads back. */
    @Test
    public void testHeldTimeIsNoLatencyOfAReplica()
    {
        AtomicInteger latencies = new AtomicInteger();
        MessagingService.instance().latencySubscribers.subscribe((address, latency, unit) -> latencies.incrementAndGet());
        ReadCallback<?, ?> held = localRead(Dispatcher.RequestTime.forImmediateExecution());
        awaitReadStage();
        complete(null);
        verify(held, timeout(WAIT_MS)).response(any(ReadResponse.class));
        awaitReadStage();
        assertThat(latencies).hasValue(0);

        // the readiness is done: not held back
        localRead(Dispatcher.RequestTime.forImmediateExecution());
        awaitReadStage();
        assertThat(latencies).hasValue(1);

        assertThat(ReadReadiness.mayHold(parseReadCommand("SELECT * FROM %s WHERE k = 1"))).isFalse();
        Keyspace keyspace = Keyspace.open(KEYSPACE);
        EndpointsForToken replicas = EndpointsForToken.of(command.partitionKey().getToken(), ReplicaUtils.full(peer));
        ReplicaPlan.ForTokenRead plan = new ReplicaPlan.ForTokenRead(keyspace, keyspace.getReplicationStrategy(),
                                                                     ConsistencyLevel.ONE, replicas, replicas);
        ReadCallback<?, ?> remote = new ReadCallback<>(null, command, ReplicaPlan.shared(plan),
                                                       Dispatcher.RequestTime.forImmediateExecution());
        assertThat(remote.trackLatencyForSnitch(Verb.READ_RSP, false)).isTrue();
        Mockito.when(command.plan.maxReadinessWaitNanos()).thenReturn(1L);
        assertThat(remote.trackLatencyForSnitch(Verb.READ_RSP, false)).isFalse();
    }

    @Test
    public void testReadThatIsReadyRunsAtOnce()
    {
        readiness.setSuccess(null);
        assertThat(ReadReadiness.of(command)).isNull();
        ReadCommandVerbHandler.instance.doVerb(message(nanoTime() + TimeUnit.MINUTES.toNanos(1)));
        // on this thread
        assertThat(command.executions).isEqualTo(1);
        assertThat(answers).hasSize(1);
    }

    @Test
    public void testRefusalOfThePlan()
    {
        HeldRead refused = new HeldRead(command, null);
        assertThatThrownBy(() -> ReadReadiness.of(refused)).isInstanceOf(IndexOverloadedException.class);
    }

    private Message<ReadCommand> message(long expiresAtNanos)
    {
        return Message.builder(Verb.READ_REQ, (ReadCommand) command)
                      .from(peer)
                      .withId(1)
                      .withFlag(MessageFlag.CALL_BACK_ON_FAILURE)
                      .withExpiresAt(expiresAtNanos)
                      .build();
    }

    private ReadCallback<?, ?> localRead(Dispatcher.RequestTime requestTime)
    {
        return localRead(command, requestTime);
    }

    private static ReadCallback<?, ?> localRead(ReadCommand command, Dispatcher.RequestTime requestTime)
    {
        ReadCallback<?, ?> handler = Mockito.mock(ReadCallback.class);
        Stage.READ.execute(new StorageProxy.LocalReadRunnable(command, handler, requestTime));
        return handler;
    }

    /** Ends the wait on another thread, whose locals are not those of the read. */
    private void complete(@Nullable Throwable failure)
    {
        Thread thread = new Thread(() -> {
            if (failure == null)
                readiness.setSuccess(null);
            else
                readiness.setFailure(failure);
        });
        thread.start();
        try
        {
            thread.join();
        }
        catch (InterruptedException e)
        {
            throw new AssertionError(e);
        }
    }

    /** Waits until what was submitted to the read stage before has run. */
    private static void awaitReadStage()
    {
        Awaitility.await().atMost(1, TimeUnit.MINUTES)
                  .until(() -> Stage.READ.getPendingTaskCount() + Stage.READ.getActiveTaskCount() == 0);
    }

    private static class HeldRead extends SinglePartitionReadCommand
    {
        private final Index.QueryPlan plan = Mockito.mock(Index.QueryPlan.class);
        private volatile int asked;
        private volatile int executions;
        private volatile String thread;
        private volatile ClientWarn.State warnings;
        private volatile TraceState trace;
        private volatile RequestSensors sensors;

        /**
         * @param readiness what the plan answers, or null when it refuses the read
         */
        HeldRead(SinglePartitionReadCommand read, @Nullable Future<?> readiness)
        {
            super(false, 0, false, read.metadata(), read.nowInSec(), read.columnFilter(), read.rowFilter(),
                  read.limits(), read.partitionKey(), read.clusteringIndexFilter(), null, false, null);
            Index index = Mockito.mock(Index.class);
            Mockito.when(index.getBackingTable()).thenReturn(Optional.empty());
            Mockito.when(plan.getFirst()).thenReturn(index);
            Mockito.when(plan.readiness(any())).thenAnswer(invocation -> {
                asked++;
                if (readiness == null)
                    throw new IndexOverloadedException("over the limit");
                return readiness;
            });
        }

        @Override
        public Index.QueryPlan indexQueryPlan()
        {
            return plan;
        }

        @Override
        public UnfilteredPartitionIterator executeLocally(ReadExecutionController controller)
        {
            executions++;
            thread = Thread.currentThread().getName();
            warnings = ClientWarn.instance.get();
            trace = Tracing.instance.get();
            sensors = RequestTracker.instance.get();
            return super.executeLocally(controller);
        }
    }
}
