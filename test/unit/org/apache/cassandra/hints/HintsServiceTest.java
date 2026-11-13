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
package org.apache.cassandra.hints;

import java.net.UnknownHostException;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.MoreExecutors;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.codahale.metrics.Counter;
import com.datastax.driver.core.utils.MoreFutures;
import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.locator.AbstractNetworkTopologySnitch;
import org.apache.cassandra.locator.IEndpointSnitch;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.metrics.HintsServiceMetrics;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.metrics.StorageMetrics;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.MockMessagingService;
import org.apache.cassandra.net.MockMessagingSpy;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.AbstractWriteResponseHandler;
import org.apache.cassandra.metrics.DefaultNameFactory;
import org.apache.cassandra.metrics.CassandraMetricsRegistry;
import org.apache.cassandra.locator.ReplicaUtils;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.db.WriteType;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.IMutation;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.hints.HintsTestUtil.*;
import static org.junit.Assert.assertEquals;

import org.awaitility.Awaitility;
import org.awaitility.core.ConditionFactory;

import static org.apache.cassandra.Util.dk;
import static org.apache.cassandra.config.CassandraRelevantProperties.SKIP_REWRITING_HINTS_ON_HOST_LEFT;
import static org.apache.cassandra.net.Verb.HINT_REQ;
import static org.apache.cassandra.net.Verb.HINT_RSP;
import static org.apache.cassandra.net.MockMessagingService.verb;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class HintsServiceTest
{
    private static final String KEYSPACE = "hints_service_test";
    private static final String TABLE = "table";
    private final MockFailureDetector failureDetector = new MockFailureDetector();
    private static TableMetadata metadata;
    private final AtomicBoolean isAlive = new AtomicBoolean(true);

    @BeforeClass
    public static void defineSchema()
    {
        SKIP_REWRITING_HINTS_ON_HOST_LEFT.setBoolean(true);
        SchemaLoader.prepareServer();
        StorageService.instance.initServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                KeyspaceParams.simple(1),
                SchemaLoader.standardCFMD(KEYSPACE, TABLE));
        metadata = Schema.instance.getTableMetadata(KEYSPACE, TABLE);
    }

    @AfterClass
    public static void tearDown()
    {
        System.clearProperty(SKIP_REWRITING_HINTS_ON_HOST_LEFT.getKey());
    }

    @After
    public void cleanup()
    {
        MockMessagingService.cleanup();
    }

    @Before
    public void reinstanciateService() throws Throwable
    {
        MessagingService.instance().inboundSink.clear();
        MessagingService.instance().outboundSink.clear();

        // Hint service has to know the endpoint version to be able to send the hints. Otherwise,
        // it wouldn't be able to make a decision whether to decode (rewrap) or not.
        MessagingService.instance().versions.set(
            HintsEndpointProvider.instance.endpointForHost(StorageService.instance.getLocalHostUUID()),
            MessagingService.current_version);

        if (!HintsService.instance.isShutDown())
        {
            HintsService.instance.shutdownBlocking();
            HintsService.instance.deleteAllHints();
        }

        isAlive.set(true);

        HintsService.instance = new HintsService(e -> isAlive.get());

        HintsService.instance.startDispatch();
    }

    @Test
    public void testHintsDroppedForUnknownHost()
    {
        // pause the scheduled dispatch before writing hints
        HintsService.instance.pauseDispatch();

        long totalHints = StorageMetrics.totalHints.getCount();

        // write 100 hints on disk for host that is not part of cluster
        UUID randomHost = UUID.randomUUID();
        int numHints = 100;

        HintsStore store = writeAndFlushHints(metadata, randomHost, numHints);
        assertTrue(store.hasFiles());

        // metrics should have been updated with number of create hints
        assertEquals(totalHints + numHints, StorageMetrics.totalHints.getCount());

        // re-enable dispatching
        HintsService.instance.resumeDispatch();

        // trigger a manual dispatching on host that is not part of cluster: hints should be dropped
        HintsService.instance.dispatcherExecutor().dispatch(store);
        ConditionFactory hints_dropped = Awaitility.await("Hints dropped");
        hints_dropped.atMost(30, TimeUnit.SECONDS);
        hints_dropped.untilAsserted(() ->
                                    assertEquals(totalHints + numHints,
                                                 StorageMetrics.totalHints.getCount())
        );
    }

    @Test
    public void testCountingCorruptedHints()
    {
        // pause the scheduled dispatch before writing hints
        HintsService.instance.pauseDispatch();
        try
        {
            long hintsOnDisk0 = HintsServiceMetrics.hintsOnDisk.getCount();
            long corruptedHintsOnDisk0 = HintsServiceMetrics.corruptedHintsOnDisk.getCount();

            UUID randomHost1 = UUID.randomUUID();
            UUID randomHost2 = UUID.randomUUID();
            int numHints = 10;

            HintsStore store1 = writeAndFlushHints(metadata, randomHost1, numHints);
            HintsStore store2 = writeAndFlushHints(metadata, randomHost2, numHints);

            HintsDescriptor desc1 = store1.poll();
            store1.markCorrupted(desc1);

            assertThat(HintsServiceMetrics.hintsOnDisk.getCount()).isEqualTo(hintsOnDisk0 + 20);
            assertThat(HintsServiceMetrics.corruptedHintsOnDisk.getCount()).isEqualTo(corruptedHintsOnDisk0 + 10);

            store1.deleteAllHints();
            store2.deleteAllHints();

            assertThat(HintsServiceMetrics.hintsOnDisk.getCount()).isEqualTo(hintsOnDisk0);
            assertThat(HintsServiceMetrics.corruptedHintsOnDisk.getCount()).isEqualTo(corruptedHintsOnDisk0);
        }
        finally
        {
            // re-enable dispatching
            HintsService.instance.resumeDispatch();
        }

    }

    @Test
    public void testDispatchHints() throws InterruptedException, ExecutionException
    {
        long cnt = StorageMetrics.totalHints.getCount();

        // create spy for hint messages
        MockMessagingSpy spy = sendHintsAndResponses(metadata, 100, -1);

        // metrics should have been updated with number of create hints
        assertEquals(cnt + 100, StorageMetrics.totalHints.getCount());

        // wait until hints have been send
        spy.interceptMessageOut(100).get();
        spy.interceptNoMsg(500, TimeUnit.MILLISECONDS).get();
    }

    @Test
    public void testPauseAndResume() throws InterruptedException, ExecutionException
    {
        HintsService.instance.pauseDispatch();

        // create spy for hint messages
        MockMessagingSpy spy = sendHintsAndResponses(metadata, 100, -1);

        // we should not send any hints while paused
        ListenableFuture<Boolean> noMessagesWhilePaused = spy.interceptNoMsg(15, TimeUnit.SECONDS);
        Futures.addCallback(noMessagesWhilePaused, new MoreFutures.SuccessCallback<Boolean>()
        {
            public void onSuccess(@Nullable Boolean aBoolean)
            {
                HintsService.instance.resumeDispatch();
            }
        }, MoreExecutors.directExecutor());

        Futures.allAsList(
                noMessagesWhilePaused,
                spy.interceptMessageOut(100),
                spy.interceptNoMsg(200, TimeUnit.MILLISECONDS)
        ).get();
    }

    @Test
    public void testPageRetry() throws InterruptedException, ExecutionException, TimeoutException
    {
        // create spy for hint messages, but only create responses for 5 hints
        MockMessagingSpy spy = sendHintsAndResponses(metadata, 20, 5);

        Futures.allAsList(
                // the dispatcher will always send all hints within the current page
                // and only wait for the acks before going to the next page
                spy.interceptMessageOut(20),
                spy.interceptNoMsg(200, TimeUnit.MILLISECONDS),

                // next tick will trigger a retry of the same page as we only replied with 5/20 acks
                spy.interceptMessageOut(20)
        ).get();

        // marking the destination node as dead should stop sending hints
        isAlive.set(false);
        spy.interceptNoMsg(20, TimeUnit.SECONDS).get();
    }

    @Test
    public void testPageSeek() throws InterruptedException, ExecutionException
    {
        // create spy for hint messages, stop replying after 12k (should be on 3rd page)
        MockMessagingSpy spy = sendHintsAndResponses(metadata, 20000, 12000);

        // At this point the dispatcher will constantly retry the page we stopped acking,
        // thus we receive the same hints from the page multiple times and in total more than
        // all written hints. Lets just consume them for a while and then pause the dispatcher.
        spy.interceptMessageOut(22000).get();
        HintsService.instance.pauseDispatch();
        Thread.sleep(1000);

        // verify that we have a dispatch offset set for the page we're currently stuck at
        HintsStore store = HintsService.instance.getCatalog().get(StorageService.instance.getLocalHostUUID());
        HintsDescriptor descriptor = store.poll();
        store.offerFirst(descriptor); // add again for cleanup during re-instanciation
        InputPosition dispatchOffset = store.getDispatchOffset(descriptor);
        assertTrue(dispatchOffset != null);
        assertTrue(((ChecksummedDataInput.Position) dispatchOffset).sourcePosition > 0);
    }

    @Test
    public void testDeleteHintsForEndpoint() throws UnknownHostException
    {
        int numHints = 10;
        TokenMetadata tokenMeta = StorageService.instance.getTokenMetadata();
        InetAddressAndPort endpointToDeleteHints = InetAddressAndPort.getByName("1.1.1.1");
        UUID hostIdToDeleteHints = UUID.randomUUID();
        tokenMeta.updateHostId(hostIdToDeleteHints, endpointToDeleteHints);
        InetAddressAndPort anotherEndpoint = InetAddressAndPort.getByName("1.1.1.2");
        UUID anotherHostId = UUID.randomUUID();
        tokenMeta.updateHostId(anotherHostId, anotherEndpoint);

        HintsStore storeToDeleteHints = writeAndFlushHints(metadata, hostIdToDeleteHints, numHints);
        assertTrue(storeToDeleteHints.hasFiles());
        HintsStore anotherStore = writeAndFlushHints(metadata, anotherHostId, numHints);
        assertTrue(anotherStore.hasFiles());
        assertThat(HintsService.instance.getTotalFilesNum()).isEqualTo(2);
        assertThat(HintsService.instance.getCorruptedFilesNum()).isEqualTo(0);
        assertThat(HintsServiceMetrics.hintsOnDisk.getCount()).isEqualTo(20);
        assertThat(HintsServiceMetrics.corruptedHintsOnDisk.getCount()).isZero();

        HintsService.instance.deleteAllHintsForEndpoint(endpointToDeleteHints);
        assertFalse(storeToDeleteHints.hasFiles());
        assertTrue(anotherStore.hasFiles());
        assertTrue(HintsService.instance.getCatalog().hasFiles());
        assertThat(HintsServiceMetrics.hintsOnDisk.getCount()).isEqualTo(10);
        assertThat(HintsServiceMetrics.corruptedHintsOnDisk.getCount()).isZero();

        HintsService.instance.deleteAllHints();
        assertEquals(0, HintsService.instance.getTotalHintsSize());
        assertFalse(anotherStore.hasFiles());
        assertThat(HintsServiceMetrics.hintsOnDisk.getCount()).isEqualTo(0);
        assertThat(HintsServiceMetrics.corruptedHintsOnDisk.getCount()).isZero();
    }

    @Test
    public void testReplayWaitsForWriteAffinity() throws Exception
    {
        UUID hostId = StorageService.instance.getLocalHostUUID();
        InetAddressAndPort endpoint = HintsEndpointProvider.instance.endpointForHost(hostId);
        IEndpointSnitch savedSnitch = DatabaseDescriptor.getEndpointSnitch();

        try
        {
            DatabaseDescriptor.setEndpointSnitch(new WriteAffinityExcludingSnitch(endpoint));
            HintsStore store = writeAndFlushHints(hostId, 1);
            MockMessagingSpy spy = MockMessagingService.when(verb(HINT_REQ))
                                                       .respond(Message.internalResponse(HINT_RSP, NoPayload.noPayload));

            HintsService.instance.dispatcherExecutor().dispatch(store).get();
            spy.interceptNoMsg(500, TimeUnit.MILLISECONDS).get();
            assertTrue(store.hasFiles());

            DatabaseDescriptor.setEndpointSnitch(savedSnitch);
            HintsService.instance.dispatcherExecutor().dispatch(store).get();
            spy.interceptMessageOut(1).get();
            assertFalse(store.hasFiles());
        }
        finally
        {
            DatabaseDescriptor.setEndpointSnitch(savedSnitch);
        }
    }

    private static class WriteAffinityExcludingSnitch extends AbstractNetworkTopologySnitch
    {
        private final InetAddressAndPort excluded;

        WriteAffinityExcludingSnitch(InetAddressAndPort excluded)
        {
            this.excluded = excluded;
        }

        public String getRack(InetAddressAndPort endpoint)
        {
            return "rack1";
        }

        public String getDatacenter(InetAddressAndPort endpoint)
        {
            return "datacenter1";
        }

        @Override
        public Predicate<InetAddressAndPort> filterByAffinityForWrites(String keyspace)
        {
            return endpoint -> !endpoint.equals(excluded);
        }
    }

    private MockMessagingSpy sendHintsAndResponses(TableMetadata ignored, int noOfHints, int noOfResponses)
    {
        return sendHintsAndResponses(noOfHints, noOfResponses);
    }

    private MockMessagingSpy sendHintsAndResponses(int noOfHints, int noOfResponses)
    {
        // create spy for hint messages, but only create responses for noOfResponses hints
        Message<NoPayload> message = Message.internalResponse(HINT_RSP, NoPayload.noPayload);

        MockMessagingSpy spy;
        if (noOfResponses != -1)
        {
            spy = MockMessagingService.when(verb(HINT_REQ)).respondN(message, noOfResponses);
        }
        else
        {
            spy = MockMessagingService.when(verb(HINT_REQ)).respond(message);
        }

        writeHints(StorageService.instance.getLocalHostUUID(), noOfHints);
        return spy;
    }

    private HintsStore writeAndFlushHints(TableMetadata ignored, UUID hostId, int noOfHints)
    {
        return writeAndFlushHints(hostId, noOfHints);
    }

    private HintsStore writeAndFlushHints(UUID hostId, int noOfHints)
    {
        writeHints(hostId, noOfHints);
        HintsService.instance.flushAndFsyncBlockingly(Collections.singleton(hostId));

        // close the write so hints are available for dispatching
        HintsStore store = HintsService.instance.getCatalog().get(hostId);
        store.closeWriter();

        return store;
    }

    private void writeHints(UUID hostId, int noOfHints)
    {
        // create and write noOfHints using service
        for (int i = 0; i < noOfHints; i++)
        {
            long now = System.currentTimeMillis();
            DecoratedKey dkey = dk(String.valueOf(i));
            TableMetadata metadata = Schema.instance.getTableMetadata(KEYSPACE, TABLE);
            PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, dkey).timestamp(now);
            builder.row("column0").add("val", "value0");
            Hint hint = Hint.create(builder.buildAsMutation(), now);
            HintsService.instance.write(hostId, hint);
        }
    }

    /**
     * In the DSE 5.1 storage mode a hint re-addressed to all the replicas of its token (a hint of a host that left)
     * that the mode's hints files cannot hold, a deletion time past 2038, is refused and counted, for all of them.
     */
    @Test
    public void testWriteForAllReplicasRefusedInTheDse51Mode() throws Exception
    {
        TokenMetadata tokens = StorageService.instance.getTokenMetadata();
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.4");
        UUID peerHostId = UUID.randomUUID();
        Mutation mutation = RowUpdateBuilder.deleteRowAt(metadata, FBUtilities.timestampMicros(),
                                                         CellData.MAX_DELETION_TIME_2038_LEGACY_CAP + 1000L,
                                                         "refused", "name");
        StorageCompatibilityMode storageBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        InternodeCompatibilityMode internodeBefore = DatabaseDescriptor.getInternodeCompatibilityMode();
        long initialHints = StorageMetrics.totalHints.getCount();
        DseCompatRefusals.reset();
        // the hint stored outside the mode stays on disk
        HintsService.instance.pauseDispatch();
        try
        {
            tokens.updateNormalToken(mutation.key().getToken(), peer);
            tokens.updateHostId(peerHostId, peer);
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
            DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_5_1);
            HintsService.instance.writeForAllReplicas(Hint.create(mutation, FBUtilities.now().toEpochMilli()));
            assertEquals(1, DseCompatRefusals.count(Dse51Hints.REFUSED_HINT));
            assertEquals(initialHints, StorageMetrics.totalHints.getCount());
            assertEquals(0, HintsService.instance.getTotalHintsSize(peerHostId));

            // the same hint outside the mode is stored for the replica
            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            DatabaseDescriptor.setInternodeCompatibilityMode(internodeBefore);
            HintsService.instance.writeForAllReplicas(Hint.create(mutation, FBUtilities.now().toEpochMilli()));
            assertEquals(initialHints + 1, StorageMetrics.totalHints.getCount());
            assertEquals(1, DseCompatRefusals.count(Dse51Hints.REFUSED_HINT));
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            DatabaseDescriptor.setInternodeCompatibilityMode(internodeBefore);
            DseCompatRefusals.reset();
            HintsService.instance.deleteAllHintsForEndpoint(peer);
            tokens.removeEndpoint(peer);
        }
    }

    /**
     * In the DSE 5.1 storage mode a write at ANY whose hint the mode's hints files cannot hold (a deletion time past
     * 2038) is not answered by the hint: the hint is refused and counted, neither counted as created nor taken as the
     * write, which then times out as no write took place; outside the mode the same hint is taken as the write.
     */
    @Test
    public void testWriteAtAnyNotAnsweredByARefusedHintInTheDse51Mode() throws Exception
    {
        TokenMetadata tokens = StorageService.instance.getTokenMetadata();
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.6");
        UUID peerHostId = UUID.randomUUID();
        Mutation mutation = RowUpdateBuilder.deleteRowAt(metadata, FBUtilities.timestampMicros(),
                                                         CellData.MAX_DELETION_TIME_2038_LEGACY_CAP + 1000L,
                                                         "refused at any", "name");
        String createdName = "Hints_created-" + peer.toString().replace(':', '.');
        Counter created = CassandraMetricsRegistry.Metrics.counter(new DefaultNameFactory("HintsService")
                                                                   .createMetricName(createdName));
        StorageCompatibilityMode storageBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        InternodeCompatibilityMode internodeBefore = DatabaseDescriptor.getInternodeCompatibilityMode();
        DseCompatRefusals.reset();
        HintsService.instance.pauseDispatch();
        try
        {
            Token token = mutation.key().getToken();
            tokens.updateNormalToken(token, peer);
            tokens.updateHostId(peerHostId, peer);
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
            DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_5_1);
            long createdBefore = created.getCount();
            AbstractWriteResponseHandler<IMutation> refused = submitHintAtAny(mutation, peer, token);
            assertEquals(1, DseCompatRefusals.count(Dse51Hints.REFUSED_HINT));
            assertEquals(0, refused.ackCount());
            assertEquals(createdBefore, created.getCount());

            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            DatabaseDescriptor.setInternodeCompatibilityMode(internodeBefore);
            AbstractWriteResponseHandler<IMutation> stored = submitHintAtAny(mutation, peer, token);
            assertEquals(1, stored.ackCount());
            assertEquals(createdBefore + 1, created.getCount());
            assertEquals(1, DseCompatRefusals.count(Dse51Hints.REFUSED_HINT));
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            DatabaseDescriptor.setInternodeCompatibilityMode(internodeBefore);
            DseCompatRefusals.reset();
            HintsService.instance.deleteAllHintsForEndpoint(peer);
            tokens.removeEndpoint(peer);
        }
    }

    /** Submits the hint of a write at ANY to the replica, as the write's coordinator does, and waits for its task. */
    private static AbstractWriteResponseHandler<IMutation> submitHintAtAny(Mutation mutation, InetAddressAndPort peer,
                                                                           Token token)
    {
        Keyspace keyspace = Keyspace.open(KEYSPACE);
        ReplicaPlan.ForWrite plan = ReplicaPlans.forWrite(keyspace, ConsistencyLevel.ANY, token, ReplicaPlans.writeAll);
        AbstractWriteResponseHandler<IMutation> handler =
        keyspace.getReplicationStrategy().getWriteResponseHandler(plan, null, WriteType.SIMPLE, null,
                                                                  Dispatcher.RequestTime.forImmediateExecution());
        long inProgress = StorageMetrics.totalHintsInProgress.getCount();
        StorageProxy.submitHint(mutation, ReplicaUtils.full(peer, token), handler);
        Awaitility.await().atMost(30, TimeUnit.SECONDS)
                  .until(() -> StorageMetrics.totalHintsInProgress.getCount() == inProgress);
        return handler;
    }
}
