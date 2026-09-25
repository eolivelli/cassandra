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

package org.apache.cassandra.net;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.Test;

import org.apache.cassandra.batchlog.Batch;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.CounterMutation;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.EmptyIterators;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.SnapshotCommand;
import org.apache.cassandra.db.TruncateRequest;
import org.apache.cassandra.db.TruncateResponse;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.GossipDigest;
import org.apache.cassandra.gms.GossipDigestSyn;
import org.apache.cassandra.gms.GossipMessages;
import org.apache.cassandra.gms.GossipShutdown;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.hints.Hint;
import org.apache.cassandra.hints.HintMessages;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.paxos.Ballot;
import org.apache.cassandra.service.paxos.BallotGenerator;
import org.apache.cassandra.service.paxos.Commit;
import org.apache.cassandra.service.paxos.PrepareResponse;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.net.MessagingService.VERSION_3014;
import static org.apache.cassandra.net.NoPayload.noPayload;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * The serializer audit of the DSE 6 compatibility mode (plan stage 7): every verb a DSE 6 peer can receive or send
 * at messaging version 11 (A03 Q03.02) is serialized through {@link Message.Serializer} in the pre-4.0 layout
 * with a representative payload, sized, size-inferred, deserialized and serialized again byte for byte; every
 * other verb is refused before anything is written. The layouts themselves are the ones HCD 1.2 speaks with DSE
 * in production; the capture of the lab (stage 8) is the byte-level oracle.
 */
public class V11SerializationAuditTest extends CQLTester
{
    /** The 3.0 verb ids DSE maps (A03 Q03.02): the requests of this table must all serialize at version 11. */
    private static final int[] DSE_REQUEST_IDS = { 0, 1, 2, 3, 5, 6, 9, 14, 15, 16, 18, 19, 20, 22, 24, 27, 28, 29, 31, 33, 34, 35 };

    private static final InetAddressAndPort PEER = peer("127.0.0.42");
    /** {@code ReadCommand.Serializer.NEEDS_RECONCILIATION}. */
    private static final int RECONCILIATION_BIT = 0x10;

    private static InetAddressAndPort peer(String address)
    {
        try
        {
            return InetAddressAndPort.getByName(address);
        }
        catch (Exception e)
        {
            throw new AssertionError(e);
        }
    }

    @Test
    public void everyVerbEitherMapsToThe30DialectOrIsRefused()
    {
        List<Verb> mapped = new ArrayList<>();
        List<Verb> refused = new ArrayList<>();
        for (Verb verb : Verb.getValues())
        {
            if (verb == Verb._TEST_1 || verb == Verb._TEST_2)
                continue;
            if (verb.isResponse() || verb == Verb.FAILURE_RSP)
            {
                Verb pre40 = verb.toPre40Verb();
                assertTrue(verb + " -> " + pre40, pre40 == Verb.REQUEST_RSP || pre40 == Verb.INTERNAL_RSP);
                continue;
            }
            if (Arrays.binarySearch(DSE_REQUEST_IDS, verb.id) >= 0)
            {
                assertSame(verb, verb.toPre40Verb());
                mapped.add(verb);
            }
            else
            {
                assertThrows(verb.toString(), UnsupportedOperationException.class, verb::toPre40Verb);
                refused.add(verb);
            }
        }
        assertEquals("every DSE request id has a verb", DSE_REQUEST_IDS.length, mapped.size());
        assertTrue(refused.contains(Verb.PING_REQ));
        assertTrue(refused.contains(Verb.MULTI_RANGE_REQ));
        assertTrue(refused.contains(Verb.PAXOS2_PREPARE_REQ));
        assertTrue(refused.contains(Verb.VALIDATION_REQ));
        assertTrue(refused.contains(Verb.PREPARE_MSG));
        assertSame(Verb.INTERNAL_RSP, Verb.FAILURE_RSP.toPre40Verb());
        assertSame(Verb.INTERNAL_RSP, Verb.ECHO_RSP.toPre40Verb());
        assertSame(Verb.REQUEST_RSP, Verb.READ_RSP.toPre40Verb());
    }

    @Test
    public void refusedVerbsAreNotSerialized()
    {
        Message<PingRequest> ping = Message.out(Verb.PING_REQ, PingRequest.forSmall);
        assertThrows(UnsupportedOperationException.class, () -> ping.serializedSize(VERSION_3014));
        assertThrows(UnsupportedOperationException.class, () -> serialize(ping));
    }

    @Test
    public void requestsRoundTripAtVersion11() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, s int static, PRIMARY KEY (k, c))");
        TableMetadata metadata = currentTableMetadata();
        Mutation mutation = mutation(metadata, 1);
        DecoratedKey key = metadata.partitioner.decorateKey(Int32Type_of(1));
        long nowInSec = FBUtilities.nowInSeconds();
        Ballot ballot = BallotGenerator.Global.nextBallot(Ballot.Flag.NONE);
        Commit commit = Commit.Proposal.of(ballot, mutation.getPartitionUpdate(metadata));
        EndpointState state = endpointState();
        Map<InetAddressAndPort, EndpointState> states = new HashMap<>();
        states.put(PEER, state);
        GossipDigest digest = GossipMessages.digest(PEER, 7, 9);

        Map<Verb, Object> payloads = new HashMap<>();
        payloads.put(Verb.MUTATION_REQ, mutation);
        payloads.put(Verb.HINT_REQ, HintMessages.create(UUID.randomUUID(), Hint.create(mutation, FBUtilities.timestampMicros() / 1000)));
        payloads.put(Verb.READ_REPAIR_REQ, mutation);
        payloads.put(Verb.READ_REQ, SinglePartitionReadCommand.fullPartitionRead(metadata, nowInSec, key));
        payloads.put(Verb.BATCH_STORE_REQ, Batch.createLocal(TimeUUID.Generator.nextTimeUUID(), FBUtilities.timestampMicros(), Collections.singleton(mutation)));
        payloads.put(Verb.BATCH_REMOVE_REQ, TimeUUID.Generator.nextTimeUUID());
        payloads.put(Verb.RANGE_REQ, PartitionRangeReadCommand.allDataRead(metadata, nowInSec));
        payloads.put(Verb.GOSSIP_DIGEST_SYN, new GossipDigestSyn("cluster", DatabaseDescriptor.getPartitionerName(), Collections.singletonList(digest)));
        payloads.put(Verb.GOSSIP_DIGEST_ACK, GossipMessages.ack(Collections.singletonList(digest), states));
        payloads.put(Verb.GOSSIP_DIGEST_ACK2, GossipMessages.ack2(states));
        payloads.put(Verb.SCHEMA_PUSH_REQ, Collections.singletonList(mutation));
        payloads.put(Verb.TRUNCATE_REQ, new TruncateRequest(metadata.keyspace, metadata.name));
        payloads.put(Verb.SCHEMA_VERSION_REQ, noPayload);
        payloads.put(Verb.REPLICATION_DONE_REQ, noPayload);
        payloads.put(Verb.COUNTER_MUTATION_REQ, new CounterMutation(mutation, ConsistencyLevel.ONE));
        payloads.put(Verb.SNAPSHOT_REQ, new SnapshotCommand(metadata.keyspace, metadata.name, "tag", false));
        payloads.put(Verb.SCHEMA_PULL_REQ, noPayload);
        payloads.put(Verb.GOSSIP_SHUTDOWN, new GossipShutdown(state));
        payloads.put(Verb.ECHO_REQ, noPayload);
        payloads.put(Verb.PAXOS_PREPARE_REQ, commit);
        payloads.put(Verb.PAXOS_PROPOSE_REQ, commit);
        payloads.put(Verb.PAXOS_COMMIT_REQ, new Commit.Agreed(ballot, mutation.getPartitionUpdate(metadata)));

        for (int id : DSE_REQUEST_IDS)
        {
            Verb verb = Verb.fromId(id);
            assertTrue("payload for " + verb, payloads.containsKey(verb));
            Message<?> request = Message.out(verb, payloads.get(verb));
            Message<?> received = roundTrip(request, verb.id);
            assertSame(verb, received.verb());
            assertEquals(request.id(), received.id());
            assertEquals(PEER, received.from());
        }
    }

    @Test
    public void responsesRoundTripAtVersion11() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))");
        TableMetadata metadata = currentTableMetadata();
        Mutation mutation = mutation(metadata, 2);
        long nowInSec = FBUtilities.nowInSeconds();
        ReadCommand read = PartitionRangeReadCommand.allDataRead(metadata, nowInSec);
        Ballot ballot = BallotGenerator.Global.nextBallot(Ballot.Flag.NONE);
        Commit commit = Commit.Proposal.of(ballot, mutation.getPartitionUpdate(metadata));
        Map<InetAddressAndPort, EndpointState> states = new HashMap<>();

        Map<Verb, Object> responses = new HashMap<>();
        responses.put(Verb.MUTATION_RSP, noPayload);
        responses.put(Verb.HINT_RSP, noPayload);
        responses.put(Verb.READ_REPAIR_RSP, noPayload);
        responses.put(Verb.READ_RSP, ReadResponse.createSimpleDataResponse(EmptyIterators.unfilteredPartition(metadata), ColumnFilter.all(metadata)));
        responses.put(Verb.BATCH_STORE_RSP, noPayload);
        responses.put(Verb.BATCH_REMOVE_RSP, noPayload);
        responses.put(Verb.RANGE_RSP, ReadResponse.createDigestResponse(EmptyIterators.unfilteredPartition(metadata), read));
        responses.put(Verb.SCHEMA_PUSH_RSP, noPayload);
        responses.put(Verb.TRUNCATE_RSP, new TruncateResponse(metadata.keyspace, metadata.name, true));
        responses.put(Verb.SCHEMA_VERSION_RSP, UUID.randomUUID());
        responses.put(Verb.REPLICATION_DONE_RSP, noPayload);
        responses.put(Verb.COUNTER_MUTATION_RSP, noPayload);
        responses.put(Verb.SNAPSHOT_RSP, noPayload);
        responses.put(Verb.SCHEMA_PULL_RSP, Collections.singletonList(mutation));
        responses.put(Verb.ECHO_RSP, noPayload);
        responses.put(Verb.PAXOS_PREPARE_RSP, new PrepareResponse(true, commit, commit));
        responses.put(Verb.PAXOS_PROPOSE_RSP, Boolean.TRUE);
        responses.put(Verb.PAXOS_COMMIT_RSP, noPayload);

        Map<Verb, Object> requestPayloads = new HashMap<>();
        requestPayloads.put(Verb.GOSSIP_DIGEST_ACK2, GossipMessages.ack2(states));

        for (int id : DSE_REQUEST_IDS)
        {
            Verb requestVerb = Verb.fromId(id);
            Verb responseVerb = requestVerb.responseVerb;
            if (responseVerb == null)
                continue;
            assertTrue("payload for " + responseVerb, responses.containsKey(responseVerb));
            // a response is only readable when the request it answers is known: a DSE peer names no verb in it
            Message<?> request = Message.out(requestVerb, noPayload);
            // (mutation callbacks need a write handler; their responses carry no payload, so none is needed to read them)
            boolean registered = requestVerb != Verb.MUTATION_REQ && requestVerb != Verb.COUNTER_MUTATION_REQ;
            if (registered)
                MessagingService.instance().callbacks.addWithExpiration(message -> {}, request, PEER);
            Message<?> response = request.responseWith(responses.get(responseVerb));
            int expectedId = responseVerb.toPre40Verb().id;
            Message<?> received = roundTrip(response, expectedId);
            assertSame(responseVerb.toPre40Verb(), received.verb());
            assertEquals(request.id(), received.id());
            if (responses.get(responseVerb) == noPayload)
                assertTrue(received.payload == null || received.payload == noPayload);
            else
                assertNotNull(responseVerb.toString(), received.payload);
            if (registered)
                MessagingService.instance().callbacks.remove(request.id(), PEER);
        }

        // a failure response travels as INTERNAL_RSP with the FAIL and FAIL_REASON params and comes back as FAILURE_RSP
        Message<?> request = Message.out(Verb.READ_REQ, noPayload);
        MessagingService.instance().callbacks.addWithExpiration(message -> {}, request, PEER);
        Message<RequestFailureReason> failure = request.failureResponse(RequestFailureReason.READ_TOO_MANY_TOMBSTONES);
        Message<?> received = roundTrip(failure, Verb.INTERNAL_RSP.id);
        assertSame(Verb.FAILURE_RSP, received.verb());
        assertEquals(RequestFailureReason.READ_TOO_MANY_TOMBSTONES, received.payload);
        // a reason Cassandra 3.0 does not know is sent as UNKNOWN
        Message<?> unknown = roundTrip(request.failureResponse(RequestFailureReason.INDEX_NOT_AVAILABLE), Verb.INTERNAL_RSP.id);
        assertEquals(RequestFailureReason.UNKNOWN, unknown.payload);
        MessagingService.instance().callbacks.remove(request.id(), PEER);
    }

    /**
     * A filtered read above CL ONE carries the NEEDS_RECONCILIATION flag (CASSANDRA-19018), bit 4 of the flags byte. The
     * 3.0 layout has only the digest, thrift and index bits (A13 Q13.03): at version 11 the bit is left out, and the
     * DSE replica filters strictly as before; from 4.0 on it is sent as usual.
     */
    @Test
    public void reconciliationFlagIsNotSentAtVersion11() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))");
        TableMetadata metadata = currentTableMetadata();
        RowFilter.Builder builder = RowFilter.builder(true);
        builder.add(metadata.getColumn(ColumnIdentifier.getInterned("v", false)), Operator.EQ, UTF8Type.instance.decompose("x"));
        RowFilter filter = builder.build();
        assertTrue(filter.needsReconciliation());
        ReadCommand read = PartitionRangeReadCommand.create(metadata, FBUtilities.nowInSeconds(), ColumnFilter.all(metadata), filter,
                                                            DataLimits.NONE, DataRange.allData(metadata.partitioner));

        for (int version : new int[]{ MessagingService.VERSION_30, VERSION_3014, MessagingService.VERSION_40, MessagingService.current_version })
        {
            byte[] bytes;
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                ReadCommand.serializer.serialize(read, out, version);
                bytes = out.toByteArray();
            }
            assertEquals(ReadCommand.serializer.serializedSize(read, version), bytes.length);
            boolean pre40 = version < MessagingService.VERSION_40;
            // byte 0 is the kind, byte 1 the flags: nothing but the reconciliation bit is set for this command
            assertEquals("flags at version " + version, pre40 ? 0 : RECONCILIATION_BIT, bytes[1]);
            try (DataInputBuffer in = new DataInputBuffer(bytes))
            {
                ReadCommand received = ReadCommand.serializer.deserialize(in, version);
                assertEquals(0, in.available());
                assertEquals(!pre40, received.rowFilter().needsReconciliation());
                assertEquals(filter.expressions().toString(), received.rowFilter().expressions().toString());
            }
        }

        // and through the message codec, as a RANGE_REQ
        Message<?> received = roundTrip(Message.out(Verb.RANGE_REQ, read), Verb.RANGE_REQ.id);
        assertTrue(!((ReadCommand) received.payload).rowFilter().needsReconciliation());
    }

    /**
     * A response read at 11 carries the generic REQUEST_RSP verb. While its callback is registered it can be sized and
     * serialized again at any version, both through the serializer of the request's response verb (as in HCD 1.2).
     */
    @Test
    public void responseReadAtVersion11SerializesAtEveryVersion() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))");
        TableMetadata metadata = currentTableMetadata();
        ReadCommand read = PartitionRangeReadCommand.allDataRead(metadata, FBUtilities.nowInSeconds());
        Message<ReadCommand> request = Message.out(Verb.RANGE_REQ, read);
        MessagingService.instance().callbacks.addWithExpiration(message -> {}, request, PEER);
        try
        {
            Message<?> response = request.responseWith(ReadResponse.createDigestResponse(EmptyIterators.unfilteredPartition(metadata), read));
            Message<?> received = roundTrip(response, Verb.REQUEST_RSP.id);
            assertSame(Verb.REQUEST_RSP, received.verb());
            for (int version : new int[]{ MessagingService.VERSION_40, MessagingService.current_version })
            {
                try (DataOutputBuffer out = new DataOutputBuffer())
                {
                    Message.serializer.serialize(received, out, version);
                    assertEquals("version " + version, received.serializedSize(version), out.getLength());
                }
            }
        }
        finally
        {
            MessagingService.instance().callbacks.remove(request.id(), PEER);
        }
    }

    @Test
    public void headerParamsRoundTripAtVersion11() throws Throwable
    {
        InetAddressAndPort forwardTo = peer("127.0.0.43");
        InetAddressAndPort respondTo = peer("127.0.0.44");
        Message<NoPayload> message = Message.builder(Verb.ECHO_REQ, noPayload)
                                            .withId(17)
                                            .from(FBUtilities.getBroadcastAddressAndPort())
                                            .withFlag(MessageFlag.CALL_BACK_ON_FAILURE)
                                            .withFlag(MessageFlag.TRACK_REPAIRED_DATA)
                                            .withParam(ParamType.FORWARD_TO, new ForwardingInfo(Collections.singletonList(forwardTo), new long[] { 18 }))
                                            .withParam(ParamType.RESPOND_TO, respondTo)
                                            .withParam(ParamType.TRACE_SESSION, TimeUUID.Generator.nextTimeUUID())
                                            .withParam(ParamType.REQUEST_VERB_NAME, "not in the dialect")
                                            .build();
        Message<?> received = roundTrip(message, Verb.ECHO_REQ.id);
        assertTrue(received.callBackOnFailure());
        assertTrue(received.trackRepairedData());
        assertEquals(message.traceSession(), received.traceSession());
        assertEquals(respondTo, received.respondTo());
        assertNotNull(received.forwardTo());
        assertEquals(forwardTo, received.forwardTo().targets.get(0));
        assertEquals(18, received.forwardTo().messageIds[0]);
        // params unknown to the dialect are not sent
        assertEquals(null, received.header.params().get(ParamType.REQUEST_VERB_NAME));
        assertEquals(null, received.header.params().get(ParamType.FAILURE_CALLBACK));
    }

    @Test
    public void noExtendedDeletionTimeAtVersion11()
    {
        // the dialect has no extended (post-2038) deletion times; DSE_6 requires storage_compatibility_mode HCD_1
        // (InternodeCompatibilityModeTest), and under it no cell or tombstone carries one, so none can reach a DSE peer
        assertTrue(!MessagingService.Version.supportsExtendedDeletionTime(VERSION_3014));
        StorageCompatibilityMode previous = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
            assertEquals(CellData.MAX_DELETION_TIME_2038_LEGACY_CAP, CellData.getVersionedMaxDeletiontionTime());
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(previous);
        }
    }

    /** Serializes at version 11, checks the size, the inferred size, the verb id on the wire, deserializes and re-serializes. */
    private static Message<?> roundTrip(Message<?> message, int expectedVerbId) throws Throwable
    {
        byte[] bytes = serialize(message);
        assertEquals(message.serializedSize(VERSION_3014), bytes.length);
        assertEquals(bytes.length, Message.serializer.inferMessageSize(ByteBuffer.wrap(bytes), 0, bytes.length, VERSION_3014));
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        assertEquals(Message.PROTOCOL_MAGIC, buffer.getInt(0));
        int addressLength = buffer.get(12);
        assertEquals("verb id on the wire", expectedVerbId, buffer.getInt(13 + addressLength));

        Message<?> received;
        try (DataInputBuffer in = new DataInputBuffer(bytes))
        {
            received = Message.serializer.deserialize(in, PEER, VERSION_3014);
            assertEquals("unread bytes after " + message.verb(), 0, in.available());
        }
        // the header can also be read alone first (the inbound handler does that)
        Message.Header header = Message.serializer.extractHeader(buffer.duplicate(), PEER, System.nanoTime(), VERSION_3014);
        // a failure response is recognised from its params only once the whole message is read
        assertEquals(received.verb(), header.verb == Verb.INTERNAL_RSP && header.params().containsKey(ParamType.FAILURE_RESPONSE) ? Verb.FAILURE_RSP : header.verb);
        assertEquals(received.id(), header.id);

        // what was read serializes again to the same bytes, except the creation time (re-derived on receipt) and the
        // sender address (the receiver records the connection's peer, as a DSE node does)
        byte[] again = serialize(received);
        assertEquals(message.verb() + " length", bytes.length, again.length);
        int afterAddress = 13 + addressLength;
        assertArrayEquals(message.verb() + " prefix", Arrays.copyOfRange(bytes, 0, 8), Arrays.copyOfRange(again, 0, 8));
        assertArrayEquals(message.verb() + " body", Arrays.copyOfRange(bytes, afterAddress, bytes.length), Arrays.copyOfRange(again, afterAddress, again.length));
        return received;
    }

    private static byte[] serialize(Message<?> message) throws Throwable
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Message.serializer.serialize(message, out, VERSION_3014);
            return out.toByteArray();
        }
    }

    private static Mutation mutation(TableMetadata metadata, int k)
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, k).timestamp(1000);
        builder.row(1).add("v", "value");
        return builder.buildAsMutation();
    }

    private static ByteBuffer Int32Type_of(int value)
    {
        return org.apache.cassandra.db.marshal.Int32Type.instance.decompose(value);
    }

    private static EndpointState endpointState()
    {
        VersionedValue.VersionedValueFactory values = new VersionedValue.VersionedValueFactory(DatabaseDescriptor.getPartitioner());
        EndpointState state = new EndpointState(new HeartBeatState(3, 4));
        state.addApplicationState(ApplicationState.NET_VERSION, values.networkVersion(MessagingService.current_version));
        state.addApplicationState(ApplicationState.HOST_ID, values.hostId(UUID.randomUUID()));
        return state;
    }
}
