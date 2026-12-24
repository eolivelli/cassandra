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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;

import com.google.common.base.Strings;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.IndexReadRequest;
import org.apache.cassandra.index.IndexReadResult;
import org.apache.cassandra.index.RawIndexReadParams;
import org.apache.cassandra.io.IVersionedAsymmetricSerializer;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.sensors.SensorsCustomParams;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.FBUtilities;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.apache.cassandra.db.TypeSizes.sizeofUnsignedVInt;
import static org.apache.cassandra.net.ConnectionType.LARGE_MESSAGES;
import static org.apache.cassandra.net.ConnectionType.SMALL_MESSAGES;
import static org.apache.cassandra.net.OutboundConnectionSettings.Framing.LZ4;
import static org.apache.cassandra.net.OutboundConnections.LARGE_MESSAGE_FIRST_FRAME;
import static org.apache.cassandra.net.OutboundConnections.LARGE_MESSAGE_THRESHOLD;
import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The message parameters of an index read over a real connection, plain, compressed and encrypted. They travel in the
 * header, which the receiver must find whole in the first frame: at their largest, with the other parameters of a read
 * answer at their largest, they fit in the first frame of a large message. A value that cannot be read fails only its
 * message: the connection stays open and delivers the next one.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = { @BMRule(name = "raw size of an index read parameter",
                           targetClass = RawIndexReadParams.SERIALIZER,
                           targetMethod = "serializedSize",
                           condition = RawIndexReadParams.IS_RAW,
                           action = RawIndexReadParams.SIZE),
                   @BMRule(name = "raw bytes of an index read parameter",
                           targetClass = RawIndexReadParams.SERIALIZER,
                           targetMethod = "serialize",
                           condition = RawIndexReadParams.IS_RAW,
                           action = RawIndexReadParams.WRITE),
                   @BMRule(name = "count the first frames of large messages",
                           targetClass = "InboundMessageHandler",
                           targetMethod = "processFirstFrameOfLargeMessage",
                           action = "org.apache.cassandra.net.IndexReadParamsConnectionTest" +
                                    ".largeFirstFrames.incrementAndGet()") })
public class IndexReadParamsConnectionTest
{
    /** The payload of a large answer, which spans many frames even when the buffer pool rounds them up. */
    private static final int LARGE_PAYLOAD = 1024 * 1024;

    private static final int VERSION = MessagingService.current_version;

    /** The first frames of large messages that the receiver parsed, where the header must be whole. */
    public static final AtomicInteger largeFirstFrames = new AtomicInteger();

    private static final SocketFactory factory = new SocketFactory();

    private static final IVersionedSerializer<byte[]> PAYLOAD = new IVersionedSerializer<byte[]>()
    {
        @Override
        public void serialize(byte[] payload, DataOutputPlus out, int version) throws IOException
        {
            out.writeUnsignedVInt32(payload.length);
            out.write(payload);
        }

        @Override
        public byte[] deserialize(DataInputPlus in, int version) throws IOException
        {
            byte[] payload = new byte[in.readUnsignedVInt32()];
            in.readFully(payload);
            return payload;
        }

        @Override
        public long serializedSize(byte[] payload, int version)
        {
            return sizeofUnsignedVInt(payload.length) + payload.length;
        }
    };

    private static final class Connection
    {
        final String name;
        final ConnectionType type;
        final Function<OutboundConnectionSettings, OutboundConnectionSettings> outbound;
        final Function<InboundConnectionSettings, InboundConnectionSettings> inbound;

        Connection(String name,
                   ConnectionType type,
                   Function<OutboundConnectionSettings, OutboundConnectionSettings> outbound,
                   Function<InboundConnectionSettings, InboundConnectionSettings> inbound)
        {
            this.name = name;
            this.type = type;
            this.outbound = outbound;
            this.inbound = inbound;
        }

        byte[] payload()
        {
            return new byte[type == LARGE_MESSAGES ? LARGE_PAYLOAD : 0];
        }

        @Override
        public String toString()
        {
            return name + ' ' + type;
        }
    }

    private static final List<Connection> CONNECTIONS = new ArrayList<>();

    static
    {
        for (ConnectionType type : new ConnectionType[]{ SMALL_MESSAGES, LARGE_MESSAGES })
        {
            CONNECTIONS.add(new Connection("plain", type, Function.identity(), Function.identity()));
            CONNECTIONS.add(new Connection("lz4", type, outbound -> outbound.withFraming(LZ4), Function.identity()));
            CONNECTIONS.add(new Connection("tls",
                                           type,
                                           outbound -> outbound.withEncryption(ConnectionTest.encryptionOptions),
                                           inbound -> inbound.withEncryption(ConnectionTest.encryptionOptions)));
        }
    }

    private static Supplier<? extends IVersionedAsymmetricSerializer<?, ?>> testSerializer;

    @BeforeClass
    public static void startup() throws Exception
    {
        DatabaseDescriptor.daemonInitialization();
        testSerializer = Verb._TEST_1.unsafeSetSerializer(() -> PAYLOAD);
    }

    @AfterClass
    public static void cleanup() throws Exception
    {
        Verb._TEST_1.unsafeSetSerializer(testSerializer);
        factory.shutdownNow();
    }

    @After
    public void clearRawValues()
    {
        RawIndexReadParams.clear();
    }

    /**
     * The largest result, with tracing, the sensors of every type for a table with the longest names and every read
     * warning: the header fits in the first frame of a large message, and a large answer spans several frames.
     */
    @Test
    public void largestParamsOverAConnection() throws Throwable
    {
        IndexReadResult result = largestResult();
        for (Connection connection : CONNECTIONS)
        {
            Message<byte[]> answer = largestAnswer(connection.payload(), result);
            int headerSize = Message.serializer.serializedHeaderSize(answer.header, VERSION);
            assertTrue(headerSize + " bytes", headerSize > 24 * 1024);
            assertTrue(headerSize + " bytes", headerSize <= LARGE_MESSAGE_FIRST_FRAME);
            int size = answer.serializedSize(VERSION);
            if (connection.type == LARGE_MESSAGES)
                assertTrue(size + " bytes", size > LARGE_MESSAGE_THRESHOLD && size > 8 * LARGE_MESSAGE_FIRST_FRAME);
            else
                assertTrue(size + " bytes", size <= LARGE_MESSAGE_THRESHOLD);

            largeFirstFrames.set(0);
            Message<?> received = sendAndReceive(connection, Collections.singletonList(answer)).get(0);
            assertEquals(connection.toString(), connection.type == LARGE_MESSAGES ? 1 : 0, largeFirstFrames.get());

            assertResultsEqual(connection.toString(), result,
                               (IndexReadResult) received.header.params().get(ParamType.INDEX_READ_RESULT));
            assertEquals(connection.toString(), answer.header.customParams().size(),
                         received.header.customParams().size());
            assertEquals(connection.toString(), connection.payload().length, ((byte[]) received.payload).length);
        }
    }

    /**
     * Each value that cannot be read is delivered as a malformed value, on the same connection as the message after it,
     * which is delivered whole.
     */
    @Test
    public void malformedValuesFailOnlyTheirMessage() throws Throwable
    {
        IndexReadRequest request = new IndexReadRequest(10, 1000, 5);
        IndexReadResult result = new IndexReadResult(new LongToken(7), Collections.singletonList(range(1, 2)),
                                                     Collections.emptyList(), 3);
        for (Connection connection : CONNECTIONS)
        {
            List<Message<?>> messages = new ArrayList<>();
            List<String> reasons = new ArrayList<>();
            addMalformedRequests(connection, messages, reasons);
            addMalformedResults(connection, messages, reasons);
            messages.add(Message.builder(Verb._TEST_1, connection.payload())
                                .withParam(ParamType.INDEX_READ_REQUEST, request)
                                .withParam(ParamType.INDEX_READ_RESULT, result)
                                .build());

            List<Message<?>> received = sendAndReceive(connection, messages);

            for (int i = 0; i < reasons.size(); i++)
            {
                Object value = received.get(i).header.params().containsKey(ParamType.INDEX_READ_REQUEST)
                               ? received.get(i).header.params().get(ParamType.INDEX_READ_REQUEST)
                               : received.get(i).header.params().get(ParamType.INDEX_READ_RESULT);
                String reason = value instanceof IndexReadRequest ? ((IndexReadRequest) value).malformedReason()
                                                                  : ((IndexReadResult) value).malformedReason();
                assertNotNull(connection + " " + reasons.get(i), reason);
                assertTrue(connection + " " + reason, reason.contains(reasons.get(i)));
            }
            Message<?> last = received.get(reasons.size());
            IndexReadRequest receivedRequest =
                (IndexReadRequest) last.header.params().get(ParamType.INDEX_READ_REQUEST);
            assertFalse(receivedRequest.isMalformed());
            assertEquals(request.rowLimit, receivedRequest.rowLimit);
            assertEquals(request.byteLimit, receivedRequest.byteLimit);
            assertEquals(request.elapsedMillis, receivedRequest.elapsedMillis);
            assertResultsEqual(connection.toString(), result,
                               (IndexReadResult) last.header.params().get(ParamType.INDEX_READ_RESULT));
        }
    }

    /**
     * A node skips a parameter with an id it does not know, as an older node skips these, and reads the next one.
     */
    @Test
    public void unknownParamBeforeAKnownOneIsSkipped() throws IOException
    {
        IndexReadRequest request = new IndexReadRequest(10, 1000, 5);
        IndexReadResult result = new IndexReadResult(new LongToken(7), Collections.singletonList(range(1, 2)),
                                                     Collections.emptyList(), 3);
        Message<NoPayload> message = Message.builder(Verb.ECHO_REQ, NoPayload.noPayload)
                                            .withParam(ParamType.INDEX_READ_REQUEST, request)
                                            .withParam(ParamType.INDEX_READ_RESULT, result)
                                            .build();
        byte[] bytes;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Message.serializer.serialize(message, out, VERSION);
            bytes = out.toByteArray();
        }
        long requestSize = IndexReadRequest.serializer.serializedSize(request, VERSION);
        int requestId = -1;
        for (int i = 0; i + 2 < bytes.length; i++)
        {
            if (bytes[i] == ParamType.INDEX_READ_REQUEST.id && bytes[i + 1] == requestSize && bytes[i + 2] == 1)
            {
                assertEquals("one request", -1, requestId);
                requestId = i;
            }
        }
        assertTrue(requestId >= 0);
        bytes[requestId] = 99; // an id that no param has

        Message<?> read;
        try (DataInputBuffer in = new DataInputBuffer(bytes))
        {
            read = Message.serializer.deserialize(in, message.from(), VERSION);
        }
        assertNull(read.header.params().get(ParamType.INDEX_READ_REQUEST));
        assertResultsEqual("read", result, (IndexReadResult) read.header.params().get(ParamType.INDEX_READ_RESULT));
    }

    private static void addMalformedRequests(Connection connection, List<Message<?>> messages, List<String> reasons)
    throws IOException
    {
        addMalformed(connection, messages, reasons, ParamType.INDEX_READ_REQUEST, "Unknown version 0", out -> {
            out.writeByte(0);
            out.writeUnsignedVInt(1L);
            out.writeByte(0);
        });
        addMalformed(connection, messages, reasons, ParamType.INDEX_READ_REQUEST, "Row limit", out -> {
            out.writeByte(1);
            out.writeUnsignedVInt(5L + 1 + 1);
            out.writeUnsignedVInt(Integer.MAX_VALUE + 1L);
            out.writeUnsignedVInt(0L);
            out.writeUnsignedVInt(0L);
        });
        addMalformed(connection, messages, reasons, ParamType.INDEX_READ_REQUEST, "Byte limit or elapsed time", out -> {
            out.writeByte(1);
            out.writeUnsignedVInt(1L + 9 + 1);
            out.writeUnsignedVInt(0L);
            out.writeUnsignedVInt(-1L);
            out.writeUnsignedVInt(0L);
        });
        addMalformed(connection, messages, reasons, ParamType.INDEX_READ_REQUEST, "shorter", out -> {
            out.writeByte(1);
            out.writeUnsignedVInt(1L);
            out.writeUnsignedVInt(0L);
        });
    }

    private static void addMalformedResults(Connection connection, List<Message<?>> messages, List<String> reasons)
    throws IOException
    {
        addMalformed(connection, messages, reasons, ParamType.INDEX_READ_RESULT, "Unknown version 0", out -> {
            out.writeByte(0);
            out.writeUnsignedVInt(0L);
        });
        addMalformed(connection, messages, reasons, ParamType.INDEX_READ_RESULT, "sub-ranges in the 16 bytes left",
                     out -> {
                         out.writeByte(1);
                         out.writeUnsignedVInt(1L + 2 + 16);
                         out.writeBoolean(false);
                         out.writeUnsignedVInt32(1000);
                         out.writeLong(1);
                         out.writeLong(2);
                     });
        addMalformed(connection, messages, reasons, ParamType.INDEX_READ_RESULT, "Queued time", out -> {
            out.writeByte(1);
            out.writeUnsignedVInt(1L + 1 + 1 + 9);
            out.writeBoolean(false);
            out.writeUnsignedVInt32(0);
            out.writeUnsignedVInt32(0);
            out.writeUnsignedVInt(-1L);
        });
        addMalformed(connection, messages, reasons, ParamType.INDEX_READ_RESULT, "shorter", out -> {
            out.writeByte(1);
            out.writeUnsignedVInt(1L);
            out.writeBoolean(true);
        });
    }

    private interface Writer
    {
        void write(DataOutputBuffer out) throws IOException;
    }

    private static void addMalformed(Connection connection,
                                     List<Message<?>> messages,
                                     List<String> reasons,
                                     ParamType type,
                                     String reason,
                                     Writer writer) throws IOException
    {
        byte[] bytes;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            writer.write(out);
            bytes = out.toByteArray();
        }
        Object value = type == ParamType.INDEX_READ_REQUEST
                       ? new IndexReadRequest(0, 0, 0)
                       : new IndexReadResult(null, Collections.emptyList(), Collections.emptyList(), 0);
        messages.add(Message.builder(Verb._TEST_1, connection.payload())
                            .withParam(type, RawIndexReadParams.mark(value, bytes))
                            .build());
        reasons.add(reason);
    }

    private static IndexReadResult largestResult()
    {
        List<Range<Token>> notIndexed = new ArrayList<>();
        List<Range<Token>> incomplete = new ArrayList<>();
        long step = Long.MAX_VALUE / IndexReadResult.MAX_RANGES;
        for (int i = 0; i < IndexReadResult.MAX_RANGES; i++)
        {
            // the ranges span the ring, two steps apart: no join can reduce them
            long left = Long.MIN_VALUE + 1 + 2L * i * step;
            (i % 2 == 0 ? notIndexed : incomplete).add(range(left, left + step));
        }
        IndexReadResult result = new IndexReadResult(new LongToken(Long.MAX_VALUE), notIndexed, incomplete,
                                                     Long.MAX_VALUE);
        assertEquals(IndexReadResult.MAX_RANGES, result.notIndexed.size() + result.incomplete.size());
        return result;
    }

    /**
     * @return an answer with the largest result, and the other parameters of a read answer at their largest
     */
    private static Message<byte[]> largestAnswer(byte[] payload, IndexReadResult result)
    {
        String keyspace = Strings.repeat("k", SchemaConstants.NAME_LENGTH);
        String table = Strings.repeat("t", SchemaConstants.TABLE_NAME_LENGTH);
        Message.Builder<byte[]> builder = Message.builder(Verb._TEST_1, payload)
                                                 .withParam(ParamType.INDEX_READ_RESULT, result)
                                                 .withParam(ParamType.TRACE_SESSION, nextTimeUUID())
                                                 .withParam(ParamType.TRACE_TYPE, Tracing.TraceType.QUERY)
                                                 .withParam(ParamType.TRACE_KEYSPACE, keyspace)
                                                 .withParam(ParamType.TOMBSTONE_FAIL, Integer.MAX_VALUE)
                                                 .withParam(ParamType.TOMBSTONE_WARNING, Integer.MAX_VALUE)
                                                 .withParam(ParamType.LOCAL_READ_SIZE_FAIL, Long.MAX_VALUE)
                                                 .withParam(ParamType.LOCAL_READ_SIZE_WARN, Long.MAX_VALUE)
                                                 .withParam(ParamType.ROW_INDEX_READ_SIZE_FAIL, Long.MAX_VALUE)
                                                 .withParam(ParamType.ROW_INDEX_READ_SIZE_WARN, Long.MAX_VALUE)
                                                 .withParam(ParamType.TOO_MANY_REFERENCED_INDEXES_WARN,
                                                            Integer.MAX_VALUE)
                                                 .withParam(ParamType.TOO_MANY_REFERENCED_INDEXES_FAIL,
                                                            Integer.MAX_VALUE);
        for (Type type : Type.values())
        {
            byte[] value = SensorsCustomParams.sensorValueAsBytes(Double.MAX_VALUE);
            builder.withCustomParam(type + "_REQUEST." + keyspace + '.' + table, value);
            builder.withCustomParam(type + "_GLOBAL." + keyspace + '.' + table, value);
        }
        return builder.build();
    }

    /**
     * @return the messages as they were delivered, in order, over one connection that is still open after them
     */
    private static List<Message<?>> sendAndReceive(Connection connection, List<Message<?>> messages) throws Throwable
    {
        InetAddressAndPort endpoint = FBUtilities.getBroadcastAddressAndPort();
        InboundConnectionSettings inboundSettings = connection.inbound.apply(new InboundConnectionSettings())
                                                                      .withBindAddress(endpoint)
                                                                      .withSocketFactory(factory);
        InboundSockets inbound = new InboundSockets(Collections.singletonList(inboundSettings));
        BlockingQueue<Message<?>> received = new LinkedBlockingQueue<>();
        Supplier<? extends IVerbHandler<?>> handler = Verb._TEST_1.unsafeSetHandler(() -> received::add);
        OutboundConnectionSettings template = connection.outbound.apply(new OutboundConnectionSettings(endpoint))
                                                                 .withDefaultReserveLimits()
                                                                 .withSocketFactory(factory)
                                                                 .withDefaults(ConnectionCategory.MESSAGING);
        ResourceLimits.EndpointAndGlobal reserve = new ResourceLimits.EndpointAndGlobal(
            new ResourceLimits.Concurrent(template.applicationSendQueueReserveEndpointCapacityInBytes),
            template.applicationSendQueueReserveGlobalCapacityInBytes);
        OutboundConnection outbound = new OutboundConnection(connection.type, template, reserve);
        try
        {
            inbound.open().sync();
            for (Message<?> message : messages)
                outbound.enqueue(message);
            List<Message<?>> delivered = new ArrayList<>();
            for (int i = 0; i < messages.size(); i++)
            {
                Message<?> message = received.poll(30, TimeUnit.SECONDS);
                assertNotNull(connection + ": message " + i + " not delivered", message);
                delivered.add(message);
            }
            assertEquals(connection + " sent without error", 0, outbound.errorCount());
            assertTrue(connection + " still connected", outbound.isConnected());
            return delivered;
        }
        finally
        {
            outbound.close(false).get(30, TimeUnit.SECONDS);
            inbound.close().get(30, TimeUnit.SECONDS);
            Verb._TEST_1.unsafeSetHandler(handler);
            MessagingService.instance().messageHandlers.clear();
        }
    }

    private static void assertResultsEqual(String message, IndexReadResult expected, IndexReadResult actual)
    {
        assertFalse(message + ": " + actual.malformedReason(), actual.isMalformed());
        assertEquals(message, expected.stopPosition, actual.stopPosition);
        assertEquals(message, expected.notIndexed, actual.notIndexed);
        assertEquals(message, expected.incomplete, actual.incomplete);
        assertEquals(message, expected.queuedMillis, actual.queuedMillis);
    }

    private static Range<Token> range(long left, long right)
    {
        return new Range<>(new LongToken(left), new LongToken(right));
    }
}
