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

package org.apache.cassandra.db;

import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import com.google.common.base.Strings;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.LocalReadSizeTooLargeException;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.ExpectedReadFailure;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.IndexReadRequest;
import org.apache.cassandra.index.IndexReadResult;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessageFlag;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.net.OutboundConnections;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.net.Verb.*;
import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class ReadCommandVerbHandlerTest
{
    private final static Random random = new Random();

    private static ReadCommandVerbHandler handler;
    private static TableMetadata metadata;
    private static TableMetadata metadata_with_transient;
    private static DecoratedKey KEY;

    private static final String TEST_NAME = "read_command_vh_test_";
    private static final String KEYSPACE = TEST_NAME + "cql_keyspace_replicated";
    private static final String KEYSPACE_WITH_TRANSIENT = TEST_NAME + "ks_with_transient";
    private static final String TABLE = "table1";
    private static final int PAYLOAD_SIZE_FIELD = TypeSizes.sizeofUnsignedVInt(Integer.MAX_VALUE);

    @BeforeClass
    public static void init() throws Throwable
    {
        SchemaLoader.loadSchema();
        SchemaLoader.schemaDefinition(TEST_NAME);
        metadata = Schema.instance.getTableMetadata(KEYSPACE, TABLE);
        metadata_with_transient = Schema.instance.getTableMetadata(KEYSPACE_WITH_TRANSIENT, TABLE);
        KEY = key(metadata, 1);

        TokenMetadata tmd = StorageService.instance.getTokenMetadata();
        tmd.updateNormalToken(KEY.getToken(), InetAddressAndPort.getByName("127.0.0.2"));
        tmd.updateNormalToken(key(metadata, 2).getToken(), InetAddressAndPort.getByName("127.0.0.3"));
        tmd.updateNormalToken(key(metadata, 3).getToken(), FBUtilities.getBroadcastAddressAndPort());
    }

    @Before
    public void setup()
    {
        MessagingService.instance().inboundSink.clear();
        MessagingService.instance().outboundSink.clear();
        MessagingService.instance().outboundSink.add((message, to) -> false);
        MessagingService.instance().inboundSink.add((message) -> false);

        handler = new ReadCommandVerbHandler();
    }

    @Test
    public void setRepairedDataTrackingFlagIfHeaderPresent()
    {
        TrackingSinglePartitionReadCommand command = new TrackingSinglePartitionReadCommand(metadata);
        assertFalse(command.isTrackingRepairedData());
        handler.doVerb(Message.builder(READ_REQ, (ReadCommand) command)
                              .from(peer())
                              .withFlag(MessageFlag.TRACK_REPAIRED_DATA)
                              .withId(messageId())
                              .build());
        assertTrue(command.isTrackingRepairedData());
    }

    @Test
    public void dontSetRepairedDataTrackingFlagUnlessHeaderPresent()
    {
        TrackingSinglePartitionReadCommand command = new TrackingSinglePartitionReadCommand(metadata);
        assertFalse(command.isTrackingRepairedData());
        handler.doVerb(Message.builder(READ_REQ, (ReadCommand) command)
                              .from(peer())
                              .withId(messageId())
                              .withParam(ParamType.TRACE_SESSION, nextTimeUUID())
                              .build());
        assertFalse(command.isTrackingRepairedData());
    }

    @Test
    public void dontSetRepairedDataTrackingFlagIfHeadersEmpty()
    {
        TrackingSinglePartitionReadCommand command = new TrackingSinglePartitionReadCommand(metadata);
        assertFalse(command.isTrackingRepairedData());
        handler.doVerb(Message.builder(READ_REQ, (ReadCommand) command)
                              .withId(messageId())
                              .from(peer())
                              .build());
        assertFalse(command.isTrackingRepairedData());
    }

    @Test
    public void setIndexReadRequestIfParamPresent()
    {
        IndexReadRequest request = new IndexReadRequest(10, 1000, 5);
        TrackingSinglePartitionReadCommand command = new TrackingSinglePartitionReadCommand(metadata);
        handler.doVerb(Message.builder(READ_REQ, (ReadCommand) command)
                              .from(peer())
                              .withId(messageId())
                              .withParam(ParamType.INDEX_READ_REQUEST, request)
                              .build());
        assertSame(request, command.indexReadRequestOnExecution);
    }

    @Test
    public void noIndexReadRequestUnlessParamPresent()
    {
        TrackingSinglePartitionReadCommand command = new TrackingSinglePartitionReadCommand(metadata);
        handler.doVerb(Message.builder(READ_REQ, (ReadCommand) command)
                              .from(peer())
                              .withId(messageId())
                              .build());
        assertNull(command.indexReadRequestOnExecution);
    }

    /**
     * An index read result set through {@link MessageParams} during the read travels on the response.
     */
    @Test
    public void indexReadResultSetDuringTheReadIsOnTheResponse()
    {
        MessagingService messaging = MessagingService.instance();
        AtomicReference<Message<?>> reply = new AtomicReference<>();
        messaging.outboundSink.clear();
        messaging.outboundSink.add((message, to) -> {
            reply.set(message);
            return false;
        });
        try
        {
            IndexReadResult result = new IndexReadResult(null, Collections.emptyList(), Collections.emptyList(), 1);
            TrackingSinglePartitionReadCommand command = new TrackingSinglePartitionReadCommand(metadata);
            command.indexReadResultToSet = result;
            handler.doVerb(Message.builder(READ_REQ, (ReadCommand) command).from(peer()).withId(messageId()).build());
            assertNotNull(reply.get());
            assertSame(result, reply.get().header.params().get(ParamType.INDEX_READ_RESULT));

            reply.set(null);
            handler.doVerb(Message.builder(READ_REQ, (ReadCommand) new TrackingSinglePartitionReadCommand(metadata))
                                  .from(peer())
                                  .withId(messageId())
                                  .build());
            assertNotNull(reply.get());
            assertNull(reply.get().header.params().get(ParamType.INDEX_READ_RESULT));
        }
        finally
        {
            messaging.outboundSink.clear();
        }
    }

    /**
     * The empty answer of a read rejected while it tracks warnings does not carry the index read result of the read.
     */
    @Test
    public void rejectedReadAnswersWithoutTheIndexReadResult()
    {
        Message<?> reply = replyTo(command -> {
            command.indexReadResultToSet = emptyResult();
            command.rejection = new LocalReadSizeTooLargeException("too large");
        }, MessageFlag.TRACK_WARNINGS);
        assertEquals(READ_RSP, reply.verb());
        assertNull(reply.header.params().get(ParamType.INDEX_READ_RESULT));
        assertNull(MessageParams.get(ParamType.INDEX_READ_RESULT));
    }

    /**
     * The parameters of an answer are not kept on the thread after the read.
     */
    @Test
    public void indexReadResultIsNotKeptAfterTheRead()
    {
        Message<?> reply = replyTo(command -> command.indexReadResultToSet = emptyResult());
        assertNotNull(reply.header.params().get(ParamType.INDEX_READ_RESULT));
        assertNull(MessageParams.get(ParamType.INDEX_READ_RESULT));
    }

    /**
     * A request that the replica cannot read fails the read, which does not run.
     */
    @Test
    public void malformedIndexReadRequestFailsTheRead() throws Exception
    {
        IndexReadRequest malformed;
        try (DataInputBuffer in = new DataInputBuffer(new byte[]{ 0, 0 }))
        {
            malformed = IndexReadRequest.serializer.deserialize(in, MessagingService.current_version);
        }
        assertTrue(malformed.isMalformed());
        TrackingSinglePartitionReadCommand command = new TrackingSinglePartitionReadCommand(metadata);
        Message<?> reply = send(Message.builder(READ_REQ, (ReadCommand) command)
                                       .from(peer())
                                       .withId(messageId())
                                       .withParam(ParamType.INDEX_READ_REQUEST, malformed)
                                       .build());
        assertEquals(FAILURE_RSP, reply.verb());
        assertEquals(RequestFailureReason.UNKNOWN, reply.payload);
        assertFalse(command.executed);
    }

    @Test
    public void answerThatFitsIsSentAsItIs()
    {
        Message<NoPayload> reply = answer(0, new IndexReadResult(null, ranges(IndexReadResult.MAX_RANGES, 0),
                                                                    Collections.emptyList(), 0));
        assertSame(reply, fits(reply));
    }

    /**
     * Other parameters, such as sensors with long names, can leave less room in the header than the largest result:
     * its nearest sub-ranges are then joined until the header fits the first frame of a large message.
     */
    @Test
    public void resultIsJoinedWhenTheHeaderIsTooLarge()
    {
        List<Range<Token>> notIndexed = ranges(IndexReadResult.MAX_RANGES - 2, 0);
        List<Range<Token>> incomplete = ranges(2, -1_000_000);
        IndexReadResult result = new IndexReadResult(new LongToken(5), notIndexed, incomplete, 3);
        Message<NoPayload> reply = answer(18, result);
        assertTrue(headerSize(reply) > OutboundConnections.LARGE_MESSAGE_FIRST_FRAME);

        Message<NoPayload> fitting = fits(reply);

        assertNotNull(fitting);
        int size = headerSize(fitting);
        assertTrue(size + " bytes", size + PAYLOAD_SIZE_FIELD <= OutboundConnections.LARGE_MESSAGE_FIRST_FRAME);
        IndexReadResult joined = (IndexReadResult) fitting.header.params().get(ParamType.INDEX_READ_RESULT);
        assertEquals(result.stopPosition, joined.stopPosition);
        assertEquals(result.queuedMillis, joined.queuedMillis);
        assertTrue(joined.notIndexed.size() < notIndexed.size());
        assertEquals(1, joined.incomplete.size());
        assertCovered(notIndexed, joined.notIndexed);
        assertCovered(incomplete, joined.incomplete);
    }

    /**
     * When even one sub-range per list does not fit, the result reports the whole ring not indexed.
     */
    @Test
    public void resultReportsEverythingNotIndexedAsALastResort()
    {
        IndexReadResult result = new IndexReadResult(new LongToken(5), ranges(1, 0), ranges(1, -1_000_000), 3);
        Message<NoPayload> reply = answerWithExcess(result, 8);

        Message<NoPayload> fitting = fits(reply);

        assertNotNull(fitting);
        assertTrue(headerSize(fitting) + PAYLOAD_SIZE_FIELD <= OutboundConnections.LARGE_MESSAGE_FIRST_FRAME);
        IndexReadResult smallest = (IndexReadResult) fitting.header.params().get(ParamType.INDEX_READ_RESULT);
        assertEquals(result.stopPosition, smallest.stopPosition);
        assertEquals(Collections.singletonList(new Range<>(Murmur3Partitioner.MINIMUM, Murmur3Partitioner.MINIMUM)),
                     smallest.notIndexed);
        assertTrue(smallest.incomplete.isEmpty());
    }

    /**
     * The first frame holds the size of the payload after the header: a header that leaves no room for it is too
     * large, and one that does is sent as it is.
     */
    @Test
    public void headerLeavesRoomForThePayloadSize()
    {
        IndexReadResult result = new IndexReadResult(null, ranges(IndexReadResult.MAX_RANGES, 0),
                                                     Collections.emptyList(), 0);
        for (int excess = -PAYLOAD_SIZE_FIELD + 1; excess <= 0; excess++)
        {
            Message<NoPayload> fitting = fits(answerWithExcess(result, excess));
            assertNotNull(fitting);
            int size = headerSize(fitting);
            assertTrue(size + " bytes", size + PAYLOAD_SIZE_FIELD <= OutboundConnections.LARGE_MESSAGE_FIRST_FRAME);
        }
        Message<NoPayload> reply = answerWithExcess(result, -PAYLOAD_SIZE_FIELD);
        assertSame(reply, fits(reply));
    }

    /**
     * An answer whose header does not fit even with the smallest result is replaced by a failure.
     */
    @Test
    public void readFailsWhenNoAnswerFits()
    {
        Message<?> reply = replyTo(command -> {
            command.indexReadResultToSet = emptyResult();
            command.paddingToSet = new byte[OutboundConnections.LARGE_MESSAGE_FIRST_FRAME];
        });
        assertEquals(FAILURE_RSP, reply.verb());
        assertEquals(RequestFailureReason.UNKNOWN, reply.payload);
        assertNull(MessageParams.get(ParamType.INDEX_READ_RESULT));
    }

    /**
     * When the other parameters alone do not fit, no answer with a result can be sent, and the read fails.
     */
    @Test
    public void noAnswerFitsWhenTheOtherParametersDoNotFit()
    {
        byte[] sensor = new byte[OutboundConnections.LARGE_MESSAGE_FIRST_FRAME];
        IndexReadResult result = new IndexReadResult(null, ranges(1, 0), Collections.emptyList(), 0);
        Message<NoPayload> reply = Message.builder(ECHO_REQ, NoPayload.noPayload)
                                          .withCustomParam("sensor", sensor)
                                          .withParam(ParamType.INDEX_READ_RESULT, result)
                                          .build();
        assertNull(fits(reply));

        Message<NoPayload> withoutResult = Message.builder(ECHO_REQ, NoPayload.noPayload)
                                                  .withCustomParam("sensor", sensor)
                                                  .build();
        assertSame(withoutResult, fits(withoutResult));
    }

    /**
     * @return an answer with the result and sensors of every type for a table whose names are long
     */
    private static Message<NoPayload> answer(int sensors, IndexReadResult result)
    {
        Message.Builder<NoPayload> builder = Message.builder(ECHO_REQ, NoPayload.noPayload)
                                                    .withParam(ParamType.INDEX_READ_RESULT, result);
        for (int i = 0; i < sensors; i++)
            builder.withCustomParam(i + "_REQUEST." + Strings.repeat("k", 500) + '.' + Strings.repeat("t", 500),
                                    new byte[Double.BYTES]);
        return builder.build();
    }

    /**
     * @return an answer with the result, whose header is larger by the given bytes than the first frame
     */
    private static Message<NoPayload> answerWithExcess(IndexReadResult result, int excess)
    {
        int padding = OutboundConnections.LARGE_MESSAGE_FIRST_FRAME - 1000;
        while (true)
        {
            Message<NoPayload> reply = Message.builder(ECHO_REQ, NoPayload.noPayload)
                                              .withCustomParam("sensor", new byte[padding])
                                              .withParam(ParamType.INDEX_READ_RESULT, result)
                                              .build();
            int actual = headerSize(reply) - OutboundConnections.LARGE_MESSAGE_FIRST_FRAME;
            if (actual == excess)
                return reply;
            padding += excess - actual;
        }
    }

    private static <T> Message<T> fits(Message<T> reply)
    {
        return ReadCommandVerbHandler.withIndexReadResultThatFits(reply, MessagingService.current_version);
    }

    private static IndexReadResult emptyResult()
    {
        return new IndexReadResult(null, Collections.emptyList(), Collections.emptyList(), 1);
    }

    private static int headerSize(Message<?> message)
    {
        return Message.serializer.serializedHeaderSize(message.header, MessagingService.current_version);
    }

    private static List<Range<Token>> ranges(int count, long first)
    {
        List<Range<Token>> ranges = new ArrayList<>(count);
        for (int i = 0; i < count; i++)
            ranges.add(new Range<>(new LongToken(first + 10L * i), new LongToken(first + 10L * i + 1)));
        return ranges;
    }

    private static void assertCovered(List<Range<Token>> ranges, List<Range<Token>> joined)
    {
        for (Range<Token> range : ranges)
        {
            int covering = 0;
            for (Range<Token> candidate : joined)
            {
                if (candidate.contains(range))
                    covering++;
            }
            assertEquals(range.toString(), 1, covering);
        }
    }

    private Message<?> replyTo(Consumer<TrackingSinglePartitionReadCommand> setup, MessageFlag... flags)
    {
        TrackingSinglePartitionReadCommand command = new TrackingSinglePartitionReadCommand(metadata);
        setup.accept(command);
        Message.Builder<ReadCommand> request = Message.builder(READ_REQ, (ReadCommand) command)
                                                      .from(peer())
                                                      .withId(messageId());
        for (MessageFlag flag : flags)
            request.withFlag(flag);
        return send(request.build());
    }

    private Message<?> send(Message<ReadCommand> request)
    {
        MessagingService messaging = MessagingService.instance();
        AtomicReference<Message<?>> reply = new AtomicReference<>();
        messaging.outboundSink.clear();
        messaging.outboundSink.add((message, to) -> {
            reply.set(message);
            return false;
        });
        try
        {
            handler.doVerb(request);
        }
        finally
        {
            messaging.outboundSink.clear();
        }
        assertNotNull(reply.get());
        return reply.get();
    }

    /**
     * A read whose custom expression names an index that is not in the schema of the replica is answered with a
     * failure of reason {@link RequestFailureReason#INDEX_NOT_AVAILABLE}, logged at WARN without a stack trace.
     */
    @Test
    public void readOfAnUnknownIndexFailsWithIndexNotAvailable() throws Exception
    {
        QueryProcessor.executeInternal(String.format("INSERT INTO %s.%s (k, v1) VALUES (1, 'a')", KEYSPACE, TABLE));
        Map<String, String> options = Collections.singletonMap(IndexTarget.CUSTOM_INDEX_OPTION_NAME,
                                                               StubIndex.class.getName());
        IndexMetadata unknown = IndexMetadata.fromSchemaMetadata("unknown_index", IndexMetadata.Kind.CUSTOM, options);
        RowFilter.Builder filter = RowFilter.builder(false);
        filter.add(new RowFilter.CustomExpression(metadata, unknown, ByteBufferUtil.bytes("x")));
        ReadCommand sent = SinglePartitionReadCommand.create(metadata, FBUtilities.nowInSeconds(),
                                                             ColumnFilter.all(metadata), filter.build(),
                                                             DataLimits.NONE, KEY,
                                                             new ClusteringIndexSliceFilter(Slices.ALL, false), null);
        ReadCommand received;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            ReadCommand.serializer.serialize(sent, out, MessagingService.current_version);
            received = ReadCommand.serializer.deserialize(new DataInputBuffer(out.toByteArray()),
                                                          MessagingService.current_version);
        }

        Message<ReadCommand> request = Message.builder(READ_REQ, received)
                                              .from(peer())
                                              .withId(messageId())
                                              .withFlag(MessageFlag.CALL_BACK_ON_FAILURE)
                                              .build();
        MessagingService messaging = MessagingService.instance();
        AtomicReference<Message<?>> reply = new AtomicReference<>();
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        Logger logger = (Logger) LoggerFactory.getLogger(ExpectedReadFailure.class);
        appender.start();
        logger.addAppender(appender);
        messaging.inboundSink.clear();
        messaging.outboundSink.clear();
        messaging.outboundSink.add((message, to) -> {
            reply.set(message);
            return false;
        });
        try
        {
            messaging.inboundSink.accept(request);
        }
        finally
        {
            logger.detachAppender(appender);
            messaging.outboundSink.clear();
        }
        assertNotNull(reply.get());
        assertEquals(FAILURE_RSP, reply.get().verb());
        assertEquals(RequestFailureReason.INDEX_NOT_AVAILABLE, reply.get().payload);
        assertEquals(1, appender.list.size());
        ILoggingEvent event = appender.list.get(0);
        assertEquals(Level.WARN, event.getLevel());
        assertNull(event.getThrowableProxy());
        String logged = event.getFormattedMessage();
        assertTrue(logged, logged.contains("is not in the schema of this node"));
    }

    @Test (expected = InvalidRequestException.class)
    public void rejectsRequestWithNonMatchingTransientness()
    {
        ReadCommand command = new TrackingSinglePartitionReadCommand(metadata_with_transient);
        handler.doVerb(Message.builder(READ_REQ, command)
                              .from(peer())
                              .withId(messageId())
                              .build());
    }

    @Test
    public void buildsDataResponseAtPre40PeerVersion()
    {
        MessagingService messaging = MessagingService.instance();
        InetAddressAndPort peer = peer();
        StorageCompatibilityMode previous = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
            messaging.versions.set(peer, MessagingService.VERSION_3014);

            ReadResponse.DataResponse data = respond(new TrackingSinglePartitionReadCommand(metadata), peer);
            assertFalse(data.mayIncludeRepairedDigest());
            assertSame(data.pre40Data(MessagingService.VERSION_3014), data.pre40Data(MessagingService.VERSION_30));
        }
        finally
        {
            messaging.versions.reset(peer);
            DatabaseDescriptor.setStorageCompatibilityMode(previous);
        }
    }

    /**
     * The data of a response built at the version of a pre-4.0 coordinator holds what the response built at the current
     * version holds, which is what the handler builds without the mode, whatever version the coordinator has.
     */
    @Test
    public void buildsDataResponseAtCurrentVersionWithoutTheMode()
    {
        new RowUpdateBuilder(metadata, 0, 1).add("v1", "x").build().applyUnsafe();
        MessagingService messaging = MessagingService.instance();
        InetAddressAndPort peer = peer();
        StorageCompatibilityMode previous = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            messaging.versions.set(peer, MessagingService.VERSION_3014);
            ReadCommand command = new TrackingSinglePartitionReadCommand(metadata);

            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
            ReadResponse.DataResponse atPeerVersion = respond(command, peer);
            assertFalse(atPeerVersion.mayIncludeRepairedDigest());
            ByteBuffer digestAtPeerVersion = atPeerVersion.digest(command);

            DatabaseDescriptor.setStorageCompatibilityMode(previous);
            ReadResponse.DataResponse atCurrentVersion = respond(command, peer);
            assertTrue(atCurrentVersion.mayIncludeRepairedDigest());
            try (UnfilteredPartitionIterator partitions = atCurrentVersion.makeIterator(command))
            {
                assertTrue(partitions.hasNext());
            }
            assertEquals(atCurrentVersion.digest(command), digestAtPeerVersion);
        }
        finally
        {
            messaging.versions.reset(peer);
            DatabaseDescriptor.setStorageCompatibilityMode(previous);
        }
    }

    private ReadResponse.DataResponse respond(ReadCommand command, InetAddressAndPort peer)
    {
        MessagingService messaging = MessagingService.instance();
        AtomicReference<ReadResponse.DataResponse> response = new AtomicReference<>();
        messaging.outboundSink.clear();
        messaging.outboundSink.add((message, to) -> {
            response.set((ReadResponse.DataResponse) message.payload);
            return false;
        });
        try
        {
            handler.doVerb(Message.builder(READ_REQ, command).from(peer).withId(messageId()).build());
        }
        finally
        {
            messaging.outboundSink.clear();
        }
        assertNotNull(response.get());
        return response.get();
    }

    private static int messageId()
    {
        return random.nextInt();
    }

    private static InetAddressAndPort peer()
    {
        try
        {
            return InetAddressAndPort.getByAddress(new byte[]{ 127, 0, 0, 9});
        }
        catch (UnknownHostException e)
        {
            throw new RuntimeException(e);
        }
    }

    private static class TrackingSinglePartitionReadCommand extends SinglePartitionReadCommand
    {
        private boolean trackingRepairedData = false;
        private IndexReadRequest indexReadRequestOnExecution;
        private IndexReadResult indexReadResultToSet;
        private byte[] paddingToSet;
        private RejectException rejection;
        private boolean executed;
        
        TrackingSinglePartitionReadCommand(TableMetadata metadata)
        {
            super(false,
                  0,
                  false,
                  metadata,
                  FBUtilities.nowInSeconds(),
                  ColumnFilter.all(metadata),
                  RowFilter.none(),
                  DataLimits.NONE,
                  KEY,
                  new ClusteringIndexSliceFilter(Slices.ALL, false),
                  null,
                  false,
                  null);
        }

        @Override
        public UnfilteredPartitionIterator executeLocally(ReadExecutionController executionController)
        {
            executed = true;
            trackingRepairedData = executionController.isTrackingRepairedStatus();
            indexReadRequestOnExecution = indexReadRequest();
            if (indexReadResultToSet != null)
                MessageParams.add(ParamType.INDEX_READ_RESULT, indexReadResultToSet);
            if (paddingToSet != null)
                MessageParams.add(ParamType.CUSTOM_MAP, Collections.singletonMap("padding", paddingToSet));
            if (rejection != null)
                throw rejection;
            return super.executeLocally(executionController);
        }

        public boolean isTrackingRepairedData()
        {
            return trackingRepairedData;
        }
    }

    private static DecoratedKey key(TableMetadata metadata, int key)
    {
        return metadata.partitioner.decorateKey(ByteBufferUtil.bytes(key));
    }
}
