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

import java.util.Set;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.filter.TombstoneOverwhelmingException;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.QueryCancelledException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.IndexReadRequest;
import org.apache.cassandra.index.IndexReadResult;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.IVerbHandler;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.OutboundConnections;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.SensorsCustomParams;
import org.apache.cassandra.sensors.SensorsFactory;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.service.reads.ReadReadiness;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.NoSpamLogger;

import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;

public class ReadCommandVerbHandler implements IVerbHandler<ReadCommand>
{
    public static final ReadCommandVerbHandler instance = new ReadCommandVerbHandler();

    private static final Logger logger = LoggerFactory.getLogger(ReadCommandVerbHandler.class);
    private static final String logMessageTemplate = "Receiving read(s) for token(s) neither owned nor pending. Example: from {} for token {} in {}.{}";
    private static final String exceptionMessageTemplate = "Exception thrown checking if token {} outside valid range for keyspace {} - permitting";

    public void doVerb(Message<ReadCommand> message)
    {
        try
        {
            read(message);
        }
        finally
        {
            // the parameters of the answer are not kept until the next read on this thread
            MessageParams.reset();
        }
    }

    private void read(Message<ReadCommand> message)
    {
        TableMetadata metadata = message.payload.metadata();
        if (metadata.isVirtual())
        {
            if (StorageService.instance.isBootstrapMode())
            {
                throw new RuntimeException("Cannot service reads while bootstrapping!");
            }
        }
        else
        {
            ColumnFamilyStore cfs = Keyspace.openAndGetStore(metadata);
            if (!cfs.isReadyToServeData())
            {
                throw new RuntimeException("Cannot service reads while bootstrapping!");
            }
        }

        ReadCommand command = message.payload;

        // no out of token range checking for partition range reads yet
        if (command.isSinglePartitionRead())
        {
            boolean outOfRangeTokenLogging = DatabaseDescriptor.getLogOutOfTokenRangeRequests();
            boolean outOfRangeTokenRejection = DatabaseDescriptor.getRejectOutOfTokenRangeRequests();

            DecoratedKey key = ((SinglePartitionReadCommand)command).partitionKey();
            if (!command.metadata().isVirtual() && isOutOfRangeRead(command.metadata().keyspace, key))
            {
                StorageService.instance.incOutOfRangeOperationCount();
                Keyspace.open(command.metadata().keyspace).metric.outOfRangeTokenReads.inc();

                // Log at most 1 message per second
                if (outOfRangeTokenLogging)
                    NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 1, TimeUnit.SECONDS, logMessageTemplate,
                                     message.from(), key.getToken(), command.metadata().keyspace,  command.metadata().name);

                if (outOfRangeTokenRejection)
                    // no need to respond, just drop the request
                    return;
            }
        }

        validateTransientStatus(message);
        MessageParams.reset();

        IndexReadRequest indexReadRequest =
            (IndexReadRequest) message.header.params().get(ParamType.INDEX_READ_REQUEST);
        if (indexReadRequest != null && indexReadRequest.isMalformed())
        {
            NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 1, TimeUnit.SECONDS,
                             "Failing a read from {} with a malformed index read request: {}",
                             message.from(), indexReadRequest.malformedReason());
            MessagingService.instance().send(message.failureResponse(RequestFailureReason.UNKNOWN), message.from());
            return;
        }

        // Initialize the sensor and set ExecutorLocals
        RequestSensors requestSensors = SensorsFactory.instance.createRequestSensors(Set.of(command.metadata().keyspace));
        Context context = Context.from(command);
        requestSensors.registerSensor(context, Type.READ_BYTES);
        RequestTracker.instance.set(requestSensors);

        // Initialize internode bytes with the inbound message size:
        requestSensors.registerSensor(context, Type.INTERNODE_BYTES);
        requestSensors.incrementSensor(context, Type.INTERNODE_BYTES, message.payloadSize(MessagingService.current_version));

        long timeout = message.expiresAtNanos() - message.createdAtNanos();
        command.setMonitoringTime(message.createdAtNanos(), message.isCrossNode(), timeout, DatabaseDescriptor.getSlowQueryTimeout(NANOSECONDS));
        if (indexReadRequest != null)
            command.setIndexReadRequest(indexReadRequest);

        if (message.trackWarnings())
            command.trackWarnings();

        ReadReadiness readiness = ReadReadiness.of(command);
        if (readiness == null)
            execute(message, requestSensors, context);
        else
            readiness.resumeWhenDone(() -> resume(message, readiness, requestSensors, context));
    }

    /**
     * Executes a read that was held back, or fails it as a message whose handler throws.
     */
    private void resume(Message<ReadCommand> message, ReadReadiness readiness, RequestSensors requestSensors, Context context)
    {
        if (approxTime.isAfter(message.expiresAtNanos()))
        {
            Tracing.trace("Discarding the read from {} (timed out)", message.from());
            MessagingService.instance().metrics.recordDroppedMessage(message, message.elapsedSinceCreated(NANOSECONDS), NANOSECONDS);
            return;
        }
        try
        {
            // a local read leaves its parameters on the thread
            MessageParams.reset();
            readiness.resume(message.payload);
            execute(message, requestSensors, context);
        }
        catch (Throwable t)
        {
            MessagingService.instance().inboundSink.failAndLog(message.header, t);
        }
        finally
        {
            MessageParams.reset();
        }
    }

    private void execute(Message<ReadCommand> message, RequestSensors requestSensors, Context context)
    {
        ReadCommand command = message.payload;
        ReadResponse response;
        long readStartNanos = Clock.Global.nanoTime();
        try (ReadExecutionController controller = command.executionController(message.trackRepairedData());
             UnfilteredPartitionIterator iterator = command.executeLocally(controller))
        {
            // DSE compatibility mode: the data for a pre-4.0 coordinator is built at its version
            int version = DseCompat.enabled() && !command.isDigestQuery()
                          ? MessagingService.instance().versions.get(message.from())
                          : MessagingService.current_version;
            response = version < MessagingService.VERSION_40
                       ? command.createResponse(iterator, controller.getRepairedDataInfo(), version)
                       : command.createResponse(iterator, controller.getRepairedDataInfo());
        }
        catch (RejectException e)
        {
            // TombstoneOverwhelmingException should always be propagated as a failure,
            // even when tracking warnings, as it indicates a guardrail violation that
            // must be reported to the client
            if (!command.isTrackingWarnings() || e instanceof TombstoneOverwhelmingException)
                throw e;

            // make sure to log as the exception is swallowed
            logger.error(e.getMessage());

            response = command.createEmptyResponse();
            Message<ReadResponse> reply = message.responseWith(response);
            // the empty answer does not have the rows that an index read result would describe
            MessageParams.remove(ParamType.INDEX_READ_RESULT);
            reply = MessageParams.addToMessage(reply);

            MessagingService.instance().send(reply, message.from());
            return;
        }
        catch (AssertionError t)
        {
            throw new AssertionError(String.format("Caught an error while trying to process the command: %s", command.toRedactedCQLString()), t);
        }
        catch (QueryCancelledException e)
        {
            logger.debug("Query cancelled (timeout)", e);
            response = null;
            assert !command.isCompleted() : "Read marked as completed despite being aborted by timeout to table " + command.metadata();
        }

        if (command.complete())
        {
            long readElapsedNanos = Clock.Global.nanoTime() - readStartNanos;
            requestSensors.registerSensor(context, Type.READ_EXECUTION_TIME);
            requestSensors.incrementSensor(context, Type.READ_EXECUTION_TIME, readElapsedNanos);

            Message.Builder<ReadResponse> replyBuilder = message.responseWithBuilder(response);
            int size = replyBuilder.currentPayloadSize(MessagingService.current_version);
            requestSensors.incrementSensor(context, Type.INTERNODE_BYTES, size);
            requestSensors.syncAllSensors();
            SensorsCustomParams.addSensorsToInternodeResponse(requestSensors, replyBuilder);

            Tracing.trace("Enqueuing response to {}", message.from());
            Message<ReadResponse> reply = replyBuilder.build();
            reply = withIndexReadResultThatFits(MessageParams.addToMessage(reply),
                                                MessagingService.instance().versions.get(message.from()));
            if (reply == null)
            {
                NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 1, TimeUnit.SECONDS,
                                 "Failing a read from {}: its answer has a header larger than {} bytes even with " +
                                 "the smallest index read result", message.from(),
                                 OutboundConnections.LARGE_MESSAGE_FIRST_FRAME);
                MessagingService.instance().send(message.failureResponse(RequestFailureReason.UNKNOWN), message.from());
                return;
            }
            MessagingService.instance().send(reply, message.from());
        }
        else
        {
            Tracing.trace("Discarding partial response to {} (timed out)", message.from());
            MessagingService.instance().metrics.recordDroppedMessage(message, message.elapsedSinceCreated(NANOSECONDS), NANOSECONDS);
        }
    }

    /**
     * The header of a message and the size of its payload must be whole in the first frame of the message, at most
     * {@link OutboundConnections#LARGE_MESSAGE_FIRST_FRAME} bytes. When an index read result makes them larger, its
     * nearest sub-ranges are joined until they fit, and if that is not enough, it is replaced by the result with the
     * whole ring not indexed.
     *
     * @param version the messaging version the answer is written at
     * @return the answer with a header that fits, or {@code null} if it does not fit even with the smallest result
     */
    @Nullable
    @VisibleForTesting
    static <T> Message<T> withIndexReadResultThatFits(Message<T> reply, int version)
    {
        IndexReadResult result = (IndexReadResult) reply.header.params().get(ParamType.INDEX_READ_RESULT);
        if (result == null)
            return reply;
        int excess = headerExcess(reply, version);
        if (excess <= 0)
            return reply;

        int ranges = result.notIndexed.size() + result.incomplete.size();
        int lists = (result.notIndexed.isEmpty() ? 0 : 1) + (result.incomplete.isEmpty() ? 0 : 1);
        int maxRanges = ranges - (excess + IndexReadResult.RANGE_SIZE - 1) / IndexReadResult.RANGE_SIZE;
        if (maxRanges >= lists)
        {
            Message<T> joined = reply.withParam(ParamType.INDEX_READ_RESULT, result.boundedTo(maxRanges));
            if (headerExcess(joined, version) <= 0)
                return joined;
        }
        Message<T> smallest = reply.withParam(ParamType.INDEX_READ_RESULT, result.everythingNotIndexed());
        return headerExcess(smallest, version) <= 0 ? smallest : null;
    }

    private static int headerExcess(Message<?> message, int version)
    {
        // the first frame holds the size of the payload too, an unsigned vint of at most 5 bytes
        return Message.serializer.serializedHeaderSize(message.header, version)
               + TypeSizes.sizeofUnsignedVInt(Integer.MAX_VALUE)
               - OutboundConnections.LARGE_MESSAGE_FIRST_FRAME;
    }

    private void validateTransientStatus(Message<ReadCommand> message)
    {
        ReadCommand command = message.payload;
        if (command.metadata().isVirtual())
            return;
        Token token;

        if (command instanceof SinglePartitionReadCommand)
            token = ((SinglePartitionReadCommand) command).partitionKey().getToken();
        else if (command instanceof PartitionRangeReadCommand)
            token = ((PartitionRangeReadCommand) command).dataRange().keyRange().right.getToken();
        else
            return;

        Replica replica = Keyspace.open(command.metadata().keyspace)
                                  .getReplicationStrategy()
                                  .getLocalReplicaFor(token);

        if (replica == null)
        {
            // it's fine for serverless which unloads stale sstables, SEE VECTOR-30
            if (command.isTopK())
                return;

            logger.warn("Received a read request from {} for a range that is not owned by the current replica {}.",
                        message.from(),
                        command);
            return;
        }

        if (!command.acceptsTransient() && replica.isTransient())
        {
            MessagingService.instance().metrics.recordDroppedMessage(message, message.elapsedSinceCreated(NANOSECONDS), NANOSECONDS);
            throw new InvalidRequestException(String.format("Attempted to serve %s data request from %s node in %s",
                                                            command.acceptsTransient() ? "transient" : "full",
                                                            replica.isTransient() ? "transient" : "full",
                                                            this));
        }
    }

    private boolean isOutOfRangeRead(String keyspace, DecoratedKey key)
    {
        try
        {
            return Keyspace.open(keyspace)
                           .getReplicationStrategy()
                           .getNaturalReplicas(key)
                           .selfIfPresent() == null;
        }
        catch (Throwable tr)
        {
            NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 1, TimeUnit.SECONDS, exceptionMessageTemplate, keyspace, key.getKey(), tr);
            return false;
        }
    }
}
