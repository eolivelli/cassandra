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

package org.apache.cassandra.index;

import java.io.EOFException;
import java.io.IOException;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.MessageParams;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadCommandVerbHandler;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.RandomPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.utils.FBUtilities;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.apache.cassandra.db.TypeSizes.sizeofUnsignedVInt;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * The message parameters of an index read: {@link IndexReadRequest} and {@link IndexReadResult}, their layout, how a
 * value that cannot be read is skipped, and how a replica and a coordinator hand them to the query plan.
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
                           action = RawIndexReadParams.WRITE) })
public class IndexReadParamsTest extends CQLTester
{
    private static final int VERSION = MessagingService.current_version;
    private static final int SENTINEL = 0x5EA1ED;

    @After
    public void resetReportingIndex()
    {
        ReportingIndex.result = ReportingIndex.COMPLETE;
        ReportingIndex.reason = null;
        ReportingIndex.stopPositions = true;
        ReportingIndex.failure = null;
        ReportingIndex.otherParams.clear();
        ReportingIndex.searches.clear();
        ReportingIndex.readResults.clear();
        RawIndexReadParams.clear();
    }

    @Test
    public void requestRoundTrip() throws IOException
    {
        IndexReadRequest request = new IndexReadRequest(Integer.MAX_VALUE, Long.MAX_VALUE, 12);
        IndexReadRequest read = roundTrip(IndexReadRequest.serializer, request);
        assertFalse(read.isMalformed());
        assertEquals(Integer.MAX_VALUE, read.rowLimit);
        assertEquals(Long.MAX_VALUE, read.byteLimit);
        assertEquals(12, read.elapsedMillis);
    }

    @Test
    public void largestRequestTakesItsMaximumSize() throws IOException
    {
        IndexReadRequest request = new IndexReadRequest(Integer.MAX_VALUE, Long.MAX_VALUE, Long.MAX_VALUE);
        assertEquals(IndexReadRequest.MAX_SERIALIZED_SIZE,
                     IndexReadRequest.serializer.serializedSize(request, VERSION));
        assertEquals(25, IndexReadRequest.MAX_SERIALIZED_SIZE);
        assertEquals(Long.MAX_VALUE, roundTrip(IndexReadRequest.serializer, request).elapsedMillis);
    }

    @Test
    public void resultRoundTrip() throws IOException
    {
        IndexReadResult complete = new IndexReadResult(null, Collections.emptyList(), Collections.emptyList(), 0);
        assertResultsEqual(complete, roundTrip(IndexReadResult.serializer, complete));

        IndexReadResult stopped = new IndexReadResult(token(Long.MAX_VALUE),
                                                      Arrays.asList(range(1, 5), range(10, 20)),
                                                      Collections.singletonList(range(Long.MIN_VALUE + 1, -7)),
                                                      Long.MAX_VALUE);
        IndexReadResult read = roundTrip(IndexReadResult.serializer, stopped);
        assertFalse(read.isMalformed());
        assertResultsEqual(stopped, read);
    }

    @Test
    public void largestResultFitsItsBound() throws IOException
    {
        assertEquals(1022, IndexReadResult.MAX_RANGES);
        List<Range<Token>> notIndexed = new ArrayList<>();
        List<Range<Token>> incomplete = new ArrayList<>();
        for (int i = 0; i < IndexReadResult.MAX_RANGES; i++)
            (i % 2 == 0 ? notIndexed : incomplete).add(range(10L * i, 10L * i + 1));
        IndexReadResult result = new IndexReadResult(token(Long.MAX_VALUE), notIndexed, incomplete, Long.MAX_VALUE);
        assertEquals(IndexReadResult.MAX_RANGES, result.notIndexed.size() + result.incomplete.size());
        long size = IndexReadResult.serializer.serializedSize(result, VERSION);
        assertTrue(size + " bytes", size <= IndexReadResult.MAX_SERIALIZED_SIZE);
        assertTrue(size + " bytes", size > IndexReadResult.MAX_SERIALIZED_SIZE - IndexReadResult.RANGE_SIZE);
        assertResultsEqual(result, roundTrip(IndexReadResult.serializer, result));
    }

    /**
     * A value of a later version, with more fields than this node knows, is read and its extra bytes are skipped.
     */
    @Test
    public void bytesAfterTheKnownFieldsAreSkipped() throws IOException
    {
        for (int version : new int[]{ IndexReadParamSerializer.VERSION + 1, 200 })
        {
            IndexReadRequest request = readWithExtraBytes(IndexReadRequest.serializer, new IndexReadRequest(3, 4, 5),
                                                          version);
            assertFalse(request.isMalformed());
            assertEquals(3, request.rowLimit);
            assertEquals(4, request.byteLimit);
            assertEquals(5, request.elapsedMillis);

            IndexReadResult result = new IndexReadResult(token(42), Collections.singletonList(range(1, 2)),
                                                         Collections.singletonList(range(3, 4)), 6);
            assertResultsEqual(result, readWithExtraBytes(IndexReadResult.serializer, result, version));
        }
    }

    /**
     * The bytes skipped are those of the given length that the reader did not read, even when the value it builds is
     * smaller than the one written: overlapping sub-ranges are joined.
     */
    @Test
    public void bytesAfterOverlappingSubRangesAreSkipped() throws IOException
    {
        IndexReadResult result = read(IndexReadResult.serializer, out -> {
            out.writeByte(IndexReadParamSerializer.VERSION);
            out.writeUnsignedVInt(1L + 1 + 4 * 8 + 1 + 1 + 3);
            out.writeBoolean(false);
            out.writeUnsignedVInt32(2);
            out.writeLong(10);
            out.writeLong(20);
            out.writeLong(15);
            out.writeLong(30);
            out.writeUnsignedVInt32(0);
            out.writeUnsignedVInt(0L);
            out.write(new byte[]{ 1, 2, 3 });
        });
        assertEquals(Collections.singletonList(range(10, 30)), result.notIndexed);
    }

    @Test
    public void unknownVersionIsMalformed() throws IOException
    {
        Writer unknownVersion = out -> {
            out.writeByte(0);
            out.writeUnsignedVInt(2L);
            out.writeShort(0);
        };
        assertMalformed(read(IndexReadRequest.serializer, unknownVersion).malformedReason(), "Unknown version 0");
        assertMalformed(read(IndexReadResult.serializer, unknownVersion).malformedReason(), "Unknown version 0");
    }

    @Test
    public void rowLimitAboveIntegerMaxValueIsMalformed() throws IOException
    {
        long rowLimit = Integer.MAX_VALUE + 1L;
        IndexReadRequest request = read(IndexReadRequest.serializer, out -> {
            out.writeByte(IndexReadParamSerializer.VERSION);
            out.writeUnsignedVInt((long) sizeofUnsignedVInt(rowLimit) + 2);
            out.writeUnsignedVInt(rowLimit);
            out.writeUnsignedVInt(0L);
            out.writeUnsignedVInt(0L);
        });
        assertMalformed(request.malformedReason(), "Row limit");
    }

    @Test
    public void limitOrTimeAboveLongMaxValueIsMalformed() throws IOException
    {
        IndexReadRequest request = read(IndexReadRequest.serializer, out -> {
            out.writeByte(IndexReadParamSerializer.VERSION);
            out.writeUnsignedVInt(1L + 9 + 1);
            out.writeUnsignedVInt(0L);
            out.writeUnsignedVInt(-1L);
            out.writeUnsignedVInt(0L);
        });
        assertMalformed(request.malformedReason(), "Byte limit or elapsed time");

        IndexReadResult result = read(IndexReadResult.serializer, out -> {
            out.writeByte(IndexReadParamSerializer.VERSION);
            out.writeUnsignedVInt(1L + 1 + 1 + 9);
            out.writeBoolean(false);
            out.writeUnsignedVInt32(0);
            out.writeUnsignedVInt32(0);
            out.writeUnsignedVInt(-1L);
        });
        assertMalformed(result.malformedReason(), "Queued time");
    }

    @Test
    public void lengthShorterThanTheKnownFieldsIsMalformed() throws IOException
    {
        IndexReadRequest request = read(IndexReadRequest.serializer, out -> {
            out.writeByte(IndexReadParamSerializer.VERSION);
            out.writeUnsignedVInt(2L);
            out.writeUnsignedVInt(1L);
            out.writeUnsignedVInt(1L);
        });
        assertMalformed(request.malformedReason(), "shorter than its known fields");

        IndexReadResult result = read(IndexReadResult.serializer, out -> {
            out.writeByte(IndexReadParamSerializer.VERSION);
            out.writeUnsignedVInt(1L);
            out.writeBoolean(true);
        });
        assertMalformed(result.malformedReason(), "shorter than its known fields");
    }

    /**
     * A list cannot have more sub-ranges than the bytes left in the value hold, which bounds what a reader allocates.
     */
    @Test
    public void subRangesBeyondTheLengthAreMalformed() throws IOException
    {
        IndexReadResult result = read(IndexReadResult.serializer, out -> {
            out.writeByte(IndexReadParamSerializer.VERSION);
            out.writeUnsignedVInt(1L + 5 + 16);
            out.writeBoolean(false);
            out.writeUnsignedVInt32(Integer.MAX_VALUE);
            out.writeLong(1);
            out.writeLong(2);
        });
        assertMalformed(result.malformedReason(), Integer.MAX_VALUE + " sub-ranges in the 16 bytes left");
    }

    /**
     * Only a value that the input cannot hold stops the reader.
     */
    @Test
    public void lengthBeyondTheInputIsAnError() throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeByte(IndexReadParamSerializer.VERSION);
            out.writeUnsignedVInt(10L);
            out.writeUnsignedVInt(1L);
            assertThatThrownBy(() -> deserialize(IndexReadRequest.serializer, out)).isInstanceOf(EOFException.class);
        }
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeByte(IndexReadParamSerializer.VERSION);
            out.writeUnsignedVInt(Integer.MAX_VALUE + 1L);
            assertThatThrownBy(() -> deserialize(IndexReadRequest.serializer, out))
            .isInstanceOf(IOException.class)
            .hasMessageContaining("Index read parameter of 2147483648 bytes");
        }
    }

    @Test
    public void malformedValueIsNeverSent() throws IOException
    {
        IndexReadRequest malformed = read(IndexReadRequest.serializer, out -> {
            out.writeByte(0);
            out.writeUnsignedVInt(0L);
        });
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            assertThatThrownBy(() -> IndexReadRequest.serializer.serialize(malformed, out, VERSION))
            .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    public void negativeValuesAreRefusedWhenBuilt()
    {
        assertThatThrownBy(() -> new IndexReadRequest(-1, 0, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IndexReadRequest(0, -1, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IndexReadRequest(0, 0, -1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IndexReadResult(null, Collections.emptyList(), Collections.emptyList(), -1))
        .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void tokensOfAnotherPartitionerAreRefusedWhenBuilt()
    {
        Token other = new RandomPartitioner.BigIntegerToken(BigInteger.ONE);
        assertThatThrownBy(() -> new IndexReadResult(other, Collections.emptyList(), Collections.emptyList(), 0))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Murmur3");
        List<Range<Token>> ranges = Collections.singletonList(new Range<>(other, other));
        assertThatThrownBy(() -> new IndexReadResult(null, Collections.emptyList(), ranges, 0))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Murmur3");
    }

    @Test
    public void subRangesAreSortedAndJoined()
    {
        List<Range<Token>> ranges = Arrays.asList(range(30, 40), range(10, 20), range(20, 25), range(35, 50));
        assertEquals(Arrays.asList(range(10, 25), range(30, 50)), notIndexed(ranges).notIndexed);
    }

    @Test
    public void wrappingSubRangeIsUnwrapped()
    {
        assertEquals(Arrays.asList(range(Long.MIN_VALUE, 5), range(100, Long.MIN_VALUE)),
                     notIndexed(Collections.singletonList(range(100, 5))).notIndexed);
    }

    /**
     * Beyond the bound the sub-ranges separated by the smallest gaps are joined: the result covers every given
     * sub-range, and more only in the gaps it closed. A list alone may take all the room.
     */
    @Test
    public void nearestSubRangesAreJoinedBeyondTheBound()
    {
        int extra = 250;
        List<Range<Token>> ranges = new ArrayList<>();
        long left = 0;
        for (int i = 0; i < IndexReadResult.MAX_RANGES + extra; i++)
        {
            ranges.add(range(left, left + 10));
            // every fourth gap is small, as many as the sub-ranges to join
            left += i % 4 == 0 && i / 4 < extra ? 11 : 1000;
        }
        Collections.shuffle(ranges);

        List<Range<Token>> bounded = notIndexed(ranges).notIndexed;

        assertEquals(IndexReadResult.MAX_RANGES, bounded.size());
        assertCovered(ranges, bounded);
        for (int i = 1; i < bounded.size(); i++)
            assertEquals(990, bounded.get(i).left.getLongValue() - bounded.get(i - 1).right.getLongValue());
    }

    /**
     * A reader accepts more sub-ranges than this node writes, as a later version may send, and joins them down.
     */
    @Test
    public void moreSubRangesThanTheBoundAreReadAndJoined() throws IOException
    {
        int size = 2 * IndexReadResult.MAX_RANGES;
        IndexReadResult result = read(IndexReadResult.serializer, out -> {
            out.writeByte(IndexReadParamSerializer.VERSION);
            out.writeUnsignedVInt(1L + sizeofUnsignedVInt(size) + 16L * size + 1 + 1);
            out.writeBoolean(false);
            out.writeUnsignedVInt32(size);
            for (int i = 0; i < size; i++)
            {
                out.writeLong(10L * i);
                out.writeLong(10L * i + 1);
            }
            out.writeUnsignedVInt32(0);
            out.writeUnsignedVInt(0L);
        });
        assertFalse(result.isMalformed());
        assertEquals(IndexReadResult.MAX_RANGES, result.notIndexed.size());
        assertEquals(0, result.notIndexed.get(0).left.getLongValue());
        assertEquals(10L * (size - 1) + 1, result.notIndexed.get(IndexReadResult.MAX_RANGES - 1).right.getLongValue());
    }

    /**
     * An incomplete sub-range inside a sub-range not indexed says nothing more and is dropped; one that only overlaps
     * it is kept.
     */
    @Test
    public void incompleteSubRangesInsideNotIndexedOnesAreDropped()
    {
        IndexReadResult result = new IndexReadResult(null,
                                                     Arrays.asList(range(0, 100), range(500, Long.MIN_VALUE)),
                                                     Arrays.asList(range(10, 20), range(90, 110), range(200, 300),
                                                                   range(600, 700), range(Long.MAX_VALUE - 5, 0)),
                                                     0);
        assertEquals(Arrays.asList(range(0, 100), range(500, Long.MIN_VALUE)), result.notIndexed);
        assertEquals(Arrays.asList(range(Long.MIN_VALUE, 0), range(90, 110), range(200, 300)), result.incomplete);
    }

    /**
     * The two lists are bounded together, and the gaps of the incomplete sub-ranges are joined first: widening them
     * costs less than widening the sub-ranges not indexed, whose replica is not used for them.
     */
    @Test
    public void incompleteGapsAreJoinedBeforeNotIndexedOnes()
    {
        List<Range<Token>> notIndexed = new ArrayList<>();
        for (int i = 0; i < IndexReadResult.MAX_RANGES - 5; i++)
            notIndexed.add(range(20L * i, 20L * i + 10));
        List<Range<Token>> incomplete = new ArrayList<>();
        for (int i = 0; i < 20; i++)
            incomplete.add(range(-100_000_000L + 1_000_000L * i, -100_000_000L + 1_000_000L * i + 10));

        IndexReadResult result = new IndexReadResult(null, notIndexed, incomplete, 0);

        assertEquals(notIndexed, result.notIndexed);
        assertEquals(5, result.incomplete.size());
        assertCovered(incomplete, result.incomplete);

        // with more sub-ranges not indexed than the bound, the incomplete ones are one, and the others are joined
        notIndexed.add(range(Long.MAX_VALUE - 100, Long.MAX_VALUE - 90));
        for (int i = 0; i < 10; i++)
            notIndexed.add(range(-100_000L + 20L * i, -100_000L + 20L * i + 10));
        result = new IndexReadResult(null, notIndexed, incomplete, 0);
        assertEquals(Collections.singletonList(range(-100_000_000L, -81_000_000L + 10)), result.incomplete);
        assertEquals(IndexReadResult.MAX_RANGES - 1, result.notIndexed.size());
        assertCovered(notIndexed, result.notIndexed);
    }

    /**
     * Gaps are compared exactly, also those too large for a double to tell apart.
     */
    @Test
    public void gapsAreComparedExactly()
    {
        long start = Long.MIN_VALUE + 1;
        long gap = 1L << 61;
        List<Range<Token>> ranges = Arrays.asList(range(start, start + 1),
                                                  range(start + 1 + gap + 1, start + 1 + gap + 2),
                                                  range(start + 2 + 2 * gap + 1, start + 2 + 2 * gap + 2));
        IndexReadResult result = notIndexed(ranges).boundedTo(2);
        // the second gap is shorter by one than the first
        assertEquals(Arrays.asList(ranges.get(0), range(start + 1 + gap + 1, start + 2 + 2 * gap + 2)),
                     result.notIndexed);
    }

    @Test
    public void boundedToJoinsDownToTheGivenNumber()
    {
        IndexReadResult result = new IndexReadResult(token(5), Arrays.asList(range(0, 10), range(20, 30)),
                                                     Arrays.asList(range(100, 110), range(120, 130), range(200, 210)),
                                                     7);
        IndexReadResult bounded = result.boundedTo(3);
        assertEquals(token(5), bounded.stopPosition);
        assertEquals(7, bounded.queuedMillis);
        assertEquals(result.notIndexed, bounded.notIndexed);
        assertEquals(Collections.singletonList(range(100, 210)), bounded.incomplete);
        assertEquals(Arrays.asList(range(0, 30)), result.boundedTo(2).notIndexed);
        assertThatThrownBy(() -> result.boundedTo(1)).isInstanceOf(IllegalArgumentException.class);

        IndexReadResult everything = result.everythingNotIndexed();
        assertEquals(token(5), everything.stopPosition);
        assertEquals(7, everything.queuedMillis);
        assertEquals(Collections.singletonList(range(Long.MIN_VALUE, Long.MIN_VALUE)), everything.notIndexed);
        assertTrue(everything.incomplete.isEmpty());
    }

    /**
     * The coordinator sends each replica its limits, and hands the plan the result that the replica set through
     * {@link MessageParams}.
     */
    @Test
    public void resultReachesThePlanOfTheCoordinator() throws Throwable
    {
        String query = createReportingTable();
        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();

        QueryProcessor.execute(query, ConsistencyLevel.ONE);
        assertFalse(ReportingIndex.searches.isEmpty());
        for (IndexReadRequest request : ReportingIndex.searches)
        {
            assertNotNull(request);
            assertTrue(request.rowLimit >= 1);
            assertTrue(request.byteLimit >= 64 * 1024);
        }
        assertEquals(1, ReportingIndex.readResults.size());
        assertEquals(local, ReportingIndex.readResults.get(0)[0]);
        assertResultsEqual(ReportingIndex.COMPLETE, (IndexReadResult) ReportingIndex.readResults.get(0)[1]);

        IndexReadResult result = new IndexReadResult(null, Collections.singletonList(range(1, 2)),
                                                     Collections.emptyList(), 3);
        ReportingIndex.result = result;
        QueryProcessor.execute(query, ConsistencyLevel.ONE);
        assertEquals(2, ReportingIndex.readResults.size());
        assertEquals(local, ReportingIndex.readResults.get(1)[0]);
        assertResultsEqual(result, (IndexReadResult) ReportingIndex.readResults.get(1)[1]);
    }

    /**
     * An answer without a result fails: the replica did not say where it stopped.
     */
    @Test
    public void answerWithoutResultFails() throws Throwable
    {
        String query = createReportingTable();
        ReportingIndex.result = null;
        assertAnswerFails(query, RequestFailureReason.UNKNOWN);
        assertTrue(ReportingIndex.readResults.isEmpty());
    }

    /**
     * A plan without stop positions, as every plan but those that ask, is not handed results.
     */
    @Test
    public void planWithoutStopPositionsIsNotHandedResults() throws Throwable
    {
        String query = createReportingTable();
        ReportingIndex.stopPositions = false;
        ReportingIndex.result = new IndexReadResult(token(7), Collections.emptyList(), Collections.emptyList(), 3);
        ReportingIndex.reason = RequestFailureReason.INDEX_RANGE_INCOMPLETE;

        assertEquals(1, QueryProcessor.execute(query, ConsistencyLevel.ONE).size());
        assertTrue(ReportingIndex.readResults.isEmpty());
    }

    /**
     * A reason returned by the plan fails the answer of the replica.
     */
    @Test
    public void reasonOfThePlanFailsTheAnswer() throws Throwable
    {
        String query = createReportingTable();
        ReportingIndex.reason = RequestFailureReason.INDEX_RANGE_INCOMPLETE;
        assertAnswerFails(query, RequestFailureReason.INDEX_RANGE_INCOMPLETE);
    }

    /**
     * A plan that fails to take a result fails the answer, instead of leaving its ranges to time out.
     */
    @Test
    public void exceptionOfThePlanFailsTheAnswer() throws Throwable
    {
        String query = createReportingTable();
        ReportingIndex.failure = new IllegalStateException("the plan fails");
        assertAnswerFails(query, RequestFailureReason.UNKNOWN);
        assertEquals(1, ReportingIndex.readResults.size());
    }

    /**
     * An answer that a read warning fails has no rows for its result to describe: the plan does not see it.
     */
    @Test
    public void answerFailedByAReadWarningDoesNotReachThePlan() throws Throwable
    {
        String query = createReportingTable();
        ReportingIndex.result = new IndexReadResult(token(7), Collections.emptyList(), Collections.emptyList(), 3);
        ReportingIndex.otherParams.put(ParamType.LOCAL_READ_SIZE_FAIL, 1L);
        // the warnings of a statement, which the native protocol sets up
        CoordinatorWarnings.init();
        try
        {
            assertAnswerFails(query, RequestFailureReason.READ_SIZE);
        }
        finally
        {
            CoordinatorWarnings.reset();
        }
        assertTrue(ReportingIndex.readResults.isEmpty());
    }

    /**
     * A result that the coordinator cannot read fails that answer only; the plan does not see it.
     */
    @Test
    public void malformedResultFailsTheAnswer() throws Throwable
    {
        String query = createReportingTable();
        IndexReadResult result = new IndexReadResult(token(7), Collections.emptyList(), Collections.emptyList(), 3);
        ReportingIndex.result = RawIndexReadParams.mark(result, new byte[]{ 0, 0 });
        assertAnswerFails(query, RequestFailureReason.UNKNOWN);
        assertTrue(ReportingIndex.readResults.isEmpty());

        ReportingIndex.result = ReportingIndex.COMPLETE;
        assertEquals(1, QueryProcessor.execute(query, ConsistencyLevel.ONE).size());
    }

    /**
     * The request of a read message reaches the searcher of the plan through the verb handler of the replica.
     */
    @Test
    public void requestReachesTheSearcher() throws Throwable
    {
        createReportingTable();
        ReadCommand command = Util.cmd(getCurrentColumnFamilyStore()).filterOn("c", Operator.EQ, 0).build();
        IndexReadRequest request = new IndexReadRequest(10, 2000, 30);
        ReadCommandVerbHandler.instance.doVerb(Message.builder(Verb.RANGE_REQ, command)
                                                      .withParam(ParamType.INDEX_READ_REQUEST, request)
                                                      .build());
        assertEquals(Collections.singletonList(request), ReportingIndex.searches);
    }

    private static void assertAnswerFails(String query, RequestFailureReason reason)
    {
        assertThatThrownBy(() -> QueryProcessor.execute(query, ConsistencyLevel.ONE))
        .isInstanceOfSatisfying(ReadFailureException.class,
                                e -> assertEquals(Collections.singletonMap(FBUtilities.getBroadcastAddressAndPort(),
                                                                           reason),
                                                  e.failureReasonByEndpoint));
    }

    private String createReportingTable() throws Throwable
    {
        requireNetwork(); // the coordinator needs the ring to find the local replica
        createTable("CREATE TABLE %s (k int PRIMARY KEY, c int)");
        createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", ReportingIndex.class.getName()));
        execute("INSERT INTO %s (k, c) VALUES (0, 0)");
        return String.format("SELECT * FROM %s.%s WHERE c = 0", KEYSPACE, currentTable());
    }

    private static void assertMalformed(String reason, String expected)
    {
        assertTrue(reason, reason != null && reason.contains(expected));
    }

    private interface Writer
    {
        void write(DataOutputBuffer out) throws IOException;
    }

    /**
     * @return the value read from the bytes written, after which the reader is at the next value
     */
    private static <T> T read(IVersionedSerializer<T> serializer, Writer writer) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            writer.write(out);
            out.writeInt(SENTINEL);
            try (DataInputBuffer in = new DataInputBuffer(out.getData()))
            {
                T read = serializer.deserialize(in, VERSION);
                assertEquals("the bytes after the value", SENTINEL, in.readInt());
                return read;
            }
        }
    }

    private static <T> T roundTrip(IVersionedSerializer<T> serializer, T value) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            serializer.serialize(value, out, VERSION);
            assertEquals(serializer.serializedSize(value, VERSION), out.getLength());
            return deserialize(serializer, out);
        }
    }

    private static <T> T readWithExtraBytes(IVersionedSerializer<T> serializer, T value, int fieldsVersion)
    throws IOException
    {
        IndexReadParamSerializer<T> fields = (IndexReadParamSerializer<T>) serializer;
        return read(serializer, out -> {
            out.writeByte(fieldsVersion);
            out.writeUnsignedVInt(fields.fieldsSize(value, VERSION) + 3);
            fields.serializeFields(value, out, VERSION);
            out.write(new byte[]{ 1, 2, 3 });
        });
    }

    private static <T> T deserialize(IVersionedSerializer<T> serializer, DataOutputBuffer out) throws IOException
    {
        try (DataInputBuffer in = new DataInputBuffer(out.toByteArray()))
        {
            return serializer.deserialize(in, VERSION);
        }
    }

    private static void assertResultsEqual(IndexReadResult expected, IndexReadResult actual)
    {
        assertFalse(actual.malformedReason(), actual.isMalformed());
        assertEquals(expected.stopPosition, actual.stopPosition);
        assertEquals(expected.notIndexed, actual.notIndexed);
        assertEquals(expected.incomplete, actual.incomplete);
        assertEquals(expected.queuedMillis, actual.queuedMillis);
    }

    private static IndexReadResult notIndexed(List<Range<Token>> ranges)
    {
        return new IndexReadResult(null, ranges, Collections.emptyList(), 0);
    }

    private static void assertCovered(List<Range<Token>> ranges, List<Range<Token>> bounded)
    {
        for (Range<Token> range : ranges)
        {
            int covering = 0;
            for (Range<Token> joined : bounded)
            {
                if (joined.contains(range))
                    covering++;
            }
            assertEquals(range.toString(), 1, covering);
        }
    }

    private static Token token(long value)
    {
        return new LongToken(value);
    }

    private static Range<Token> range(long left, long right)
    {
        return new Range<>(token(left), token(right));
    }

    /**
     * An index whose plan answers multi-range reads with stop positions, records what it is handed, sets
     * {@link #result} and {@link #otherParams} through {@link MessageParams} when it searches, and fails an answer
     * with {@link #reason} or {@link #failure}.
     */
    public static final class ReportingIndex extends StubIndex
    {
        static final IndexReadResult COMPLETE = new IndexReadResult(null, Collections.emptyList(),
                                                                    Collections.emptyList(), 0);
        static volatile IndexReadResult result = COMPLETE;
        static volatile RequestFailureReason reason;
        static volatile RuntimeException failure;
        static volatile boolean stopPositions = true;
        static final Map<ParamType, Object> otherParams = Collections.synchronizedMap(new EnumMap<>(ParamType.class));
        static final List<IndexReadRequest> searches = new CopyOnWriteArrayList<>();
        static final List<Object[]> readResults = new CopyOnWriteArrayList<>();

        public ReportingIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public void register(IndexRegistry registry)
        {
            registry.registerIndex(this, new Index.Group.Key(this), ReportingGroup::new);
        }
    }

    private static final class ReportingGroup extends StubIndexGroup
    {
        @Override
        public Index.QueryPlan queryPlanFor(RowFilter rowFilter)
        {
            Index index = getIndexes().iterator().next();
            for (RowFilter.Expression expression : rowFilter.expressions())
            {
                if (index.supportsExpression(expression))
                    return new ReportingPlan(index, index.getPostIndexQueryFilter(rowFilter));
            }
            return null;
        }

        private final class ReportingPlan extends StubQueryPlan
        {
            ReportingPlan(Index index, RowFilter postIndexFilter)
            {
                super(index, postIndexFilter);
            }

            @Override
            public boolean supportsMultiRangeReadCommand()
            {
                return true;
            }

            @Override
            public boolean usesStopPositions()
            {
                super.usesStopPositions();
                return ReportingIndex.stopPositions;
            }

            @Override
            public Index.Searcher searcherFor(ReadCommand command, IndexReadRequest request)
            {
                ReportingIndex.searches.add(request);
                if (ReportingIndex.result != null)
                    MessageParams.add(ParamType.INDEX_READ_RESULT, ReportingIndex.result);
                synchronized (ReportingIndex.otherParams)
                {
                    for (Map.Entry<ParamType, Object> param : ReportingIndex.otherParams.entrySet())
                        MessageParams.add(param.getKey(), param.getValue());
                }
                return super.searcherFor(command, request);
            }

            @Override
            public RequestFailureReason onReadResult(InetAddressAndPort endpoint, IndexReadResult result)
            {
                ReportingIndex.readResults.add(new Object[]{ endpoint, result });
                super.onReadResult(endpoint, result);
                if (ReportingIndex.failure != null)
                    throw ReportingIndex.failure;
                return ReportingIndex.reason;
            }
        }
    }
}
